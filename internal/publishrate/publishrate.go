// Package publishrate measures how many events each service publishes
// (qits-5566). The owner's rule is less than one event per second and service.
//
// It reads the log rather than counting requests. So a publish costs nothing
// more, a replayed one counts once, a restart forgets nothing, and two
// processes beside each other during a deployment report the same figures.
//
// The rules in .config/qits/observability.yml judge MetricRateMax. A rule pools
// every series of its metric, so on MetricRate it could not judge one service.
package publishrate

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

const (
	// MetricRate is the rate of one service, with AttrPublisher.
	MetricRate = "qits.events.publish.rate"
	// MetricRateMax is the highest rate of any service, with no attribute.
	MetricRateMax = "qits.events.publish.rate.max"

	AttrPublisher = "publisher"

	// Minutes is how far back a rate looks.
	Minutes = 10
	// Busiest is how many of these minutes, the busiest ones, a rate leaves
	// out. A burst of a minute touches two of them.
	Busiest = 2

	// MaxPublishers is how many names one process exports. Publishers name
	// themselves, so the names are not bounded; later ones are added up as
	// OtherPublishers. MetricRateMax judges each of them all the same.
	MaxPublishers   = 100
	OtherPublishers = "_other"

	// queryTimeout keeps a slow database from holding up the export of the
	// other metrics.
	queryTimeout = 5 * time.Second
)

// Options configures Register.
type Options struct {
	Pool *db.Pool
	// Meter defaults to the global one.
	Meter metric.Meter
	Now   func() time.Time
	Log   *slog.Logger
}

type rates struct {
	Options
	// names are the exported publishers. Collections do not overlap.
	names map[string]bool
}

// Register exports the rates, read anew at every collection.
func Register(o Options) (metric.Registration, error) {
	if o.Meter == nil {
		o.Meter = otel.Meter("qits-events")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	each, err := o.Meter.Float64ObservableGauge(MetricRate, metric.WithUnit("{event}/s"),
		metric.WithDescription("Events per second a service publishes, over 10 minutes without the 2 busiest"))
	if err != nil {
		return nil, err
	}
	highest, err := o.Meter.Float64ObservableGauge(MetricRateMax, metric.WithUnit("{event}/s"),
		metric.WithDescription("The highest qits.events.publish.rate of any service"))
	if err != nil {
		return nil, err
	}
	r := &rates{Options: o, names: map[string]bool{}}
	return o.Meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		perPublisher, err := r.read(ctx)
		if err != nil {
			// Not returned: that would drop every other metric of this export.
			r.Log.Warn("could not read the publish rates", "error", err)
			return nil
		}
		top := 0.0
		for _, rate := range perPublisher {
			top = max(top, rate)
		}
		obs.ObserveFloat64(highest, top)
		for name, rate := range r.bounded(perPublisher) {
			obs.ObserveFloat64(each, rate, metric.WithAttributes(attribute.String(AttrPublisher, name)))
		}
		return nil
	}, each, highest)
}

// read is the rate of every publisher of the last Minutes.
func (r *rates) read(ctx context.Context) (map[string]float64, error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	now := r.Now()
	rows, err := store.New(r.Pool).PublishedPerMinute(ctx, store.PublishedPerMinuteParams{
		Until: pgtype.Timestamptz{Time: now, Valid: true},
		Since: pgtype.Timestamptz{Time: now.Add(-Minutes * time.Minute), Valid: true},
	})
	if err != nil {
		return nil, err
	}
	counts := map[string]*[Minutes]int64{}
	for _, row := range rows {
		c := counts[row.Publisher]
		if c == nil {
			c = new([Minutes]int64)
			counts[row.Publisher] = c
		}
		c[row.MinutesAgo] = row.Events
	}
	out := make(map[string]float64, len(counts))
	for name, c := range counts {
		out[name] = sustained(*c)
	}
	return out, nil
}

// sustained is the average rate without the Busiest minutes: a short burst does
// not raise it, however big, and a steady rate is itself.
func sustained(minutes [Minutes]int64) float64 {
	slices.Sort(minutes[:])
	var sum int64
	for _, n := range minutes[:Minutes-Busiest] {
		sum += n
	}
	return float64(sum) / ((Minutes - Busiest) * 60)
}

// bounded adds up the publishers beyond MaxPublishers. A free place goes to the
// highest rate.
func (r *rates) bounded(perPublisher map[string]float64) map[string]float64 {
	var unknown []string
	out := map[string]float64{}
	for name, rate := range perPublisher {
		if r.names[name] {
			out[name] = rate
		} else {
			unknown = append(unknown, name)
		}
	}
	slices.SortFunc(unknown, func(a, b string) int {
		return cmp.Compare(perPublisher[b], perPublisher[a])
	})
	for _, name := range unknown {
		if len(r.names) < MaxPublishers {
			r.names[name] = true
			out[name] = perPublisher[name]
		} else {
			out[OtherPublishers] += perPublisher[name]
		}
	}
	return out
}
