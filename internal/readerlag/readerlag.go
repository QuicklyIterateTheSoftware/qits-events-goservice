// Package readerlag measures how far each reader of the log is behind (qits-5571).
//
// A reader is a durable listener: a service that pages through the log in stored
// order. It names itself in the header X-Qits-Consumer; without it (a library
// from before that) its event names stand for it. This process remembers in
// memory where each one's last read began, which is what it has handled, and
// asks the log at each export for the first event after that. So the figure of a
// reader that hangs grows, although it asks for nothing.
//
// The rule in .config/qits/observability.yml judges MetricLagMax. Three readers
// must not open a ticket there:
//   - One that starts at the beginning of the log, or comes back after a day, is
//     far behind for a moment. So it counts only for as long as this process has
//     known it.
//   - One that is gone while its service lives on: its listener was removed or
//     renamed. The listeners of a service take turns, so it is gone once another
//     one had SweepsPast turns without it.
//   - One that is gone with its service. That looks like one that hangs, so it
//     does count, but it is forgotten after ForgetAfter.
package readerlag

import (
	"cmp"
	"context"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

const (
	// MetricLag is the age of the first event one reader has yet to handle, with
	// AttrCaller and AttrConsumer; 0 when it owes none.
	MetricLag = "qits.events.reader.lag"
	// MetricLagMax is the highest of them, with no attribute.
	MetricLagMax = "qits.events.reader.lag.max"

	AttrCaller   = "caller"
	AttrConsumer = "consumer"

	// MaxSeries is how many readers one process exports in its life. Of the later
	// ones the highest is exported as OtherReaders. MetricLagMax judges them too.
	MaxSeries    = 200
	OtherReaders = "_other"
	// MaxReaders is how many are remembered at a time.
	MaxReaders = 1000
	// maxName is how much of a consumer's name is kept, in bytes.
	maxName = 200

	// ForgetAfter is how long a reader is remembered that asks for nothing.
	ForgetAfter = time.Hour
	// SweepsPast is five minutes of a listener that asks every 5 s. One that
	// waits for a sibling that hangs is not taken for gone: the library ends such
	// a turn after five minutes, so the sibling has 12 of them in an hour.
	SweepsPast = 60

	queryTimeout = 5 * time.Second
)

// Options configures New.
type Options struct {
	Pool *db.Pool
	Now  func() time.Time
	Log  *slog.Logger
}

type key struct{ caller, consumer string }

type reader struct {
	names []string
	// position is that of the last event it has handled.
	position    time.Time
	first, last time.Time
	// owedAt is the created_at of the oldest event this reader was first observed
	// owing at owedSince, so lag still grows if created_at is ahead of the local clock.
	owedAt    time.Time
	owedSince time.Time
	// sweeps counts, by consumer, how often a sibling reached the end of the log
	// since last.
	sweeps map[string]int
}

func (r *reader) gone(now time.Time) bool {
	if now.Sub(r.last) > ForgetAfter {
		return true
	}
	for _, n := range r.sweeps {
		if n >= SweepsPast {
			return true
		}
	}
	return false
}

// Tracker remembers the readers. A nil one remembers nothing.
type Tracker struct {
	o Options

	mu      sync.Mutex
	readers map[key]*reader
	full    bool

	// named are the exported readers. Collections do not overlap.
	named map[key]bool
}

// New constructs a Tracker.
func New(o Options) *Tracker {
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Tracker{o: o, readers: map[key]*reader{}, named: map[key]bool{}}
}

// Read takes note of a read of caller, and of its outcome. Only one in stored
// order without any filter but names is that of a durable listener.
func (t *Tracker) Read(caller, consumer string, q events.Query, page events.Page, err error) {
	if t == nil || q.Order != events.OrderStored || q.Since != nil || q.Search != "" || q.Environment != "" || len(q.AttrFilters) > 0 {
		return
	}
	names := slices.Compact(slices.Sorted(slices.Values(q.Names)))
	if len(names) == 0 {
		names = []string{"*"}
	}
	if consumer = strings.TrimSpace(consumer); consumer == "" {
		consumer = strings.Join(names, ",")
	}
	if len(consumer) > maxName {
		consumer = strings.ToValidUTF8(consumer[:maxName], "")
	}
	k := key{caller, consumer}
	now := t.o.Now()

	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.readers[k]
	if r == nil {
		if err != nil {
			return // where it stands is not known
		}
		if len(t.readers) >= MaxReaders {
			if !t.full {
				t.full = true
				t.o.Log.Warn("too many readers of the log; the lag of new ones is not measured", "readers", len(t.readers))
			}
			return
		}
		r = &reader{first: now}
		t.readers[k] = r
	}
	if now.Before(r.first) {
		r.first = now
	}
	r.last, r.sweeps = now, nil
	if err != nil {
		return // it still asks, from where it was
	}
	r.names, r.position = names, page.After
	if len(page.Events) > 0 {
		first := page.Events[0].CreatedAt
		if !r.owedAt.Equal(first) || r.owedSince.IsZero() || now.Before(r.owedSince) {
			r.owedAt, r.owedSince = first, now
		}
	} else {
		r.owedAt, r.owedSince = time.Time{}, time.Time{}
	}
	if page.NextCursor != nil {
		return
	}
	for other, sibling := range t.readers {
		if other.caller == caller && other != k {
			if sibling.sweeps == nil {
				sibling.sweeps = map[string]int{}
			}
			sibling.sweeps[consumer]++
		}
	}
}

// Register exports the lags, read anew at every collection.
func (t *Tracker) Register(meter metric.Meter) (metric.Registration, error) {
	if meter == nil {
		meter = otel.Meter("qits-events")
	}
	each, err := meter.Float64ObservableGauge(MetricLag, metric.WithUnit("s"),
		metric.WithDescription("Age of the first event a durable reader has yet to handle, 0 for none"))
	if err != nil {
		return nil, err
	}
	highest, err := meter.Float64ObservableGauge(MetricLagMax, metric.WithUnit("s"),
		metric.WithDescription("The highest qits.events.reader.lag, each counted for as long as the reader is known"))
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(ctx context.Context, obs metric.Observer) error {
		lags, top, err := t.lags(ctx)
		if err != nil {
			// Not returned: that would drop every other metric of this export.
			t.o.Log.Warn("could not read the lag of the log's readers", "error", err)
			return nil
		}
		obs.ObserveFloat64(highest, top)
		for k, lag := range t.bounded(lags) {
			obs.ObserveFloat64(each, lag, metric.WithAttributes(
				attribute.String(AttrCaller, k.caller), attribute.String(AttrConsumer, k.consumer)))
		}
		return nil
	}, each, highest)
}

// lags is the lag of every reader that is not gone, in seconds, and the highest
// that MetricLagMax judges.
func (t *Tracker) lags(ctx context.Context) (lags map[key]float64, top float64, err error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	now := t.o.Now()

	var keys []key
	var known []time.Duration
	var owed store.OldestOwedParams
	t.mu.Lock()
	for k, r := range t.readers {
		if r.gone(now) {
			delete(t.readers, k)
			continue
		}
		if now.Before(r.first) {
			r.first = now
		}
		for _, name := range r.names {
			owed.Readers = append(owed.Readers, int32(len(keys)))
			owed.Names = append(owed.Names, name)
			owed.Positions = append(owed.Positions, timestamp(r.position))
		}
		keys, known = append(keys, k), append(known, now.Sub(r.first))
	}
	t.full = t.full && len(t.readers) >= MaxReaders
	t.mu.Unlock()

	lags = make(map[key]float64, len(keys))
	for _, k := range keys {
		lags[k] = 0
	}
	if len(keys) == 0 {
		return lags, 0, nil
	}
	var rows []store.OldestOwedRow
	if err := store.Ordered(ctx, t.o.Pool, func(tx pgx.Tx) (err error) {
		rows, err = store.New(tx).OldestOwed(ctx, owed)
		return err
	}); err != nil {
		return nil, 0, err
	}
	byReader := make(map[int32]time.Time, len(rows))
	for _, row := range rows {
		byReader[row.Reader] = row.CreatedAt.Time
	}
	t.mu.Lock()
	for i, k := range keys {
		r := t.readers[k]
		at, hasOwed := byReader[int32(i)]
		if !hasOwed {
			if r != nil && !r.last.After(now) {
				r.owedAt, r.owedSince = time.Time{}, time.Time{}
			}
			continue
		}
		since := now
		if r != nil {
			if !r.owedAt.Equal(at) || r.owedSince.IsZero() || now.Before(r.owedSince) {
				r.owedAt, r.owedSince = at, now
			}
			since = r.owedSince
		}
		lag := max(now.Sub(at), now.Sub(since), 0)
		lags[k] = lag.Seconds()
		top = math.Max(top, min(lag, known[i]).Seconds())
	}
	t.mu.Unlock()
	return lags, top, nil
}

func timestamp(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t, Valid: true}
}

// bounded puts the readers beyond MaxSeries together. A free place goes to the
// one that is furthest behind.
func (t *Tracker) bounded(lags map[key]float64) map[key]float64 {
	var unknown []key
	out := map[key]float64{}
	for k, lag := range lags {
		if t.named[k] {
			out[k] = lag
		} else {
			unknown = append(unknown, k)
		}
	}
	slices.SortFunc(unknown, func(a, b key) int { return cmp.Compare(lags[b], lags[a]) })
	for _, k := range unknown {
		if len(t.named) < MaxSeries {
			t.named[k] = true
			out[k] = lags[k]
		} else {
			other := key{OtherReaders, OtherReaders}
			out[other] = max(out[other], lags[k])
		}
	}
	return out
}
