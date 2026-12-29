package publishrate_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/publishrate"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var start = time.Date(2026, 12, 28, 1, 0, 0, 0, time.UTC)

// process is one running qits-events: its telemetry and its rates.
type process struct {
	t      *testing.T
	reader *sdkmetric.ManualReader
	now    time.Time
	log    bytes.Buffer
}

func newProcess(t *testing.T, pool *db.Pool) *process {
	t.Helper()
	p := &process{t: t, reader: sdkmetric.NewManualReader(), now: start}
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(p.reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	meter := provider.Meter("test")
	if _, err := publishrate.Register(publishrate.Options{
		Pool: pool, Meter: meter, Now: func() time.Time { return p.now },
		Log: slog.New(slog.NewTextHandler(&p.log, nil)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := meter.Int64ObservableGauge("another", metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
		o.Observe(1)
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	return p
}

// collect is every float series of an export at that time by publisher ("" for
// none) and the names of all its metrics.
func (p *process) collect(at time.Time) (rate map[string]float64, highest float64, metrics map[string]int) {
	p.t.Helper()
	p.now = at
	var rm metricdata.ResourceMetrics
	if err := p.reader.Collect(context.Background(), &rm); err != nil {
		p.t.Fatal(err)
	}
	rate, highest, metrics = map[string]float64{}, math.NaN(), map[string]int{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[float64])
			if !ok {
				metrics[m.Name] = 1
				continue
			}
			metrics[m.Name] = len(g.DataPoints)
			for _, pt := range g.DataPoints {
				name, _ := pt.Attributes.Value(publishrate.AttrPublisher)
				if m.Name == publishrate.MetricRateMax {
					highest = pt.Value
				} else {
					rate[name.AsString()] = pt.Value
				}
			}
		}
	}
	return rate, highest, metrics
}

// stored puts n events of a publisher into the log, spread evenly from a time.
func stored(t *testing.T, pool *db.Pool, publisher string, from time.Time, d time.Duration, n int) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
insert into event (id, name, occurred_at, publisher, created_at, updated_at)
select gen_random_uuid()::text, 'N', at, $1::text, at, at
from generate_series(0, $4::int - 1) i,
     lateral (select $2::timestamptz + i * ($3::float8 / $4::int) * interval '1 second' as at) a`,
		publisher, from, d.Seconds(), n); err != nil {
		t.Fatal(err)
	}
}

func near(a, b float64) bool { return math.Abs(a-b) < 0.01 }

func TestASteadyRateIsItselfAndServicesAreNotAddedUp(t *testing.T) {
	pool := testkit.Database(t)
	stored(t, pool, "a", start.Add(-20*time.Minute), 20*time.Minute, 1440) // 1.2/s
	stored(t, pool, "b", start.Add(-20*time.Minute), 20*time.Minute, 720)  // 0.6/s
	stored(t, pool, "gone", start.Add(-time.Hour), 10*time.Minute, 6000)
	rate, highest, _ := newProcess(t, pool).collect(start)
	if len(rate) != 2 || !near(rate["a"], 1.2) || !near(rate["b"], 0.6) || !near(highest, 1.2) {
		t.Errorf("rates %v, highest %v", rate, highest)
	}
}

func TestABurstOfAMinuteDoesNotCount(t *testing.T) {
	pool := testkit.Database(t)
	stored(t, pool, "a", start.Add(20*time.Second), time.Minute, 3000) // 50/s
	p := newProcess(t, pool)
	for at := start; at.Before(start.Add(13 * time.Minute)); at = at.Add(13 * time.Second) {
		if _, highest, _ := p.collect(at); highest != 0 {
			t.Fatalf("%s after the start: %v", at.Sub(start), highest)
		}
	}
}

func TestTenMinutesAboveTheLimitCount(t *testing.T) {
	pool := testkit.Database(t)
	stored(t, pool, "a", start, 10*time.Minute, 630) // 1.05/s
	p := newProcess(t, pool)
	if _, highest, _ := p.collect(start.Add(5 * time.Minute)); highest > 1 {
		t.Errorf("half way: %v", highest)
	}
	if _, highest, _ := p.collect(start.Add(10 * time.Minute)); highest <= 1 {
		t.Errorf("at the end: %v", highest)
	}
	if _, highest, _ := p.collect(start.Add(20 * time.Minute)); highest != 0 {
		t.Errorf("long after: %v", highest)
	}
}

// Both read the log: the predecessor sees what its successor stored, and the
// successor what was stored before it began.
func TestTwoProcessesReportTheSame(t *testing.T) {
	pool := testkit.Database(t)
	before := newProcess(t, pool)
	before.collect(start)
	stored(t, pool, "a", start, 10*time.Minute, 1200)
	at := start.Add(10 * time.Minute)
	_, one, _ := before.collect(at)
	_, two, _ := newProcess(t, pool).collect(at)
	if one != two || !near(one, 2) {
		t.Errorf("%v and %v", one, two)
	}
}

func TestAReplayedPublishCountsOnce(t *testing.T) {
	pool := testkit.Database(t)
	now := start
	svc := events.NewService(events.Options{Pool: pool, Now: func() time.Time { return now }})
	for i := range 10 {
		now = start.Add(time.Duration(i)*time.Minute + time.Second)
		in := events.PublishInput{ID: uuid.NewString(), Name: "N", OccurredAt: &start, Publisher: "a", Sender: "s", Keep: "30d"}
		for j := range 3 {
			res, err := svc.Publish(context.Background(), in)
			if err != nil || (res.Outcome == events.OutcomeCreated) != (j == 0) {
				t.Fatalf("publish %d: %v, %v", j, res.Outcome, err)
			}
		}
	}
	if rate, _, _ := newProcess(t, pool).collect(start.Add(10 * time.Minute)); !near(rate["a"]*60, 1) {
		t.Errorf("%v events a minute, want 1", rate["a"]*60)
	}
}

func TestMadeUpNamesAreBoundedAndStillJudged(t *testing.T) {
	pool := testkit.Database(t)
	p := newProcess(t, pool)
	for hour := range 3 {
		from := start.Add(time.Duration(hour) * time.Hour)
		for i := range 60 {
			stored(t, pool, fmt.Sprintf("made up %d %d", hour, i), from, 10*time.Minute, 10)
		}
		stored(t, pool, fmt.Sprintf("loud %d", hour), from, 10*time.Minute, 3000)
		rate, highest, _ := p.collect(from.Add(10 * time.Minute))
		if !near(highest, 5) {
			t.Errorf("hour %d: highest %v", hour, highest)
		}
		if want := []int{61, 39 + 1, 1}[hour]; len(rate) != want {
			t.Errorf("hour %d: %d series, want %d", hour, len(rate), want)
		}
		if _, named := rate[fmt.Sprintf("loud %d", hour)]; named != (hour < 2) {
			t.Errorf("hour %d: the loud one named: %v", hour, named)
		}
	}
}

// An error from a callback would drop the whole export, with every other metric.
func TestAFailingDatabaseLeavesTheOtherMetrics(t *testing.T) {
	pool := testkit.Database(t)
	p := newProcess(t, pool)
	if _, err := pool.Exec(context.Background(), "alter table event rename to elsewhere"); err != nil {
		t.Fatal(err)
	}
	_, highest, metrics := p.collect(start)
	if !math.IsNaN(highest) || metrics["another"] != 1 {
		t.Errorf("highest %v, metrics %v", highest, metrics)
	}
	if !strings.Contains(p.log.String(), "could not read the publish rates") {
		t.Errorf("log %q", p.log.String())
	}
}

// A rule on a metric this service does not export, or on one of several series,
// would never alarm.
func TestTheRulesReadExportedMetrics(t *testing.T) {
	raw, err := os.ReadFile("../../.config/qits/observability.yml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Rules []struct {
			ID, Description, Metric, Aggregation, Window string
			Warn, Crit                                   float64
		}
	}
	if err := yaml.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	// Also while nothing is published: a quiet bus is no missing figure.
	_, highest, metrics := newProcess(t, testkit.Database(t)).collect(start)
	if highest != 0 {
		t.Errorf("a quiet bus reports %v", highest)
	}
	judged := 0
	for _, r := range file.Rules {
		if r.ID != "publish-rate" { // main_test.go holds every rule to a metric
			continue
		}
		judged++
		if metrics[r.Metric] != 1 {
			t.Errorf("rule %s reads %s, which has %d series here: %v", r.ID, r.Metric, metrics[r.Metric], metrics)
		}
		if r.Aggregation != "max" || r.Warn != 1 || r.Crit != 2 {
			t.Errorf("rule %+v", r)
		}
		// qits-observability leaves a longer one out of the ticket.
		if n := len(r.Description); n == 0 || n > 280 {
			t.Errorf("rule %s: a description of %d bytes", r.ID, n)
		}
	}
	if judged != 1 {
		t.Errorf("rules %+v", file.Rules)
	}
}
