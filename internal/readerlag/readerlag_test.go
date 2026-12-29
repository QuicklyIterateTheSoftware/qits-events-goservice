package readerlag_test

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
	"qits.wohlben.eu/qits-events-goservice/internal/readerlag"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// bus is one running qits-events with a clock of its own.
type bus struct {
	t       *testing.T
	pool    *db.Pool
	now     time.Time
	svc     *events.Service
	tracker *readerlag.Tracker
	reader  *sdkmetric.ManualReader
	log     bytes.Buffer
}

func newBus(t *testing.T) *bus {
	t.Helper()
	b := &bus{t: t, pool: testkit.Database(t), now: time.Date(2026, 12, 29, 1, 0, 0, 0, time.UTC), reader: sdkmetric.NewManualReader()}
	clock := func() time.Time { return b.now }
	b.svc = events.NewService(events.Options{Pool: b.pool, Now: clock})
	b.tracker = readerlag.New(readerlag.Options{Pool: b.pool, Now: clock, Log: slog.New(slog.NewTextHandler(&b.log, nil))})
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(b.reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	meter := provider.Meter("test")
	if _, err := b.tracker.Register(meter); err != nil {
		t.Fatal(err)
	}
	if _, err := meter.Int64ObservableGauge("another", metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
		o.Observe(1)
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	return b
}

func (b *bus) publish(name string) string {
	b.t.Helper()
	res, err := b.svc.Publish(context.Background(), events.PublishInput{
		ID: uuid.NewString(), Name: name, OccurredAt: &b.now, Publisher: "p", Sender: "s", Keep: "30d"})
	if err != nil {
		b.t.Fatal(err)
	}
	return res.Event.ID
}

// listener reads as qits-eventstream-golib does.
type listener struct {
	b                       *bus
	caller, consumer, names string
	cursor                  string
	// stuck makes it fail at the first event it gets.
	stuck bool
}

func (l *listener) sweep() {
	l.b.t.Helper()
	for {
		q, err := events.ParseQuery(l.names, "", "", l.cursor, "200", nil, "stored", "")
		if err != nil {
			l.b.t.Fatal(err)
		}
		page, err := l.b.svc.List(context.Background(), q)
		l.b.tracker.Read(l.caller, l.consumer, q, page, err)
		if err != nil || len(page.Events) == 0 || l.stuck {
			return
		}
		l.cursor = page.Events[len(page.Events)-1].ID
		if page.NextCursor == nil {
			return
		}
	}
}

// run lets the listeners sweep every 5 s for a while.
func (b *bus) run(d time.Duration, listeners ...*listener) {
	b.t.Helper()
	for end := b.now.Add(d); b.now.Before(end); {
		b.now = b.now.Add(5 * time.Second)
		for _, l := range listeners {
			l.sweep()
		}
	}
}

// lags is the exported lag by "caller consumer", and the highest.
func (b *bus) lags() (lag map[string]float64, top float64) {
	b.t.Helper()
	var rm metricdata.ResourceMetrics
	if err := b.reader.Collect(context.Background(), &rm); err != nil {
		b.t.Fatal(err)
	}
	lag, top = map[string]float64{}, math.NaN()
	another := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			another = another || m.Name == "another"
			g, ok := m.Data.(metricdata.Gauge[float64])
			if !ok {
				continue
			}
			for _, pt := range g.DataPoints {
				if m.Name == readerlag.MetricLagMax {
					top = pt.Value
					continue
				}
				caller, _ := pt.Attributes.Value(readerlag.AttrCaller)
				consumer, _ := pt.Attributes.Value(readerlag.AttrConsumer)
				lag[caller.AsString()+" "+consumer.AsString()] = pt.Value
			}
		}
	}
	if !another {
		b.t.Error("the other metrics are gone")
	}
	return lag, top
}

func (b *bus) want(when string, top float64, lag map[string]float64) {
	b.t.Helper()
	got, highest := b.lags()
	if fmt.Sprint(got) != fmt.Sprint(lag) || highest != top {
		b.t.Errorf("%s: %v, highest %v; want %v, highest %v", when, got, highest, lag, top)
	}
}

func TestAStuckReadersLagGrowsWhileTheOthersStayAtZero(t *testing.T) {
	b := newBus(t)
	b.want("without a reader", 0, map[string]float64{})
	stuck := &listener{b: b, caller: "a", consumer: "a.stuck", names: "N,M", stuck: true}
	fine := &listener{b: b, caller: "a", consumer: "a.fine", names: "N"}
	all := &listener{b: b, caller: "b", consumer: "b.all", names: ""}
	uninterested := &listener{b: b, caller: "b", consumer: "b.other", names: "Other"}
	every := []*listener{stuck, fine, all, uninterested}
	b.run(time.Minute, every...)
	b.publish("N")
	b.run(time.Minute, every...)
	b.want("after a minute", 60, map[string]float64{"a a.stuck": 60, "a a.fine": 0, "b b.all": 0, "b b.other": 0})
	b.publish("M") // the oldest one counts
	b.run(10*time.Minute, every...)
	b.want("after 11 minutes", 660, map[string]float64{"a a.stuck": 660, "a a.fine": 0, "b b.all": 0, "b b.other": 0})
	stuck.stuck = false
	b.run(5*time.Second, every...)
	b.run(5*time.Second, every...)
	b.want("mended", 0, map[string]float64{"a a.stuck": 0, "a a.fine": 0, "b b.all": 0, "b b.other": 0})
}

// A listener that hangs stops its whole service, which asks for nothing then.
func TestAReaderThatHangsGrowsUntilItIsForgotten(t *testing.T) {
	b := newBus(t)
	hangs := &listener{b: b, caller: "a", consumer: "a.x", names: "N"}
	waits := &listener{b: b, caller: "a", consumer: "a.y", names: "N"}
	b.run(time.Minute, hangs, waits)
	b.publish("N")
	b.now = b.now.Add(20 * time.Minute)
	b.want("after 20 minutes", 1200, map[string]float64{"a a.x": 1200, "a a.y": 1200})
	b.now = b.now.Add(40 * time.Minute)
	b.want("after an hour", 3600, map[string]float64{"a a.x": 3600, "a a.y": 3600})
	b.now = b.now.Add(time.Second)
	b.want("gone", 0, map[string]float64{})
}

// The library ends a turn that hangs after five minutes and begins with the first
// listener again: those behind the one that hangs never get a turn.
func TestAReaderThatWaitsForASiblingIsNotGone(t *testing.T) {
	b := newBus(t)
	first := &listener{b: b, caller: "a", consumer: "a.first", names: "N"}
	hangs := &listener{b: b, caller: "a", consumer: "a.hangs", names: "N"}
	waits := &listener{b: b, caller: "a", consumer: "a.waits", names: "N"}
	b.run(time.Minute, first, hangs, waits)
	b.publish("N")
	b.now = b.now.Add(10 * time.Second)
	hangs.stuck = true
	for range 10 {
		first.sweep()
		hangs.sweep()
		b.now = b.now.Add(5 * time.Minute)
	}
	b.want("after 50 minutes", 3010, map[string]float64{"a a.first": 0, "a a.hangs": 3010, "a a.waits": 3010})
}

// A listener that was removed or renamed, or that names itself since its service
// has the newer library, owes nothing.
func TestAReaderThatIsGoneOpensNoTicket(t *testing.T) {
	b := newBus(t)
	before := &listener{b: b, caller: "a", names: "N"}
	b.run(time.Minute, before)
	after := &listener{b: b, caller: "a", consumer: "a.x", names: "N", cursor: before.cursor}
	b.publish("N")
	highest := 0.0
	for range 90 {
		b.run(time.Minute, after)
		_, top := b.lags()
		highest = max(highest, top)
	}
	if highest == 0 || highest > 360 {
		t.Errorf("the highest lag was %v s", highest)
	}
	b.want("at the end", 0, map[string]float64{"a a.x": 0})
}

// One that reads the log from its start is years behind, for a second.
func TestAReplayFromTheStartIsNoAlarm(t *testing.T) {
	b := newBus(t)
	for range 3 {
		b.publish("N")
	}
	b.now = b.now.Add(30 * 24 * time.Hour)
	replays := &listener{b: b, caller: "a", consumer: "a.x", names: "N", stuck: true}
	replays.sweep()
	b.now = b.now.Add(time.Second)
	lag, top := b.lags()
	if lag["a a.x"] != 30*24*3600+1 || top != 1 {
		t.Errorf("%v, highest %v", lag, top)
	}
	b.run(11*time.Minute, replays)
	if _, top := b.lags(); top != 661 {
		t.Errorf("one that does not get on: highest %v", top)
	}
}

// A listener that is well owes an event until its next read, which is when this
// process learns that it was handled: at most two polls.
func TestAHealthyReaderIsBehindByTwoPollsAtMost(t *testing.T) {
	b := newBus(t)
	l := &listener{b: b, caller: "a", consumer: "a.x", names: "N"}
	l.sweep()
	b.publish("N")
	b.now = b.now.Add(5 * time.Second)
	b.want("before its next poll", 5, map[string]float64{"a a.x": 5})
	l.sweep()
	b.now = b.now.Add(5 * time.Second)
	b.want("handled, before the poll after it", 10, map[string]float64{"a a.x": 10})
	l.sweep()
	b.want("after that", 0, map[string]float64{"a a.x": 0})
}

// A listener whose cursor the log refuses asks on and gets nowhere.
func TestAReaderThatIsRefusedStillCounts(t *testing.T) {
	b := newBus(t)
	l := &listener{b: b, caller: "a", consumer: "a.x", names: "N"}
	sibling := &listener{b: b, caller: "a", consumer: "a.y", names: "N"}
	b.run(time.Minute, l, sibling)
	b.publish("N")
	l.cursor = uuid.Must(uuid.NewV7()).String()
	b.svc = events.NewService(events.Options{Pool: b.pool, Now: func() time.Time { return b.now }})
	l.cursor = "01a2c000-0000-7000-8000-000000000000" // an id of these days that no event has
	b.run(20*time.Minute, l, sibling)
	b.want("after 20 minutes", 1200, map[string]float64{"a a.x": 1200, "a a.y": 0})
}

func TestOnlyDurableListenersCount(t *testing.T) {
	b := newBus(t)
	for _, q := range [][]string{ // name, since, q, attr, order, environment
		{"N", "", "", "", "desc", ""},
		{"N", "", "", "", "asc", ""},
		{"N", "2026-12-01T00:00:00Z", "", "", "stored", ""},
		{"N", "", "text", "", "stored", ""},
		{"N", "", "", "a=b", "stored", ""},
		{"N", "", "", "", "stored", "dev"},
	} {
		query, err := events.ParseQuery(q[0], q[1], q[2], "", "", []string{q[3]}, q[4], q[5])
		if err != nil {
			t.Fatal(err)
		}
		b.tracker.Read("a", "a.x", query, events.Page{}, nil)
	}
	b.want("other reads", 0, map[string]float64{})
}

func TestMadeUpReadersAreBoundedAndStillJudged(t *testing.T) {
	b := newBus(t)
	q, _ := events.ParseQuery("N", "", "", "", "", nil, "stored", "")
	read := func(from, to int) {
		for i := from; i < to; i++ {
			b.tracker.Read(fmt.Sprint("caller ", i), strings.Repeat("ü", 300), q, events.Page{After: b.now}, nil)
		}
	}
	read(0, 150)
	if lag, _ := b.lags(); len(lag) != 150 {
		t.Errorf("%d series", len(lag))
	}
	read(150, 2000)
	b.publish("N")
	b.now = b.now.Add(time.Minute)
	b.publish("N")
	b.now = b.now.Add(9 * time.Minute)
	lag, top := b.lags()
	if len(lag) != readerlag.MaxSeries+1 || lag["_other _other"] != 540 || top != 540 {
		t.Errorf("%d series, others %v, highest %v", len(lag), lag["_other _other"], top)
	}
	if n := strings.Count(b.log.String(), "too many readers of the log"); n != 1 {
		t.Errorf("%d warnings", n)
	}
	// The next day has readers of its own; the series stay as many.
	b.now = b.now.Add(24 * time.Hour)
	b.lags()
	read(3000, 3050)
	if lag, _ := b.lags(); len(lag) != 1 {
		t.Errorf("%d series the day after", len(lag))
	}
	var none *readerlag.Tracker
	none.Read("a", "b", q, events.Page{}, nil)
}

// An error from a callback would drop the whole export, with every other metric.
func TestAFailingDatabaseLeavesTheOtherMetrics(t *testing.T) {
	b := newBus(t)
	(&listener{b: b, caller: "a", consumer: "a.x", names: "N"}).sweep()
	if _, err := b.pool.Exec(context.Background(), "alter table event rename to elsewhere"); err != nil {
		t.Fatal(err)
	}
	if lag, top := b.lags(); len(lag) != 0 || !math.IsNaN(top) { // lags checks the other metric
		t.Errorf("%v, highest %v", lag, top)
	}
	if !strings.Contains(b.log.String(), "could not read the lag") {
		t.Errorf("log %q", b.log.String())
	}
}

func TestTheRuleOpensATicketAtTenMinutes(t *testing.T) {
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
	for _, r := range file.Rules {
		if r.ID != "reader-lag" {
			continue
		}
		if r.Metric != readerlag.MetricLagMax || r.Aggregation != "max" || r.Warn != 60 || r.Crit != 600 {
			t.Errorf("rule %+v", r)
		}
		// qits-observability leaves a longer one out of the ticket.
		if n := len(r.Description); n == 0 || n > 280 {
			t.Errorf("a description of %d bytes", n)
		}
		return
	}
	t.Error("no rule reader-lag")
}

// Even when event positions are ahead of the local clock (e.g. after a backward clock step),
// both a stuck polling listener and a silently hung listener report growing lag, and return to 0
// once unstuck.
func TestStuckAndHungReadersGrowLagWhenEventPositionsAreAheadOfClock(t *testing.T) {
	t.Run("stuck polling listener", func(t *testing.T) {
		b := newBus(t)
		stuck := &listener{b: b, caller: "a", consumer: "a.stuck", names: "N", stuck: true}
		b.run(time.Minute, stuck)

		// Publish an event whose created_at is 1h ahead of b.now.
		b.now = b.now.Add(time.Hour)
		b.publish("N")
		b.now = b.now.Add(-time.Hour)

		b.run(20*time.Minute, stuck)
		// First poll observing the owed event was at +5s, so 19m55s (1195s) elapsed since then.
		b.want("after 20 minutes polling", 1195, map[string]float64{"a a.stuck": 1195})

		stuck.stuck = false
		b.run(5*time.Second, stuck)
		b.run(5*time.Second, stuck)
		b.want("unstuck", 0, map[string]float64{"a a.stuck": 0})
	})

	t.Run("silently hung listener", func(t *testing.T) {
		b := newBus(t)
		hangs := &listener{b: b, caller: "a", consumer: "a.hangs", names: "N"}
		b.run(time.Minute, hangs)

		// Publish an event whose created_at is 1h ahead of b.now.
		b.now = b.now.Add(time.Hour)
		b.publish("N")
		b.now = b.now.Add(-time.Hour)

		// First scrape observes the reader owing the ahead-of-clock event.
		b.want("first scrape", 0, map[string]float64{"a a.hangs": 0})

		b.now = b.now.Add(20 * time.Minute)
		b.want("after 20 minutes hung", 1200, map[string]float64{"a a.hangs": 1200})

		hangs.sweep()
		hangs.sweep()
		b.want("unstuck", 0, map[string]float64{"a a.hangs": 0})
	})
}
