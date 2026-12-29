package events_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// instance is one running qits-events on the database of pool.
func instance(t *testing.T, pool *db.Pool, now func() time.Time, log *slog.Logger) *events.Service {
	t.Helper()
	return events.NewService(events.Options{Pool: testkit.SamePool(t, pool), Now: now, Log: log})
}

func publish(svc *events.Service, name string) (events.Event, error) {
	at := time.Now()
	res, err := svc.Publish(context.Background(), events.PublishInput{
		ID: uuid.NewString(), Name: name, OccurredAt: &at, Publisher: "p", Sender: "s", Keep: "30d"})
	return res.Event, err
}

// readOn reads the log from the start, page after page like a durable listener,
// until it has the event last or the time is up. It returns the names it got.
func readOn(t *testing.T, svc *events.Service, last string) []string {
	t.Helper()
	var got []string
	cursor := ""
	for until := time.Now().Add(20 * time.Second); time.Now().Before(until); time.Sleep(time.Millisecond) {
		q, err := events.ParseQuery("", "", "", cursor, "50", nil, "stored", "")
		if err != nil {
			t.Fatal(err)
		}
		page, err := svc.List(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range page.Events {
			got = append(got, e.Name)
			cursor = e.ID
			if e.Name == last {
				return got
			}
		}
	}
	t.Fatalf("no %s within the time; got %d events", last, len(got))
	return nil
}

// commitsLate makes the commit of every event named Late take half a second.
func commitsLate(t *testing.T, pool *db.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `
create function late() returns trigger language plpgsql as $$ begin perform pg_sleep(0.5); return null; end $$;
create constraint trigger late after insert on event deferrable initially deferred
for each row when (new.name = 'Late') execute function late();`); err != nil {
		t.Fatal(err)
	}
}

// Without the lock, a reader is past Next when Late becomes visible below it.
func TestNoEventIsSkippedWhenARowCommitsLate(t *testing.T) {
	pool := testkit.Database(t)
	commitsLate(t, pool)
	one, two := instance(t, pool, nil, nil), instance(t, pool, nil, nil)
	var wg sync.WaitGroup
	wg.Go(func() {
		if _, err := publish(one, "Late"); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() {
		time.Sleep(150 * time.Millisecond) // Late has its position and is committing
		for _, name := range []string{"Next", "Last"} {
			if _, err := publish(two, name); err != nil {
				t.Error(err)
			}
		}
	})
	got := readOn(t, two, "Last")
	wg.Wait()
	if fmt.Sprint(got) != "[Late Next Last]" {
		t.Errorf("a reader without hold-back got %v", got)
	}
}

func TestNoEventIsSkippedUnderLoad(t *testing.T) {
	pool := testkit.Database(t)
	services := []*events.Service{instance(t, pool, nil, nil), instance(t, pool, nil, nil)}
	const writers, each = 8, 200
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range each {
				if _, err := publish(services[w%2], fmt.Sprint(w, "/", i)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	go func() {
		wg.Wait()
		if _, err := publish(services[0], "Last"); err != nil {
			t.Error(err)
		}
	}()
	seen := map[string]bool{}
	for _, name := range readOn(t, services[1], "Last") {
		if seen[name] {
			t.Errorf("%s twice", name)
		}
		seen[name] = true
	}
	if len(seen) != writers*each+1 {
		t.Errorf("the reader got %d of %d events", len(seen), writers*each+1)
	}
}

// While a deployment replaces a process from before the lock, that one still
// inserts without it. Only the hold-back covers its late commits.
func TestAPredecessorWithoutTheLockNeedsTheHoldBack(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	successor := instance(t, pool, nil, nil)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `insert into event (id, name, occurred_at, created_at, updated_at) values ($1, 'Late', $2, $2, $2)`,
		uuid.NewString(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(successor, "Next"); err != nil {
		t.Fatalf("the predecessor's open transaction holds up a publish: %v", err)
	}
	names := func(held time.Duration) []string {
		q, _ := events.ParseQuery("", "", "", "", "50", nil, "stored", "")
		settled := time.Now().Add(-held)
		page, err := successor.ListWithSettle(ctx, q, &settled)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, e := range page.Events {
			out = append(out, e.Name)
		}
		return out
	}
	if got := names(0); fmt.Sprint(got) != "[Next]" {
		t.Errorf("without hold-back: %v", got) // and the reader's cursor is past Late
	}
	if got := names(5 * time.Second); len(got) != 0 {
		t.Errorf("with the hold-back: %v before Late can be read", got)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := names(0); fmt.Sprint(got) != "[Late Next]" {
		t.Errorf("after the commit: %v", got)
	}
}

func TestPositionsRiseWhenClocksDisagree(t *testing.T) {
	pool := testkit.Database(t)
	var log bytes.Buffer
	step := time.Duration(0)
	stepped := instance(t, pool, func() time.Time { return time.Now().Add(step) }, slog.New(slog.NewTextHandler(&log, nil)))
	behind := instance(t, pool, func() time.Time { return time.Now().Add(-time.Minute) }, nil)
	var last time.Time
	for i := range 20 {
		if i == 10 {
			if log.Len() != 0 {
				t.Errorf("a warning before the clock stepped: %s", log.String())
			}
			step = -time.Hour
		}
		for _, svc := range []*events.Service{stepped, behind} {
			e, err := publish(svc, "N")
			if err != nil {
				t.Fatal(err)
			}
			if !e.CreatedAt.After(last) {
				t.Fatalf("event %d is at %s, not above %s", i, e.CreatedAt, last)
			}
			if stored, err := svc.Get(context.Background(), e.ID); err != nil || !stored.CreatedAt.Equal(e.CreatedAt) {
				t.Fatalf("stored at %v, answered %v (%v)", stored.CreatedAt, e.CreatedAt, err)
			}
			last = e.CreatedAt
		}
	}
	if !strings.Contains(log.String(), "the event log is ahead of this clock") {
		t.Errorf("no warning after the clock stepped: %q", log.String())
	}
}

// A process that hangs while it holds the lock: Postgres ends its transaction,
// and the others are late but none fails.
func TestAHangingPublishDelaysTheOthersAndFailsNone(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	hanging, err := testkit.SamePool(t, pool).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hanging.Rollback(ctx)
	if err := events.LockLog(ctx, hanging, events.LockWait); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	services := []*events.Service{instance(t, pool, nil, nil), instance(t, pool, nil, nil)}
	var wg sync.WaitGroup
	for w := range 40 {
		wg.Go(func() {
			if _, err := publish(services[w%2], fmt.Sprint(w)); err != nil {
				t.Errorf("publish %d after %s: %v", w, time.Since(start), err)
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	t.Logf("40 publishes behind one that hangs took %s", took)
	if took < events.LockHold/2 || took > events.LockWait {
		t.Errorf("took %s", took)
	}
	if _, err := hanging.Exec(ctx, "select 1"); err == nil {
		t.Error("the hanging transaction goes on")
	}
	if got := len(readOn(t, services[0], lastOf(t, services[0]))); got != 40 {
		t.Errorf("%d events in the log", got)
	}
}

func lastOf(t *testing.T, svc *events.Service) string {
	t.Helper()
	names := ""
	cursor := ""
	for {
		q, _ := events.ParseQuery("", "", "", cursor, "500", nil, "stored", "")
		page, err := svc.List(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Events) == 0 {
			return names
		}
		names, cursor = page.Events[len(page.Events)-1].Name, page.Events[len(page.Events)-1].ID
	}
}

// A holder that no limit reaches (someone's own session): publishes fail in time
// for their outbox to take over, reads go on, and nothing is left behind.
func TestALockThatIsNeverFreedFailsPublishesAndNoRead(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	var holder pgx.Tx
	holder, err := testkit.SamePool(t, pool).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback(ctx)
	if _, err := holder.Exec(ctx, "select pg_advisory_xact_lock($1)", events.LockKey); err != nil {
		t.Fatal(err)
	}
	shared := testkit.SamePool(t, pool)
	svc := events.NewService(events.Options{Pool: shared})
	var wg sync.WaitGroup
	for range 3 * shared.Config().MaxConns { // more than there are connections
		wg.Go(func() {
			start := time.Now()
			_, err := publish(svc, "N")
			if took := time.Since(start); err == nil || took > events.LockWait+time.Second {
				t.Errorf("a publish ended after %s with %v", took, err)
			}
		})
	}
	time.Sleep(500 * time.Millisecond)
	if n := shared.Stat().AcquiredConns(); n > 1 {
		t.Errorf("%d connections wait for the lock", n)
	}
	start := time.Now()
	if _, err := svc.Names(ctx); err != nil || time.Since(start) > 200*time.Millisecond {
		t.Errorf("a read took %s: %v", time.Since(start), err)
	}
	wg.Wait()
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(svc, "N"); err != nil {
		t.Errorf("a publish after the lock is free: %v", err)
	}
}

// What the lock's transaction set must not stay on its connection.
func TestTheLimitsEndWithTheTransaction(t *testing.T) {
	pool := testkit.Database(t)
	one := testkit.SamePool(t, pool)
	svc := events.NewService(events.Options{Pool: one})
	if _, err := publish(svc, "N"); err != nil {
		t.Fatal(err)
	}
	conn, err := one.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var limits string
	if err := conn.QueryRow(context.Background(), "select current_setting('lock_timeout') || current_setting('transaction_timeout')").Scan(&limits); err != nil || limits != "00" {
		t.Errorf("limits %q, %v", limits, err)
	}
	if n := one.Stat().TotalConns(); n != 1 {
		t.Errorf("%d connections: the one checked may not be the one that published", n)
	}
}
