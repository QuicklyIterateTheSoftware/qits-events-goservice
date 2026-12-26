package retention_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/retention"
	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// idAt mints a UUIDv7 whose embedded time is at, as a publisher would have.
func idAt(t testing.TB, at time.Time) string {
	t.Helper()
	u, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	ms := at.UnixMilli()
	for i := 0; i < 6; i++ {
		u[i] = byte(ms >> (8 * (5 - i)))
	}
	return u.String()
}

// forever is the days of an event kept for good.
const forever = 0

// insert stores one undeclared event with the fallback of 30 days, as if it had
// been stored at createdAt.
func insert(t testing.TB, pool *db.Pool, name string, createdAt time.Time) string {
	t.Helper()
	return insertKeep(t, pool, name, createdAt, 30, false)
}

func insertKeep(t testing.TB, pool *db.Pool, name string, createdAt time.Time, days int, declared bool) string {
	t.Helper()
	id := idAt(t, createdAt)
	_, err := pool.Exec(context.Background(), `
insert into event (id, name, occurred_at, payload, publisher, created_at, updated_at, keep_days, keep_declared)
values ($1, $2, $3, '{}', 'test', $3, $3, nullif($4::int, 0), $5)`, id, name, createdAt, days, declared)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func remaining(t testing.TB, pool *db.Pool) map[string]bool {
	t.Helper()
	rows, err := pool.Query(context.Background(), "select id from event")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func purger(pool *db.Pool, now time.Time, key int64, o retention.Options) *retention.Purger {
	o.Pool = pool
	o.Pause = -1
	o.LockKey = key
	o.Now = func() time.Time { return now }
	return retention.New(o)
}

func TestRunDeletesEachEventAfterItsTime(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Now().UTC()
	d := func(n float64) time.Time { return now.Add(-time.Duration(n * 24 * float64(time.Hour))) }
	present := map[string]bool{}
	add := func(want bool, name string, at time.Time, days int, declared bool) {
		present[insertKeep(t, pool, name, at, days, declared)] = want
	}

	// Declared events have their own time, also when the newest says another.
	add(false, "Declared", d(21), 20, true)
	add(true, "Declared", d(19), 20, true)
	add(true, "Declared", d(500), forever, true)
	add(false, "Declared", d(10.1), 10, true)
	add(true, "Declared", d(9.9), 10, true)

	// Undeclared events follow the newest event of their name, to a shorter time ...
	add(false, "FollowsToTenDays", d(500), forever, false)
	add(false, "FollowsToTenDays", d(11), 30, false)
	add(true, "FollowsToTenDays", d(9), 30, false)
	add(true, "FollowsToTenDays", d(12), 30, true)
	add(true, "FollowsToTenDays", d(1), 10, true)
	// ... and to for good.
	add(true, "FollowsToForever", d(500), 30, false)
	add(false, "FollowsToForever", d(31), 30, true)
	add(true, "FollowsToForever", d(1), forever, true)

	// The newest event is undeclared: every event has its own time.
	add(false, "NewestUndeclared", d(31), 30, false)
	add(true, "NewestUndeclared", d(29), 30, false)
	add(false, "NewestUndeclared", d(11), 10, true)
	add(true, "NewestUndeclared", d(1), 30, false)

	// Nobody ever declared these.
	add(false, "NeverDeclared", d(31), 30, false)
	add(true, "NeverDeclared", d(29), 30, false)
	add(false, "NeverDeclaredOverride", d(11), 10, false)
	add(true, "NeverDeclaredKept", d(500), forever, false)

	res, err := purger(pool, now, 101, retention.Options{Batch: 2}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	left := remaining(t, pool)
	rows := 0
	for id, want := range present {
		if left[id] != want {
			var name, at string
			_ = pool.QueryRow(context.Background(), "select name, created_at::text from event where id = $1", id).Scan(&name, &at)
			t.Errorf("event %s (%s %s) present = %v, want %v", id, name, at, left[id], want)
		}
		if !want {
			rows++
		}
	}
	want := []retention.Name{
		{Name: "Declared", Deleted: 2}, {Name: "FollowsToForever", Deleted: 1}, {Name: "FollowsToTenDays", Deleted: 2},
		{Name: "NeverDeclared", Deleted: 1}, {Name: "NeverDeclaredOverride", Deleted: 1}, {Name: "NewestUndeclared", Deleted: 2},
	}
	if !res.Locked || !res.Vacuumed || res.Deleted != int64(rows) || !slices.Equal(res.Names, want) {
		t.Fatalf("Run() = %+v, want %d rows deleted under the lock: %+v", res, rows, want)
	}
}

// The indexes are rebuilt once a tenth of the rows went since the last rebuild,
// over several runs, and at most once a day.
func TestIndexesAreRebuiltAfterSeveralSmallRuns(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	for i := 0; i < 100; i++ {
		insertKeep(t, pool, "ProjectCreated", now.Add(-time.Duration(i)*time.Hour), forever, true)
	}
	old := func(n int) {
		for i := 0; i < n; i++ {
			insert(t, pool, "BuildStatusChanged", now.Add(-time.Duration(800+i)*time.Hour))
		}
	}
	clock := now
	p := retention.New(retention.Options{Pool: pool, Batch: 100, Pause: -1, LockKey: 106, Now: func() time.Time { return clock }})
	run := func(deleted int64, rebuilt bool) retention.Result {
		t.Helper()
		res, err := p.Run(ctx)
		if err != nil || res.Deleted != deleted || res.Vacuumed != (deleted > 0) || (len(res.Reindexed) > 0) != rebuilt {
			t.Fatalf("Run() = %+v, %v; want %d deleted, rebuilt %v", res, err, deleted, rebuilt)
		}
		return res
	}

	old(4)
	run(4, false)
	old(4)
	run(4, false)
	old(4)
	res := run(4, true) // 12 of about 100
	sort.Strings(res.Reindexed)
	want := "event_pkey,idx_event_created_at,idx_event_environment,idx_event_name_created_at,idx_event_name_occurred_at,idx_event_occurred_at,idx_event_parent_id"
	if got := strings.Join(res.Reindexed, ","); got != want {
		t.Fatalf("reindexed %s, want %s", got, want)
	}
	var invalid int
	if err := pool.QueryRow(ctx, "select count(*) from pg_index where indrelid = 'event'::regclass and not indisvalid").Scan(&invalid); err != nil {
		t.Fatal(err)
	}
	if invalid != 0 {
		t.Fatalf("%d invalid indexes left after the rebuild", invalid)
	}

	// Enough again, but within a day: the count waits for a later run.
	old(20)
	run(20, false)
	run(0, false)
	clock = now.Add(retention.ReindexEvery)
	run(0, true)

	// The count began anew with the rebuild.
	clock = clock.Add(retention.ReindexEvery)
	old(4)
	run(4, false)
}

func TestRunNamesWhoPublishesWithoutAKeep(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Now().UTC()
	var logged bytes.Buffer
	p := purger(pool, now, 107, retention.Options{Log: slog.New(slog.NewTextHandler(&logged, nil))})
	run := func() []store.UndeclaredSinceRow {
		t.Helper()
		logged.Reset()
		res, err := p.Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return res.Undeclared
	}

	insertKeep(t, pool, "TargetExecChanged", now.Add(-time.Hour), 10, true)
	insert(t, pool, "TargetExecChanged", now.Add(-25*time.Hour))
	if got := run(); len(got) != 0 || !strings.Contains(logged.String(), `without a declared keep" events=0 names=""`) {
		t.Fatalf("undeclared = %+v, logged %s; want none and a line that says 0", got, &logged)
	}

	insert(t, pool, "TargetExecChanged", now.Add(-23*time.Hour))
	insert(t, pool, "TargetExecChanged", now.Add(-time.Hour))
	insert(t, pool, "BuildFailed", now.Add(-time.Hour))
	got := run()
	want := []store.UndeclaredSinceRow{{Name: "BuildFailed", Publisher: "test", Events: 1}, {Name: "TargetExecChanged", Publisher: "test", Events: 2}}
	if !slices.Equal(got, want) || !strings.Contains(logged.String(), `events=3 names="BuildFailed (test): 1, TargetExecChanged (test): 2"`) {
		t.Fatalf("undeclared = %+v, logged %s; want %+v", got, &logged, want)
	}
}

func TestRunDeletesMoreRowsThanOneBatch(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Now().UTC()
	for i := 0; i < 11; i++ {
		insert(t, pool, "ReleaseRequestStepChanged", now.Add(-800*time.Hour-time.Duration(i)*time.Minute))
	}
	young := insert(t, pool, "ReleaseRequestStepChanged", now.Add(-time.Hour))

	res, err := purger(pool, now, 102, retention.Options{Batch: 3}).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Deleted != 11 {
		t.Fatalf("deleted %d rows in batches of 3, want 11", res.Deleted)
	}
	if left := remaining(t, pool); len(left) != 1 || !left[young] {
		t.Fatalf("remaining = %v, want only %s", left, young)
	}
}

func TestRunSkipsWhileAnotherSessionHoldsTheLock(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	old := insert(t, pool, "TargetUsageChanged", now.Add(-800*time.Hour))
	const key = 103

	other, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Exec(ctx, "select pg_advisory_lock($1)", int64(key)); err != nil {
		t.Fatal(err)
	}
	p := purger(pool, now, key, retention.Options{Batch: 10})
	res, err := p.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Locked || res.Deleted != 0 || !remaining(t, pool)[old] {
		t.Fatalf("Run() under a foreign lock = %+v; want it skipped and %s kept", res, old)
	}

	if _, err := other.Exec(ctx, "select pg_advisory_unlock($1)", int64(key)); err != nil {
		t.Fatal(err)
	}
	other.Release()
	res, err = p.Run(ctx)
	if err != nil || !res.Locked || res.Deleted != 1 {
		t.Fatalf("Run() after release = %+v, %v; want 1 deleted", res, err)
	}

	// The purge released its own lock on the connection that took it.
	var free bool
	if err := pool.QueryRow(ctx, "select pg_try_advisory_lock($1)", int64(key)).Scan(&free); err != nil {
		t.Fatal(err)
	}
	if !free {
		t.Fatal("the purge lock is still held after the run")
	}
	_, _ = pool.Exec(ctx, "select pg_advisory_unlock_all()")
}

func TestStartRunsAfterTheFirstDelayAndStopsWithTheContext(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Now().UTC()
	old := insert(t, pool, "AgentUsageRecorded", now.Add(-800*time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	wait := purger(pool, now, 104, retention.Options{FirstDelay: 10 * time.Millisecond, Interval: time.Hour}).Start(ctx)

	deadline := time.Now().Add(10 * time.Second)
	for remaining(t, pool)[old] {
		if time.Now().After(deadline) {
			t.Fatal("the first run did not purge within 10s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	done := make(chan struct{})
	go func() { wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the purge goroutine did not stop with its context")
	}
}

// A durable stored-order listener whose cursor row was purged resumes at the
// cursor's time instead of wedging on 400, and is not handed the old events of
// a kept name again.
func TestStoredOrderReadResumesAfterAPurgedCursor(t *testing.T) {
	env := testkit.Start(t, testkit.Options{})
	tok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "listener"})
	now := time.Now().UTC()
	h := func(n int) time.Time { return now.Add(-time.Duration(n) * time.Hour) }

	keptBefore := insertKeep(t, env.Pool, "ProjectCreated", h(1000), forever, false)
	cursor := insert(t, env.Pool, "BuildStatusChanged", h(800))
	keptAfter := insertKeep(t, env.Pool, "ProjectCreated", h(790), forever, false)
	recent := insert(t, env.Pool, "BuildStatusChanged", h(100))

	res, err := purger(env.Pool, now, 105, retention.Options{Batch: 10}).Run(context.Background())
	if err != nil || res.Deleted != 1 || remaining(t, env.Pool)[cursor] {
		t.Fatalf("Run() = %+v, %v; want the cursor's row purged", res, err)
	}

	resp, body := env.Request(t, http.MethodGet, "/events/api/events?order=stored&cursor="+cursor, tok, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stored read after a purged cursor: %d %s", resp.StatusCode, body)
	}
	var page struct {
		Events []struct{ ID string } `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range page.Events {
		got = append(got, e.ID)
	}
	if strings.Join(got, ",") != keptAfter+","+recent {
		t.Fatalf("resumed with %v, want [%s %s] and not the older kept %s", got, keptAfter, recent, keptBefore)
	}

	// The rule begins at 8 days, the shortest keep there is. An unknown id
	// younger than that names nothing that was purged.
	for hours, status := range map[int]int{193: http.StatusOK, 191: http.StatusBadRequest, 1: http.StatusBadRequest} {
		resp, body = env.Request(t, http.MethodGet, "/events/api/events?order=stored&cursor="+idAt(t, h(hours)), tok, "")
		if resp.StatusCode != status || status == http.StatusBadRequest && !strings.Contains(body, "cursor names no event") {
			t.Errorf("unknown cursor of %d hours: %d %s, want %d", hours, resp.StatusCode, body, status)
		}
	}
}
