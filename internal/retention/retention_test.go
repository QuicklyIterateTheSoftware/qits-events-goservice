package retention_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/retention"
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

// insert stores one event as if it had been stored at createdAt.
func insert(t testing.TB, pool *db.Pool, name string, createdAt time.Time) string {
	t.Helper()
	id := idAt(t, createdAt)
	_, err := pool.Exec(context.Background(), `
insert into event (id, name, occurred_at, payload, publisher, created_at, updated_at)
values ($1, $2, $3, '{}', 'test', $3, $3)`, id, name, createdAt)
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
	if o.Default == 0 {
		o.Default = config.DefaultRetention
	}
	if o.Keep == nil {
		o.Keep = config.DefaultRetentionKeep
	}
	o.Pause = -1
	o.LockKey = key
	o.Now = func() time.Time { return now }
	return retention.New(o)
}

func TestRunPurgesEachClassKeepsKeptNamesAndReclaimsSpace(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	h := func(n int) time.Time { return now.Add(-time.Duration(n) * time.Hour) }

	oldDefault := insert(t, pool, "BuildStatusChanged", h(800))
	newDefault := insert(t, pool, "BuildStatusChanged", h(100))
	midDefault := insert(t, pool, "BuildStatusChanged", h(300)) // older than the override, younger than the default
	keptOld := insert(t, pool, "ProjectCreated", h(2000))
	keptRelease := insert(t, pool, "ReleaseRequestStateChanged", h(1500))
	oldOverride := insert(t, pool, "TargetLeaseChanged", h(300))
	newOverride := insert(t, pool, "TargetLeaseChanged", h(200))

	p := purger(pool, now, 101, retention.Options{
		Overrides: map[string]time.Duration{"TargetLeaseChanged": 240 * time.Hour},
		Batch:     100,
	})
	res, err := p.Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Locked || res.Deleted != 2 {
		t.Fatalf("Run() = %+v, want 2 rows deleted under the lock", res)
	}
	if len(res.Classes) != 2 || res.Classes[0].Name != "" || res.Classes[0].Deleted != 1 ||
		res.Classes[1].Name != "TargetLeaseChanged" || res.Classes[1].Deleted != 1 {
		t.Fatalf("classes = %+v", res.Classes)
	}
	left := remaining(t, pool)
	for id, want := range map[string]bool{
		oldDefault: false, newDefault: true, midDefault: true,
		keptOld: true, keptRelease: true,
		oldOverride: false, newOverride: true,
	} {
		if left[id] != want {
			t.Errorf("event %s present = %v, want %v", id, left[id], want)
		}
	}

	// 2 of 7 rows is over a tenth: vacuum, then every index rebuilt.
	if !res.Vacuumed {
		t.Fatal("expected a VACUUM after a run that deleted rows")
	}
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

	// Nothing left to purge: no vacuum, no rebuild.
	res, err = p.Run(ctx)
	if err != nil || res.Deleted != 0 || res.Vacuumed || len(res.Reindexed) != 0 {
		t.Fatalf("second Run() = %+v, %v; want nothing done", res, err)
	}

	// A large purge within 24h of the last rebuild vacuums but does not rebuild.
	for i := 0; i < 5; i++ {
		insert(t, pool, "BuildStatusChanged", h(900+i))
	}
	res, err = p.Run(ctx)
	if err != nil || res.Deleted != 5 || !res.Vacuumed || len(res.Reindexed) != 0 {
		t.Fatalf("third Run() = %+v, %v; want 5 deleted, vacuumed, no rebuild", res, err)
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
	env := testkit.Start(t, testkit.Options{ShortestRetention: config.DefaultRetention})
	tok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "listener"})
	now := time.Now().UTC()
	h := func(n int) time.Time { return now.Add(-time.Duration(n) * time.Hour) }

	keptBefore := insert(t, env.Pool, "ProjectCreated", h(1000))
	cursor := insert(t, env.Pool, "BuildStatusChanged", h(800))
	keptAfter := insert(t, env.Pool, "ProjectCreated", h(790))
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

	// An unknown id younger than every retention names nothing that was purged.
	resp, body = env.Request(t, http.MethodGet, "/events/api/events?order=stored&cursor="+idAt(t, h(1)), tok, "")
	if resp.StatusCode != http.StatusBadRequest || !strings.Contains(body, "cursor names no event") {
		t.Fatalf("unknown recent cursor: %d %s, want 400", resp.StatusCode, body)
	}
}

// With retention off nothing is purged, so an old unknown cursor stays a 400.
func TestUnknownOldCursorIsRejectedWhenRetentionIsOff(t *testing.T) {
	env := testkit.Start(t, testkit.Options{})
	tok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "listener"})
	old := idAt(t, time.Now().Add(-800*time.Hour))
	resp, body := env.Request(t, http.MethodGet, "/events/api/events?order=stored&cursor="+old, tok, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("old unknown cursor with retention off: %d %s, want 400", resp.StatusCode, body)
	}
}
