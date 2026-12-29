package store_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// The purge runs every hour over a table of some GB that every service reads:
// none of its statements may read the whole of it.
func TestThePurgeReadsThroughTheIndexes(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	// 40 days, 40,000 events: a tenth of one name that is kept for good, 60 %
	// of another, the rest spread over 6 names of 30 days.
	for _, sql := range []string{`
insert into event (id, name, occurred_at, payload, publisher, created_at, updated_at, keep_days, keep_declared)
select gen_random_uuid()::text, n.name, at, repeat('x', 300), 'p', at, at, n.days, n.days is null
from generate_series(1, 40000) i,
     lateral (select now() - i * interval '86.4 seconds' as at) a,
     lateral (select case when i % 20 < 2 then 'Kept' when i % 20 < 14 then 'Most' else 'Name' || i % 20 - 13 end as name,
                     case when i % 20 < 2 then null else 30 end as days) n`,
		"vacuum (analyze) event",
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	day := 24 * time.Hour
	// from_time, name, before, now, follow, name_days, batch_size
	batch := func(name string) []any {
		return []any{now.Add(-1000 * day), name, now.Add(-8 * day), now, name == "Kept", nil, 5000}
	}
	for _, tc := range []struct {
		name, sql, index string
		args             []any
		ordered          bool
	}{
		{"names", store.PurgeNames, "idx_event_name", nil, false},
		{"newest", store.NewestKeepOfName, "idx_event_name_created_at", []any{"Name1"}, true},
		{"newest of no name", store.NewestKeepOfName, "idx_event_name_created_at", []any{"Gone"}, true},
		{"purge", store.PurgeBatchOfName, "idx_event_name_created_at", batch("Name1"), true},
		{"purge kept for good", store.PurgeBatchOfName, "idx_event_name_created_at", batch("Kept"), true},
		{"purge most of the log", store.PurgeBatchOfName, "idx_event_name_created_at", batch("Most"), true},
		{"published per minute", store.PublishedPerMinute, "idx_event_created_at", []any{now, now.Add(-10 * time.Minute)}, false},
		{"owed", store.OldestOwed, "idx_event_name_created_at", []any{[]int32{0, 0, 1}, []string{"Most", "Name1", "Gone"}, []time.Time{now.Add(-30 * day), now.Add(-30 * day), {}}, now}, true},
		{"owed of all names", store.OldestOwed, "idx_event_created_at", []any{[]int32{0}, []string{"*"}, []time.Time{now.Add(-30 * day)}, now}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(how string, lines []string) {
				t.Helper()
				plan := strings.Join(lines, "\n")
				t.Logf("%s\n%s", how, plan)
				if strings.Contains(plan, "Seq Scan on event") || !strings.Contains(plan, tc.index) {
					t.Errorf("want %s and no scan of the table", tc.index)
				}
			}
			explain := func(tx pgx.Tx) error {
				rows, err := tx.Query(ctx, "explain (analyze, buffers) "+tc.sql, tc.args...)
				if err != nil {
					return err
				}
				lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
				if err != nil {
					return err
				}
				check("with these arguments", lines)

				// pgx prepares its statements, so Postgres may turn to a generic plan.
				results, err := tx.Conn().PgConn().Exec(ctx, "explain (generic_plan) "+tc.sql).ReadAll()
				if err != nil {
					return err
				}
				lines = nil
				for _, row := range results[0].Rows {
					lines = append(lines, string(row[0]))
				}
				check("generic", lines)
				return nil
			}
			var err error
			if tc.ordered {
				err = store.Ordered(ctx, pool, explain)
			} else {
				err = pgx.BeginFunc(ctx, pool, explain)
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
