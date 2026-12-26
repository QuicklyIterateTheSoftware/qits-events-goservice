package migrations_test

import (
	"context"
	"fmt"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-events-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// V0002 and V0003 on a table that holds events: it is not rewritten, the kept names are
// for good, and the previous release can go on inserting without the columns.
func TestKeepIsAddedToAFilledTable(t *testing.T) {
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = "keep_migration"
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("create schema keep_migration")
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "drop schema keep_migration cascade") })

	first, err := fs.ReadFile(migrations.FS, "V0001__init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := db.Migrate(ctx, pool, fstest.MapFS{"V0001__init.sql": {Data: first}}, db.MigrateOptions{}); n != 1 || err != nil {
		t.Fatalf("V0001: %d, %v", n, err)
	}
	const insert = `insert into event (id, name, occurred_at, created_at, updated_at) values ($1, $2, now(), now(), now())`
	names := append([]string{"BuildStatusChanged", "TargetLeaseChanged"}, config.DefaultRetentionKeep...)
	for i, name := range names {
		exec(insert, fmt.Sprint("before-", i), name)
	}
	file := func() (node uint32) {
		t.Helper()
		if err := pool.QueryRow(ctx, "select pg_relation_filenode('event')").Scan(&node); err != nil {
			t.Fatal(err)
		}
		return node
	}

	before := file()
	if n, err := migrations.Apply(ctx, pool); n != 2 || err != nil {
		t.Fatalf("V0002 and V0003: %d, %v", n, err)
	}
	if after := file(); after != before {
		t.Errorf("the migration rewrote the table: file %d, now %d", before, after)
	}
	exec(insert, "overlap", "BuildStatusChanged")

	var undeclared, forGood, thirty int
	if err := pool.QueryRow(ctx, `
select count(*) filter (where not keep_declared),
       count(*) filter (where keep_days is null and name = any($1)),
       count(*) filter (where keep_days = 30 and name <> all($1))
from event`, config.DefaultRetentionKeep).Scan(&undeclared, &forGood, &thirty); err != nil {
		t.Fatal(err)
	}
	if undeclared != len(names)+1 || forGood != len(config.DefaultRetentionKeep) || thirty != 3 {
		t.Errorf("%d undeclared, %d of the kept names for good, %d others with 30 days", undeclared, forGood, thirty)
	}
}
