package migrations_test

import (
	"context"
	"fmt"
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-events-goservice/internal/retention"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-events-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// keptNames are the names V0003 and V0004 keep for good.
var keptNames = []string{
	"ProjectCreated", "ProjectChanged", "ProjectDeleted", "DeploymentActive", "SoftwareRelease",
	"RepositoryRenamed", "TargetDeleted", "UserDeleted", "ReleaseRequestStateChanged",
}

const (
	// insertWithout is the insert of the releases before V0002.
	insertWithout = `insert into event (id, name, occurred_at, created_at, updated_at) values ($1, $2, now(), now(), now())`
	// insertWith is that of the releases since, days 0 for good.
	insertWith = `insert into event (id, name, occurred_at, created_at, updated_at, keep_days, keep_declared)
values ($1, $2, now(), now(), now(), nullif($3::int, 0), $4)`
)

type database struct {
	*db.Pool
	t *testing.T
}

// empty is an empty schema of its own.
func empty(t *testing.T, schema string) database {
	t.Helper()
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	d := database{pool, t}
	d.exec("create schema " + schema)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "drop schema "+schema+" cascade") })
	return d
}

func (d database) exec(sql string, args ...any) {
	d.t.Helper()
	if _, err := d.Exec(context.Background(), sql, args...); err != nil {
		d.t.Fatal(err)
	}
}

func (d database) scan(sql string, dest ...any) {
	d.t.Helper()
	if err := d.QueryRow(context.Background(), sql).Scan(dest...); err != nil {
		d.t.Fatal(err)
	}
}

// migrate applies the files up to the version last, and expects n of them to be new.
func (d database) migrate(last string, n int) {
	d.t.Helper()
	files, err := fs.Glob(migrations.FS, "V*.sql")
	if err != nil {
		d.t.Fatal(err)
	}
	some := fstest.MapFS{}
	for _, f := range files {
		if f[:5] <= last {
			sql, err := fs.ReadFile(migrations.FS, f)
			if err != nil {
				d.t.Fatal(err)
			}
			some[f] = &fstest.MapFile{Data: sql}
		}
	}
	if got, err := db.Migrate(context.Background(), d.Pool, some, db.MigrateOptions{}); got != n || err != nil {
		d.t.Fatalf("up to %s: %d applied, %v; want %d", last, got, err, n)
	}
}

func (d database) file() (node uint32) {
	d.t.Helper()
	d.scan("select pg_relation_filenode('event')", &node)
	return node
}

// V0002 and V0003 on a table that holds events: it is not rewritten, the kept names are
// for good, and the previous release can go on inserting without the columns.
func TestKeepIsAddedToAFilledTable(t *testing.T) {
	d := empty(t, "keep_migration")
	d.migrate("V0001", 1)
	names := append([]string{"BuildStatusChanged", "TargetLeaseChanged"}, keptNames...)
	for i, name := range names {
		d.exec(insertWithout, fmt.Sprint("before-", i), name)
	}

	before := d.file()
	d.migrate("V0003", 2)
	if after := d.file(); after != before {
		t.Errorf("the migration rewrote the table: file %d, now %d", before, after)
	}
	d.exec(insertWithout, "overlap", "BuildStatusChanged")

	var undeclared, forGood, thirty int
	if err := d.QueryRow(context.Background(), `
select count(*) filter (where not keep_declared),
       count(*) filter (where keep_days is null and name = any($1)),
       count(*) filter (where keep_days = 30 and name <> all($1))
from event`, keptNames).Scan(&undeclared, &forGood, &thirty); err != nil {
		t.Fatal(err)
	}
	if undeclared != len(names)+1 || forGood != len(keptNames) || thirty != 3 {
		t.Errorf("%d undeclared, %d of the kept names for good, %d others with 30 days", undeclared, forGood, thirty)
	}
}

// V0004 and V0005: undeclared events of the kept names are for good again, no
// other event changes, and the previous release can go on inserting.
func TestUndeclaredEventsOfTheKeptNamesAreForGood(t *testing.T) {
	d := empty(t, "keep_required")
	d.migrate("V0003", 3)
	for i, name := range keptNames {
		d.exec(insertWithout, fmt.Sprint("overlap-", i), name)
		d.exec(insertWith, fmt.Sprint("declared-", i), name, 10, true)
	}
	d.exec(insertWithout, "other", "BuildStatusChanged")

	before := d.file()
	d.migrate("V0005", 2)
	if after := d.file(); after != before {
		t.Errorf("the migration rewrote the table: file %d, now %d", before, after)
	}
	d.exec(insertWith, "previous-release-1", "BuildStatusChanged", 30, false)
	d.exec(insertWith, "previous-release-2", "ProjectCreated", 0, false)

	var forGood, ten, thirty, all int
	d.scan(`
select count(*) filter (where id like 'overlap-%' and keep_days is null and not keep_declared),
       count(*) filter (where id like 'declared-%' and keep_days = 10 and keep_declared),
       count(*) filter (where id in ('other', 'previous-release-1') and keep_days = 30 and not keep_declared),
       count(*)
from event`, &forGood, &ten, &thirty, &all)
	if n := len(keptNames); forGood != n || ten != n || thirty != 2 || all != 2*n+3 {
		t.Errorf("%d for good, %d declared with 10 days, %d others with 30 days, %d in all", forGood, ten, thirty, all)
	}
	var defaults int
	d.scan(`select count(*) from information_schema.columns
where table_schema = 'keep_required' and table_name = 'event' and column_name = 'keep_days' and column_default is not null`, &defaults)
	if defaults != 0 {
		t.Error("keep_days still has a default")
	}
}

// The previous release may be in a VACUUM or REINDEX of its purge, which V0005
// has to wait for. Readers and writers must not wait with it.
func TestTheDefaultIsDroppedAfterThePurgeWithoutHoldingUpReaders(t *testing.T) {
	d := empty(t, "keep_lock")
	d.migrate("V0004", 4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	purge, err := d.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer purge.Release()
	for _, sql := range []string{
		fmt.Sprintf("select pg_advisory_lock(%d)", retention.LockKey),
		"begin",
		"lock table event in share update exclusive mode", // what VACUUM and REINDEX CONCURRENTLY take
	} {
		if _, err := purge.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := migrations.Apply(ctx, d.Pool)
		done <- err
	}()
	for waiting := 0; waiting == 0; time.Sleep(10 * time.Millisecond) {
		if err := d.QueryRow(ctx, `select count(*) from pg_locks where locktype = 'advisory' and not granted
and classid::bigint << 32 | objid::bigint = $1`, retention.LockKey).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Exec(ctx, "set lock_timeout = '2s'; insert into event (id, name, occurred_at, created_at, updated_at) select 'x', 'X', now(), now(), now() where not exists (select from event); reset lock_timeout"); err != nil {
		t.Fatalf("the migration holds up a reader and writer: %v", err)
	}

	for _, sql := range []string{"commit", fmt.Sprintf("select pg_advisory_unlock(%d)", retention.LockKey)} {
		if _, err := purge.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
