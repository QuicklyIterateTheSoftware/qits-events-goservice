// Package retention purges old events from the log and gives their space back
// to the disk (qits-5384).
//
// Each run takes a session-level advisory lock on one pooled connection, so
// that during a start-first overlap only one instance purges. It then goes name
// by name and deletes, in small batches, every event past its time (qits-5391),
// counted from created_at. A declared event has its own time. An undeclared one
// has that of the newest event of its name if that one is declared, so that the
// stored events of a name follow as soon as its publisher declares, and else its
// own, the fallback it was stored with. Nothing younger than events.MinKeepDays
// is deleted.
//
// After a run that deleted rows it runs a plain VACUUM (ANALYZE) on event. Once
// a tenth of the rows were deleted since the last rebuild, and at most once a
// day, it rebuilds every index of event with REINDEX INDEX CONCURRENTLY, one
// index after the other. It never runs VACUUM FULL or CLUSTER and never rewrites
// the table: every service reads it.
//
// Each run ends with a log line that names who still publishes without a keep.
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// LockKey is the pg_try_advisory_lock key of the purge ("qits-ret" in ASCII).
const LockKey int64 = 0x716974732d726574

// Defaults of Options.
const (
	DefaultFirstDelay = time.Minute
	DefaultPause      = 200 * time.Millisecond
	// ReindexShare is the share of the rows that must be deleted since the last
	// rebuild of the indexes before they are rebuilt.
	ReindexShare = 0.10
	// ReindexEvery is the least time between two index rebuilds.
	ReindexEvery = 24 * time.Hour
	// UndeclaredWindow is how far back a run looks for undeclared events.
	UndeclaredWindow = 24 * time.Hour
)

// Options configures a Purger.
type Options struct {
	Pool *db.Pool
	// Interval is the time between two runs.
	Interval time.Duration
	// Batch is the most rows one delete statement removes.
	Batch int
	// FirstDelay is the wait before the first run (default one minute).
	FirstDelay time.Duration
	// Pause is the sleep between two batches (default 200 ms), so that reads
	// keep their latency.
	Pause time.Duration
	// LockKey overrides the advisory lock key (tests); zero means LockKey.
	LockKey int64
	Now     func() time.Time
	Log     *slog.Logger
}

// Name is what a run deleted of one name.
type Name struct {
	Name    string
	Deleted int64
}

// Result reports what one run did.
type Result struct {
	// Locked is false when another session held the advisory lock and the run
	// was skipped.
	Locked bool
	// Names are the names the run deleted events of, sorted.
	Names     []Name
	Deleted   int64
	Vacuumed  bool
	Reindexed []string
	// Undeclared are the events of the last UndeclaredWindow without a keep.
	Undeclared []store.UndeclaredSinceRow
}

// Purger runs the purge.
type Purger struct {
	o Options

	mu          sync.Mutex
	lastReindex time.Time
	// sinceReindex counts the rows deleted since the last rebuild. Staged
	// releases and frequent runs each stay below ReindexShare, together they
	// do not. A restart forgets it, which only delays the next rebuild.
	sinceReindex int64
}

// New constructs a Purger.
func New(o Options) *Purger {
	if o.FirstDelay <= 0 {
		o.FirstDelay = DefaultFirstDelay
	}
	if o.Pause < 0 {
		o.Pause = 0
	} else if o.Pause == 0 {
		o.Pause = DefaultPause
	}
	if o.LockKey == 0 {
		o.LockKey = LockKey
	}
	if o.Batch <= 0 || o.Batch > math.MaxInt32 {
		o.Batch = 5000
	}
	if o.Interval <= 0 {
		o.Interval = time.Hour
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	return &Purger{o: o}
}

// Start runs the purge in a goroutine until ctx ends: the first run after
// FirstDelay, then one every Interval. The returned function waits for the
// goroutine to finish.
func (p *Purger) Start(ctx context.Context) (wait func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(p.o.FirstDelay)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			_, _ = p.Run(ctx)
			timer.Reset(p.o.Interval)
		}
	}()
	return func() { <-done }
}

// Run performs one purge run. It logs its outcome; the error is returned for
// tests only.
func (p *Purger) Run(ctx context.Context) (Result, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	start := time.Now()
	res, err := p.run(ctx)
	attrs := []any{"deleted", res.Deleted, "duration", time.Since(start).String()}
	for _, n := range res.Names {
		attrs = append(attrs, "deleted."+n.Name, n.Deleted)
	}
	switch {
	case err != nil:
		p.o.Log.Error("event purge failed", append(attrs, "error", err)...)
	case !res.Locked:
		p.o.Log.Info("event purge skipped: another instance holds the purge lock")
	default:
		p.o.Log.Info("event purge finished", append(attrs, "vacuumed", res.Vacuumed, "reindexed", len(res.Reindexed))...)
	}
	return res, err
}

func (p *Purger) run(ctx context.Context) (res Result, err error) {
	conn, err := p.o.Pool.Acquire(ctx)
	if err != nil {
		return res, err
	}
	var locked bool
	if err := conn.QueryRow(ctx, "select pg_try_advisory_lock($1)", p.o.LockKey).Scan(&locked); err != nil {
		conn.Release()
		return res, fmt.Errorf("take the purge lock: %w", err)
	}
	if !locked {
		conn.Release()
		return res, nil
	}
	res.Locked = true
	defer unlock(conn, p.o.LockKey, p.o.Log)

	before, err := estimateRows(ctx, conn)
	if err != nil {
		return res, fmt.Errorf("count the rows: %w", err)
	}
	q := store.New(conn)
	names, err := q.PurgeNames(ctx)
	if err != nil {
		return res, fmt.Errorf("list the names: %w", err)
	}
	for _, name := range names {
		n, err := p.purge(ctx, conn, name)
		if n > 0 {
			res.Names = append(res.Names, Name{Name: name, Deleted: n})
			res.Deleted += n
			p.sinceReindex += n
		}
		if err != nil {
			return res, fmt.Errorf("purge %s: %w", name, err)
		}
	}

	if res.Deleted > 0 {
		// Space: plain VACUUM makes the dead tuples reusable; it cannot run in a
		// transaction, and a bare Exec without arguments is a simple-protocol
		// statement outside any.
		if _, err := conn.Exec(ctx, "VACUUM (ANALYZE) event"); err != nil {
			p.o.Log.Warn("could not vacuum the event table", "error", err)
		} else {
			res.Vacuumed = true
		}
	}
	// Also after a run that deleted nothing: the share may have been reached
	// within a day of the last rebuild.
	if p.sinceReindex > 0 && float64(p.sinceReindex) >= ReindexShare*float64(before) && p.reindexDue() {
		if res.Reindexed = p.reindex(ctx, conn); len(res.Reindexed) > 0 {
			p.sinceReindex = 0
		}
	}
	res.Undeclared = p.undeclared(ctx, q)
	return res, nil
}

// purge deletes the events of name that are past their time.
func (p *Purger) purge(ctx context.Context, conn *pgxpool.Conn, name string) (int64, error) {
	var newest store.NewestKeepOfNameRow
	err := store.Ordered(ctx, conn, func(tx pgx.Tx) (err error) {
		newest, err = store.New(tx).NewestKeepOfName(ctx, name)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil // deleted by hand since the names were read
	}
	if err != nil {
		return 0, err
	}
	now := p.o.Now()
	batch := store.PurgeBatchOfNameParams{
		Name:      name,
		FromTime:  timestamp(time.Time{}),
		Before:    timestamp(now.Add(-events.MinKeepDays * 24 * time.Hour)),
		Now:       timestamp(now),
		Follow:    newest.KeepDeclared,
		NameDays:  newest.KeepDays,
		BatchSize: int32(p.o.Batch),
	}
	var total int64
	for {
		var gone store.PurgeBatchOfNameRow
		err := store.Ordered(ctx, conn, func(tx pgx.Tx) (err error) {
			gone, err = store.New(tx).PurgeBatchOfName(ctx, batch)
			return err
		})
		if err != nil {
			return total, err
		}
		total += gone.Deleted
		if gone.Deleted < int64(p.o.Batch) {
			return total, nil
		}
		batch.FromTime = gone.LastTime
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case <-time.After(p.o.Pause):
		}
	}
}

func timestamp(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t, Valid: true}
}

// undeclared logs who published events without a keep in the last
// UndeclaredWindow, also when nobody did: qits-events refuses such events only
// once this names none for a day (qits-5391).
func (p *Purger) undeclared(ctx context.Context, q *store.Queries) []store.UndeclaredSinceRow {
	rows, err := q.UndeclaredSince(ctx, timestamp(p.o.Now().Add(-UndeclaredWindow)))
	if err != nil {
		p.o.Log.Warn("could not list the events without a declared keep", "error", err)
		return nil
	}
	var total int64
	names := make([]string, len(rows))
	for i, r := range rows {
		total += r.Events
		names[i] = fmt.Sprintf("%s (%s): %d", r.Name, r.Publisher, r.Events)
	}
	p.o.Log.Info("events of the last 24 hours without a declared keep", "events", total, "names", strings.Join(names, ", "))
	return rows
}

func (p *Purger) reindexDue() bool {
	return p.lastReindex.IsZero() || p.o.Now().Sub(p.lastReindex) >= ReindexEvery
}

// reindex rebuilds every valid index of event, one after the other, and drops
// the invalid leftovers (`*_ccnew*`) of an interrupted earlier rebuild. Errors
// are logged and end nothing but the index they concern.
func (p *Purger) reindex(ctx context.Context, conn *pgxpool.Conn) []string {
	p.lastReindex = p.o.Now()
	rows, err := conn.Query(ctx, `
select n.nspname, c.relname, i.indisvalid
from pg_index i
join pg_class c on c.oid = i.indexrelid
join pg_namespace n on n.oid = c.relnamespace
where i.indrelid = 'event'::regclass
order by c.relname`)
	if err != nil {
		p.o.Log.Warn("could not list the indexes of the event table", "error", err)
		return nil
	}
	type index struct {
		schema, name string
		valid        bool
	}
	indexes, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (index, error) {
		var ix index
		err := r.Scan(&ix.schema, &ix.name, &ix.valid)
		return ix, err
	})
	if err != nil {
		p.o.Log.Warn("could not list the indexes of the event table", "error", err)
		return nil
	}
	var done []string
	for _, ix := range indexes {
		ident := pgx.Identifier{ix.schema, ix.name}.Sanitize()
		if !ix.valid {
			// Left behind by a REINDEX CONCURRENTLY that was interrupted: it
			// costs space and write time and serves no read.
			if _, err := conn.Exec(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+ident); err != nil {
				p.o.Log.Warn("could not drop an invalid index of the event table", "index", ix.name, "error", err)
			}
			continue
		}
		if _, err := conn.Exec(ctx, "REINDEX INDEX CONCURRENTLY "+ident); err != nil {
			p.o.Log.Warn("could not rebuild an index of the event table", "index", ix.name, "error", err)
			if ctx.Err() != nil {
				break
			}
			continue
		}
		done = append(done, ix.name)
	}
	return done
}

// estimateRows reads the planner's row estimate of event, and counts the rows
// only when the table was never analyzed.
func estimateRows(ctx context.Context, conn *pgxpool.Conn) (int64, error) {
	var tuples float64
	if err := conn.QueryRow(ctx, "select reltuples::float8 from pg_class where oid = 'event'::regclass").Scan(&tuples); err != nil {
		return 0, err
	}
	if tuples >= 0 {
		return int64(tuples), nil
	}
	var n int64
	err := conn.QueryRow(ctx, "select count(*) from event").Scan(&n)
	return n, err
}

// unlock releases the advisory lock on the connection that took it. If that
// fails the connection is closed instead of returned to the pool, since a
// session lock lives as long as its session.
func unlock(conn *pgxpool.Conn, key int64, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var released bool
	err := conn.QueryRow(ctx, "select pg_advisory_unlock($1)", key).Scan(&released)
	if err == nil && !released {
		err = errors.New("lock was not held")
	}
	if err != nil {
		log.Warn("could not release the purge lock; closing its connection", "error", err)
		_ = conn.Conn().Close(ctx)
	}
	conn.Release()
}
