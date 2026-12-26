// Package retention purges old events from the log and gives their space back
// to the disk (qits-5384).
//
// Each run takes a session-level advisory lock on one pooled connection, so
// that during a start-first overlap only one instance purges. It then deletes,
// in small batches, every event stored before its class's cutoff: the default
// class is every name neither kept nor overridden, and each override is a class
// of its own name. Kept names are never deleted. After a run that deleted rows
// it runs a plain VACUUM (ANALYZE) on event, and at most once a day, after a run
// that deleted at least a tenth of the rows, it rebuilds every index of event
// with REINDEX INDEX CONCURRENTLY, one index after the other. It never runs
// VACUUM FULL or CLUSTER and never rewrites the table: every service reads it.
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// LockKey is the pg_try_advisory_lock key of the purge ("qits-ret" in ASCII).
const LockKey int64 = 0x716974732d726574

// Defaults of Options.
const (
	DefaultFirstDelay = time.Minute
	DefaultPause      = 200 * time.Millisecond
	// ReindexShare is the share of the rows a run must delete before the
	// indexes are rebuilt.
	ReindexShare = 0.10
	// ReindexEvery is the least time between two index rebuilds.
	ReindexEvery = 24 * time.Hour
)

// Options configures a Purger.
type Options struct {
	Pool *db.Pool
	// Default is the retention of every name neither kept nor overridden.
	Default time.Duration
	// Overrides sets the retention of single names.
	Overrides map[string]time.Duration
	// Keep are the names never purged.
	Keep []string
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

// Class is one retention class of a run.
type Class struct {
	// Name is the event name of an override class, or "" for the default class.
	Name    string
	Cutoff  time.Time
	Deleted int64
}

// Result reports what one run did.
type Result struct {
	// Locked is false when another session held the advisory lock and the run
	// was skipped.
	Locked    bool
	Classes   []Class
	Deleted   int64
	Vacuumed  bool
	Reindexed []string
}

// Purger runs the purge.
type Purger struct {
	o Options

	mu          sync.Mutex
	lastReindex time.Time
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
	for _, c := range res.Classes {
		label := c.Name
		if label == "" {
			label = "default"
		}
		attrs = append(attrs, "deleted."+label, c.Deleted)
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
	for _, c := range p.classes() {
		n, err := p.purge(ctx, q, c)
		c.Deleted = n
		res.Classes = append(res.Classes, c)
		res.Deleted += n
		if err != nil {
			return res, fmt.Errorf("purge %s: %w", label(c), err)
		}
	}
	if res.Deleted == 0 {
		return res, nil
	}

	// Space: plain VACUUM makes the dead tuples reusable; it cannot run in a
	// transaction, and a bare Exec without arguments is a simple-protocol
	// statement outside any.
	if _, err := conn.Exec(ctx, "VACUUM (ANALYZE) event"); err != nil {
		p.o.Log.Warn("could not vacuum the event table", "error", err)
	} else {
		res.Vacuumed = true
	}
	if float64(res.Deleted) >= ReindexShare*float64(before) && p.reindexDue() {
		res.Reindexed = p.reindex(ctx, conn)
	}
	return res, nil
}

// classes are the retention classes of a run, the default class first, then the
// overrides sorted by name.
func (p *Purger) classes() []Class {
	now := p.o.Now()
	var out []Class
	if p.o.Default > 0 {
		out = append(out, Class{Cutoff: now.Add(-p.o.Default)})
	}
	names := make([]string, 0, len(p.o.Overrides))
	for n := range p.o.Overrides {
		names = append(names, n)
	}
	sort.Strings(names)
	keep := map[string]bool{}
	for _, n := range p.o.Keep {
		keep[n] = true
	}
	for _, n := range names {
		if keep[n] || p.o.Overrides[n] <= 0 {
			continue // keep wins; config rejects the overlap at start-up anyway
		}
		out = append(out, Class{Name: n, Cutoff: now.Add(-p.o.Overrides[n])})
	}
	return out
}

// excluded are the names the default class never touches: kept and overridden.
func (p *Purger) excluded() []string {
	out := append([]string{}, p.o.Keep...)
	for n := range p.o.Overrides {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (p *Purger) purge(ctx context.Context, q *store.Queries, c Class) (int64, error) {
	cutoff := pgtype.Timestamptz{Time: c.Cutoff, Valid: true}
	batch := int32(p.o.Batch)
	excluded := p.excluded()
	var total int64
	for {
		var n int64
		var err error
		if c.Name == "" {
			n, err = q.PurgeBatchExcept(ctx, store.PurgeBatchExceptParams{Cutoff: cutoff, Excluded: excluded, BatchSize: batch})
		} else {
			n, err = q.PurgeBatchOfName(ctx, store.PurgeBatchOfNameParams{Cutoff: cutoff, Name: c.Name, BatchSize: batch})
		}
		total += n
		if err != nil {
			return total, err
		}
		if n < int64(batch) {
			return total, nil
		}
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case <-time.After(p.o.Pause):
		}
	}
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

func label(c Class) string {
	if c.Name == "" {
		return "the default class"
	}
	return c.Name
}
