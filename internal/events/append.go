package events

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
)

// The position of an event is its created_at, and readers page by it. So an event
// must never become visible below one that a reader may have passed: it would be
// skipped for good. An advisory lock sees to that (qits-5571). It is held from
// before the position is taken until the commit, and Postgres makes the row
// visible before it frees the lock. That holds between two processes, too, and
// when a clock steps back.
//
// A publish that hangs would hold up every other one, so all of it has a limit:
//   - The lock is taken after everything else is done, for the insert alone.
//   - Postgres ends a transaction that has held it for LockHold, whatever the
//     process that opened it does.
//   - A publish waits LockWait for its turn and then fails. That is longer than
//     LockHold, so that one stuck publish does not fail the others, and shorter
//     than the 5 s a publisher waits. A failed one comes again from its outbox.
//   - Of one process only one publish waits at the database. The others wait
//     before they take a connection, so that reads always have some.
const (
	// LockKey is the pg_advisory_xact_lock key ("qits-pos" in ASCII).
	LockKey int64 = 0x716974732d706f73

	LockWait = 3 * time.Second
	LockHold = 2 * time.Second

	// aheadOfClock is how far a position may be above the clock before Insert
	// says so. Readers get such an event only once the clock is there.
	aheadOfClock = time.Second
)

var errLogBusy = fmt.Errorf("another publish has held the event log for %s", LockWait)

// Insert stores e at the end of the log and returns it with the position it got.
func (r *Repository) Insert(ctx context.Context, e Event) (Event, error) {
	began := time.Now()
	turn := time.NewTimer(LockWait)
	defer turn.Stop()
	select {
	case r.inserting <- struct{}{}:
		defer func() { <-r.inserting }()
	case <-turn.C:
		return Event{}, errLogBusy
	case <-ctx.Done():
		return Event{}, ctx.Err()
	}
	// For a database that does not answer: its own limits do not reach us then.
	ctx, cancel := context.WithDeadline(ctx, began.Add(LockWait+LockHold))
	defer cancel()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return Event{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := lockLog(ctx, tx, time.Until(began.Add(LockWait))); err != nil {
		return Event{}, fmt.Errorf("take the lock of the event log: %w", err)
	}
	now := AtStoredPrecision(r.now())
	row, err := store.New(tx).InsertEvent(ctx, store.InsertEventParams{
		ID:            e.ID,
		Name:          e.Name,
		OccurredAt:    ts(e.OccurredAt),
		Payload:       e.Payload,
		Description:   e.Description,
		ParentID:      e.ParentID,
		Environment:   e.Environment,
		Publisher:     e.Publisher,
		OriginTraceID: e.OriginTraceID,
		OnBehalfOf:    e.OnBehalfOf,
		Sender:        e.Sender,
		KeepDays:      e.KeepDays,
		KeepDeclared:  e.KeepDeclared,
		Now:           ts(now),
	})
	if err != nil {
		return Event{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Event{}, err
	}
	stored := toEvent(row)
	if ahead := stored.CreatedAt.Sub(now); ahead > aheadOfClock {
		r.log.Warn("the event log is ahead of this clock: a clock stepped back, or another instance's is ahead",
			"ahead", ahead.String(), "event", stored.ID)
	}
	return stored, nil
}

// lockLog takes the lock within wait, for LockHold at most, in one round trip.
func lockLog(ctx context.Context, tx pgx.Tx, wait time.Duration) error {
	milliseconds := func(d time.Duration) string { return strconv.FormatInt(max(d.Milliseconds(), 1), 10) }
	var b pgx.Batch
	b.Queue("select set_config('lock_timeout', $1, true)", milliseconds(wait))
	b.Queue("select pg_advisory_xact_lock($1)", LockKey)
	b.Queue("select set_config('transaction_timeout', $1, true)", milliseconds(LockHold))
	return tx.SendBatch(ctx, &b).Close()
}
