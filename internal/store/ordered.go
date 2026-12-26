package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Ordered runs fn in a transaction in which the planner reads rows in the order
// of an index instead of sorting them. NewestKeepOfName and PurgeBatchOfName
// need it: only the index on (name, created_at) has their order, and left alone
// the planner reads the whole table for a name that is much of the log.
func Ordered(ctx context.Context, conn interface {
	Begin(context.Context) (pgx.Tx, error)
}, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		for _, setting := range []string{"enable_sort", "enable_incremental_sort"} {
			if _, err := tx.Exec(ctx, "set local "+setting+" = off"); err != nil {
				return err
			}
		}
		return fn(tx)
	})
}
