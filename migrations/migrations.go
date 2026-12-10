// Package migrations embeds the SQL schema migrations for qits-events-goservice.
package migrations

import (
	"context"
	"embed"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

// FS holds every V<4 digits>__<name>.sql migration in version order.
//
//go:embed *.sql
var FS embed.FS

// Apply runs any pending migrations under an advisory lock.
func Apply(ctx context.Context, pool *db.Pool) (int, error) {
	return db.Migrate(ctx, pool, FS, db.MigrateOptions{})
}
