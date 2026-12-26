package events

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// Repository wraps Postgres access for the event table using sqlc for fixed
// queries and safe parameterized pgx queries for dynamic filter combinations.
type Repository struct {
	pool *db.Pool
}

// NewRepository builds a Repository backed by pool.
func NewRepository(pool *db.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) queries() *store.Queries {
	return store.New(r.pool)
}

func toEvent(row store.Event) Event {
	return Event{
		ID:            row.ID,
		Name:          row.Name,
		OccurredAt:    AtStoredPrecision(row.OccurredAt.Time),
		Payload:       row.Payload,
		Description:   row.Description,
		ParentID:      row.ParentID,
		Environment:   row.Environment,
		Publisher:     row.Publisher,
		OriginTraceID: row.OriginTraceID,
		OnBehalfOf:    row.OnBehalfOf,
		Sender:        row.Sender,
		CreatedAt:     AtStoredPrecision(row.CreatedAt.Time),
		UpdatedAt:     AtStoredPrecision(row.UpdatedAt.Time),
		KeepDays:      row.KeepDays,
		KeepDeclared:  row.KeepDeclared,
	}
}

func ts(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: AtStoredPrecision(t), Valid: true}
}

// FindByID returns (event, true, nil) or (zero, false, nil) if absent.
func (r *Repository) FindByID(ctx context.Context, id string) (Event, bool, error) {
	row, err := r.queries().GetEvent(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}
	return toEvent(row), true, nil
}

// Insert stores a new Event row.
func (r *Repository) Insert(ctx context.Context, q *store.Queries, e Event) (Event, error) {
	row, err := q.InsertEvent(ctx, store.InsertEventParams{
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
		CreatedAt:     ts(e.CreatedAt),
		UpdatedAt:     ts(e.UpdatedAt),
		KeepDays:      e.KeepDays,
		KeepDeclared:  e.KeepDeclared,
	})
	if err != nil {
		return Event{}, err
	}
	return toEvent(row), nil
}

// Delete removes the event with id and returns whether a row existed.
func (r *Repository) Delete(ctx context.Context, id string) (bool, error) {
	n, err := r.queries().DeleteEvent(ctx, id)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// ListChildrenOf returns up to MaxLimit children of parentID, newest first.
func (r *Repository) ListChildrenOf(ctx context.Context, parentID string) ([]Event, error) {
	rows, err := r.queries().ListChildrenOf(ctx, store.ListChildrenOfParams{
		ParentID: &parentID,
		Limit:    MaxLimit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]Event, len(rows))
	for i, row := range rows {
		out[i] = toEvent(row)
	}
	return out, nil
}

// DistinctNames returns every distinct event name alphabetically.
func (r *Repository) DistinctNames(ctx context.Context) ([]string, error) {
	names, err := r.queries().DistinctNames(ctx)
	if err != nil {
		return nil, err
	}
	if names == nil {
		return []string{}, nil
	}
	return names, nil
}

// ProjectChangedPayloadsMatching returns up to MaxLimit ProjectChanged payloads
// matching any of patterns (newest first).
func (r *Repository) ProjectChangedPayloadsMatching(ctx context.Context, patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return nil, nil
	}
	var conds []string
	args := make([]any, 0, len(patterns)+1)
	for i, p := range patterns {
		args = append(args, p)
		conds = append(conds, fmt.Sprintf("lower(payload) like $%d escape '!'", i+1))
	}
	args = append(args, MaxLimit)
	sql := fmt.Sprintf(
		"select payload from event where name = 'ProjectChanged' and payload is not null and (%s) order by occurred_at desc, id desc limit $%d",
		strings.Join(conds, " or "),
		len(args),
	)
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		out = append(out, payload)
	}
	return out, rows.Err()
}

type repoPage struct {
	events []Event
	more   bool
}

// listPage runs the two-phase budgeted read matching EventRepository.listPage:
// first select (id, octet_length(payload)+octet_length(description)) LIMIT limit+1,
// cut at limit and maxBytes (always keeping >= 1 row), then load only the
// selected ids in one fixed-shape `id = any($1::text[])` sqlc query.
func (r *Repository) listPage(ctx context.Context, query Query, maxBytes int64, settledBefore *time.Time) (repoPage, error) {
	var clauses []string
	var args []any
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	if len(query.Names) > 0 {
		clauses = append(clauses, "name = any("+addArg(query.Names)+"::text[])")
	}
	if query.Since != nil {
		clauses = append(clauses, "occurred_at >= "+addArg(ts(*query.Since)))
	}
	if query.Search != "" {
		clauses = append(clauses, "lower(payload) like "+addArg(query.Search)+" escape '!'")
	}
	if query.Environment != "" {
		clauses = append(clauses, "environment = "+addArg(query.Environment))
	}
	for _, filter := range query.AttrFilters {
		patterns := filter.Patterns()
		if len(patterns) == 0 {
			continue
		}
		alts := make([]string, len(patterns))
		for i, p := range patterns {
			alts[i] = "lower(payload) like " + addArg(p) + " escape '!'"
		}
		if len(alts) == 1 {
			clauses = append(clauses, alts[0])
		} else {
			clauses = append(clauses, "("+strings.Join(alts, " or ")+")")
		}
	}

	stored := query.Order == OrderStored
	ascending := query.Order == OrderAsc || stored
	atCol := "occurred_at"
	if stored {
		atCol = "created_at"
	}
	if stored && settledBefore != nil {
		clauses = append(clauses, "created_at <= "+addArg(ts(*settledBefore)))
	}
	if query.Cursor != nil && query.Cursor.Resolved {
		past := "<"
		if ascending {
			past = ">"
		}
		pAt := addArg(ts(query.Cursor.At))
		pID := addArg(query.Cursor.ID)
		clauses = append(clauses, fmt.Sprintf("(%s %s %s or (%s = %s and id %s %s))", atCol, past, pAt, atCol, pAt, past, pID))
	}

	where := "1 = 1"
	if len(clauses) > 0 {
		where = strings.Join(clauses, " and ")
	}
	dir := "desc"
	if ascending {
		dir = "asc"
	}
	pLimit := addArg(query.Limit + 1)

	sizeSQL := fmt.Sprintf(
		"select id, octet_length(coalesce(payload, '')) + octet_length(coalesce(description, '')) from event where %s order by %s %s, id %s limit %s",
		where, atCol, dir, dir, pLimit,
	)
	rows, err := r.pool.Query(ctx, sizeSQL, args...)
	if err != nil {
		return repoPage{}, err
	}
	type candidate struct {
		id   string
		size int64
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.size); err != nil {
			rows.Close()
			return repoPage{}, err
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return repoPage{}, err
	}
	rows.Close()

	ids := make([]string, 0, min(len(candidates), query.Limit))
	var bytes int64
	for _, c := range candidates {
		if len(ids) == query.Limit || (len(ids) > 0 && bytes+c.size > maxBytes) {
			break
		}
		ids = append(ids, c.id)
		bytes += c.size
	}
	more := len(candidates) > len(ids)
	if len(ids) == 0 {
		return repoPage{events: []Event{}, more: false}, nil
	}

	var fetched []store.Event
	switch query.Order {
	case OrderDesc:
		fetched, err = r.queries().RowsByIDsOccurredDesc(ctx, ids)
	case OrderAsc:
		fetched, err = r.queries().RowsByIDsOccurredAsc(ctx, ids)
	case OrderStored:
		fetched, err = r.queries().RowsByIDsCreatedAsc(ctx, ids)
	}
	if err != nil {
		return repoPage{}, err
	}
	out := make([]Event, len(fetched))
	for i, row := range fetched {
		out[i] = toEvent(row)
	}
	return repoPage{events: out, more: more}, nil
}
