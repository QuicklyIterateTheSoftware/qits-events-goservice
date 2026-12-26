package events

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

var (
	projectIDRe = regexp.MustCompile(`"projectId":"([^"\\]+)"`)
	slugRe      = regexp.MustCompile(`"slug":"([^"\\]+)"`)
)

// Options configures Service.
type Options struct {
	Pool          *db.Pool
	StoredSettle  time.Duration
	CutoverBefore time.Time
	// UndeclaredKeep is how many days an event of name is kept when its
	// publisher declares no keep, nil for good. Without it that is
	// DefaultKeepDays for every name.
	UndeclaredKeep func(name string) *int32
	Now            func() time.Time
	Log            *slog.Logger
}

// Service owns every read and write operation of the event log.
type Service struct {
	pool           *db.Pool
	repo           *Repository
	storedSettle   time.Duration
	cutoverBefore  time.Time
	undeclaredKeep func(name string) *int32
	now            func() time.Time
	log            *slog.Logger

	mu        sync.RWMutex
	onCreated []func(Created)
}

// NewService constructs a Service.
func NewService(o Options) *Service {
	now := o.Now
	if now == nil {
		now = time.Now
	}
	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	undeclaredKeep := o.UndeclaredKeep
	if undeclaredKeep == nil {
		undeclaredKeep = func(string) *int32 {
			days := int32(DefaultKeepDays)
			return &days
		}
	}
	return &Service{
		pool:           o.Pool,
		repo:           NewRepository(o.Pool),
		storedSettle:   o.StoredSettle,
		cutoverBefore:  o.CutoverBefore.UTC(),
		undeclaredKeep: undeclaredKeep,
		now:            now,
		log:            log,
	}
}

// OnCreated registers a callback invoked after a newly created event commits.
// Replayed PUTs (200) never invoke it.
func (s *Service) OnCreated(fn func(Created)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onCreated = append(s.onCreated, fn)
}

func (s *Service) announce(e Event) {
	frame := e.ToCreated()
	s.mu.RLock()
	hooks := append([]func(Created){}, s.onCreated...)
	s.mu.RUnlock()
	for _, fn := range hooks {
		fn(frame)
	}
}

// CreateInput holds the fields for POST /events/api/events.
type CreateInput struct {
	Name        string
	OccurredAt  *time.Time
	Payload     *string
	Description *string
	ParentID    *string
	Environment *string
	Publisher   string
	Sender      string
	Keep        *string
}

// Create records an event under a service-generated UUIDv7 id.
func (s *Service) Create(ctx context.Context, in CreateInput) (Event, error) {
	if err := RequireText(in.Name, "name"); err != nil {
		return Event{}, err
	}
	id := ids.New().String()
	when := AtStoredPrecision(s.now())
	if in.OccurredAt != nil {
		when = AtStoredPrecision(*in.OccurredAt)
	}
	cause, err := causeOf(id, in.ParentID)
	if err != nil {
		return Event{}, err
	}
	tier, err := NormalizeEnvironment(in.Environment, "environment")
	if err != nil {
		return Event{}, err
	}
	if err := RequirePublisher(in.Publisher, "publisher"); err != nil {
		return Event{}, err
	}
	keepDays, keepDeclared, err := s.keepOf(in.Name, in.Keep)
	if err != nil {
		return Event{}, err
	}
	pub := in.Publisher
	var sender *string
	if strings.TrimSpace(in.Sender) != "" {
		v := in.Sender
		sender = &v
	}

	var stored Event
	err = db.Retry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		now := AtStoredPrecision(s.now())
		row, err := s.repo.Insert(ctx, store.New(tx), Event{
			ID:           id,
			Name:         in.Name,
			OccurredAt:   when,
			Payload:      in.Payload,
			Description:  in.Description,
			ParentID:     cause,
			Environment:  tier,
			Publisher:    &pub,
			Sender:       sender,
			CreatedAt:    now,
			UpdatedAt:    now,
			KeepDays:     keepDays,
			KeepDeclared: keepDeclared,
		})
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		stored = row
		return nil
	})
	if err != nil {
		return Event{}, err
	}
	s.announce(stored)
	return stored, nil
}

// PublishInput holds the fields for PUT /events/api/events/{id}.
type PublishInput struct {
	ID            string
	Name          string
	OccurredAt    *time.Time
	Payload       *string
	Description   *string
	ParentID      *string
	Environment   *string
	Publisher     string
	OriginTraceID *string
	OnBehalfOf    *string
	Sender        string
	Keep          *string
}

// Publish performs idempotent publish under the caller's UUID.
func (s *Service) Publish(ctx context.Context, in PublishInput) (Published, error) {
	if err := RequireUUID(in.ID, "id"); err != nil {
		return Published{}, err
	}
	if err := RequireText(in.Name, "name"); err != nil {
		return Published{}, err
	}
	if in.OccurredAt == nil {
		return Published{}, BadRequest("occurredAt is required")
	}
	when := AtStoredPrecision(*in.OccurredAt)
	cause, err := causeOf(in.ID, in.ParentID)
	if err != nil {
		return Published{}, err
	}
	tier, err := NormalizeEnvironment(in.Environment, "environment")
	if err != nil {
		return Published{}, err
	}
	if err := RequirePublisher(in.Publisher, "publisher"); err != nil {
		return Published{}, err
	}
	origin, err := NormalizeTraceID(in.OriginTraceID, "originTraceId")
	if err != nil {
		return Published{}, err
	}
	actor, err := NormalizeSubject(in.OnBehalfOf, "onBehalfOf")
	if err != nil {
		return Published{}, err
	}
	keepDays, keepDeclared, err := s.keepOf(in.Name, in.Keep)
	if err != nil {
		return Published{}, err
	}
	pub := in.Publisher
	var sender *string
	if strings.TrimSpace(in.Sender) != "" {
		v := in.Sender
		sender = &v
	}

	var result Published
	err = db.Retry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		q := store.New(tx)

		existing, found, err := findInTx(ctx, q, in.ID)
		if err != nil {
			return err
		}
		if !found {
			now := AtStoredPrecision(s.now())
			row, err := s.repo.Insert(ctx, q, Event{
				ID:            in.ID,
				Name:          in.Name,
				OccurredAt:    when,
				Payload:       in.Payload,
				Description:   in.Description,
				ParentID:      cause,
				Environment:   tier,
				Publisher:     &pub,
				OriginTraceID: origin,
				OnBehalfOf:    actor,
				Sender:        sender,
				CreatedAt:     now,
				UpdatedAt:     now,
				KeepDays:      keepDays,
				KeepDeclared:  keepDeclared,
			})
			if err != nil {
				// Concurrent identical PUT raced on the primary key: re-check outside this aborted tx.
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) && pgErr.Code == "23505" {
					_ = tx.Rollback(ctx)
					ex, ok, ferr := s.repo.FindByID(ctx, in.ID)
					if ferr != nil {
						return ferr
					}
					if ok {
						res, derr := checkReplay(ex, in.Name, when, in.Payload, cause, tier, &pub, origin, actor, sender)
						if derr != nil {
							return derr
						}
						result = res
						return nil
					}
				}
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			result = Published{Event: row, Outcome: OutcomeCreated}
			return nil
		}

		res, err := checkReplay(existing, in.Name, when, in.Payload, cause, tier, &pub, origin, actor, sender)
		if err != nil {
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		return Published{}, err
	}
	if result.Outcome == OutcomeCreated {
		s.announce(result.Event)
	}
	return result, nil
}

func findInTx(ctx context.Context, q *store.Queries, id string) (Event, bool, error) {
	row, err := q.GetEvent(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, false, nil
	}
	if err != nil {
		return Event{}, false, err
	}
	return toEvent(row), true, nil
}

// checkReplay does not compare keep: the first stored one stays. Otherwise a
// retry from a build that declares another, or none yet, would be refused for
// good.
func checkReplay(
	existing Event,
	name string,
	when time.Time,
	payload, cause, tier, publisher, origin, actor, sender *string,
) (Published, error) {
	// Sender checked BEFORE fields (qits-3552).
	if existing.Sender != nil && !ptrEqual(existing.Sender, sender) {
		return Published{}, Forbidden("Event " + existing.ID + " was sent by another caller — it may not be replayed by this one")
	}
	if existing.Name != name ||
		!existing.OccurredAt.Equal(when) ||
		!ptrEqual(existing.Payload, payload) ||
		!ptrEqual(existing.ParentID, cause) ||
		!ptrEqual(existing.Environment, tier) ||
		!ptrEqual(existing.Publisher, publisher) ||
		!ptrEqual(existing.OriginTraceID, origin) ||
		!ptrEqual(existing.OnBehalfOf, actor) {
		return Published{}, BadRequest("Event " + existing.ID + " already exists with different content — a UUID may not be reused")
	}
	return Published{Event: existing, Outcome: OutcomeReplayed}, nil
}

// Get fetches one event by id.
func (s *Service) Get(ctx context.Context, id string) (Event, error) {
	ev, found, err := s.repo.FindByID(ctx, id)
	if err != nil {
		return Event{}, err
	}
	if !found {
		return Event{}, NotFound("Event not found: " + id)
	}
	return ev, nil
}

// Delete removes one event from the local database.
func (s *Service) Delete(ctx context.Context, id string) error {
	deleted, err := s.repo.Delete(ctx, id)
	if err != nil {
		return err
	}
	if !deleted {
		return NotFound("Event not found: " + id)
	}
	return nil
}

// Names returns all distinct event names alphabetically.
func (s *Service) Names(ctx context.Context) ([]string, error) {
	return s.repo.DistinctNames(ctx)
}

// ListChildrenOf returns events whose parentId equals parentID.
func (s *Service) ListChildrenOf(ctx context.Context, parentID string) ([]Event, error) {
	return s.repo.ListChildrenOf(ctx, parentID)
}

// List returns one budgeted page of the log.
func (s *Service) List(ctx context.Context, query Query) (Page, error) {
	settled := AtStoredPrecision(s.now().Add(-s.storedSettle))
	return s.ListWithSettle(ctx, query, &settled)
}

// ListWithSettle is List with an explicit stored-order settle line (for tests).
func (s *Service) ListWithSettle(ctx context.Context, query Query, settledBefore *time.Time) (Page, error) {
	stored := query.Order == OrderStored
	if stored && query.Cursor != nil && !query.Cursor.Resolved {
		ev, found, err := s.repo.FindByID(ctx, query.Cursor.ID)
		if err != nil {
			return Page{}, err
		}
		if found {
			query.Cursor = &Cursor{At: ev.CreatedAt, ID: ev.ID, Resolved: true}
		} else if isPreCutoverID(query.Cursor.ID, s.cutoverBefore) {
			// Durable consumers for rare events (e.g. RepositoryRenamed,
			// CertificateIssued) may still hold pre-cutover Java watermarks.
			// Every row in Go's DB was stored after cutover, so resume from
			// the start of Go's DB instead of 400.
			query.Cursor = nil
		} else if at, ok := purgedCursorTime(query.Cursor.ID, s.now()); ok {
			// The cursor's row was purged by retention (qits-5384). Resume
			// just before the time its UUIDv7 carries rather than from the
			// start of the log, so that a listener that also reads a kept
			// name does not get all its old kept events again. The id time
			// is the publisher's clock when it minted the id, created_at is
			// ours when we stored it; the 5-minute margin covers clock skew
			// and outbox delay between the two, at the price of a few
			// replayed events the listener already saw. With an empty ID the
			// (created_at, id) > (At, "") comparison includes every row at At.
			query.Cursor = &Cursor{At: AtStoredPrecision(at.Add(-PurgedCursorMargin)), Resolved: true}
		} else {
			return Page{}, BadRequest("cursor names no event in the log: " + query.Cursor.ID)
		}
	}

	widened, err := s.widenProjectNames(ctx, query)
	if err != nil {
		return Page{}, err
	}
	var settleArg *time.Time
	if stored {
		settleArg = settledBefore
	}
	localPage, err := s.repo.listPage(ctx, widened, MaxPageBytes, settleArg)
	if err != nil {
		return Page{}, err
	}
	return makePage(localPage.events, localPage.more, stored), nil
}

func makePage(evs []Event, more, stored bool) Page {
	if evs == nil {
		evs = []Event{}
	}
	if !more || len(evs) == 0 {
		return Page{Events: evs}
	}
	last := evs[len(evs)-1]
	at := last.OccurredAt
	if stored {
		at = last.CreatedAt
	}
	return Page{Events: evs, NextCursor: &Cursor{At: at, ID: last.ID, Resolved: true}}
}

// widenProjectNames mirrors ProjectNames.java (qits-2947): widens any
// ?attr=projectid=<v> filter to every UUID and slug seen in ProjectChanged.
func (s *Service) widenProjectNames(ctx context.Context, query Query) (Query, error) {
	hasProject := false
	for _, f := range query.AttrFilters {
		if f.IsKey("projectid") {
			hasProject = true
			break
		}
	}
	if !hasProject {
		return query, nil
	}
	widened := make([]AttrFilter, len(query.AttrFilters))
	for i, f := range query.AttrFilters {
		if !f.IsKey("projectid") {
			widened[i] = f
			continue
		}
		names, err := s.projectNamesOf(ctx, f.Value())
		if err != nil {
			return Query{}, err
		}
		widened[i] = f.OrAnyOf(names)
	}
	query.AttrFilters = widened
	return query, nil
}

func (s *Service) projectNamesOf(ctx context.Context, value string) ([]string, error) {
	wanted := strings.ToLower(value)
	p1 := AttrFilter{Key: "projectId", Values: []string{wanted}}.Patterns()[0]
	p2 := AttrFilter{Key: "slug", Values: []string{wanted}}.Patterns()[0]
	payloads, err := s.repo.ProjectChangedPayloadsMatching(ctx, []string{p1, p2})
	if err != nil {
		return nil, err
	}
	idSet := map[string]struct{}{}
	var idsList []string
	for _, p := range payloads {
		id := firstMatch(projectIDRe, p)
		sl := firstMatch(slugRe, p)
		if id != "" && (wanted == id || wanted == sl) {
			if _, ok := idSet[id]; !ok {
				idSet[id] = struct{}{}
				idsList = append(idsList, id)
			}
		}
	}
	if len(idsList) == 0 {
		return nil, nil
	}
	byID := make([]string, len(idsList))
	for i, id := range idsList {
		byID[i] = AttrFilter{Key: "projectId", Values: []string{id}}.Patterns()[0]
	}
	allPayloads, err := s.repo.ProjectChangedPayloadsMatching(ctx, byID)
	if err != nil {
		return nil, err
	}
	nameSet := map[string]struct{}{}
	var names []string
	for _, id := range idsList {
		nameSet[id] = struct{}{}
		names = append(names, id)
	}
	for _, p := range allPayloads {
		id := firstMatch(projectIDRe, p)
		sl := firstMatch(slugRe, p)
		if id != "" && sl != "" {
			if _, ok := idSet[id]; ok {
				if _, dup := nameSet[sl]; !dup {
					nameSet[sl] = struct{}{}
					names = append(names, sl)
				}
			}
		}
	}
	return names, nil
}

func firstMatch(re *regexp.Regexp, payload string) string {
	m := re.FindStringSubmatch(payload)
	if len(m) < 2 {
		return ""
	}
	return strings.ToLower(m[1])
}

// isPreCutoverID reports whether id is a legacy pre-cutover event UUID: either
// a non-v7 UUID (e.g. UUIDv4 from before UUIDv7 adoption) or a UUIDv7 whose
// embedded Unix millisecond timestamp precedes cutover.
func isPreCutoverID(id string, cutover time.Time) bool {
	if cutover.IsZero() {
		return false
	}
	u, err := uuid.Parse(id)
	if err != nil {
		return false
	}
	if u.Version() != 7 {
		return true
	}
	return uuidV7Time(u).Before(cutover)
}

// PurgedCursorMargin is how far before its UUIDv7 time a purged stored-order
// cursor resumes.
const PurgedCursorMargin = 5 * time.Minute

// purgedCursorTime reports the embedded time of id when id is a UUIDv7 older
// than MinKeepDays, i.e. a cursor whose row the purge may have removed: no event
// is kept for less.
func purgedCursorTime(id string, now time.Time) (time.Time, bool) {
	u, err := uuid.Parse(id)
	if err != nil || u.Version() != 7 {
		return time.Time{}, false
	}
	at := uuidV7Time(u)
	return at, at.Before(now.Add(-MinKeepDays * 24 * time.Hour))
}

func uuidV7Time(u uuid.UUID) time.Time {
	ms := int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 | int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
	return time.UnixMilli(ms).UTC()
}

func causeOf(id string, parentID *string) (*string, error) {
	cause, err := NormalizeUUIDIfPresent(parentID, "parentId")
	if err != nil {
		return nil, err
	}
	if cause != nil && *cause == id {
		return nil, BadRequest("Event " + id + " cannot be its own parent")
	}
	return cause, nil
}

func ptrEqual(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}
