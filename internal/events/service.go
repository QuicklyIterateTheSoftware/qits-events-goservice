package events

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-events-goservice/internal/store"
	"qits.wohlben.eu/qits-events-goservice/internal/upstream"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

var (
	projectIDRe = regexp.MustCompile(`"projectId":"([^"\\]+)"`)
	slugRe      = regexp.MustCompile(`"slug":"([^"\\]+)"`)
)

// Upstream is the read-only legacy Java client used during the short cutover
// window (nil or Enabled()==false when disabled).
type Upstream interface {
	Enabled() bool
	GetEvent(ctx context.Context, id string) (*upstream.Event, bool, error)
	ListEvents(ctx context.Context, rawQuery string) (upstream.ListResult, error)
	ListNames(ctx context.Context) ([]string, error)
}

// Options configures Service.
type Options struct {
	Pool          *db.Pool
	Upstream      Upstream
	StoredSettle  time.Duration
	CutoverBefore time.Time
	Now           func() time.Time
	Log           *slog.Logger
}

// Service owns every read and write operation of the event log.
type Service struct {
	pool          *db.Pool
	repo          *Repository
	upstream      Upstream
	storedSettle  time.Duration
	cutoverBefore time.Time
	now           func() time.Time
	log           *slog.Logger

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
	return &Service{
		pool:          o.Pool,
		repo:          NewRepository(o.Pool),
		upstream:      o.Upstream,
		storedSettle:  o.StoredSettle,
		cutoverBefore: o.CutoverBefore.UTC(),
		now:           now,
		log:           log,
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

func (s *Service) upstreamOn() bool {
	return s.upstream != nil && s.upstream.Enabled()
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
			ID:          id,
			Name:        in.Name,
			OccurredAt:  when,
			Payload:     in.Payload,
			Description: in.Description,
			ParentID:    cause,
			Environment: tier,
			Publisher:   &pub,
			Sender:      sender,
			CreatedAt:   now,
			UpdatedAt:   now,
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

// Get fetches one event by id, falling back to legacy Java during cutover.
func (s *Service) Get(ctx context.Context, id string) (Event, error) {
	ev, found, err := s.repo.FindByID(ctx, id)
	if err != nil {
		return Event{}, err
	}
	if found {
		return ev, nil
	}
	if s.upstreamOn() {
		uEv, ok, uerr := s.upstream.GetEvent(ctx, id)
		if uerr != nil {
			s.log.Warn("upstream getEvent failed; serving local miss", "id", id, "error", uerr)
		} else if ok {
			parsed, perr := fromUpstream(*uEv)
			if perr == nil {
				return parsed, nil
			}
		}
	}
	return Event{}, NotFound("Event not found: " + id)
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

// Names returns all distinct event names alphabetically, merged with legacy
// Java during the cutover window.
func (s *Service) Names(ctx context.Context) ([]string, error) {
	local, err := s.repo.DistinctNames(ctx)
	if err != nil {
		return nil, err
	}
	if !s.upstreamOn() {
		return local, nil
	}
	remote, uerr := s.upstream.ListNames(ctx)
	if uerr != nil {
		s.log.Warn("upstream listEventNames failed; serving local names", "error", uerr)
		return local, nil
	}
	seen := make(map[string]struct{}, len(local)+len(remote))
	out := make([]string, 0, len(local)+len(remote))
	for _, n := range local {
		if _, ok := seen[n]; !ok {
			seen[n] = struct{}{}
			out = append(out, n)
		}
	}
	for _, n := range remote {
		if _, ok := seen[n]; !ok {
			seen[n] = struct{}{}
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out, nil
}

// ListChildrenOf returns events whose parentId equals parentID, merged with
// legacy Java during the cutover window.
func (s *Service) ListChildrenOf(ctx context.Context, parentID string) ([]Event, error) {
	local, err := s.repo.ListChildrenOf(ctx, parentID)
	if err != nil {
		return nil, err
	}
	if !s.upstreamOn() {
		return local, nil
	}
	q := url.Values{}
	q.Set("parentId", parentID)
	res, uerr := s.upstream.ListEvents(ctx, q.Encode())
	if uerr != nil {
		s.log.Warn("upstream listChildrenOf failed; serving local children", "parentId", parentID, "error", uerr)
		return local, nil
	}
	merged := mergeEvents(local, parseUpstreamList(res.Events), OrderDesc)
	if len(merged) > MaxLimit {
		merged = merged[:MaxLimit]
	}
	return merged, nil
}

// List returns one budgeted page of the log, merging with legacy Java when
// QITS_EVENTS_JAVA_ORIGIN is active.
func (s *Service) List(ctx context.Context, query Query) (Page, error) {
	settled := AtStoredPrecision(s.now().Add(-s.storedSettle))
	return s.ListWithSettle(ctx, query, &settled)
}

// ListWithSettle is List with an explicit stored-order settle line (for tests).
func (s *Service) ListWithSettle(ctx context.Context, query Query, settledBefore *time.Time) (Page, error) {
	stored := query.Order == OrderStored
	localQuery := query
	remoteQuery := query
	bareRemoteCursor := false
	if stored && query.Cursor != nil && !query.Cursor.Resolved {
		ev, found, err := s.repo.FindByID(ctx, query.Cursor.ID)
		if err != nil {
			return Page{}, err
		}
		if found {
			resolved := &Cursor{At: ev.CreatedAt, ID: ev.ID, Resolved: true}
			localQuery.Cursor = resolved
			remoteQuery.Cursor = resolved
		} else if s.upstreamOn() {
			// Bare cursor ID is absent from Go's fresh DB, so it belongs to the
			// pre-cutover Java log. Java's GET /events/api/events/{id} rejects
			// qits:system with 403, whereas GET /events/api/events accepts
			// qits:system and resolves the bare cursor itself. Every local Go
			// row was stored after cutover, so read local from the start and
			// forward the bare cursor to Java's list endpoint.
			localQuery.Cursor = nil
			bareRemoteCursor = true
		} else if isPreCutoverID(query.Cursor.ID, s.cutoverBefore) {
			// After Java qits-events is retired, durable consumers for rare
			// events (e.g. RepositoryRenamed, CertificateIssued) still hold
			// pre-cutover watermarks. Every row in Go's DB was stored after
			// cutover, so resume from the start of Go's DB instead of 400.
			localQuery.Cursor = nil
		} else {
			return Page{}, BadRequest("cursor names no event in the log: " + query.Cursor.ID)
		}
	}

	widened, err := s.widenProjectNames(ctx, localQuery)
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

	if !s.upstreamOn() {
		return makePage(localPage.events, localPage.more, stored), nil
	}

	// Merge in legacy Java results for the short migration window so no
	// durable subscription hangs waiting for events dispatched before cutover.
	rawQ := encodeUpstreamQuery(remoteQuery)
	remoteRes, uerr := s.upstream.ListEvents(ctx, rawQ)
	if uerr != nil {
		if bareRemoteCursor && errors.Is(uerr, upstream.ErrBadRequest) {
			return Page{}, BadRequest("cursor names no event in the log: " + query.Cursor.ID)
		}
		s.log.Warn("upstream listEvents failed; serving local page", "query", rawQ, "error", uerr)
		return makePage(localPage.events, localPage.more, stored), nil
	}

	remoteEvents := parseUpstreamList(remoteRes.Events)
	merged := mergeEvents(localPage.events, remoteEvents, query.Order)

	// Cut merged list to query.Limit and MaxPageBytes (always keeping >= 1 row).
	cut := make([]Event, 0, min(len(merged), query.Limit))
	var totalBytes int64
	for _, ev := range merged {
		sz := ev.PayloadSize()
		if len(cut) == query.Limit || (len(cut) > 0 && totalBytes+sz > MaxPageBytes) {
			break
		}
		cut = append(cut, ev)
		totalBytes += sz
	}
	more := localPage.more || (remoteRes.NextCursor != nil && *remoteRes.NextCursor != "") || len(merged) > len(cut)
	return makePage(cut, more, stored), nil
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
	ms := int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 | int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
	return time.UnixMilli(ms).UTC().Before(cutover)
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

func encodeUpstreamQuery(q Query) string {
	v := url.Values{}
	if len(q.Names) > 0 {
		v.Set("name", strings.Join(q.Names, ","))
	}
	if q.Since != nil {
		v.Set("since", FormatInstant(*q.Since))
	}
	if q.RawSearch != "" {
		v.Set("q", q.RawSearch)
	}
	for _, f := range q.AttrFilters {
		v.Add("attr", f.Key+"="+f.Value())
	}
	if q.Environment != "" {
		v.Set("environment", q.Environment)
	}
	if q.Cursor != nil {
		if q.Cursor.Resolved {
			v.Set("cursor", q.Cursor.Format())
		} else {
			v.Set("cursor", q.Cursor.ID)
		}
	}
	v.Set("order", q.Order.String())
	v.Set("limit", strconv.Itoa(q.Limit))
	return v.Encode()
}

func fromUpstream(u upstream.Event) (Event, error) {
	occ, err := ParseInstant(u.OccurredAt)
	if err != nil {
		return Event{}, err
	}
	crt, err := ParseInstant(u.CreatedAt)
	if err != nil {
		crt = occ
	}
	upd, err := ParseInstant(u.UpdatedAt)
	if err != nil {
		upd = crt
	}
	return Event{
		ID:            u.ID,
		Name:          u.Name,
		OccurredAt:    occ,
		Payload:       u.Payload,
		Description:   u.Description,
		ParentID:      u.ParentID,
		Environment:   u.Environment,
		Publisher:     u.Publisher,
		OriginTraceID: u.OriginTraceID,
		OnBehalfOf:    u.OnBehalfOf,
		Sender:        u.Sender,
		CreatedAt:     crt,
		UpdatedAt:     upd,
	}, nil
}

func parseUpstreamList(in []upstream.Event) []Event {
	out := make([]Event, 0, len(in))
	for _, u := range in {
		if ev, err := fromUpstream(u); err == nil {
			out = append(out, ev)
		}
	}
	return out
}

// mergeEvents deduplicates by id (local wins) and sorts in the requested total order.
func mergeEvents(local, remote []Event, order Order) []Event {
	seen := make(map[string]struct{}, len(local)+len(remote))
	out := make([]Event, 0, len(local)+len(remote))
	for _, e := range local {
		if _, ok := seen[e.ID]; !ok {
			seen[e.ID] = struct{}{}
			out = append(out, e)
		}
	}
	for _, e := range remote {
		if _, ok := seen[e.ID]; !ok {
			seen[e.ID] = struct{}{}
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		switch order {
		case OrderAsc:
			if !a.OccurredAt.Equal(b.OccurredAt) {
				return a.OccurredAt.Before(b.OccurredAt)
			}
			return a.ID < b.ID
		case OrderStored:
			if !a.CreatedAt.Equal(b.CreatedAt) {
				return a.CreatedAt.Before(b.CreatedAt)
			}
			return a.ID < b.ID
		default: // OrderDesc
			if !a.OccurredAt.Equal(b.OccurredAt) {
				return a.OccurredAt.After(b.OccurredAt)
			}
			return a.ID > b.ID
		}
	})
	return out
}
