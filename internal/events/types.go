// Package events implements the event log domain: validation, persistence,
// budgeted paging, ProjectChanged slug widening, idempotent publishing and
// temporary legacy read-merge during the Java -> Go cutover (qits-3707).
package events

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultLimit   = 200
	MaxLimit       = 500
	MaxPageBytes   = int64(1024 * 1024) // 1 MiB of payload + description per page (qits-3599)
	MaxAttrFilters = 8
)

// Error is a domain error mapped to an HTTP status and {"message": ...}.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return e.Message }

func BadRequest(msg string) *Error { return &Error{Status: http.StatusBadRequest, Message: msg} }
func Forbidden(msg string) *Error  { return &Error{Status: http.StatusForbidden, Message: msg} }
func NotFound(msg string) *Error   { return &Error{Status: http.StatusNotFound, Message: msg} }

// FormatInstant matches Java's Instant.toString(): UTC ISO-8601 with 0, 3, 6,
// or 9 fractional digits so cursors and JSON timestamps match qits-events-service
// byte for byte.
func FormatInstant(t time.Time) string {
	u := t.UTC()
	ns := u.Nanosecond()
	base := u.Format("2006-01-02T15:04:05")
	switch {
	case ns == 0:
		return base + "Z"
	case ns%1_000_000 == 0:
		return fmt.Sprintf("%s.%03dZ", base, ns/1_000_000)
	case ns%1_000 == 0:
		return fmt.Sprintf("%s.%06dZ", base, ns/1_000)
	default:
		return fmt.Sprintf("%s.%09dZ", base, ns)
	}
}

// ParseInstant parses an ISO-8601 instant (RFC3339 / RFC3339Nano) and truncates
// it to microseconds (matching Postgres timestamp(6) and Java's atStoredPrecision).
func ParseInstant(raw string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw))
	if err != nil {
		return time.Time{}, err
	}
	return AtStoredPrecision(t), nil
}

// AtStoredPrecision truncates t to UTC microseconds, matching timestamp(6).
func AtStoredPrecision(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

// Event is one stored row in the event log.
type Event struct {
	ID            string
	Name          string
	OccurredAt    time.Time
	Payload       *string
	Description   *string
	ParentID      *string
	Environment   *string
	Publisher     *string
	OriginTraceID *string
	OnBehalfOf    *string
	Sender        *string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// DTO is the wire JSON representation of Event (matching Java's EventDto, with
// every key always emitted and null when absent).
type DTO struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	OccurredAt    string  `json:"occurredAt"`
	Payload       *string `json:"payload"`
	Description   *string `json:"description"`
	ParentID      *string `json:"parentId"`
	Environment   *string `json:"environment"`
	CreatedAt     string  `json:"createdAt"`
	UpdatedAt     string  `json:"updatedAt"`
	Publisher     *string `json:"publisher"`
	OriginTraceID *string `json:"originTraceId"`
	OnBehalfOf    *string `json:"onBehalfOf"`
	Sender        *string `json:"sender"`
}

// ToDTO converts an Event into its JSON wire shape.
func (e Event) ToDTO() DTO {
	return DTO{
		ID:            e.ID,
		Name:          e.Name,
		OccurredAt:    FormatInstant(e.OccurredAt),
		Payload:       e.Payload,
		Description:   e.Description,
		ParentID:      e.ParentID,
		Environment:   e.Environment,
		CreatedAt:     FormatInstant(e.CreatedAt),
		UpdatedAt:     FormatInstant(e.UpdatedAt),
		Publisher:     e.Publisher,
		OriginTraceID: e.OriginTraceID,
		OnBehalfOf:    e.OnBehalfOf,
		Sender:        e.Sender,
	}
}

// Created is the live stream frame pushed on /events/stream and
// /events/api/stream (matching Java's EventCreated — no createdAt/updatedAt).
type Created struct {
	ID            string  `json:"id"`
	Name          string  `json:"name"`
	OccurredAt    string  `json:"occurredAt"`
	Payload       *string `json:"payload"`
	Description   *string `json:"description"`
	ParentID      *string `json:"parentId"`
	Environment   *string `json:"environment"`
	Publisher     *string `json:"publisher"`
	OriginTraceID *string `json:"originTraceId"`
	OnBehalfOf    *string `json:"onBehalfOf"`
	Sender        *string `json:"sender"`
}

// ToCreated builds the live stream frame for a newly committed Event.
func (e Event) ToCreated() Created {
	return Created{
		ID:            e.ID,
		Name:          e.Name,
		OccurredAt:    FormatInstant(e.OccurredAt),
		Payload:       e.Payload,
		Description:   e.Description,
		ParentID:      e.ParentID,
		Environment:   e.Environment,
		Publisher:     e.Publisher,
		OriginTraceID: e.OriginTraceID,
		OnBehalfOf:    e.OnBehalfOf,
		Sender:        e.Sender,
	}
}

// PublishOutcome tells the HTTP handler whether to answer 201 or 200.
type PublishOutcome int

const (
	OutcomeCreated PublishOutcome = iota
	OutcomeReplayed
)

// Published is the result of Service.Publish.
type Published struct {
	Event   Event
	Outcome PublishOutcome
}

// Order is the direction and axis of a paged log query.
type Order int

const (
	OrderDesc Order = iota
	OrderAsc
	OrderStored
)

func (o Order) String() string {
	switch o {
	case OrderAsc:
		return "asc"
	case OrderStored:
		return "stored"
	default:
		return "desc"
	}
}

// ParseOrder parses ?order=. Blank is DESC.
func ParseOrder(raw string) (Order, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "desc":
		return OrderDesc, nil
	case "asc":
		return OrderAsc, nil
	case "stored":
		return OrderStored, nil
	default:
		return OrderDesc, BadRequest("order must be asc, desc or stored")
	}
}

// Cursor names the last row of the previous page: (<instant>,<id>), or a bare
// event id in OrderStored (Resolved == false until resolved against the log).
type Cursor struct {
	At       time.Time
	ID       string
	Resolved bool
}

// Format returns "<instant>,<id>".
func (c Cursor) Format() string {
	return FormatInstant(c.At) + "," + c.ID
}

// ParseCursor parses ?cursor= for DESC/ASC orders.
func ParseCursor(raw string) (*Cursor, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	comma := strings.IndexByte(raw, ',')
	if comma < 0 {
		return nil, BadRequest("cursor must be <occurredAt>,<id> — the last row of the page")
	}
	at, err := ParseInstant(raw[:comma])
	if err != nil {
		return nil, BadRequest("cursor's occurredAt must be an ISO-8601 instant")
	}
	rowID := strings.TrimSpace(raw[comma+1:])
	if rowID == "" {
		return nil, BadRequest("cursor must name the id of the last row of the page")
	}
	return &Cursor{At: at, ID: rowID, Resolved: true}, nil
}

// ParseStoredCursor parses ?cursor= for OrderStored: either "<createdAt>,<id>"
// or a bare event id.
func ParseStoredCursor(raw string) (*Cursor, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	if strings.ContainsRune(raw, ',') {
		return ParseCursor(raw)
	}
	return &Cursor{ID: strings.TrimSpace(raw), Resolved: false}, nil
}

// AttrFilter is one ?attr=<key>=<value> filter (possibly widened by ProjectNames).
type AttrFilter struct {
	Key    string
	Values []string
}

func (f AttrFilter) IsKey(k string) bool {
	return strings.EqualFold(f.Key, k)
}

func (f AttrFilter) Value() string {
	if len(f.Values) == 0 {
		return ""
	}
	return f.Values[0]
}

// OrAnyOf returns a copy accepting any of names in addition to f.Values.
func (f AttrFilter) OrAnyOf(names []string) AttrFilter {
	seen := make(map[string]struct{}, len(f.Values)+len(names))
	out := make([]string, 0, len(f.Values)+len(names))
	for _, v := range f.Values {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			out = append(out, v)
		}
	}
	for _, n := range names {
		if _, ok := seen[n]; !ok {
			seen[n] = struct{}{}
			out = append(out, n)
		}
	}
	return AttrFilter{Key: f.Key, Values: out}
}

// Patterns builds distinct SQL lower(payload) LIKE patterns with '!' escape.
func (f AttrFilter) Patterns() []string {
	ek := EscapeForLike(f.Key)
	seen := make(map[string]struct{}, len(f.Values))
	out := make([]string, 0, len(f.Values))
	for _, v := range f.Values {
		p := `%"` + ek + `":"` + EscapeForLike(v) + `"%`
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			out = append(out, p)
		}
	}
	return out
}

// EscapeForLike lower-cases raw and escapes !, %, _ for SQL LIKE ... ESCAPE '!'.
func EscapeForLike(raw string) string {
	s := strings.ToLower(raw)
	s = strings.ReplaceAll(s, "!", "!!")
	s = strings.ReplaceAll(s, "%", "!%")
	s = strings.ReplaceAll(s, "_", "!_")
	return s
}

// Query is a parsed GET /events/api/events reading of the log.
type Query struct {
	Names       []string
	Since       *time.Time
	Search      string // already wrapped in %...% with ! escaping, or ""
	RawSearch   string
	AttrFilters []AttrFilter
	Environment string
	Cursor      *Cursor
	Order       Order
	Limit       int
}

// Page is one page of events and an optional next cursor.
type Page struct {
	Events     []Event
	NextCursor *Cursor
}

// ParseQuery parses raw query strings matching EventQuery.of in Java.
func ParseQuery(name, since, q, cursor, limit string, attrs []string, order, environment string) (Query, error) {
	dir, err := ParseOrder(order)
	if err != nil {
		return Query{}, err
	}
	var names []string
	if strings.TrimSpace(name) != "" {
		for _, part := range strings.Split(name, ",") {
			if t := strings.TrimSpace(part); t != "" {
				names = append(names, t)
			}
		}
	}
	var sinceTime *time.Time
	if strings.TrimSpace(since) != "" {
		t, err := ParseInstant(since)
		if err != nil {
			return Query{}, BadRequest("since must be an ISO-8601 instant")
		}
		sinceTime = &t
	}
	var search string
	rawSearch := strings.TrimSpace(q)
	if rawSearch != "" {
		search = "%" + EscapeForLike(rawSearch) + "%"
	}
	env := strings.TrimSpace(environment)
	if env != "" {
		if err := RequireEnvironmentIfPresent(&env, "environment"); err != nil {
			return Query{}, err
		}
	}
	var filters []AttrFilter
	for _, each := range attrs {
		if strings.TrimSpace(each) == "" {
			continue
		}
		sep := strings.IndexByte(each, '=')
		key := ""
		if sep >= 0 {
			key = strings.TrimSpace(each[:sep])
		}
		if sep < 0 || key == "" {
			return Query{}, BadRequest("attr must be key=value: " + each)
		}
		filters = append(filters, AttrFilter{Key: key, Values: []string{strings.TrimSpace(each[sep+1:])}})
	}
	if len(filters) > MaxAttrFilters {
		return Query{}, BadRequest(fmt.Sprintf("attr accepts at most %d filters", MaxAttrFilters))
	}
	var cur *Cursor
	if dir == OrderStored {
		cur, err = ParseStoredCursor(cursor)
	} else {
		cur, err = ParseCursor(cursor)
	}
	if err != nil {
		return Query{}, err
	}
	lim := DefaultLimit
	if strings.TrimSpace(limit) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(limit))
		if err != nil {
			return Query{}, BadRequest("limit must be a whole number")
		}
		if n < 1 {
			return Query{}, BadRequest("limit must be at least 1")
		}
		if n > MaxLimit {
			n = MaxLimit
		}
		lim = n
	}
	return Query{
		Names:       names,
		Since:       sinceTime,
		Search:      search,
		RawSearch:   rawSearch,
		AttrFilters: filters,
		Environment: env,
		Cursor:      cur,
		Order:       dir,
		Limit:       lim,
	}, nil
}

// PayloadSize returns the UTF-8 byte length of payload + description, matching
// Postgres octet_length(coalesce(payload,'')) + octet_length(coalesce(description,'')).
func (e Event) PayloadSize() int64 {
	var n int64
	if e.Payload != nil {
		n += int64(len(*e.Payload))
	}
	if e.Description != nil {
		n += int64(len(*e.Description))
	}
	return n
}
