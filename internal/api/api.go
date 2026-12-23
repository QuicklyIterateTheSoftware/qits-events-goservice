// Package api wires the HTTP, SSE and WebSocket routes of qits-events-goservice.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-events-goservice/docs"
	"qits.wohlben.eu/qits-events-goservice/internal/apigen"
	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/stream"
	"qits.wohlben.eu/qits-integrations-golib/apicall"
	"qits.wohlben.eu/qits-integrations-golib/apidocs"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// Mux is the subset of *http.ServeMux accepted by both Register and
// contracts.CheckOpenAPI.
type Mux interface {
	Handle(pattern string, handler http.Handler)
}

// Role sets matching EventController, EventStreamResource and EventStreamSocket.
// Note: auth.Validator.Middleware always admits qits:system as well (owner ruling qits-3092).
const (
	roleAdmin      = auth.RoleAdmin
	roleAdminAgent = "qits:admin-agent"
	roleDeskAdmin  = "qits:desk-admin"
	roleDesk       = "qits:desk"
	roleSystem     = auth.RoleSystem
	roleAgent      = auth.RoleAgent
)

var (
	rolesReadAll = []string{roleAdmin, roleAdminAgent, roleDeskAdmin, roleDesk, roleSystem, roleAgent}
	rolesRead    = []string{roleAdmin, roleAdminAgent, roleDeskAdmin, roleDesk, roleAgent}
	rolesWrite   = []string{roleAdmin, roleAdminAgent, roleDeskAdmin, roleDesk}
	rolesPublish = []string{roleSystem}
)

// Handler holds the dependencies of the HTTP boundary.
type Handler struct {
	Service   *events.Service
	Hub       *stream.Hub
	Validator *auth.Validator
	Probes    *health.Registry
	Log       *slog.Logger
}

// New builds the full HTTP handler behind the direct-ingress gate.
func New(h Handler) http.Handler {
	mux := http.NewServeMux()
	h.Register(mux)
	return httpx.Middleware(mux)
}

// Register mounts every API, stream, health and OpenAPI route onto mux.
func (h Handler) Register(mux Mux) {
	h.RegisterDocumented(mux)

	q := http.NewServeMux()
	if h.Probes != nil {
		h.Probes.Register(q)
	}
	q.Handle("GET /q/openapi", apidocs.Handler(docs.OpenAPI))
	q.HandleFunc("GET /q/health/started", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, health.Response{Status: health.Up, Checks: []health.CheckResult{}})
	})
	mux.Handle("/events/q/", http.StripPrefix("/events", q))
}

// RegisterDocumented mounts the operations of docs/openapi.yml.
func (h Handler) RegisterDocumented(mux Mux) {
	gate := apicall.Roles(h.Validator.Middleware, roles)
	apigen.RegisterEventController(mux, h, func(op apicall.Operation, next http.Handler) http.Handler {
		return gate(op, withLength(next))
	}, h.failed, wire)
	// The streams go past withLength: they flush and take the connection over.
	apigen.RegisterEventStreamResource(mux, h, gate, h.failed, wire)
}

// wire is how callers know this service: an answer ends with its JSON.
var wire = apicall.Options{NoNewline: true}

var roles = map[apicall.Operation][]string{
	apigen.OpListEvents:         rolesReadAll,
	apigen.OpListEventNames:     rolesRead,
	apigen.OpGetEvent:           rolesRead,
	apigen.OpCreateEvent:        rolesWrite,
	apigen.OpPublishEvent:       rolesPublish,
	apigen.OpDeleteEvent:        rolesWrite,
	apigen.OpStreamEvents:       rolesReadAll,
	apigen.OpStreamEventsSocket: rolesReadAll,
}

// withLength sends every answer of next with its Content-Length, so a client never takes a
// page that was cut off for a whole one (qits-3649). net/http states it for small ones only.
// next writes its answer in one piece, as apicall does.
func withLength(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&measured{ResponseWriter: w}, r)
	})
}

type measured struct {
	http.ResponseWriter
	status int
}

func (m *measured) WriteHeader(status int) { m.status = status }

func (m *measured) Write(body []byte) (int, error) {
	m.Header().Set("Content-Length", strconv.Itoa(len(body)))
	m.ResponseWriter.WriteHeader(m.status)
	return m.ResponseWriter.Write(body)
}

func (h Handler) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

// ListEvents is one page of the log, or the effects of one event.
func (h Handler) ListEvents(ctx context.Context, call apigen.ListEventsCall) (none apigen.ListEventsAnswer, _ error) {
	if parentID := call.ParentID(); strings.TrimSpace(parentID) != "" {
		children, err := h.Service.ListChildrenOf(ctx, parentID)
		if err != nil {
			return none, err
		}
		return apigen.ListEvents200(apigen.Response2{Events: toDTOs(children)}), nil
	}
	parsed, err := events.ParseQuery(call.Name(), call.Since(), call.Q(), call.Cursor(), call.Limit(), call.Attr(), call.Order(), call.Environment())
	var page events.Page
	if err == nil {
		page, err = h.Service.List(ctx, parsed)
	}
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.ListEvents400(m), nil
	}
	if err != nil {
		return none, err
	}
	var next *string
	if page.NextCursor != nil {
		s := page.NextCursor.Format()
		next = &s
	}
	return apigen.ListEvents200(apigen.Response2{Events: toDTOs(page.Events), NextCursor: next}), nil
}

// ListEventNames is the name of every event in the log.
func (h Handler) ListEventNames(ctx context.Context, _ apigen.ListEventNamesCall) (none apigen.ListEventNamesAnswer, _ error) {
	names, err := h.Service.Names(ctx)
	if err != nil {
		return none, err
	}
	return apigen.ListEventNames200(apigen.Response1{Names: names}), nil
}

// GetEvent is one event.
func (h Handler) GetEvent(ctx context.Context, call apigen.GetEventCall) (none apigen.GetEventAnswer, _ error) {
	ev, err := h.Service.Get(ctx, call.ID())
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.GetEvent404(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.GetEvent200(apigen.Response3{Event: ev.ToDTO()}), nil
}

// CreateEvent records an event by hand.
func (h Handler) CreateEvent(ctx context.Context, call apigen.CreateEventCall) (none apigen.CreateEventAnswer, _ error) {
	body, err := call.Body(config.DefaultMaxBodyBytes)
	if err != nil {
		return apigen.CreateEvent400(unreadable(err)), nil
	}
	occurredAt, err := instantOf(body.OccurredAt)
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.CreateEvent400(m), nil
	}
	ev, err := h.Service.Create(ctx, events.CreateInput{
		Name:        body.Name,
		OccurredAt:  occurredAt,
		Payload:     body.Payload,
		Description: body.Description,
		ParentID:    body.ParentID,
		Environment: body.Environment,
		Publisher:   body.Publisher,
		Sender:      callerSubject(ctx),
	})
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.CreateEvent400(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.CreateEvent200(apigen.Response5{Event: ev.ToDTO()}), nil
}

// PublishEvent records a service's event, once however often it is sent.
func (h Handler) PublishEvent(ctx context.Context, call apigen.PublishEventCall) (none apigen.PublishEventAnswer, _ error) {
	body, err := call.Body(config.DefaultMaxBodyBytes)
	if err != nil {
		return apigen.PublishEvent400(unreadable(err)), nil
	}
	occurredAt, err := instantOf(body.OccurredAt)
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.PublishEvent400(m), nil
	}
	res, err := h.Service.Publish(ctx, events.PublishInput{
		ID:            call.ID(),
		Name:          body.Name,
		OccurredAt:    occurredAt,
		Payload:       body.Payload,
		Description:   body.Description,
		ParentID:      body.ParentID,
		Environment:   body.Environment,
		Publisher:     body.Publisher,
		OriginTraceID: body.OriginTraceID,
		OnBehalfOf:    body.OnBehalfOf,
		Sender:        callerSubject(ctx),
	})
	if m, ok := refused(err, http.StatusBadRequest); ok {
		return apigen.PublishEvent400(m), nil
	}
	if m, ok := refused(err, http.StatusForbidden); ok {
		return apigen.PublishEvent403(m), nil
	}
	if err != nil {
		return none, err
	}
	answer := apigen.Response{Event: res.Event.ToDTO()}
	if res.Outcome == events.OutcomeCreated {
		return apigen.PublishEvent201(answer), nil
	}
	return apigen.PublishEvent200(answer), nil
}

// DeleteEvent removes one event.
func (h Handler) DeleteEvent(ctx context.Context, call apigen.DeleteEventCall) (none apigen.DeleteEventAnswer, _ error) {
	err := h.Service.Delete(ctx, call.ID())
	if m, ok := refused(err, http.StatusNotFound); ok {
		return apigen.DeleteEvent404(m), nil
	}
	if err != nil {
		return none, err
	}
	return apigen.DeleteEvent200(apigen.Response4{Success: true}), nil
}

// StreamEvents is raw: Server-Sent Events.
func (h Handler) StreamEvents(w http.ResponseWriter, r *http.Request) { h.Hub.ServeSSE(w, r) }

// StreamEventsSocket is raw: a WebSocket.
func (h Handler) StreamEventsSocket(w http.ResponseWriter, r *http.Request) {
	h.Hub.ServeWebSocket(w, r)
}

func callerSubject(ctx context.Context) string {
	if c := auth.ClaimsFrom(ctx); c != nil {
		return c.Subject
	}
	return ""
}

func toDTOs(evs []events.Event) []apigen.EventDto {
	out := make([]apigen.EventDto, len(evs))
	for i, e := range evs {
		out[i] = e.ToDTO()
	}
	return out
}

const notJSON = "invalid JSON request body"

// unreadable says why a body could not be read.
func unreadable(err error) apigen.ErrorMessage {
	switch {
	case errors.Is(err, io.EOF):
		return apigen.ErrorMessage{Message: "request body is required"}
	case errors.As(err, new(*http.MaxBytesError)):
		return apigen.ErrorMessage{Message: "request body too large"}
	case errors.As(err, new(*json.SyntaxError)), errors.As(err, new(*json.UnmarshalTypeError)):
		return apigen.ErrorMessage{Message: notJSON}
	}
	return apigen.ErrorMessage{Message: "could not read request body"}
}

// instantOf is the time a body gives, nil for none and for a blank one.
func instantOf(raw apigen.Instant) (*time.Time, error) {
	var text string
	if len(raw) > 0 && json.Unmarshal(raw, &text) != nil {
		return nil, events.BadRequest(notJSON)
	}
	if strings.TrimSpace(text) == "" {
		return nil, nil
	}
	t, err := events.ParseInstant(text)
	if err != nil {
		return nil, events.BadRequest("occurredAt must be an ISO-8601 instant")
	}
	return &t, nil
}

// refused is what a domain refusal of the status says; false for any other error.
func refused(err error, status int) (apigen.ErrorMessage, bool) {
	var dom *events.Error
	if !errors.As(err, &dom) || dom.Status != status {
		return apigen.ErrorMessage{}, false
	}
	if strings.TrimSpace(dom.Message) == "" {
		return apigen.ErrorMessage{Message: http.StatusText(dom.Status)}, true
	}
	return apigen.ErrorMessage{Message: dom.Message}, true
}

// failed is the body of a 500.
func (h Handler) failed(r *http.Request, err error) any {
	level := slog.LevelError
	if httpx.CallerGone(r, err) {
		level = slog.LevelDebug // the caller left; nothing is wrong here (qits-4800)
	}
	h.log().Log(r.Context(), level, "request failed", "operation", r.Pattern, "error", err)
	return apigen.ErrorMessage{Message: "Internal Server Error"}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, `{"message":"Internal Server Error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
