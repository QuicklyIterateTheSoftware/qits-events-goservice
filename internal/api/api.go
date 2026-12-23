// Package api wires the HTTP, SSE and WebSocket routes of qits-events-goservice.
package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-events-goservice/docs"
	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/stream"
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
	// WebSocket lives outside docs/openapi.yml, matching EventStreamSocket.java.
	mux.Handle("GET /events/stream", h.roles(rolesReadAll...)(http.HandlerFunc(h.Hub.ServeWebSocket)))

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

// RegisterDocumented mounts only the routes declared in docs/openapi.yml,
// for contracts.CheckOpenAPI.
func (h Handler) RegisterDocumented(mux Mux) {
	mux.Handle("GET /events/api/events", h.roles(rolesReadAll...)(http.HandlerFunc(h.list)))
	mux.Handle("GET /events/api/events/names", h.roles(rolesRead...)(http.HandlerFunc(h.names)))
	mux.Handle("GET /events/api/events/{id}", h.roles(rolesRead...)(http.HandlerFunc(h.get)))
	mux.Handle("POST /events/api/events", h.roles(rolesWrite...)(http.HandlerFunc(h.create)))
	mux.Handle("PUT /events/api/events/{id}", h.roles(rolesPublish...)(http.HandlerFunc(h.publish)))
	mux.Handle("DELETE /events/api/events/{id}", h.roles(rolesWrite...)(http.HandlerFunc(h.delete)))
	mux.Handle("GET /events/api/stream", h.roles(rolesReadAll...)(http.HandlerFunc(h.Hub.ServeSSE)))
}

func (h Handler) roles(allowed ...string) func(http.Handler) http.Handler {
	return h.Validator.Middleware(allowed...)
}

func (h Handler) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

type listResponse struct {
	Events     []events.DTO `json:"events"`
	NextCursor *string      `json:"nextCursor"`
}

func (h Handler) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if parentID := q.Get("parentId"); strings.TrimSpace(parentID) != "" {
		children, err := h.Service.ListChildrenOf(r.Context(), parentID)
		if err != nil {
			h.writeError(w, r, "listChildrenOf", err)
			return
		}
		h.writePage(w, listResponse{Events: toDTOs(children), NextCursor: nil})
		return
	}

	parsed, err := events.ParseQuery(
		q.Get("name"),
		q.Get("since"),
		q.Get("q"),
		q.Get("cursor"),
		q.Get("limit"),
		q["attr"],
		q.Get("order"),
		q.Get("environment"),
	)
	if err != nil {
		h.writeError(w, r, "listEvents", err)
		return
	}
	page, err := h.Service.List(r.Context(), parsed)
	if err != nil {
		h.writeError(w, r, "listEvents", err)
		return
	}
	var next *string
	if page.NextCursor != nil {
		s := page.NextCursor.Format()
		next = &s
	}
	h.writePage(w, listResponse{Events: toDTOs(page.Events), NextCursor: next})
}

// writePage serializes the entire list response before writing headers and sets
// Content-Length explicitly so clients never receive a truncated 200 (qits-3649).
func (h Handler) writePage(w http.ResponseWriter, resp listResponse) {
	body, err := json.Marshal(resp)
	if err != nil {
		h.log().Error("could not serialize event page", "error", err)
		writeMessage(w, http.StatusInternalServerError, "the event page could not be serialized")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func (h Handler) names(w http.ResponseWriter, r *http.Request) {
	names, err := h.Service.Names(r.Context())
	if err != nil {
		h.writeError(w, r, "listEventNames", err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Names []string `json:"names"`
	}{Names: names})
}

func (h Handler) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ev, err := h.Service.Get(r.Context(), id)
	if err != nil {
		h.writeError(w, r, "getEvent", err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Event events.DTO `json:"event"`
	}{Event: ev.ToDTO()})
}

type createBody struct {
	Name        string  `json:"name"`
	OccurredAt  *string `json:"occurredAt"`
	Payload     *string `json:"payload"`
	Description *string `json:"description"`
	ParentID    *string `json:"parentId"`
	Environment *string `json:"environment"`
	Publisher   string  `json:"publisher"`
}

func (h Handler) create(w http.ResponseWriter, r *http.Request) {
	var body createBody
	if err := decodeJSON(r, &body); err != nil {
		writeMessage(w, http.StatusBadRequest, err.Error())
		return
	}
	var occurredAt *time.Time
	if body.OccurredAt != nil && strings.TrimSpace(*body.OccurredAt) != "" {
		t, err := events.ParseInstant(*body.OccurredAt)
		if err != nil {
			writeMessage(w, http.StatusBadRequest, "occurredAt must be an ISO-8601 instant")
			return
		}
		occurredAt = &t
	}
	ev, err := h.Service.Create(r.Context(), events.CreateInput{
		Name:        body.Name,
		OccurredAt:  occurredAt,
		Payload:     body.Payload,
		Description: body.Description,
		ParentID:    body.ParentID,
		Environment: body.Environment,
		Publisher:   body.Publisher,
		Sender:      callerSubject(r),
	})
	if err != nil {
		h.writeError(w, r, "createEvent", err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Event events.DTO `json:"event"`
	}{Event: ev.ToDTO()})
}

type publishBody struct {
	Name          string  `json:"name"`
	OccurredAt    *string `json:"occurredAt"`
	Payload       *string `json:"payload"`
	Description   *string `json:"description"`
	ParentID      *string `json:"parentId"`
	Environment   *string `json:"environment"`
	Publisher     string  `json:"publisher"`
	OriginTraceID *string `json:"originTraceId"`
	OnBehalfOf    *string `json:"onBehalfOf"`
}

func (h Handler) publish(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var body publishBody
	if err := decodeJSON(r, &body); err != nil {
		writeMessage(w, http.StatusBadRequest, err.Error())
		return
	}
	var occurredAt *time.Time
	if body.OccurredAt != nil && strings.TrimSpace(*body.OccurredAt) != "" {
		t, err := events.ParseInstant(*body.OccurredAt)
		if err != nil {
			writeMessage(w, http.StatusBadRequest, "occurredAt must be an ISO-8601 instant")
			return
		}
		occurredAt = &t
	}
	res, err := h.Service.Publish(r.Context(), events.PublishInput{
		ID:            id,
		Name:          body.Name,
		OccurredAt:    occurredAt,
		Payload:       body.Payload,
		Description:   body.Description,
		ParentID:      body.ParentID,
		Environment:   body.Environment,
		Publisher:     body.Publisher,
		OriginTraceID: body.OriginTraceID,
		OnBehalfOf:    body.OnBehalfOf,
		Sender:        callerSubject(r),
	})
	if err != nil {
		h.writeError(w, r, "publishEvent", err)
		return
	}
	status := http.StatusOK
	if res.Outcome == events.OutcomeCreated {
		status = http.StatusCreated
	}
	writeJSON(w, status, struct {
		Event events.DTO `json:"event"`
	}{Event: res.Event.ToDTO()})
}

func (h Handler) delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := h.Service.Delete(r.Context(), id); err != nil {
		h.writeError(w, r, "deleteEvent", err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Success bool `json:"success"`
	}{Success: true})
}

func callerSubject(r *http.Request) string {
	if c := auth.ClaimsFrom(r.Context()); c != nil {
		return c.Subject
	}
	return ""
}

func toDTOs(evs []events.Event) []events.DTO {
	out := make([]events.DTO, len(evs))
	for i, e := range evs {
		out[i] = e.ToDTO()
	}
	return out
}

func decodeJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, config.DefaultMaxBodyBytes+1))
	if err != nil {
		return errors.New("could not read request body")
	}
	if int64(len(raw)) > config.DefaultMaxBodyBytes {
		return errors.New("request body too large")
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return errors.New("request body is required")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return errors.New("invalid JSON request body")
	}
	return nil
}

func (h Handler) writeError(w http.ResponseWriter, r *http.Request, op string, err error) {
	var dom *events.Error
	if errors.As(err, &dom) {
		msg := dom.Message
		if strings.TrimSpace(msg) == "" {
			msg = http.StatusText(dom.Status)
		}
		writeMessage(w, dom.Status, msg)
		return
	}
	level := slog.LevelError
	if httpx.CallerGone(r, err) {
		level = slog.LevelDebug // the caller left; nothing is wrong here (qits-4800)
	}
	h.log().Log(r.Context(), level, "request failed", "operation", op, "error", err)
	writeMessage(w, http.StatusInternalServerError, "Internal Server Error")
}

func writeMessage(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"message": msg})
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
