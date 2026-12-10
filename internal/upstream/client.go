// Package upstream is the temporary cutover read-merge client to the Java
// qits-events-service (qits-3707).
//
// During the short migration period (~15-30 minutes after cutover) reads merge
// local Postgres results with the Java service so in-flight durable consumers
// and waits never stall on events dispatched right before cutover. Once the
// window passes, set QITS_EVENTS_JAVA_ORIGIN=off and remove this package.
package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// ErrOff is returned when no legacy upstream is configured.
var ErrOff = errors.New("upstream: disabled")

// ErrBadRequest is returned when the legacy Java service answers HTTP 400
// (e.g., a bare stored-order cursor ID that does not exist in Java either).
var ErrBadRequest = errors.New("upstream: bad request")

// Event mirrors the JSON shape of qits-events-service's EventDto.
type Event struct {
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

// ListResult is the parsed response of GET /events/api/events.
type ListResult struct {
	Events     []Event `json:"events"`
	NextCursor *string `json:"nextCursor"`
}

// Options configures Client.
type Options struct {
	// Origin is the Java qits-events base origin (e.g. http://dev-qits-events:8080).
	// Empty disables the client.
	Origin string
	// Tokens supplies the service's own qits:system bearer.
	Tokens httpx.TokenSource
	// Timeout bounds each upstream HTTP call (default 5s).
	Timeout time.Duration
	// Log receives warnings when upstream calls fail.
	Log *slog.Logger
}

// Client reads from the Java qits-events-service during the migration window.
// A nil Client or one with an empty Origin reports Enabled() == false.
type Client struct {
	origin string
	http   *http.Client
	log    *slog.Logger
}

// New builds a Client. An empty Origin returns a disabled (non-nil) client.
func New(o Options) (*Client, error) {
	origin := strings.TrimRight(strings.TrimSpace(o.Origin), "/")
	if origin == "" {
		return &Client{}, nil
	}
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("upstream: invalid origin %q", o.Origin)
	}
	timeout := o.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	transport := &httpx.Transport{
		Tokens:       o.Tokens,
		AllowedHosts: []string{origin},
	}
	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	return &Client{
		origin: origin,
		http:   &http.Client{Transport: transport, Timeout: timeout},
		log:    log,
	}, nil
}

// Enabled reports whether the legacy Java upstream is active.
func (c *Client) Enabled() bool {
	return c != nil && c.origin != ""
}

// GetEvent fetches GET /events/api/events/{id} from the Java service.
// Returns (nil, false, nil) on 404.
func (c *Client) GetEvent(ctx context.Context, id string) (*Event, bool, error) {
	if !c.Enabled() {
		return nil, false, ErrOff
	}
	body, status, err := c.get(ctx, "/events/api/events/"+url.PathEscape(id))
	if err != nil {
		return nil, false, err
	}
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if status != http.StatusOK {
		return nil, false, fmt.Errorf("upstream getEvent %s: HTTP %d", id, status)
	}
	var env struct {
		Event *Event `json:"event"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, false, fmt.Errorf("upstream getEvent %s: decode: %w", id, err)
	}
	if env.Event == nil {
		return nil, false, nil
	}
	return env.Event, true, nil
}

// ListEvents fetches GET /events/api/events?<rawQuery> from the Java service.
func (c *Client) ListEvents(ctx context.Context, rawQuery string) (ListResult, error) {
	if !c.Enabled() {
		return ListResult{}, ErrOff
	}
	path := "/events/api/events"
	if rawQuery != "" {
		path += "?" + rawQuery
	}
	body, status, err := c.get(ctx, path)
	if err != nil {
		return ListResult{}, err
	}
	if status == http.StatusBadRequest {
		return ListResult{}, ErrBadRequest
	}
	if status != http.StatusOK {
		return ListResult{}, fmt.Errorf("upstream listEvents: HTTP %d", status)
	}
	var out ListResult
	if err := json.Unmarshal(body, &out); err != nil {
		return ListResult{}, fmt.Errorf("upstream listEvents: decode: %w", err)
	}
	return out, nil
}

// ListNames fetches GET /events/api/events/names from the Java service.
func (c *Client) ListNames(ctx context.Context) ([]string, error) {
	if !c.Enabled() {
		return nil, ErrOff
	}
	body, status, err := c.get(ctx, "/events/api/events/names")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("upstream listEventNames: HTTP %d", status)
	}
	var out struct {
		Names []string `json:"names"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("upstream listEventNames: decode: %w", err)
	}
	return out.Names, nil
}

// maxResponseBytes caps how much an upstream response may read (16 MiB).
const maxResponseBytes = 16 << 20

// get is the single outbound call site to the Java qits-events-service,
// covered by the upstream consumer pact.
func (c *Client) get(ctx context.Context, pathAndQuery string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.origin+pathAndQuery, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if int64(len(body)) > maxResponseBytes {
		return nil, resp.StatusCode, fmt.Errorf("upstream response exceeded %d bytes", maxResponseBytes)
	}
	return body, resp.StatusCode, nil
}
