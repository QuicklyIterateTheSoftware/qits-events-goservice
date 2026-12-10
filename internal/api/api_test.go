package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestAuthRolesContentLengthAndHealth(t *testing.T) {
	env := testkit.Start(t, testkit.Options{})

	// Health is anonymous.
	res, body := env.Request(t, "GET", "/events/q/health/ready", "", "")
	if res.StatusCode != 200 || !strings.Contains(body, "UP") {
		t.Fatalf("health ready: %d %s", res.StatusCode, body)
	}

	// API refuses anonymous.
	res, _ = env.Request(t, "GET", "/events/api/events", "", "")
	if res.StatusCode != 401 {
		t.Fatalf("anonymous list: got %d, want 401", res.StatusCode)
	}

	agentTok := env.Idp.Mint(t, []string{"qits:agent"}, map[string]any{"sub": "tok-agent-1"})
	adminTok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "user-1"})
	sysTok := env.Idp.Mint(t, []string{"qits:system"}, map[string]any{"sub": "dev-qits-ci"})

	// Agent cannot PUT (qits:system only) or POST (admin/desk only).
	id := uuid.NewString()
	putBody := `{"name":"BuildSuccessful","occurredAt":"2026-12-10T10:00:00Z","payload":"{}","publisher":"eu.wohlben.qits:qits-ci-service"}`
	res, _ = env.Request(t, "PUT", "/events/api/events/"+id, agentTok, putBody)
	if res.StatusCode != 403 {
		t.Fatalf("agent PUT: got %d, want 403", res.StatusCode)
	}
	res, _ = env.Request(t, "POST", "/events/api/events", agentTok, `{"name":"Manual","publisher":"pub"}`)
	if res.StatusCode != 403 {
		t.Fatalf("agent POST: got %d, want 403", res.StatusCode)
	}

	// System PUT -> 201 Created, stamps sender = dev-qits-ci.
	res, body = env.Request(t, "PUT", "/events/api/events/"+id, sysTok, putBody)
	if res.StatusCode != 201 {
		t.Fatalf("system PUT: got %d %s", res.StatusCode, body)
	}
	var pubResp struct {
		Event struct {
			ID     string  `json:"id"`
			Sender *string `json:"sender"`
		} `json:"event"`
	}
	if err := json.Unmarshal([]byte(body), &pubResp); err != nil {
		t.Fatal(err)
	}
	if pubResp.Event.Sender == nil || *pubResp.Event.Sender != "dev-qits-ci" {
		t.Fatalf("sender = %v, want dev-qits-ci", pubResp.Event.Sender)
	}

	// Agent GET list -> 200 with explicit Content-Length (qits-3649).
	res, body = env.Request(t, "GET", "/events/api/events?limit=10", agentTok, "")
	if res.StatusCode != 200 {
		t.Fatalf("agent GET list: got %d %s", res.StatusCode, body)
	}
	cl, err := strconv.Atoi(res.Header.Get("Content-Length"))
	if err != nil || cl != len(body) {
		t.Fatalf("Content-Length=%q does not match body len %d", res.Header.Get("Content-Length"), len(body))
	}

	// Admin POST & DELETE.
	res, body = env.Request(t, "POST", "/events/api/events", adminTok, `{"name":"Note","publisher":"ui"}`)
	if res.StatusCode != 200 {
		t.Fatalf("admin POST: %d %s", res.StatusCode, body)
	}
	res, _ = env.Request(t, "DELETE", "/events/api/events/"+id, adminTok, "")
	if res.StatusCode != 200 {
		t.Fatalf("admin DELETE: %d", res.StatusCode)
	}

	// OpenAPI served as YAML and JSON.
	res, body = env.Request(t, "GET", "/events/q/openapi", adminTok, "")
	if res.StatusCode != 200 || !strings.Contains(body, "openapi: 3.1.0") {
		t.Fatalf("openapi: %d", res.StatusCode)
	}
}

func TestWebSocketBearerSubprotocol(t *testing.T) {
	env := testkit.Start(t, testkit.Options{})
	tok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "browser-user"})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(env.URL, "http") + "/events/stream"
	conn, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{auth.WebSocketBearerMarker, tok},
		HTTPHeader:   http.Header{"Origin": []string{"https://landing.qits.example.test"}},
	})
	if err != nil {
		t.Fatalf("ws dial with qits.bearer failed: %v", err)
	}
	defer conn.CloseNow()
	if resp.Header.Get("Sec-WebSocket-Protocol") != auth.WebSocketBearerMarker {
		t.Fatalf("expected negotiated subprotocol %q, got %q", auth.WebSocketBearerMarker, resp.Header.Get("Sec-WebSocket-Protocol"))
	}
}
