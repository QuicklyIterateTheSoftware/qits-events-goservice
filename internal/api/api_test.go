package api_test

import (
	"context"
	"encoding/json"
	"fmt"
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
	putBody := `{"name":"BuildSuccessful","occurredAt":"2026-12-10T10:00:00Z","payload":"{}","publisher":"eu.wohlben.qits:qits-ci-service","keep":"30d"}`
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
	res, body = env.Request(t, "POST", "/events/api/events", adminTok, `{"name":"Note","publisher":"ui","keep":"30d"}`)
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

func TestAllRoutesAndErrorResponses(t *testing.T) {
	env := testkit.Start(t, testkit.Options{})
	adminTok := env.Idp.Mint(t, []string{"qits:admin"}, map[string]any{"sub": "alice"})
	sysTok := env.Idp.Mint(t, []string{"qits:system"}, map[string]any{"sub": "dev-ci"})
	otherSysTok := env.Idp.Mint(t, []string{"qits:system"}, map[string]any{"sub": "dev-other"})

	// Health started probe.
	res, body := env.Request(t, "GET", "/events/q/health/started", "", "")
	if res.StatusCode != 200 || !strings.Contains(body, "UP") {
		t.Fatalf("health started: %d %s", res.StatusCode, body)
	}

	// Create parent + child via POST, including bad JSON / empty body / bad occurredAt / validation 400.
	for _, bad := range []string{"", "{bad", `{"name":"X","occurredAt":"not-a-date","publisher":"p","keep":"30d"}`, `{"name":"","publisher":"p","keep":"30d"}`} {
		res, _ = env.Request(t, "POST", "/events/api/events", adminTok, bad)
		if res.StatusCode != 400 {
			t.Fatalf("POST %q got %d, want 400", bad, res.StatusCode)
		}
	}
	res, body = env.Request(t, "POST", "/events/api/events", adminTok, `{"name":"RootEvent","occurredAt":"2026-12-10T10:00:00Z","publisher":"ui","keep":"30d"}`)
	if res.StatusCode != 200 {
		t.Fatalf("POST root: %d %s", res.StatusCode, body)
	}
	var rootResp struct {
		Event struct {
			ID string `json:"id"`
		} `json:"event"`
	}
	_ = json.Unmarshal([]byte(body), &rootResp)

	res, body = env.Request(t, "POST", "/events/api/events", adminTok, `{"name":"ChildEvent","parentId":"`+rootResp.Event.ID+`","publisher":"ui","keep":"30d"}`)
	if res.StatusCode != 200 {
		t.Fatalf("POST child: %d %s", res.StatusCode, body)
	}

	// GET /events/api/events/names -> both names.
	res, body = env.Request(t, "GET", "/events/api/events/names", adminTok, "")
	if res.StatusCode != 200 || !strings.Contains(body, "ChildEvent") || !strings.Contains(body, "RootEvent") {
		t.Fatalf("GET names: %d %s", res.StatusCode, body)
	}

	// GET /events/api/events?parentId=... -> returns child.
	res, body = env.Request(t, "GET", "/events/api/events?parentId="+rootResp.Event.ID, adminTok, "")
	if res.StatusCode != 200 || !strings.Contains(body, "ChildEvent") {
		t.Fatalf("GET parentId: %d %s", res.StatusCode, body)
	}

	// GET /events/api/events?limit=1 -> nextCursor populated!
	res, body = env.Request(t, "GET", "/events/api/events?limit=1", adminTok, "")
	if res.StatusCode != 200 {
		t.Fatalf("GET limit=1: got %d %s", res.StatusCode, body)
	}
	var page struct {
		Events []struct {
			ID         string `json:"id"`
			OccurredAt string `json:"occurredAt"`
		} `json:"events"`
		NextCursor string `json:"nextCursor"`
	}
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Fatalf("GET limit=1 unmarshal: %v (%s)", err, body)
	}
	if len(page.Events) != 1 || page.Events[0].ID == "" {
		t.Fatalf("GET limit=1 expected 1 event with id: %s", body)
	}
	if _, err := time.Parse(time.RFC3339Nano, page.Events[0].OccurredAt); err != nil {
		t.Fatalf("GET limit=1 invalid occurredAt %q: %v", page.Events[0].OccurredAt, err)
	}
	wantCursor := page.Events[0].OccurredAt + "," + page.Events[0].ID
	if page.NextCursor != wantCursor {
		t.Fatalf("GET limit=1 nextCursor = %q, want %q", page.NextCursor, wantCursor)
	}

	// GET /events/api/events with bad query -> 400.
	res, _ = env.Request(t, "GET", "/events/api/events?order=sideways", adminTok, "")
	if res.StatusCode != 400 {
		t.Fatalf("GET bad order: got %d, want 400", res.StatusCode)
	}

	// GET /events/api/events/{id} -> 200 found, 404 missing.
	res, _ = env.Request(t, "GET", "/events/api/events/"+rootResp.Event.ID, adminTok, "")
	if res.StatusCode != 200 {
		t.Fatalf("GET found: %d", res.StatusCode)
	}
	res, _ = env.Request(t, "GET", "/events/api/events/"+uuid.NewString(), adminTok, "")
	if res.StatusCode != 404 {
		t.Fatalf("GET missing: got %d, want 404", res.StatusCode)
	}

	// PUT bad JSON, bad occurredAt, 201 create, 200 replay, 403 different sender (checked before 400!), 400 same sender mismatch.
	pubID := uuid.NewString()
	for _, bad := range []string{"", "{bad", `{"name":"X","occurredAt":"bad","publisher":"p","keep":"30d"}`} {
		res, _ = env.Request(t, "PUT", "/events/api/events/"+pubID, sysTok, bad)
		if res.StatusCode != 400 {
			t.Fatalf("PUT %q got %d, want 400", bad, res.StatusCode)
		}
	}
	goodPut := `{"name":"Deployed","occurredAt":"2026-12-10T10:00:00Z","payload":"{\"v\":1}","publisher":"eu.wohlben.qits:qits-ci-service","keep":"30d"}`
	res, _ = env.Request(t, "PUT", "/events/api/events/"+pubID, sysTok, goodPut)
	if res.StatusCode != 201 {
		t.Fatalf("PUT create: %d", res.StatusCode)
	}
	res, _ = env.Request(t, "PUT", "/events/api/events/"+pubID, sysTok, goodPut)
	if res.StatusCode != 200 {
		t.Fatalf("PUT replay: got %d, want 200", res.StatusCode)
	}
	diffPut := `{"name":"Deployed","occurredAt":"2026-12-10T10:00:00Z","payload":"{\"v\":2}","publisher":"eu.wohlben.qits:qits-ci-service","keep":"30d"}`
	res, _ = env.Request(t, "PUT", "/events/api/events/"+pubID, otherSysTok, diffPut)
	if res.StatusCode != 403 {
		t.Fatalf("PUT wrong sender: got %d, want 403", res.StatusCode)
	}
	res, _ = env.Request(t, "PUT", "/events/api/events/"+pubID, sysTok, diffPut)
	if res.StatusCode != 400 {
		t.Fatalf("PUT same sender mismatch: got %d, want 400", res.StatusCode)
	}

	// keep: required and at least 8 days on both doors, shown when declared, and another
	// keep is still a replay.
	const wanted = `{"message":"keep is required: \"forever\", or whole days from 8d such as \"10d\""}`
	const noKeep = `{"name":"Kept","occurredAt":"2026-12-10T10:00:00Z","publisher":"p"}`
	for _, tc := range []struct{ method, path, token string }{
		{"PUT", "/" + uuid.NewString(), sysTok}, {"POST", "", adminTok},
	} {
		res, body = env.Request(t, tc.method, "/events/api/events"+tc.path, tc.token, noKeep)
		if res.StatusCode != 400 || body != wanted {
			t.Fatalf("%s without keep: got %d %s, want 400 %s", tc.method, res.StatusCode, body, wanted)
		}
	}
	const keepBody = `{"name":"Kept","occurredAt":"2026-12-10T10:00:00Z","publisher":"p","keep":%s}`
	keepID := uuid.NewString()
	for _, tc := range []struct {
		method, path, token, keep string
		status                    int
		says                      string
	}{
		{"PUT", "/" + keepID, sysTok, `"7d"`, 400, "keep must be at least 8d"},
		{"PUT", "/" + keepID, sysTok, `"soon"`, 400, "keep must be"},
		{"PUT", "/" + keepID, sysTok, `10`, 400, "invalid JSON"},
		{"PUT", "/" + keepID, sysTok, `"10d"`, 201, `"keep":"10d"`},
		{"PUT", "/" + keepID, sysTok, `"forever"`, 200, `"keep":"10d"`},
		{"PUT", "/" + keepID, sysTok, `null`, 400, wanted},
		{"PUT", "/" + uuid.NewString(), sysTok, `""`, 400, wanted},
		{"POST", "", adminTok, `null`, 400, wanted},
		{"POST", "", adminTok, `""`, 400, wanted},
		{"POST", "", adminTok, `"7d"`, 400, "keep must be at least 8d"},
		{"POST", "", adminTok, `"forever"`, 200, `"keep":"forever"`},
	} {
		res, body = env.Request(t, tc.method, "/events/api/events"+tc.path, tc.token, fmt.Sprintf(keepBody, tc.keep))
		if res.StatusCode != tc.status || !strings.Contains(body, tc.says) {
			t.Fatalf("%s with keep %s: got %d %s, want %d with %s", tc.method, tc.keep, res.StatusCode, body, tc.status, tc.says)
		}
	}

	// An event stored before keep was required is shown with null.
	testkit.Undeclare(t, env.Pool, keepID, 30)
	res, body = env.Request(t, "GET", "/events/api/events/"+keepID, adminTok, "")
	if res.StatusCode != 200 || !strings.Contains(body, `"keep":null`) {
		t.Fatalf("GET an undeclared event: %d %s", res.StatusCode, body)
	}

	// DELETE missing -> 404.
	res, _ = env.Request(t, "DELETE", "/events/api/events/"+uuid.NewString(), adminTok, "")
	if res.StatusCode != 404 {
		t.Fatalf("DELETE missing: got %d, want 404", res.StatusCode)
	}

	// Body larger than 16 MiB cap -> 400 request body too large.
	huge := `{"name":"Huge","publisher":"p","payload":"` + strings.Repeat("a", 16*1024*1024+128) + `"}`
	res, body = env.Request(t, "POST", "/events/api/events", adminTok, huge)
	if res.StatusCode != 400 || !strings.Contains(body, "too large") {
		t.Fatalf("huge POST: got %d %s", res.StatusCode, body)
	}

	// Non-domain error (closed DB pool) -> 500 Internal Server Error.
	env.Pool.Close()
	res, body = env.Request(t, "GET", "/events/api/events/names", adminTok, "")
	if res.StatusCode != 500 || !strings.Contains(body, "Internal Server Error") {
		t.Fatalf("closed DB names: got %d %s", res.StatusCode, body)
	}
}
