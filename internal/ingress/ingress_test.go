package ingress

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/auth"
)

func TestWrapPanicsWithoutDependencies(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic without Gate/Validator/Sessions")
		}
	}()
	Wrap(http.NewServeMux(), Options{})
}

func TestAmbiguousAndCanonical(t *testing.T) {
	for _, bad := range []string{"/events/%2fapi", "/events/%5capi", `/events\api`, "/events/..", "/events/.", "/events/%2e%2e/api"} {
		if !Ambiguous(bad) {
			t.Errorf("Ambiguous(%q) = false, want true", bad)
		}
	}
	if Ambiguous("/events/api/events") {
		t.Error("clean path flagged ambiguous")
	}

	for _, bad := range []string{
		"no-leading-slash",
		"/events//api",
		`/events\api`,
		"/events/%2",
		"/events/%zz",
		"/events/%7e", // unreserved '~'
		"/events/%2F", // uppercase hex '/'
		"/events/%5C", // '\\'
		"/events/./api",
		"/events/../api",
	} {
		if canonical(bad) {
			t.Errorf("canonical(%q) = true, want false", bad)
		}
	}
	// Reserved non-slash escape like %3A (':') is canonical.
	if !canonical("/events/api/foo%3Abar") {
		t.Error("canonical('/events/api/foo%3Abar') = false, want true")
	}
	if unhex('0') != 0 || unhex('a') != 10 || unhex('F') != 15 || unhex('g') != -1 {
		t.Fatal("unexpected unhex results")
	}
}

func TestGateRoutingAndSessionProbe(t *testing.T) {
	// Fake IdP with session introspection + JWKS.
	mux := http.NewServeMux()
	idpSrv := httptest.NewServer(mux)
	defer idpSrv.Close()

	var introspectStatus int
	var introspectBody map[string]any
	mux.HandleFunc("POST /idp/sessions/introspect", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(introspectStatus)
		_ = json.NewEncoder(w).Encode(introspectBody)
	})
	mux.HandleFunc("POST /idp/token", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "client-tok", "token_type": "Bearer", "expires_in": 3600,
		})
	})

	client := &auth.ClientCredentials{
		TokenURL: idpSrv.URL + "/idp/token", ClientID: "test", ClientSecret: "sec",
	}
	validator := &auth.Validator{IdpURL: idpSrv.URL + "/idp"}

	var innerCalls int
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		innerCalls++
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok:" + r.URL.Path))
	})

	h := Wrap(inner, Options{
		Gate:     &auth.Normalizer{Validator: validator, Client: client, IdpURL: idpSrv.URL + "/idp", Domain: "example.test"},
		Sessions: &auth.SessionGate{Client: client, IdpURL: idpSrv.URL + "/idp", Domain: "example.test"},
		CORS:     true,
		Domain:   "example.test",
	})

	// 1. Ambiguous path -> 400.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events/%2e%2e/secret", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ambiguous status = %d, want 400", rec.Code)
	}

	// 2. Anonymous health -> 200.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/q/health/ready", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ok:") {
		t.Fatalf("health status = %d body=%q", rec.Code, rec.Body.String())
	}

	// 3. Unauthenticated machine call -> 401 from Normalizer.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/api/events", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth machine status = %d, want 401", rec.Code)
	}

	// 4. Browser without cookie on non-session path -> session redirect (302) via withoutCookie + probe.replay.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/api/events", nil)
	req.Header.Set("Accept", "text/html")
	req.Header.Set("Cookie", auth.DefaultSessionCookie+"=stale")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("browser unauth status = %d, want 302", rec.Code)
	}

	// 5. Browser on session path with invalid cookie -> 302 redirect via probe.replay.
	introspectStatus = http.StatusOK
	introspectBody = map[string]any{"active": false}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/q/openapi", nil)
	req.Header.Set("Sec-Fetch-Mode", "navigate")
	req.Header.Set("Cookie", auth.DefaultSessionCookie+"=expired")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("browser expired cookie on session path status = %d, want 302", rec.Code)
	}

	// 6. Non-browser on session path with invalid cookie -> falls through to Normalizer (401).
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/q/swagger-ui/index.html", nil)
	req.Header.Set("Cookie", auth.DefaultSessionCookie+"=expired")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("machine expired cookie on session path status = %d, want 401", rec.Code)
	}

	// 7. WebSocket bearer subprotocol detection.
	wsReq := httptest.NewRequest(http.MethodGet, "/events/stream", nil)
	wsReq.Header.Set("Upgrade", "websocket")
	wsReq.Header.Add("Sec-WebSocket-Protocol", "other, "+auth.WebSocketBearerMarker+", tok")
	if !offersWebSocketBearer(wsReq) {
		t.Fatal("expected offersWebSocketBearer true")
	}
	wsReq.Header.Set("Sec-WebSocket-Protocol", "other")
	if offersWebSocketBearer(wsReq) {
		t.Fatal("expected offersWebSocketBearer false")
	}

	// 8. Probe direct unit checks (Write without WriteHeader, replay strips Www-Authenticate, Forbidden branch).
	p := &probe{header: http.Header{"Www-Authenticate": []string{"Bearer"}, "X-Test": []string{"1"}}}
	_, _ = p.Write([]byte("hello"))
	out := httptest.NewRecorder()
	p.replay(out)
	if out.Code != http.StatusOK || out.Header().Get("Www-Authenticate") != "" || out.Header().Get("X-Test") != "1" || out.Body.String() != "hello" {
		t.Fatalf("probe replay unexpected: code=%d hdr=%v body=%q", out.Code, out.Header(), out.Body.String())
	}

	// 9. Gate admitted & forbidden session branches directly.
	var admittedHit bool
	g := &gate{
		checked: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			admittedHit = true
			w.WriteHeader(http.StatusOK)
		}),
		session: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Mode") == "forbid" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.(*probe).admitted = r
		}),
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/q/openapi", nil)
	req.Header.Set("Cookie", auth.DefaultSessionCookie+"=good")
	g.ServeHTTP(rec, req)
	if !admittedHit || rec.Code != http.StatusOK {
		t.Fatalf("expected admitted session to reach checked handler, code=%d", rec.Code)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/events/q/openapi", nil)
	req.Header.Set("Cookie", auth.DefaultSessionCookie+"=good")
	req.Header.Set("X-Mode", "forbid")
	g.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "platform domain") {
		t.Fatalf("expected 403 cookieNeedsPage, got %d %q", rec.Code, rec.Body.String())
	}

	// 10. Non-canonical path fails matches().
	badReq := httptest.NewRequest(http.MethodGet, "/events/q/openapi", nil)
	badReq.URL.Path = "/events//q/openapi"
	if matches(badReq, SessionPaths) {
		t.Fatal("non-canonical path must not match")
	}
}
