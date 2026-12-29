// Package testkit runs qits-events-goservice in tests: a fake idp minting real
// RS256 bearers, a fresh schema on pgtest's embedded Postgres, and the real
// HTTP/SSE/WebSocket server wrapped in internal/ingress.
package testkit

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"qits.wohlben.eu/qits-events-goservice/internal/api"
	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/ingress"
	"qits.wohlben.eu/qits-events-goservice/internal/stream"
	"qits.wohlben.eu/qits-events-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// Main runs the test package with pgtest's embedded Postgres.
func Main(m *testing.M) {
	os.Exit(pgtest.Run(m))
}

// Idp is a fake qits-idp serving discovery + JWKS and minting RS256 bearers.
type Idp struct {
	URL string
	key *rsa.PrivateKey
}

// NewIdp starts a fake idp for t.
func NewIdp(t testing.TB) *Idp {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &Idp{key: key}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	idp.URL = srv.URL + "/idp"
	mux.HandleFunc("GET /idp/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": idp.URL, "jwks_uri": idp.URL + "/jwks"})
	})
	mux.HandleFunc("GET /idp/jwks", func(w http.ResponseWriter, r *http.Request) {
		e := big.NewInt(int64(key.E)).Bytes()
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "k1", "use": "sig",
			"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(e),
		}}})
	})
	return idp
}

// Mint signs a real RS256 bearer with roles and optional claim overrides.
func (i *Idp) Mint(t testing.TB, roles []string, claims map[string]any) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss":    i.URL,
		"aud":    auth.Audience,
		"sub":    "qits-ci",
		"exp":    time.Now().Add(time.Hour).Unix(),
		"iat":    time.Now().Unix(),
		"groups": roles,
	}
	for k, v := range claims {
		c[k] = v
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	s, err := tok.SignedString(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Database creates an isolated schema in pgtest's embedded Postgres and runs
// migrations.Apply on it.
func Database(t testing.TB) *db.Pool {
	t.Helper()
	dsn := pgtest.DSN(t)
	ctx := context.Background()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	schema := "t_" + hex.EncodeToString(b)

	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "create schema "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "drop schema "+schema+" cascade")
		admin.Close()
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := db.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

// SamePool is a second pool on the database of pool, as a second instance of the
// service has it.
func SamePool(t testing.TB, pool *db.Pool) *db.Pool {
	t.Helper()
	second, err := db.Open(context.Background(), pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	return second
}

// Options customises Start.
type Options struct {
	StoredSettle time.Duration
	StreamOpts   stream.Options
	Now          func() time.Time
}

// Env is a running in-process test instance of qits-events-goservice.
type Env struct {
	URL     string
	Pool    *db.Pool
	Idp     *Idp
	Service *events.Service
	Hub     *stream.Hub
	Handler api.Handler
}

// Start boots the full server (Postgres, fake IdP, ingress gate, API + stream).
func Start(t testing.TB, opts Options) *Env {
	t.Helper()
	pool := Database(t)
	idp := NewIdp(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if testing.Verbose() {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}

	streamOpts := opts.StreamOpts
	streamOpts.Log = log
	hub := stream.NewHub(streamOpts)
	t.Cleanup(hub.Close)

	svc := events.NewService(events.Options{
		Pool:         pool,
		StoredSettle: opts.StoredSettle,
		Now:          opts.Now,
		Log:          log,
	})
	svc.OnCreated(hub.Publish)

	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)

	validator := &auth.Validator{IdpURL: idp.URL}
	client := &auth.ClientCredentials{TokenURL: idp.URL + "/token", ClientID: "test-events", ClientSecret: "test-secret"}
	h := api.Handler{
		Service:   svc,
		Hub:       hub,
		Validator: validator,
		Probes:    &probes,
		Log:       log,
	}
	wrapped := ingress.Wrap(api.New(h), ingress.Options{
		Gate:     &auth.Normalizer{Validator: validator, Client: client, IdpURL: idp.URL, Domain: "example.test", Log: log},
		Sessions: &auth.SessionGate{Client: client, IdpURL: idp.URL, Domain: "example.test", Log: log},
		CORS:     true,
		Domain:   "example.test",
	})
	srv := httptest.NewServer(wrapped)
	t.Cleanup(srv.Close)

	return &Env{
		URL:     srv.URL,
		Pool:    pool,
		Idp:     idp,
		Service: svc,
		Hub:     hub,
		Handler: h,
	}
}

// Undeclare makes the event with id one that was stored before publishers had to
// declare a keep (qits-5391), with the fallback of days it got then, 0 for good.
// The service stores no such event any more.
func Undeclare(t testing.TB, pool *db.Pool, id string, days int) {
	t.Helper()
	tag, err := pool.Exec(context.Background(),
		"update event set keep_declared = false, keep_days = nullif($2::int, 0) where id = $1", id, days)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("undeclare %s: %d rows, %v", id, tag.RowsAffected(), err)
	}
}

// EmptyLog deletes every row in the event table (for contract states).
func (e *Env) EmptyLog(t testing.TB) {
	t.Helper()
	if _, err := e.Pool.Exec(context.Background(), "delete from event"); err != nil {
		t.Fatal(err)
	}
}

// Request sends an HTTP request to the test server and returns response + body.
func (e *Env) Request(t testing.TB, method, path, bearer, body string) (*http.Response, string) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, e.URL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res, string(raw)
}
