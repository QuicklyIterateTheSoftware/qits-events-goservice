// Package contracts_test holds qits-events-goservice to every platform
// contract check (qits-integrations-golib/contracts):
//
//   - TestOpenAPI: docs/openapi.yml against registered routes
//   - TestGoldenMasters: golden-masters/ replayed against this service
//   - TestConsumerPacts: every deployed consumer pact against qits-events-service
//   - TestOwnPacts: pacts/ for qits-idp-service, qits-certificates-service, and
//     temporary upstream reads of qits-events-service
//   - TestEveryCallHasAPact: call guard ensuring no unpacted outbound HTTP call
//   - TestEntityDiagram & TestEntityExposure: docs/database/ and docs/entities.json
package contracts_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"testing"

	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-events-goservice/internal/upstream"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func start(t *testing.T) (*testkit.Env, *states, func(*http.Request)) {
	env := testkit.Start(t, testkit.Options{})
	bearer := env.Idp.Mint(t, []string{"qits:system", "qits:admin"}, map[string]any{"sub": seededSender})
	return env, &states{t: t, env: env}, func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
}

func TestOpenAPI(t *testing.T) {
	env, _, _ := start(t)
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{
		Register: func(m contracts.Mux) {
			env.Handler.RegisterDocumented(m)
		},
	})
}

var indexedQueryKey = regexp.MustCompile(`^([A-Za-z0-9_-]+)\[(\d+)\]$`)

// rewriteIndexedQuery mirrors qits-pact-consumer's RepeatedQuery: pact-ffi emits
// repeated query generators (e.g. $.query.attr[0], $.query.attr[2]) as extra
// `attr[0]=...` parameters alongside the un-substituted `attr=...` values.
func rewriteIndexedQuery(r *http.Request) {
	q := r.URL.Query()
	changed := false
	for key, vals := range q {
		m := indexedQueryKey.FindStringSubmatch(key)
		if m == nil || len(vals) == 0 {
			continue
		}
		base := m[1]
		idx, err := strconv.Atoi(m[2])
		if err != nil {
			continue
		}
		if existing, ok := q[base]; ok && idx >= 0 && idx < len(existing) {
			existing[idx] = vals[0]
			q[base] = existing
			delete(q, key)
			changed = true
		}
	}
	if changed {
		r.URL.RawQuery = q.Encode()
	}
}

func TestConsumerPacts(t *testing.T) {
	env, s, prepare := start(t)
	handlers := models.StateHandlers{}
	for name, setup := range s.handlers() {
		setup := setup
		handlers[name] = func(setUp bool, _ models.ProviderState) (models.ProviderStateResponse, error) {
			if !setUp {
				return nil, nil
			}
			s.reset()
			return models.ProviderStateResponse(setup().params), nil
		}
	}
	contracts.Verify(t, contracts.Options{
		Request: provider.VerifyRequest{
			ProviderBaseURL: env.URL,
			StateHandlers:   handlers,
			RequestFilter: func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					rewriteIndexedQuery(r)
					prepare(r)
					next.ServeHTTP(w, r)
				})
			},
		},
	})
}

type ownToken string

func (o ownToken) Token(context.Context) (string, error) { return string(o), nil }

const upstreamClient = "internal/upstream.Client.get"

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	return []contracts.ConsumerPact{
		contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
			Discover:          auth.PactDiscover,
			JWKS:              auth.PactJWKS,
			Mint:              auth.PactMint,
			Grant:             auth.PactGrant,
			IntrospectToken:   auth.PactIntrospectToken,
			IntrospectSession: auth.PactIntrospectSession,
		}),
		contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{
			Fetch: tlscert.PactFetch,
		}),
		upstreamPact(t),
	}
}

func upstreamPact(t *testing.T) contracts.ConsumerPact {
	root := contracts.RepositoryRoot(".")
	decl, err := contracts.ReadDeclaration(root)
	if err != nil {
		t.Fatal(err)
	}
	java := contracts.MustReadGoldenMasters(t, os.DirFS(root), "qits-events-service")
	newClient := func(base string) (*upstream.Client, error) {
		return upstream.New(upstream.Options{
			Origin: base,
			Tokens: ownToken("the-service-token"),
			Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
	}
	return java.Pact(t, decl.Repository, nil,
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("getEvent"),
			State:       "an event with the given id",
			OperationID: "getEvent",
			Variant:     "(fallback to Java on local miss)",
			Client:      upstreamClient,
			Consumes:    []string{"event.id", "event.name", "event.occurredAt", "event.createdAt", "event.updatedAt"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c, err := newClient(base)
				if err != nil {
					return err
				}
				ev, ok, err := c.GetEvent(ctx, op.Params["eventId"])
				if err != nil {
					return err
				}
				if !ok || ev == nil || ev.ID == "" {
					return errors.New("expected event from upstream")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("getEvent"),
			State:       "no event with the given id",
			OperationID: "getEvent",
			Variant:     "(absent in Java too)",
			Client:      upstreamClient,
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c, err := newClient(base)
				if err != nil {
					return err
				}
				_, ok, err := c.GetEvent(ctx, op.Params["eventId"])
				if err != nil {
					return err
				}
				if ok {
					return errors.New("expected absent from upstream")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("listEvents"),
			State:       "a few recent events",
			OperationID: "listEvents",
			Variant:     "(merge legacy events during cutover)",
			Client:      upstreamClient,
			Consumes:    []string{"events[].id", "events[].name", "events[].occurredAt", "events[].createdAt", "events[].updatedAt"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c, err := newClient(base)
				if err != nil {
					return err
				}
				res, err := c.ListEvents(ctx, "limit=20")
				if err != nil {
					return err
				}
				if len(res.Events) == 0 {
					return errors.New("expected events from upstream")
				}
				return nil
			},
		},
		contracts.GoldenRow{
			Trigger:     contracts.OnOperation("listEventNames"),
			State:       "events of two names",
			OperationID: "listEventNames",
			Variant:     "(merge legacy names during cutover)",
			Client:      upstreamClient,
			Consumes:    []string{"names[]"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				c, err := newClient(base)
				if err != nil {
					return err
				}
				names, err := c.ListNames(ctx)
				if err != nil {
					return err
				}
				if len(names) == 0 {
					return fmt.Errorf("expected names from upstream")
				}
				return nil
			},
		},
	)
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{Pacts: ownPacts(t)})
}
