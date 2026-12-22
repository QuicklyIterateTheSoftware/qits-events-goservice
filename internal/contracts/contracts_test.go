// Package contracts_test holds qits-events-goservice to every platform
// contract check (qits-integrations-golib/contracts):
//
//   - TestOpenAPI: docs/openapi.yml against registered routes
//   - TestGoldenMasters: golden-masters/ replayed against this service
//   - TestConsumerPacts: every deployed consumer pact against qits-events-service
//   - TestOwnPacts: pacts/ for qits-idp-service and qits-certificates-service
//   - TestEveryCallHasAPact: call guard ensuring no unpacted outbound HTTP call
//   - TestEntityDiagram & TestEntityExposure: docs/database/ and docs/entities.json
package contracts_test

import (
	"net/http"
	"regexp"
	"strconv"
	"testing"

	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
)

func TestMain(m *testing.M) {
	contracts.RoleFindingsFail = true
	testkit.Main(m)
}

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
			env.Handler.Register(m)
		},
	})
}

// TestRoles holds the roles docs/openapi.yml names to the running service.
func TestRoles(t *testing.T) {
	env, s, _ := start(t)
	contracts.CheckRoles(t, contracts.RolesOptions{
		Golden: contracts.GoldenOptions{
			BaseURL: env.URL,
			Setup: func(t *testing.T, state string) map[string]any {
				setup, ok := s.handlers()[state]
				if !ok {
					t.Fatalf("no provider state %q", state)
				}
				s.t = t
				s.reset()
				return setup().params
			},
		},
		Authorization: func(t *testing.T, roles ...string) string {
			return "Bearer " + env.Idp.Mint(t, roles, nil)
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
	}
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{Pacts: ownPacts(t)})
}
