package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/publishrate"
	"qits.wohlben.eu/qits-events-goservice/internal/readerlag"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestRunLifecycle(t *testing.T) {
	idp := testkit.NewIdp(t)
	u, err := url.Parse(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	user := u.User.Username()
	pass, _ := u.User.Password()

	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_RESOURCE_DB_URL", "jdbc:postgresql://"+u.Host+u.Path)
	t.Setenv("QITS_RESOURCE_DB_USERNAME", user)
	t.Setenv("QITS_RESOURCE_DB_PASSWORD", pass)
	t.Setenv("QITS_RESOURCE_IDP_URL", idp.URL)
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "test-events")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "test-secret")
	t.Setenv("QITS_IDP_ISSUER", idp.URL)
	t.Setenv("QITS_IDP_JWKS_URI", idp.URL+"/jwks")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")

	setupTelemetry = func(context.Context, telemetry.Options) (func(context.Context) error, error) {
		return nil, telemetry.ErrNoEndpoint
	}
	t.Cleanup(func() { setupTelemetry = telemetry.Setup })
	reader := sdkmetric.NewManualReader()
	global := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(global) })
	exports := func(metric string) bool {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name == metric {
					return true
				}
			}
		}
		return false
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	addrCh := make(chan net.Addr, 1)
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, func(plain, _ net.Addr) {
			addrCh <- plain
		})
	}()

	var addr net.Addr
	select {
	case addr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("run exited early: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for server to listen")
	}

	base := "http://" + addr.String()

	// Health probes are open without a bearer.
	for _, path := range []string{"/events/q/health/live", "/events/q/health/ready"} {
		res, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, res.StatusCode)
		}
	}

	// Publish and read an event with a real RS256 bearer.
	bearer := idp.Mint(t, []string{"qits:system"}, map[string]any{"sub": "qits-ci"})
	req, _ := http.NewRequest(http.MethodPut, base+"/events/api/events/00000000-0000-4000-8000-000000000099",
		strings.NewReader(`{"name":"TestStarted","occurredAt":"2026-01-01T00:00:00Z","payload":"{\"ok\":true}","publisher":"qits-events-goservice","keep":"30d"}`))
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("PUT status = %d, want 201", res.StatusCode)
	}

	getReq, _ := http.NewRequest(http.MethodGet, base+"/events/api/events/00000000-0000-4000-8000-000000000099", nil)
	getReq.Header.Set("Authorization", "Bearer "+bearer)
	getRes, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatal(err)
	}
	getRes.Body.Close()
	if getRes.StatusCode != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", getRes.StatusCode)
	}

	if !exports(publishrate.MetricRateMax) || !exports(publishrate.MetricRate) {
		t.Error("the publish rates are not exported")
	}

	// A rule on a metric this service does not export would never alarm.
	raw, err := os.ReadFile(".config/qits/observability.yml")
	if err != nil {
		t.Fatal(err)
	}
	rules := regexp.MustCompile(`(?m)^    metric: (\S+)$`).FindAllStringSubmatch(string(raw), -1)
	if len(rules) != 2 {
		t.Errorf("rules on %q", rules)
	}
	for _, rule := range rules {
		if !exports(rule[1]) {
			t.Errorf("no metric %s", rule[1])
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("shutdown returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}
	if exports(publishrate.MetricRateMax) || exports(readerlag.MetricLagMax) {
		t.Error("the log is read for metrics after the pool closed")
	}
}

func TestLoggerAndCertificateHelpers(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(Publisher, false, &buf)
	log.With("k", "v").WithGroup("g").Info("hello")
	if !strings.Contains(buf.String(), "hello") {
		t.Fatalf("expected log output, got %q", buf.String())
	}

	// fanoutHandler methods with exporting=true
	var buf2 bytes.Buffer
	flog := newLogger(Publisher, true, &buf2)
	flog.With("a", "b").WithGroup("grp").Info("fanout-msg")
	if !strings.Contains(buf2.String(), "fanout-msg") {
		t.Fatalf("expected fanout output, got %q", buf2.String())
	}

	// certificateFromEnv branches: TLS disabled, unset files, invalid file error.
	if h, err := certificateFromEnv(config.Config{Ingress: config.Ingress{TLS: false}}, nil); h != nil || err != nil {
		t.Fatalf("TLS disabled: h=%v err=%v", h, err)
	}
	t.Setenv("QITS_TLS_CERT_FILE", "")
	t.Setenv("QITS_TLS_KEY_FILE", "")
	if h, err := certificateFromEnv(config.Config{Ingress: config.Ingress{TLS: true}}, nil); h != nil || err != nil {
		t.Fatalf("unset files: h=%v err=%v", h, err)
	}
	t.Setenv("QITS_TLS_CERT_FILE", "/nonexistent/cert.pem")
	t.Setenv("QITS_TLS_KEY_FILE", "/nonexistent/key.pem")
	if _, err := certificateFromEnv(config.Config{Ingress: config.Ingress{TLS: true}}, nil); err == nil {
		t.Fatal("expected error loading nonexistent cert files")
	}

	// run() fails fast when required env is missing.
	t.Setenv("QITS_DOMAIN", "")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("expected run() to fail without QITS_DOMAIN")
	}
}
