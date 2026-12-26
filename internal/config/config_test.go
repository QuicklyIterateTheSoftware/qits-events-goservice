package config

import (
	"strings"
	"testing"
	"time"
)

func setRequired(t *testing.T) {
	t.Helper()
	t.Setenv("QITS_RESOURCE_DB_URL", "jdbc:postgresql://localhost:5432/events")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "dev-qits-events-goservice")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")
	t.Setenv("QITS_DOMAIN", ".Example.Test.")
	t.Setenv("QITS_HTTP_ADDR", "")
	t.Setenv("QITS_HTTPS_ADDR", "")
	t.Setenv("QITS_EVENTS_STORED_SETTLE", "")
	t.Setenv("QITS_EVENTS_DB_RETRY_DEADLINE", "")
	t.Setenv("QITS_EVENTS_CUTOVER_BEFORE", "")
	t.Setenv("QITS_EVENTS_STREAM_MAX_PENDING_BYTES", "")
	t.Setenv("QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES", "")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "")
	t.Setenv("QITS_INGRESS_CORS_ENABLED", "")
	t.Setenv("QITS_EVENTS_PURGE_INTERVAL", "")
	t.Setenv("QITS_EVENTS_PURGE_BATCH", "")
}

func TestLoadDefaultsAndOverrides(t *testing.T) {
	setRequired(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Addr != ":8080" || cfg.TLSAddr != ":443" || cfg.Domain != "example.test" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.StoredSettle != DefaultStoredSettle || cfg.DBRetryDeadline != DefaultDBRetryDeadline {
		t.Fatalf("unexpected durations: %+v", cfg)
	}
	if cfg.Stream.MaxPendingBytes != DefaultMaxPendingBytes || cfg.Stream.MaxTotalPendingBytes != DefaultMaxTotalPendingBytes {
		t.Fatalf("unexpected stream limits: %+v", cfg.Stream)
	}
	if !cfg.Ingress.TLS || !cfg.Ingress.CORS {
		t.Fatalf("expected TLS and CORS enabled by default: %+v", cfg.Ingress)
	}
	wantCutover, _ := time.Parse(time.RFC3339, DefaultCutoverBefore)
	if !cfg.CutoverBefore.Equal(wantCutover) {
		t.Fatalf("CutoverBefore = %v, want %v", cfg.CutoverBefore, wantCutover)
	}

	// Custom valid overrides
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:18080")
	t.Setenv("QITS_HTTPS_ADDR", "127.0.0.1:18443")
	t.Setenv("QITS_EVENTS_STORED_SETTLE", "0s")
	t.Setenv("QITS_EVENTS_DB_RETRY_DEADLINE", "3s")
	t.Setenv("QITS_EVENTS_CUTOVER_BEFORE", "off")
	t.Setenv("QITS_EVENTS_STREAM_MAX_PENDING_BYTES", "65536")
	t.Setenv("QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES", "262144")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	t.Setenv("QITS_INGRESS_CORS_ENABLED", "false")

	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load(overrides) error = %v", err)
	}
	if cfg.Addr != "127.0.0.1:18080" || cfg.TLSAddr != "127.0.0.1:18443" ||
		cfg.StoredSettle != 0 || cfg.DBRetryDeadline != 3*time.Second ||
		!cfg.CutoverBefore.IsZero() ||
		cfg.Stream.MaxPendingBytes != 65536 || cfg.Stream.MaxTotalPendingBytes != 262144 ||
		cfg.Ingress.TLS || cfg.Ingress.CORS {
		t.Fatalf("unexpected overridden config: %+v", cfg)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	t.Run("missing required", func(t *testing.T) {
		for _, k := range Required {
			t.Setenv(k, "")
		}
		_, err := Load()
		if err == nil || !strings.Contains(err.Error(), "QITS_DOMAIN") {
			t.Fatalf("expected missing required error, got %v", err)
		}
	})

	cases := []struct {
		name, key, val string
	}{
		{"bad duration", "QITS_EVENTS_STORED_SETTLE", "nope"},
		{"negative duration", "QITS_EVENTS_DB_RETRY_DEADLINE", "-1s"},
		{"bad cutover timestamp", "QITS_EVENTS_CUTOVER_BEFORE", "not-a-timestamp"},
		{"bad bool", "QITS_INGRESS_TLS_ENABLED", "maybe"},
		{"bad byte int", "QITS_EVENTS_STREAM_MAX_PENDING_BYTES", "abc"},
		{"non-positive bytes", "QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES", "0"},
		{"zero purge interval", "QITS_EVENTS_PURGE_INTERVAL", "0s"},
		{"bad purge batch", "QITS_EVENTS_PURGE_BATCH", "many"},
		{"non-positive purge batch", "QITS_EVENTS_PURGE_BATCH", "0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setRequired(t)
			t.Setenv(tc.key, tc.val)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected error mentioning %s, got %v", tc.key, err)
			}
		})
	}
}

func TestLoadRetention(t *testing.T) {
	setRequired(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if want := (Retention{Interval: time.Hour, Batch: 5000}); cfg.Retention != want {
		t.Fatalf("Retention = %+v, want %+v", cfg.Retention, want)
	}

	t.Setenv("QITS_EVENTS_PURGE_INTERVAL", "15m")
	t.Setenv("QITS_EVENTS_PURGE_BATCH", "100")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load(overrides) error = %v", err)
	}
	if want := (Retention{Interval: 15 * time.Minute, Batch: 100}); cfg.Retention != want {
		t.Fatalf("Retention = %+v, want %+v", cfg.Retention, want)
	}
}
