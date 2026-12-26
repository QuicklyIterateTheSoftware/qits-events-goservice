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
	t.Setenv("QITS_EVENTS_RETENTION", "")
	t.Setenv("QITS_EVENTS_RETENTION_OVERRIDES", "")
	t.Setenv("QITS_EVENTS_RETENTION_KEEP", "")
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
		{"bad retention", "QITS_EVENTS_RETENTION", "a month"},
		{"retention below floor", "QITS_EVENTS_RETENTION", "191h"},
		{"override below floor", "QITS_EVENTS_RETENTION_OVERRIDES", "TargetLeaseChanged=240h,ReleaseRequestStepChanged=24h"},
		{"override without duration", "QITS_EVENTS_RETENTION_OVERRIDES", "TargetLeaseChanged"},
		{"override bad duration", "QITS_EVENTS_RETENTION_OVERRIDES", "TargetLeaseChanged=soon"},
		{"override of a kept name", "QITS_EVENTS_RETENTION_OVERRIDES", "ProjectCreated=240h"},
		{"override twice", "QITS_EVENTS_RETENTION_OVERRIDES", "TargetLeaseChanged=240h,TargetLeaseChanged=300h"},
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
	r := cfg.Retention
	if !r.Enabled() || r.Default != 720*time.Hour || r.Interval != time.Hour || r.Batch != 5000 || len(r.Overrides) != 0 {
		t.Fatalf("unexpected retention defaults: %+v", r)
	}
	if strings.Join(r.Keep, ",") != "ProjectCreated,ProjectChanged,ProjectDeleted,DeploymentActive,SoftwareRelease,RepositoryRenamed,TargetDeleted,UserDeleted,ReleaseRequestStateChanged" {
		t.Fatalf("Keep = %v", r.Keep)
	}
	wantDays(t, r, map[string]int32{"ProjectCreated": 0, "BuildStatusChanged": 30})

	t.Setenv("QITS_EVENTS_RETENTION", "1000h")
	t.Setenv("QITS_EVENTS_RETENTION_OVERRIDES", " TargetLeaseChanged=240h , ReleaseRequestStepChanged=192h ,")
	t.Setenv("QITS_EVENTS_RETENTION_KEEP", "CertificateIssued, ProjectCreated")
	t.Setenv("QITS_EVENTS_PURGE_INTERVAL", "15m")
	t.Setenv("QITS_EVENTS_PURGE_BATCH", "100")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load(overrides) error = %v", err)
	}
	r = cfg.Retention
	if r.Default != 1000*time.Hour || r.Interval != 15*time.Minute || r.Batch != 100 {
		t.Fatalf("unexpected retention: %+v", r)
	}
	if len(r.Overrides) != 2 || r.Overrides["TargetLeaseChanged"] != 240*time.Hour || r.Overrides["ReleaseRequestStepChanged"] != 192*time.Hour {
		t.Fatalf("Overrides = %v", r.Overrides)
	}
	if len(r.Keep) != len(DefaultRetentionKeep)+1 || r.Keep[len(r.Keep)-1] != "CertificateIssued" {
		t.Fatalf("Keep = %v, want the default list plus CertificateIssued", r.Keep)
	}
	// 1000h are 41 days and 16 hours.
	wantDays(t, r, map[string]int32{
		"ProjectCreated": 0, "CertificateIssued": 0, "BuildStatusChanged": 42,
		"TargetLeaseChanged": 10, "ReleaseRequestStepChanged": 8,
	})

	t.Setenv("QITS_EVENTS_RETENTION", "OFF")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load(off) error = %v", err)
	}
	if cfg.Retention.Enabled() {
		t.Fatalf("expected retention off: %+v", cfg.Retention)
	}
	wantDays(t, cfg.Retention, map[string]int32{"ProjectCreated": 0, "BuildStatusChanged": 30, "TargetLeaseChanged": 10})
}

// wantDays checks UndeclaredKeep per name; 0 stands for good.
func wantDays(t *testing.T, r Retention, want map[string]int32) {
	t.Helper()
	for name, days := range want {
		got := int32(0)
		if d := r.UndeclaredKeep(name); d != nil {
			got = *d
		}
		if got != days {
			t.Errorf("UndeclaredKeep(%s) = %d days, want %d", name, got, days)
		}
	}
}
