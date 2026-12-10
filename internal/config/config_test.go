package config

import (
	"testing"
	"time"
)

func TestLoadDefaultsAndCutoverBefore(t *testing.T) {
	t.Setenv("QITS_RESOURCE_DB_URL", "jdbc:postgresql://localhost:5432/events")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "dev-qits-events-goservice")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")
	t.Setenv("QITS_DOMAIN", "example.test")
	t.Setenv("QITS_EVENTS_CUTOVER_BEFORE", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	wantCutover, _ := time.Parse(time.RFC3339, DefaultCutoverBefore)
	if !cfg.CutoverBefore.Equal(wantCutover) {
		t.Fatalf("CutoverBefore = %v, want %v", cfg.CutoverBefore, wantCutover)
	}

	t.Setenv("QITS_EVENTS_CUTOVER_BEFORE", "off")
	cfg, err = Load()
	if err != nil {
		t.Fatalf("Load(off) error = %v", err)
	}
	if !cfg.CutoverBefore.IsZero() {
		t.Fatalf("CutoverBefore(off) = %v, want zero", cfg.CutoverBefore)
	}
}
