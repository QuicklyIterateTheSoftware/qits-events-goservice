// Package config loads every runtime setting of qits-events-goservice from the
// environment. There is no open mode: missing required settings refuse startup.
package config

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
)

// Required are the settings the service cannot start without. The deployer sets
// them from `resources:` in .config/qits/deployments.yml.
var Required = []string{
	"QITS_RESOURCE_DB_URL",
	"QITS_RESOURCE_IDP_CLIENT_ID",
	"QITS_RESOURCE_IDP_CLIENT_SECRET",
	"QITS_DOMAIN",
}

// Defaults matching qits-events-service.
const (
	DefaultStoredSettle         = 5 * time.Second
	DefaultMaxPendingBytes      = int64(1 << 20)  // 1 MiB per reader
	DefaultMaxTotalPendingBytes = int64(32 << 20) // 32 MiB global budget
	DefaultDBRetryDeadline      = 15 * time.Second
	DefaultMaxBodyBytes         = int64(16 << 20) // 16 MiB write body ceiling
	// DefaultCutoverBefore is the UTC timestamp of the Java -> Go cutover on
	// 2026-12-10 (qits-3707). Once Java qits-events is retired, durable
	// listeners for rare events (e.g. RepositoryRenamed, CertificateIssued)
	// still hold pre-cutover UUIDs as their watermarks; treating those
	// pre-cutover bare stored-order cursors as "start of Go's log" lets them
	// keep polling cleanly without getting stuck on HTTP 400.
	DefaultCutoverBefore = "2026-12-10T16:00:00Z"

	// DefaultRetention is how long an event is kept whose publisher declares no
	// keep (qits-5391). QITS_EVENTS_RETENTION=off disables the purge.
	DefaultRetention = events.DefaultKeepDays * 24 * time.Hour
	// MinRetention is the floor of every retention, the default included.
	MinRetention         = events.MinKeepDays * 24 * time.Hour
	DefaultPurgeInterval = time.Hour
	DefaultPurgeBatch    = 5000
)

// DefaultRetentionKeep are the names whose undeclared events are kept for good:
// consumers rebuild their state from the whole history of these names (replay
// from the epoch), and the checkout daemon reads the newest finalized release
// request with no window. QITS_EVENTS_RETENTION_KEEP adds to this list and never
// replaces it.
var DefaultRetentionKeep = []string{
	"ProjectCreated",
	"ProjectChanged",
	"ProjectDeleted",
	"DeploymentActive",
	"SoftwareRelease",
	"RepositoryRenamed",
	"TargetDeleted",
	"UserDeleted",
	"ReleaseRequestStateChanged",
}

// Ingress configures direct ingress behaviour.
type Ingress struct {
	TLS  bool // QITS_INGRESS_TLS_ENABLED (default true)
	CORS bool // QITS_INGRESS_CORS_ENABLED (default true)
}

// Stream configures live fan-out backpressure bounds.
type Stream struct {
	MaxPendingBytes      int64 // QITS_EVENTS_STREAM_MAX_PENDING_BYTES
	MaxTotalPendingBytes int64 // QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES
}

// Retention configures the purge of old events (qits-5384). The times are only
// the fallback for an event whose publisher declares no keep (qits-5391), and
// are fixed when the event is stored.
type Retention struct {
	// Default is the retention of every name neither kept nor overridden;
	// zero means the purge is off (QITS_EVENTS_RETENTION=off).
	Default time.Duration // QITS_EVENTS_RETENTION
	// Overrides sets a retention per name (QITS_EVENTS_RETENTION_OVERRIDES).
	Overrides map[string]time.Duration
	// Keep are the names kept for good: DefaultRetentionKeep plus
	// QITS_EVENTS_RETENTION_KEEP.
	Keep     []string
	Interval time.Duration // QITS_EVENTS_PURGE_INTERVAL
	Batch    int           // QITS_EVENTS_PURGE_BATCH
}

// Enabled reports whether the purge runs at all.
func (r Retention) Enabled() bool { return r.Default > 0 }

// UndeclaredKeep is how many days an event of name is kept when its publisher
// declares no keep (qits-5391), nil for good. A part of a day counts as a whole
// one. With the purge off the kept and overridden names still have their time,
// so that they are stored right for when it is on again.
func (r Retention) UndeclaredKeep(name string) *int32 {
	if slices.Contains(r.Keep, name) {
		return nil
	}
	d, ok := r.Overrides[name]
	if !ok {
		d = r.Default
	}
	days := int32(events.DefaultKeepDays)
	if d > 0 {
		days = int32(math.Ceil(d.Hours() / 24))
	}
	return &days
}

// Config holds every runtime setting.
type Config struct {
	Addr, TLSAddr   string
	Domain          string
	CutoverBefore   time.Time
	StoredSettle    time.Duration
	DBRetryDeadline time.Duration
	Stream          Stream
	Ingress         Ingress
	Retention       Retention
}

// Load reads Config from the environment, naming every missing required
// variable in one error.
func Load() (Config, error) {
	var missing []string
	for _, name := range Required {
		if strings.TrimSpace(os.Getenv(name)) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf("config: missing %s", strings.Join(missing, ", "))
	}

	c := Config{
		Addr:    text("QITS_HTTP_ADDR", ":8080"),
		TLSAddr: text("QITS_HTTPS_ADDR", ":443"),
		Domain:  strings.ToLower(strings.Trim(text("QITS_DOMAIN", ""), ".")),
	}

	var err error
	fail := func(name string, e error) {
		if e != nil && err == nil {
			err = fmt.Errorf("config: %s: %w", name, e)
		}
	}
	dur := func(name string, def time.Duration) time.Duration {
		v := text(name, "")
		if v == "" {
			return def
		}
		d, e := time.ParseDuration(v)
		if e == nil && d < 0 {
			e = fmt.Errorf("must not be negative")
		}
		fail(name, e)
		return d
	}
	flag := func(name string, def bool) bool {
		v := text(name, "")
		if v == "" {
			return def
		}
		b, e := strconv.ParseBool(v)
		fail(name, e)
		return b
	}
	bytes := func(name string, def int64) int64 {
		v := text(name, "")
		if v == "" {
			return def
		}
		n, e := strconv.ParseInt(v, 10, 64)
		if e == nil && n <= 0 {
			e = fmt.Errorf("must be positive")
		}
		fail(name, e)
		return n
	}

	c.StoredSettle = dur("QITS_EVENTS_STORED_SETTLE", DefaultStoredSettle)
	c.DBRetryDeadline = dur("QITS_EVENTS_DB_RETRY_DEADLINE", DefaultDBRetryDeadline)
	if raw := text("QITS_EVENTS_CUTOVER_BEFORE", DefaultCutoverBefore); !strings.EqualFold(raw, "off") && !strings.EqualFold(raw, "none") {
		ts, e := time.Parse(time.RFC3339, raw)
		fail("QITS_EVENTS_CUTOVER_BEFORE", e)
		c.CutoverBefore = ts.UTC()
	}
	c.Stream.MaxPendingBytes = bytes("QITS_EVENTS_STREAM_MAX_PENDING_BYTES", DefaultMaxPendingBytes)
	c.Stream.MaxTotalPendingBytes = bytes("QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES", DefaultMaxTotalPendingBytes)
	c.Ingress.TLS = flag("QITS_INGRESS_TLS_ENABLED", true)
	c.Ingress.CORS = flag("QITS_INGRESS_CORS_ENABLED", true)
	c.Retention = retention(fail)

	if err != nil {
		return Config{}, err
	}
	return c, nil
}

func text(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

// retention reads the QITS_EVENTS_RETENTION* and QITS_EVENTS_PURGE_* settings.
// A name that is both kept and overridden is rejected rather than silently
// resolved, so a misconfiguration is visible at start-up.
func retention(fail func(string, error)) Retention {
	r := Retention{Default: DefaultRetention, Interval: DefaultPurgeInterval, Batch: DefaultPurgeBatch}

	if raw := text("QITS_EVENTS_RETENTION", ""); strings.EqualFold(raw, "off") {
		r.Default = 0
	} else if raw != "" {
		d, e := floored(raw)
		fail("QITS_EVENTS_RETENTION", e)
		r.Default = d
	}

	keep := map[string]bool{}
	r.Keep = append(r.Keep, DefaultRetentionKeep...)
	for _, n := range DefaultRetentionKeep {
		keep[n] = true
	}
	for _, n := range strings.Split(text("QITS_EVENTS_RETENTION_KEEP", ""), ",") {
		if n = strings.TrimSpace(n); n != "" && !keep[n] {
			keep[n] = true
			r.Keep = append(r.Keep, n)
		}
	}

	for _, entry := range strings.Split(text("QITS_EVENTS_RETENTION_OVERRIDES", ""), ",") {
		if entry = strings.TrimSpace(entry); entry == "" {
			continue
		}
		name, raw, ok := strings.Cut(entry, "=")
		name, raw = strings.TrimSpace(name), strings.TrimSpace(raw)
		var e error
		switch {
		case !ok || name == "" || raw == "":
			e = fmt.Errorf("%q is not Name=duration", entry)
		case keep[name]:
			e = fmt.Errorf("%s is kept and may not also be overridden", name)
		case r.Overrides[name] != 0:
			e = fmt.Errorf("%s is overridden twice", name)
		}
		if e != nil {
			fail("QITS_EVENTS_RETENTION_OVERRIDES", e)
			continue
		}
		d, e := floored(raw)
		if e != nil {
			fail("QITS_EVENTS_RETENTION_OVERRIDES", fmt.Errorf("%s: %w", name, e))
			continue
		}
		if r.Overrides == nil {
			r.Overrides = map[string]time.Duration{}
		}
		r.Overrides[name] = d
	}

	if raw := text("QITS_EVENTS_PURGE_INTERVAL", ""); raw != "" {
		d, e := time.ParseDuration(raw)
		if e == nil && d <= 0 {
			e = fmt.Errorf("must be positive")
		}
		fail("QITS_EVENTS_PURGE_INTERVAL", e)
		r.Interval = d
	}
	if raw := text("QITS_EVENTS_PURGE_BATCH", ""); raw != "" {
		n, e := strconv.Atoi(raw)
		if e == nil && n <= 0 {
			e = fmt.Errorf("must be positive")
		}
		fail("QITS_EVENTS_PURGE_BATCH", e)
		r.Batch = n
	}
	return r
}

// floored parses a retention and refuses one shorter than MinRetention.
func floored(raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, err
	}
	if d < MinRetention {
		return 0, fmt.Errorf("%s is shorter than the %s floor", d, MinRetention)
	}
	return d, nil
}
