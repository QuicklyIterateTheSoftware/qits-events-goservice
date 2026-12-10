// Package config loads every runtime setting of qits-events-goservice from the
// environment. There is no open mode: missing required settings refuse startup.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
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
	DefaultStoredSettle          = 5 * time.Second
	DefaultMaxPendingBytes       = int64(1 << 20)  // 1 MiB per reader
	DefaultMaxTotalPendingBytes  = int64(32 << 20) // 32 MiB global budget
	DefaultDBRetryDeadline       = 15 * time.Second
	DefaultUpstreamTimeout       = 5 * time.Second
	DefaultMaxBodyBytes          = int64(16 << 20) // 16 MiB write body ceiling
	// DefaultCutoverBefore is the UTC timestamp of the Java -> Go cutover on
	// 2026-12-10 (qits-3707). Once Java qits-events is retired, durable
	// listeners for rare events (e.g. RepositoryRenamed, CertificateIssued)
	// still hold pre-cutover UUIDs as their watermarks; treating those
	// pre-cutover bare stored-order cursors as "start of Go's log" lets them
	// keep polling cleanly without getting stuck on HTTP 400.
	DefaultCutoverBefore = "2026-12-10T16:00:00Z"
)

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

// Config holds every runtime setting.
type Config struct {
	Addr, TLSAddr   string
	Domain          string
	JavaOrigin      string // QITS_EVENTS_JAVA_ORIGIN: origin URL or "off" (empty when off)
	CutoverBefore   time.Time
	StoredSettle    time.Duration
	DBRetryDeadline time.Duration
	UpstreamTimeout time.Duration
	Stream          Stream
	Ingress         Ingress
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
	if c.JavaOrigin, err = ResolveJavaOrigin(text("QITS_EVENTS_JAVA_ORIGIN", ""), text("QITS_ENVIRONMENT", "")); err != nil {
		return Config{}, err
	}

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
	c.UpstreamTimeout = dur("QITS_EVENTS_UPSTREAM_TIMEOUT", DefaultUpstreamTimeout)
	if raw := text("QITS_EVENTS_CUTOVER_BEFORE", DefaultCutoverBefore); !strings.EqualFold(raw, "off") && !strings.EqualFold(raw, "none") {
		ts, e := time.Parse(time.RFC3339, raw)
		fail("QITS_EVENTS_CUTOVER_BEFORE", e)
		c.CutoverBefore = ts.UTC()
	}
	c.Stream.MaxPendingBytes = bytes("QITS_EVENTS_STREAM_MAX_PENDING_BYTES", DefaultMaxPendingBytes)
	c.Stream.MaxTotalPendingBytes = bytes("QITS_EVENTS_STREAM_MAX_TOTAL_PENDING_BYTES", DefaultMaxTotalPendingBytes)
	c.Ingress.TLS = flag("QITS_INGRESS_TLS_ENABLED", true)
	c.Ingress.CORS = flag("QITS_INGRESS_CORS_ENABLED", true)

	if err != nil {
		return Config{}, err
	}
	return c, nil
}

// ResolveJavaOrigin decides the legacy Java qits-events origin for the short
// cutover read-merge window. "off" disables it; an explicit http(s) origin is
// validated and trimmed; blank defaults to http://<env>-qits-events:8080 when
// env is set (and off when neither is set).
func ResolveJavaOrigin(raw, env string) (string, error) {
	v := strings.TrimSpace(raw)
	if strings.EqualFold(v, "off") || strings.EqualFold(v, "false") || strings.EqualFold(v, "none") {
		return "", nil
	}
	if v == "" {
		e := strings.TrimSpace(env)
		if e == "" {
			return "", nil
		}
		return "http://" + e + "-qits-events:8080", nil
	}
	u, err := url.Parse(v)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("config: QITS_EVENTS_JAVA_ORIGIN must be an http(s) origin or 'off': %q", raw)
	}
	return strings.TrimRight(v, "/"), nil
}

func text(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}
