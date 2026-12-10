package events

import (
	"regexp"
	"strings"
	"unicode"

	"github.com/google/uuid"
)

var (
	envPattern     = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$`)
	traceIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// RequireText rejects empty or whitespace-only values.
func RequireText(value, field string) error {
	if strings.TrimSpace(value) == "" {
		return BadRequest(field + " is required")
	}
	return nil
}

// RequireUUID enforces a canonical 36-char UUID string (rejecting short groups
// or non-canonical spellings, matching Java's UUID.fromString round-trip).
func RequireUUID(value, field string) error {
	if err := RequireText(value, field); err != nil {
		return err
	}
	parsed, err := uuid.Parse(value)
	if err != nil || !strings.EqualFold(parsed.String(), value) {
		return BadRequest(field + " must be a UUID")
	}
	return nil
}

// NormalizeUUIDIfPresent validates an optional UUID and normalizes blank to nil.
func NormalizeUUIDIfPresent(value *string, field string) (*string, error) {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil, nil
	}
	if err := RequireUUID(*value, field); err != nil {
		return nil, err
	}
	v := *value
	return &v, nil
}

// RequireEnvironmentIfPresent validates a DNS-safe environment name if non-blank.
func RequireEnvironmentIfPresent(value *string, field string) error {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil
	}
	v := *value
	if len(v) > 63 || !envPattern.MatchString(v) {
		return BadRequest(field + " must be a dns-safe environment name")
	}
	return nil
}

// NormalizeEnvironment validates and normalizes blank to nil.
func NormalizeEnvironment(value *string, field string) (*string, error) {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil, nil
	}
	if err := RequireEnvironmentIfPresent(value, field); err != nil {
		return nil, err
	}
	v := *value
	return &v, nil
}

// RequirePublisher checks presence and max 255 characters.
func RequirePublisher(value, field string) error {
	if err := RequireText(value, field); err != nil {
		return err
	}
	if len([]rune(value)) > 255 {
		return BadRequest(field + " must be at most 255 characters")
	}
	return nil
}

// NormalizeTraceID validates 32 lowercase hex chars if non-blank, normalizing blank to nil.
func NormalizeTraceID(value *string, field string) (*string, error) {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil, nil
	}
	v := *value
	if !traceIDPattern.MatchString(v) {
		return nil, BadRequest(field + " must be 32 lowercase hex characters")
	}
	return &v, nil
}

// NormalizeSubject validates at most 255 chars and no ISO control characters.
func NormalizeSubject(value *string, field string) (*string, error) {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil, nil
	}
	v := *value
	if len([]rune(v)) > 255 {
		return nil, BadRequest(field + " must be at most 255 characters")
	}
	for _, r := range v {
		if unicode.IsControl(r) {
			return nil, BadRequest(field + " must not contain control characters")
		}
	}
	return &v, nil
}
