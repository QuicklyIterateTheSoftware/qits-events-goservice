package events

import (
	"fmt"
	"regexp"
	"strconv"
)

const (
	// KeepForever is the keep of an event that is never deleted.
	KeepForever = "forever"
	// MinKeepDays is the shortest time an event is kept, whoever sets it:
	// qits-workspaces waits read up to 7 days back, and a wait may name any
	// event.
	MinKeepDays = 8
	// MaxKeepDays (100 years) is far beyond any use, and far within an int4
	// and the arithmetic of timestamps. Longer means forever.
	MaxKeepDays = 36500
	// DefaultKeepDays is the time of an undeclared event no setting names, as
	// is the default of the column keep_days.
	DefaultKeepDays = 30
)

var keepPattern = regexp.MustCompile(`^(?:forever|([1-9][0-9]*)d)$`)

// ParseKeep reads the keep a publisher declared: the days, nil for good, and
// whether it declared any.
func ParseKeep(value *string, field string) (days *int32, declared bool, err error) {
	if value == nil {
		return nil, false, nil
	}
	m := keepPattern.FindStringSubmatch(*value)
	if m == nil {
		return nil, false, BadRequest(field + ` must be "forever" or whole days such as "10d"`)
	}
	if m[1] == "" {
		return nil, true, nil
	}
	// An error is a number beyond int32, which is above the maximum too.
	n, err := strconv.ParseInt(m[1], 10, 32)
	if err != nil || n > MaxKeepDays {
		return nil, false, BadRequest(fmt.Sprintf(`%s must be at most %dd, or "forever"`, field, MaxKeepDays))
	}
	if n < MinKeepDays {
		return nil, false, BadRequest(fmt.Sprintf("%s must be at least %dd", field, MinKeepDays))
	}
	d := int32(n)
	return &d, true, nil
}

// Keep is the keep the event's publisher declared, nil when it declared none.
func (e Event) Keep() *string {
	if !e.KeepDeclared {
		return nil
	}
	keep := KeepForever
	if e.KeepDays != nil {
		keep = fmt.Sprintf("%dd", *e.KeepDays)
	}
	return &keep
}

// keepOf is ParseKeep, with the settings' time for an event of name that
// declares none.
func (s *Service) keepOf(name string, value *string) (days *int32, declared bool, err error) {
	days, declared, err = ParseKeep(value, "keep")
	if err == nil && !declared {
		days = s.undeclaredKeep(name)
	}
	return days, declared, err
}
