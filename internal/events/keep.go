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
)

var keepPattern = regexp.MustCompile(`^(?:forever|([1-9][0-9]*)d)$`)

// ParseKeep reads the keep a publisher declares: the days, nil for good.
func ParseKeep(value, field string) (days *int32, err error) {
	if value == "" {
		return nil, BadRequest(fmt.Sprintf(`%s is required: "forever", or whole days from %dd such as "10d"`, field, MinKeepDays))
	}
	m := keepPattern.FindStringSubmatch(value)
	if m == nil {
		return nil, BadRequest(field + ` must be "forever" or whole days such as "10d"`)
	}
	if m[1] == "" {
		return nil, nil
	}
	// An error is a number beyond int32, which is above the maximum too.
	n, err := strconv.ParseInt(m[1], 10, 32)
	if err != nil || n > MaxKeepDays {
		return nil, BadRequest(fmt.Sprintf(`%s must be at most %dd, or "forever"`, field, MaxKeepDays))
	}
	if n < MinKeepDays {
		return nil, BadRequest(fmt.Sprintf("%s must be at least %dd", field, MinKeepDays))
	}
	d := int32(n)
	return &d, nil
}

// Keep is the keep the event's publisher declared, nil for an event stored
// before publishers had to declare it (qits-5391).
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
