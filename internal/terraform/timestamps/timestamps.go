// Package timestamps handles source times shared by Terraform collectors.
package timestamps

import (
	"math"
	"strings"
	"time"
)

// ParseOptional returns a UTC source time, or the zero time for missing or invalid input.
func ParseOptional(raw string) time.Time {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

// OrderedDurationSeconds returns elapsed seconds when both times are known and end is not before start.
func OrderedDurationSeconds(start, end time.Time) (float64, bool) {
	if start.IsZero() || end.IsZero() || end.Before(start) {
		return 0, false
	}
	secs := end.Sub(start).Seconds()
	if math.IsNaN(secs) || math.IsInf(secs, 0) || secs < 0 {
		return 0, false
	}
	return secs, true
}
