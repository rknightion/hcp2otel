package fixture

import (
	"sync"
	"time"
)

// DefaultClockTime is the deterministic initial timestamp used when no clock is supplied.
var DefaultClockTime = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

// Clock provides the current time for deterministic server headers and timestamps.
type Clock interface {
	Now() time.Time
}

// FakeClock is a thread-safe deterministic Clock for tests.
type FakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewFakeClock creates a FakeClock initialized to t (or DefaultClockTime if t is zero).
func NewFakeClock(t time.Time) *FakeClock {
	if t.IsZero() {
		t = DefaultClockTime
	}
	return &FakeClock{now: t.UTC()}
}

// Now returns the current clock time in UTC.
func (c *FakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the clock forward by d and returns the updated time.
func (c *FakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d).UTC()
	return c.now
}

// Set replaces the clock time with t.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}
