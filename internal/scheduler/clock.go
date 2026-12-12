package scheduler

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"slices"
	"sync"
	"time"
)

// DefaultFakeClockTime is the deterministic UTC epoch used by NewFakeClock when
// no initial timestamp is supplied.
var DefaultFakeClockTime = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

// Timer is the minimal timer interface used by the scheduler and rolling budget
// so production code can use wall-clock timers while tests drive a FakeClock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(d time.Duration) bool
}

// Clock provides current UTC time, timers and cancellable sleeps.
// Both SystemClock and *FakeClock implement Clock and satisfy
// transport.Clock (Now() time.Time) and snapshot.Clock (via Now).
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
	Sleep(ctx context.Context, d time.Duration) error
}

// SystemClock implements Clock using the Go standard library time package.
type SystemClock struct{}

// Now returns the current wall-clock time in UTC.
func (SystemClock) Now() time.Time { return time.Now().UTC() }

// NewTimer creates a real time.Timer wrapped in Timer.
func (SystemClock) NewTimer(d time.Duration) Timer {
	if d < 0 {
		d = 0
	}
	return &stdTimer{t: time.NewTimer(d)}
}

// Sleep waits for d or returns early if ctx is canceled.
func (SystemClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type stdTimer struct {
	t *time.Timer
}

func (s *stdTimer) C() <-chan time.Time        { return s.t.C }
func (s *stdTimer) Stop() bool                 { return s.t.Stop() }
func (s *stdTimer) Reset(d time.Duration) bool { return s.t.Reset(d) }

type fakeTimer struct {
	clock    *FakeClock
	deadline time.Time
	ch       chan time.Time
	seq      uint64
	active   bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if !t.active {
		return false
	}
	t.active = false
	delete(c.timers, t.seq)
	c.notifyLocked()
	return true
}

func (t *fakeTimer) Reset(d time.Duration) bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	wasActive := t.active
	if wasActive {
		delete(c.timers, t.seq)
		t.active = false
	}
	if d <= 0 {
		select {
		case t.ch <- c.now:
		default:
		}
		c.notifyLocked()
		return wasActive
	}
	t.deadline = c.now.Add(d).UTC()
	t.active = true
	c.timers[t.seq] = t
	c.notifyLocked()
	return wasActive
}

// FakeClock is a thread-safe deterministic Clock for unit and integration tests.
// Advancing the clock fires any timers whose deadline has been reached in
// chronological order without real-time sleeps.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	nextSeq uint64
	timers  map[uint64]*fakeTimer
	changed chan struct{}
}

// NewFakeClock creates a FakeClock initialized to t (or DefaultFakeClockTime
// when t is zero).
func NewFakeClock(t time.Time) *FakeClock {
	if t.IsZero() {
		t = DefaultFakeClockTime
	}
	return &FakeClock{
		now:    t.UTC(),
		timers: make(map[uint64]*fakeTimer),
	}
}

// Now returns the current fake clock time in UTC.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer registers a timer that fires when the FakeClock reaches Now()+d.
// Non-positive durations fire immediately into the timer channel.
func (c *FakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextSeq++
	ft := &fakeTimer{
		clock: c,
		ch:    make(chan time.Time, 1),
		seq:   c.nextSeq,
	}
	if d <= 0 {
		ft.ch <- c.now
		return ft
	}
	ft.deadline = c.now.Add(d).UTC()
	ft.active = true
	c.timers[ft.seq] = ft
	c.notifyLocked()
	return ft
}

// NewTimerAt atomically registers a timer for the absolute UTC deadline.
// If FakeClock is already at or past deadline, the timer fires immediately.
func (c *FakeClock) NewTimerAt(deadline time.Time) Timer {
	target := deadline.UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextSeq++
	ft := &fakeTimer{
		clock: c,
		ch:    make(chan time.Time, 1),
		seq:   c.nextSeq,
	}
	if !target.After(c.now) {
		ft.ch <- c.now
		return ft
	}
	ft.deadline = target
	ft.active = true
	c.timers[ft.seq] = ft
	c.notifyLocked()
	return ft
}

type deadlineClock interface {
	NewTimerAt(deadline time.Time) Timer
}

func newTimerAt(clk Clock, deadline time.Time) Timer {
	if dc, ok := clk.(deadlineClock); ok {
		return dc.NewTimerAt(deadline)
	}
	return clk.NewTimer(deadline.Sub(clk.Now().UTC()))
}

// Sleep blocks until FakeClock advances by d or ctx is canceled.
func (c *FakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	t := c.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C():
		return nil
	}
}

// Advance moves the clock forward by d (clamping negative values to zero),
// fires all timers due at or before the new time, and returns the new time.
func (c *FakeClock) Advance(d time.Duration) time.Time {
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	target := c.now.Add(d).UTC()
	c.setLocked(target)
	c.mu.Unlock()
	return target
}

// Set sets the clock to t (if t is after the current time, due timers fire) and
// returns the updated time.
func (c *FakeClock) Set(t time.Time) time.Time {
	target := t.UTC()
	c.mu.Lock()
	c.setLocked(target)
	c.mu.Unlock()
	return target
}

func (c *FakeClock) setLocked(target time.Time) {
	c.now = target
	due := make([]*fakeTimer, 0)
	for _, ft := range c.timers {
		if !ft.deadline.After(target) {
			due = append(due, ft)
		}
	}
	if len(due) == 0 {
		return
	}
	slices.SortFunc(due, func(a, b *fakeTimer) int {
		if c := a.deadline.Compare(b.deadline); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})
	for _, ft := range due {
		ft.active = false
		delete(c.timers, ft.seq)
		select {
		case ft.ch <- target:
		default:
		}
	}
	c.notifyLocked()
}

// Waiters returns the number of active pending timers registered on c.
func (c *FakeClock) Waiters() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// NextDeadline returns the earliest deadline among active pending timers.
func (c *FakeClock) NextDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var earliest time.Time
	found := false
	for _, ft := range c.timers {
		if !found || ft.deadline.Before(earliest) {
			earliest = ft.deadline
			found = true
		}
	}
	return earliest, found
}

// WaitForWaiters blocks until at least minWaiters active timers are registered
// on c or ctx is canceled.
func (c *FakeClock) WaitForWaiters(ctx context.Context, minWaiters int) error {
	for {
		c.mu.Lock()
		if len(c.timers) >= minWaiters {
			c.mu.Unlock()
			return nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		ch := c.changed
		c.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *FakeClock) notifyLocked() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

// RandFunc returns a number in [0.0, 1.0) used for startup and backoff jitter.
type RandFunc func() float64

// ZeroRand always returns 0.0, useful for deterministic tests that want zero
// jitter without disabling backoff calculations.
func ZeroRand() float64 { return 0 }

// NewSeededRand returns a thread-safe deterministic RandFunc backed by a
// SplitMix64 generator seeded with seed.
func NewSeededRand(seed uint64) RandFunc {
	var mu sync.Mutex
	state := seed
	return func() float64 {
		mu.Lock()
		state += 0x9e3779b97f4a7c15
		z := state
		mu.Unlock()
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		return float64(z>>11) / (1 << 53)
	}
}

func cryptoRandFloat64() float64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0.5
	}
	v := binary.BigEndian.Uint64(buf[:])
	return float64(v>>11) / (1 << 53)
}

func clampUnit(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v >= 1 {
		return 1 - 1e-12
	}
	return v
}
