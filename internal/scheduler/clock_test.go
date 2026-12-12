package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestFakeClockTimersAndSleep(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(start)

	if got := clk.Now(); !got.Equal(start) {
		t.Fatalf("Now() = %v, want %v", got, start)
	}

	// Non-positive duration fires immediately.
	imm := clk.NewTimer(0)
	select {
	case fired := <-imm.C():
		if !fired.Equal(start) {
			t.Fatalf("immediate timer fired at %v, want %v", fired, start)
		}
	default:
		t.Fatal("expected immediate timer to fire synchronously")
	}

	t1 := clk.NewTimer(5 * time.Second)
	t2 := clk.NewTimer(10 * time.Second)
	t3 := clk.NewTimer(15 * time.Second)

	if got := clk.Waiters(); got != 3 {
		t.Fatalf("Waiters() = %d, want 3", got)
	}
	next, ok := clk.NextDeadline()
	if !ok || !next.Equal(start.Add(5*time.Second)) {
		t.Fatalf("NextDeadline() = (%v, %v), want (%v, true)", next, ok, start.Add(5*time.Second))
	}

	// Stop cancels t2 before firing.
	if !t2.Stop() {
		t.Fatal("expected t2.Stop() to return true")
	}
	if t2.Stop() {
		t.Fatal("expected second t2.Stop() to return false")
	}
	if got := clk.Waiters(); got != 2 {
		t.Fatalf("Waiters() after Stop = %d, want 2", got)
	}

	// Reset moves t3 earlier.
	if !t3.Reset(7 * time.Second) {
		t.Fatal("expected t3.Reset() to return true")
	}

	clk.Advance(6 * time.Second)
	select {
	case fired := <-t1.C():
		if !fired.Equal(start.Add(6 * time.Second)) {
			t.Fatalf("t1 fired at %v, want %v", fired, start.Add(6*time.Second))
		}
	default:
		t.Fatal("expected t1 to fire after 6s advance")
	}
	select {
	case <-t2.C():
		t.Fatal("stopped timer t2 must not fire")
	default:
	}
	select {
	case <-t3.C():
		t.Fatal("t3 should not fire before 7s")
	default:
	}

	clk.Advance(1 * time.Second)
	select {
	case <-t3.C():
	default:
		t.Fatal("expected t3 to fire at 7s")
	}

	// Sleep honors context cancellation cleanly.
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- clk.Sleep(ctx, 30*time.Second)
	}()
	if err := clk.WaitForWaiters(context.Background(), 1); err != nil {
		t.Fatalf("WaitForWaiters: %v", err)
	}
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("Sleep err = %v, want context.Canceled", err)
	}
	if got := clk.Waiters(); got != 0 {
		t.Fatalf("Waiters() after Sleep cancel = %d, want 0", got)
	}
}

func TestNewSeededRandDeterministicAndBounded(t *testing.T) {
	r1 := NewSeededRand(42)
	r2 := NewSeededRand(42)

	for i := range 100 {
		v1 := r1()
		v2 := r2()
		if v1 != v2 {
			t.Fatalf("sample %d mismatch: %v != %v", i, v1, v2)
		}
		if v1 < 0 || v1 >= 1 {
			t.Fatalf("sample %d out of [0,1): %v", i, v1)
		}
	}
	if ZeroRand() != 0 {
		t.Fatalf("ZeroRand() = %v, want 0", ZeroRand())
	}
}
