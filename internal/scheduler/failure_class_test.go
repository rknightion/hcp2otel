package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
)

func TestSchedulerReportsJobResultClass(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	type result struct {
		part snapshot.PartitionKey
		kind ErrorKind
	}
	var mu sync.Mutex
	var got []result
	reported := make(chan struct{}, 10)
	waitReported := func(what string) {
		t.Helper()
		select {
		case <-reported:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for OnJobResult after %s", what)
		}
	}

	s, err := New(Config{
		Workers:       1,
		InitialJitter: NoJitter,
		Clock:         clk,
		Rand:          ZeroRand,
		OnJobResult: func(p snapshot.PartitionKey, k ErrorKind) {
			mu.Lock()
			got = append(got, result{p, k})
			mu.Unlock()
			reported <- struct{}{}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	part := testPartition("org-alpha", "stacks")
	fail := true
	if err := s.Register(Job{
		Partition: part,
		Class:     ClassDetail,
		Interval:  time.Minute,
		Run: func(context.Context, RunContext) error {
			mu.Lock()
			defer mu.Unlock()
			if fail {
				return AsUnavailable(errors.New("404"))
			}
			return nil
		},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	waitReported("the failing run")
	mu.Lock()
	fail = false
	first := got[0]
	mu.Unlock()
	if first.part != part || first.kind != ErrorUnavailable {
		t.Fatalf("first result = %+v, want %v for %v", first, ErrorUnavailable, part)
	}

	if err := clk.WaitForWaiters(ctx, 1); err != nil {
		t.Fatalf("WaitForWaiters: %v", err)
	}
	clk.Advance(time.Hour)
	waitReported("the recovery run")
	mu.Lock()
	defer mu.Unlock()
	if last := got[len(got)-1]; last.kind != ErrorNone {
		t.Fatalf("recovery kind = %q, want none", last.kind)
	}
}
