package scheduler

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"
)

func TestSchedulerReportsRunErrors(t *testing.T) {
	cases := map[string]struct {
		run      func(context.Context) error
		wantKind ErrorKind
		want     map[ErrorKind]int
	}{
		"clean run": {
			run: func(context.Context) error { return nil },
		},
		"errors that did not fail the run": {
			run: func(ctx context.Context) error {
				RecordError(ctx, ErrorDenied)
				RecordError(ctx, ErrorDenied)
				RecordError(ctx, ErrorTransient)
				RecordError(ctx, ErrorCanceled)
				return nil
			},
			want: map[ErrorKind]int{ErrorDenied: 2, ErrorTransient: 1},
		},
		"failed without a counted error": {
			run:      func(context.Context) error { return AsUnavailable(errors.New("404")) },
			wantKind: ErrorUnavailable,
			want:     map[ErrorKind]int{ErrorUnavailable: 1},
		},
		"failed with its error already counted": {
			run: func(ctx context.Context) error {
				RecordError(ctx, ErrorUnavailable)
				return AsUnavailable(errors.New("404"))
			},
			wantKind: ErrorUnavailable,
			want:     map[ErrorKind]int{ErrorUnavailable: 1},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			clk := NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
			got := make(chan JobResult, 1)
			s, err := New(Config{
				Workers:       1,
				InitialJitter: NoJitter,
				Clock:         clk,
				Rand:          ZeroRand,
				OnJobResult:   func(r JobResult) { got <- r },
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Register(Job{
				Partition: testPartition("org-alpha", "stacks"),
				Class:     ClassDetail,
				Interval:  time.Hour,
				Run: func(ctx context.Context, _ RunContext) error {
					clk.Advance(3 * time.Second)
					return tc.run(ctx)
				},
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			select {
			case r := <-got:
				if r.Kind != tc.wantKind || r.Duration != 3*time.Second || !maps.Equal(r.Errors, tc.want) {
					t.Fatalf("result = %+v, want kind %q, 3s and errors %v", r, tc.wantKind, tc.want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no result reported")
			}
		})
	}
}
