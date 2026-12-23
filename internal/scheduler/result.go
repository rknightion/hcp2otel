package scheduler

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
)

// JobResult describes one finished job run.
type JobResult struct {
	JobID       string
	Partition   snapshot.PartitionKey
	CompletedAt time.Time
	// Kind is the error class of the run, ErrorNone when it succeeded.
	Kind     ErrorKind
	Duration time.Duration
	// Errors counts the errors the run met by class, including those reported
	// with RecordError that did not fail it. A failed run has at least one.
	Errors map[ErrorKind]int
}

type errorTallyKey struct{}

type errorTally struct {
	mu     sync.Mutex
	counts map[ErrorKind]int
}

// RecordError counts one error against the job run that ctx belongs to. It does
// not fail the run. Outside a job run, or for a cancellation, it does nothing.
func RecordError(ctx context.Context, kind ErrorKind) {
	t, ok := ctx.Value(errorTallyKey{}).(*errorTally)
	if !ok || kind == ErrorNone || kind == ErrorCanceled {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.counts[kind]++
}

// result returns the counted errors. A run that failed without a counted error
// gets one of its own class.
func (t *errorTally) result(kind ErrorKind) map[ErrorKind]int {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := maps.Clone(t.counts)
	if len(out) == 0 && kind != ErrorNone {
		out[kind] = 1
	}
	return out
}
