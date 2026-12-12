package otlp

import (
	"context"
	"fmt"
	"sync"
)

type queueEntry[T any] struct {
	item  T
	bytes int64
}

// boundedQueue provides a thread-safe, bounded FIFO queue supporting both
// non-blocking drop admission and context-bounded backpressure waits, plus
// flush synchronization and clean shutdown draining.
type boundedQueue[T any] struct {
	mu           sync.Mutex
	maxItems     int
	maxBytes     int64
	entries      []queueEntry[T]
	queuedBytes  int64
	pushedSeq    uint64
	completedSeq uint64
	closed       bool

	notEmpty  chan struct{}
	spaceFree chan struct{}
	flushed   chan struct{}
	closing   chan struct{}
}

func newBoundedQueue[T any](maxItems int, maxBytes int64) *boundedQueue[T] {
	if maxItems < 1 {
		maxItems = 1
	}
	return &boundedQueue[T]{
		maxItems:  maxItems,
		maxBytes:  maxBytes,
		notEmpty:  make(chan struct{}, 1),
		spaceFree: make(chan struct{}, 1),
		flushed:   make(chan struct{}),
		closing:   make(chan struct{}),
	}
}

func (q *boundedQueue[T]) canFitLocked(sizeBytes int64) bool {
	if len(q.entries) >= q.maxItems {
		return false
	}
	if q.maxBytes > 0 && len(q.entries) > 0 && q.queuedBytes+sizeBytes > q.maxBytes {
		return false
	}
	return true
}

func (q *boundedQueue[T]) tryPush(item T, sizeBytes int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrShuttingDown
	}
	if !q.canFitLocked(sizeBytes) {
		return ErrQueueFull
	}
	q.entries = append(q.entries, queueEntry[T]{item: item, bytes: sizeBytes})
	q.queuedBytes += sizeBytes
	q.pushedSeq++
	signalChan(q.notEmpty)
	return nil
}

func (q *boundedQueue[T]) pushWait(ctx context.Context, item T, sizeBytes int64) error {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return ErrShuttingDown
		}
		if q.canFitLocked(sizeBytes) {
			q.entries = append(q.entries, queueEntry[T]{item: item, bytes: sizeBytes})
			q.queuedBytes += sizeBytes
			q.pushedSeq++
			signalChan(q.notEmpty)
			q.mu.Unlock()
			return nil
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrQueueFull, ctx.Err())
		case <-q.closing:
			return ErrShuttingDown
		case <-q.spaceFree:
		}
	}
}

func (q *boundedQueue[T]) popBatch(maxBatch int) ([]T, bool) {
	if maxBatch < 1 {
		maxBatch = 1
	}
	for {
		q.mu.Lock()
		if len(q.entries) > 0 {
			n := min(maxBatch, len(q.entries))
			out := make([]T, n)
			for i := 0; i < n; i++ {
				out[i] = q.entries[i].item
				q.queuedBytes -= q.entries[i].bytes
			}
			// Shift remaining entries and zero trailing slots for GC.
			copy(q.entries, q.entries[n:])
			clear(q.entries[len(q.entries)-n:])
			q.entries = q.entries[:len(q.entries)-n]
			if q.queuedBytes < 0 {
				q.queuedBytes = 0
			}
			signalChan(q.spaceFree)
			q.mu.Unlock()
			return out, true
		}
		if q.closed {
			q.mu.Unlock()
			return nil, false
		}
		q.mu.Unlock()

		select {
		case <-q.notEmpty:
		case <-q.closing:
		}
	}
}

func (q *boundedQueue[T]) broadcastFlushedLocked() {
	close(q.flushed)
	q.flushed = make(chan struct{})
}

func (q *boundedQueue[T]) markCompleted(n uint64) {
	if n == 0 {
		return
	}
	q.mu.Lock()
	q.completedSeq += n
	q.broadcastFlushedLocked()
	q.mu.Unlock()
}

func (q *boundedQueue[T]) drainRemaining() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.entries) == 0 {
		return nil
	}
	out := make([]T, len(q.entries))
	for i, e := range q.entries {
		out[i] = e.item
	}
	q.entries = nil
	q.queuedBytes = 0
	q.completedSeq += uint64(len(out))
	signalChan(q.spaceFree)
	q.broadcastFlushedLocked()
	return out
}

func (q *boundedQueue[T]) waitFlush(ctx context.Context) error {
	q.mu.Lock()
	target := q.pushedSeq
	q.mu.Unlock()

	for {
		q.mu.Lock()
		if q.completedSeq >= target {
			q.mu.Unlock()
			return nil
		}
		ch := q.flushed
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (q *boundedQueue[T]) beginShutdown() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.closing)
		signalChan(q.notEmpty)
	}
	q.mu.Unlock()
}

func signalChan(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
