package webhooks

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
)

type enqueueStatus int

const (
	enqueueAccepted enqueueStatus = iota
	enqueueCoalesced
	enqueueDropped
	enqueueStopped
)

type hintKey struct {
	sourceID string
	kind     HintKind
	entityID string
}

type queuedHint struct {
	hint    Hint
	readyAt time.Time
}

type reconcileResultFn func(hint Hint, outcome string)

// hintQueue is a bounded, coalescing FIFO queue with a fixed worker pool.
// Repeated hints for the same (source, kind, entity) collapse in place while
// pending or into at most one follow-up while in flight.
type hintQueue struct {
	maxSize          int
	workers          int
	coalesceDelay    time.Duration
	reconcileTimeout time.Duration
	reconciler       Reconciler
	clock            func() time.Time
	logger           *slog.Logger
	onResult         reconcileResultFn

	mu       sync.Mutex
	started  bool
	stopping bool
	stopped  bool
	order    []hintKey
	pending  map[hintKey]queuedHint
	inFlight map[hintKey]struct{}
	requeue  map[hintKey]Hint

	notifyCh  chan struct{}
	cancel    context.CancelFunc
	workersWG sync.WaitGroup
}

func newHintQueue(
	maxSize, workers int,
	coalesceDelay, reconcileTimeout time.Duration,
	reconciler Reconciler,
	clock func() time.Time,
	logger *slog.Logger,
	onResult reconcileResultFn,
) *hintQueue {
	return &hintQueue{
		maxSize:          maxSize,
		workers:          workers,
		coalesceDelay:    coalesceDelay,
		reconcileTimeout: reconcileTimeout,
		reconciler:       reconciler,
		clock:            clock,
		logger:           logger,
		onResult:         onResult,
		pending:          make(map[hintKey]queuedHint),
		inFlight:         make(map[hintKey]struct{}),
		requeue:          make(map[hintKey]Hint),
		notifyCh:         make(chan struct{}, 1),
	}
}

func makeHintKey(h Hint) hintKey {
	entityID := h.RunID
	if h.Kind != HintKindRun || entityID == "" {
		entityID = h.WorkspaceID
	}
	return hintKey{
		sourceID: h.SourceID,
		kind:     h.Kind,
		entityID: entityID,
	}
}

// Enqueue admits hint without blocking. Duplicate keys coalesce in place.
func (q *hintQueue) Enqueue(hint Hint) enqueueStatus {
	key := makeHintKey(hint)
	now := q.clock().UTC()

	q.mu.Lock()
	if q.stopping || q.stopped {
		q.mu.Unlock()
		return enqueueStopped
	}

	if existing, ok := q.pending[key]; ok {
		existing.hint = mergeHint(existing.hint, hint)
		q.pending[key] = existing
		q.mu.Unlock()
		return enqueueCoalesced
	}

	if _, running := q.inFlight[key]; running {
		if existing, ok := q.requeue[key]; ok {
			q.requeue[key] = mergeHint(existing, hint)
			q.mu.Unlock()
			return enqueueCoalesced
		}
		if len(q.pending)+len(q.requeue) >= q.maxSize {
			q.mu.Unlock()
			return enqueueDropped
		}
		q.requeue[key] = hint
		q.mu.Unlock()
		return enqueueCoalesced
	}

	if len(q.pending)+len(q.requeue) >= q.maxSize {
		q.mu.Unlock()
		return enqueueDropped
	}

	readyAt := now
	if q.coalesceDelay > 0 {
		readyAt = now.Add(q.coalesceDelay)
	}
	q.pending[key] = queuedHint{hint: hint, readyAt: readyAt}
	q.order = append(q.order, key)
	q.mu.Unlock()

	q.signal()
	return enqueueAccepted
}

func mergeHint(older, newer Hint) Hint {
	merged := newer
	if older.SourceTime.After(newer.SourceTime) {
		merged.SourceTime = older.SourceTime
	}
	if merged.WorkspaceID == "" {
		merged.WorkspaceID = older.WorkspaceID
	}
	if merged.AssessmentID == "" {
		merged.AssessmentID = older.AssessmentID
	}
	if merged.OrganizationID == "" {
		merged.OrganizationID = older.OrganizationID
	}
	return merged
}

func (q *hintQueue) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	q.mu.Lock()
	if q.started {
		q.mu.Unlock()
		return ErrAlreadyStarted
	}
	if q.stopping || q.stopped {
		q.mu.Unlock()
		return ErrStopped
	}
	workerCtx, cancel := context.WithCancel(ctx)
	q.cancel = cancel
	q.started = true
	q.mu.Unlock()

	for range q.workers {
		q.workersWG.Add(1)
		go func() {
			defer q.workersWG.Done()
			q.workerLoop(workerCtx)
		}()
	}
	q.signal()
	return nil
}

func (q *hintQueue) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	q.mu.Lock()
	wasStarted := q.started
	q.stopping = true
	cancel := q.cancel
	// Discard queued-but-not-yet-started hints on shutdown; polling repairs them.
	clear(q.pending)
	clear(q.requeue)
	q.order = nil
	q.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	q.signal()

	if !wasStarted {
		q.mu.Lock()
		q.stopped = true
		q.mu.Unlock()
		return nil
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		q.workersWG.Wait()
	}()

	select {
	case <-done:
		q.mu.Lock()
		q.stopped = true
		q.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *hintQueue) stats() (running bool, depth, inFlight int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.started && !q.stopping && !q.stopped, len(q.pending) + len(q.requeue), len(q.inFlight)
}

func (q *hintQueue) signal() {
	select {
	case q.notifyCh <- struct{}{}:
	default:
	}
}

func (q *hintQueue) workerLoop(ctx context.Context) {
	for {
		key, hint, wait, ok := q.popNext()
		if ok {
			q.executeHint(ctx, key, hint)
			continue
		}
		if ctx.Err() != nil {
			return
		}
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-q.notifyCh:
				timer.Stop()
			case <-timer.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-q.notifyCh:
		}
	}
}

func (q *hintQueue) popNext() (hintKey, Hint, time.Duration, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.stopping || len(q.order) == 0 {
		return hintKey{}, Hint{}, 0, false
	}

	now := q.clock().UTC()
	var minWait time.Duration
	for i, key := range q.order {
		item, ok := q.pending[key]
		if !ok {
			continue
		}
		if !item.readyAt.After(now) {
			delete(q.pending, key)
			q.order = append(q.order[:i], q.order[i+1:]...)
			q.inFlight[key] = struct{}{}
			return key, item.hint, 0, true
		}
		wait := item.readyAt.Sub(now)
		if minWait == 0 || wait < minWait {
			minWait = wait
		}
	}
	return hintKey{}, Hint{}, minWait, false
}

func (q *hintQueue) executeHint(ctx context.Context, key hintKey, hint Hint) {
	defer q.finishHint(key)

	runCtx, cancel := context.WithTimeout(ctx, q.reconcileTimeout)
	defer cancel()

	err := q.reconciler.ReconcileHint(runCtx, hint)
	outcome := ReconcileOutcomeOK
	if err != nil {
		if errors.Is(err, ErrReconcileSkipped) {
			outcome = ReconcileOutcomeSkipped
		} else {
			outcome = ReconcileOutcomeError
			if ctx.Err() == nil && q.logger != nil {
				q.logger.Warn("webhook hint reconciliation failed",
					"source", hint.SourceID,
					"hint_kind", string(hint.Kind),
					"error", otlp.SanitizeErrorMessage(err.Error()),
				)
			}
		}
	}
	if q.onResult != nil {
		q.onResult(hint, outcome)
	}
}

func (q *hintQueue) finishHint(key hintKey) {
	q.mu.Lock()
	delete(q.inFlight, key)
	promoted := false
	if !q.stopping {
		if followUp, ok := q.requeue[key]; ok {
			delete(q.requeue, key)
			readyAt := q.clock().UTC()
			if q.coalesceDelay > 0 {
				readyAt = readyAt.Add(q.coalesceDelay)
			}
			q.pending[key] = queuedHint{hint: followUp, readyAt: readyAt}
			q.order = append(q.order, key)
			promoted = true
		}
	}
	q.mu.Unlock()

	if promoted {
		q.signal()
	}
}
