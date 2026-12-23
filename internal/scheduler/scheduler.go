package scheduler

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
)

type jobEntry struct {
	id              string
	job             Job
	org             string
	principal       string
	recheckInterval time.Duration
	backoff         BackoffPolicy
	initialDelay    time.Duration

	state               JobState
	nextRunAt           time.Time
	nextTrigger         TriggerKind
	lastScheduledAt     time.Time
	lastStartedAt       time.Time
	lastCompletedAt     time.Time
	lastSuccessAt       time.Time
	lastDuration        time.Duration
	lastBacklog         time.Duration
	maxBacklog          time.Duration
	suspendedUntil      time.Time
	consecutiveFailures int
	totalRuns           uint64
	totalSuccesses      uint64
	totalFailures       uint64
	overrunScans        uint64
	abandonedScans      uint64
	pendingHint         bool
	pendingHintAt       time.Time
	lastErrorClass      ErrorKind
	lastError           string
}

type dispatchItem struct {
	entry       *jobEntry
	scheduledAt time.Time
	startedAt   time.Time
	backlog     time.Duration
	trigger     TriggerKind
	attempt     int
}

// Scheduler runs periodic and hint-triggered polling jobs across a bounded
// worker pool with reserved inventory/event capacity, zero overlapping scans
// per partition, organisation-fair round-robin turn-taking, jitter, backoff,
// Retry-After handling and denied-read suspension.
type Scheduler struct {
	workers                int
	reservedWorkers        int
	maxConsecutiveReserved int
	initialJitter          time.Duration
	backoff                BackoffPolicy
	capabilityRecheck      time.Duration
	clock                  Clock
	randFn                 RandFunc
	classifyError          ErrorClassifier
	onJobResult            func(JobResult)
	budget                 *Budget

	mu                  sync.Mutex
	jobs                map[string]*jobEntry
	byPartition         map[snapshot.PartitionKey]string
	lastOrgReserved     string
	lastOrgGeneral      string
	consecutiveReserved int

	activeTotal         int
	activeReserved      int
	activeGeneral       int
	totalDispatches     uint64
	totalOverrunScans   uint64
	totalAbandonedScans uint64
	maxObservedBacklog  time.Duration

	started  bool
	stopping bool
	stopped  bool

	ctx    context.Context
	cancel context.CancelFunc
	wakeup chan struct{}
	workCh chan dispatchItem
	doneCh chan struct{}
}

// New constructs a validated Scheduler without starting background goroutines.
func New(cfg Config) (*Scheduler, error) {
	workers := cfg.Workers
	if workers == 0 {
		workers = config.DefaultWorkers
	}
	if workers < 1 {
		return nil, fmt.Errorf("%w: workers must be >= 1, got %d", ErrInvalidConfig, workers)
	}

	reserved := 0
	if cfg.ReservedWorkers == nil {
		if workers >= 2 {
			reserved = 1
		}
	} else {
		reserved = *cfg.ReservedWorkers
		if reserved < 0 {
			return nil, fmt.Errorf("%w: reserved workers must be >= 0, got %d", ErrInvalidConfig, reserved)
		}
		if workers == 1 && reserved > 0 {
			return nil, fmt.Errorf("%w: reserved workers must be 0 when workers == 1, got %d", ErrInvalidConfig, reserved)
		}
		if workers >= 2 && reserved >= workers {
			return nil, fmt.Errorf("%w: reserved workers (%d) must be < total workers (%d) so general jobs can run", ErrInvalidConfig, reserved, workers)
		}
	}

	maxConsec := cfg.MaxConsecutiveReserved
	if maxConsec <= 0 {
		maxConsec = DefaultMaxConsecutiveReserved
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = DefaultCapabilityRecheckInterval
	}
	clk := cfg.Clock
	if clk == nil {
		clk = SystemClock{}
	}
	randFn := cfg.Rand
	if randFn == nil {
		randFn = cryptoRandFloat64
	}

	return &Scheduler{
		workers:                workers,
		reservedWorkers:        reserved,
		maxConsecutiveReserved: maxConsec,
		initialJitter:          cfg.InitialJitter,
		backoff:                cfg.Backoff.normalized(),
		capabilityRecheck:      recheck,
		clock:                  clk,
		randFn:                 randFn,
		classifyError:          cfg.ClassifyError,
		onJobResult:            cfg.OnJobResult,
		budget:                 cfg.Budget,
		jobs:                   make(map[string]*jobEntry),
		byPartition:            make(map[snapshot.PartitionKey]string),
		wakeup:                 make(chan struct{}, 1),
		doneCh:                 make(chan struct{}),
	}, nil
}

// Register adds a job to the scheduler. It may be called before or after Start.
// Duplicate job IDs or PartitionKeys are rejected with ErrDuplicateJob.
func (s *Scheduler) Register(job Job) error {
	if job.Run == nil {
		return fmt.Errorf("%w: job Run function must not be nil", ErrInvalidJob)
	}
	if job.Interval <= 0 {
		return fmt.Errorf("%w: job interval must be > 0, got %v", ErrInvalidJob, job.Interval)
	}
	if job.Timeout < 0 {
		return fmt.Errorf("%w: job timeout must be >= 0, got %v", ErrInvalidJob, job.Timeout)
	}
	if job.Class == "" {
		job.Class = ClassStandard
	}
	if !job.Class.IsValid() {
		return fmt.Errorf("%w: invalid job class %q", ErrInvalidJob, job.Class)
	}

	hasPartition := job.Partition != (snapshot.PartitionKey{})
	id := strings.TrimSpace(job.ID)
	if id == "" {
		if err := job.Partition.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidJob, err)
		}
		id = PartitionJobID(job.Partition)
		hasPartition = true
	} else if hasPartition {
		if err := job.Partition.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidJob, err)
		}
	}

	org := strings.TrimSpace(job.Organization)
	if org == "" {
		org = strings.TrimSpace(job.Partition.OrganizationID)
	}
	if org == "" {
		org = "_global"
	}
	principal := normalizePrincipal(job.Principal)

	recheck := job.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = s.capabilityRecheck
	}
	backoff := s.backoff
	if job.Backoff != nil {
		backoff = job.Backoff.normalized()
	}
	initDelay := s.computeInitialJitter(job)

	entry := &jobEntry{
		id:              id,
		job:             job,
		org:             org,
		principal:       principal,
		recheckInterval: recheck,
		backoff:         backoff,
		initialDelay:    initDelay,
		state:           JobStateIdle,
		nextTrigger:     TriggerScheduled,
	}

	s.mu.Lock()
	if s.stopping || s.stopped {
		s.mu.Unlock()
		return ErrStopped
	}
	if _, dup := s.jobs[id]; dup {
		s.mu.Unlock()
		return fmt.Errorf("%w: job id %q", ErrDuplicateJob, id)
	}
	if hasPartition {
		if existingID, dup := s.byPartition[job.Partition]; dup {
			s.mu.Unlock()
			return fmt.Errorf("%w: partition already registered as %q", ErrDuplicateJob, existingID)
		}
		s.byPartition[job.Partition] = id
	}
	if s.started {
		entry.nextRunAt = s.clock.Now().UTC().Add(initDelay)
	}
	s.jobs[id] = entry
	started := s.started
	s.mu.Unlock()

	if started {
		s.signalWakeup()
	}
	return nil
}

func (s *Scheduler) computeInitialJitter(job Job) time.Duration {
	var maxJitter time.Duration
	switch {
	case job.MaxJitter < 0:
		return 0
	case job.MaxJitter > 0:
		maxJitter = job.MaxJitter
	case s.initialJitter < 0:
		return 0
	case s.initialJitter > 0:
		maxJitter = s.initialJitter
	default:
		maxJitter = min(job.Interval/10, DefaultMaxInitialJitter)
	}
	if maxJitter <= 0 {
		return 0
	}
	return time.Duration(clampUnit(s.randFn()) * float64(maxJitter))
}

// Start launches the coordinator and bounded worker pool. Canceling ctx stops
// admission, cancels in-flight job contexts and shuts the scheduler down cleanly.
func (s *Scheduler) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return ErrAlreadyStarted
	}
	if s.stopping || s.stopped {
		s.mu.Unlock()
		return ErrStopped
	}
	now := s.clock.Now().UTC()
	for _, entry := range s.jobs {
		entry.nextRunAt = now.Add(entry.initialDelay)
		entry.nextTrigger = TriggerScheduled
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	s.workCh = make(chan dispatchItem, s.workers)
	s.started = true
	s.mu.Unlock()

	var workerWG sync.WaitGroup
	for range s.workers {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			s.workerLoop()
		}()
	}

	go func() {
		defer close(s.doneCh)
		s.coordinatorLoop()
		close(s.workCh)
		workerWG.Wait()
		s.mu.Lock()
		s.stopped = true
		s.stopping = true
		s.mu.Unlock()
	}()

	return nil
}

// Trigger submits an on-demand hint for the job owning key. If the job is idle,
// it wakes immediately; if running, concurrent hints coalesce into at most one
// follow-up run after completion. Suspended (denied) jobs ignore hints until
// their capability recheck interval elapses.
func (s *Scheduler) Trigger(key snapshot.PartitionKey) bool {
	s.mu.Lock()
	id, ok := s.byPartition[key]
	s.mu.Unlock()
	if !ok {
		return false
	}
	return s.TriggerByID(id)
}

// TriggerByID submits an on-demand hint for the job registered under id.
func (s *Scheduler) TriggerByID(id string) bool {
	s.mu.Lock()
	entry, ok := s.jobs[id]
	if !ok || s.stopping || s.stopped {
		s.mu.Unlock()
		return false
	}
	if entry.state == JobStateSuspended {
		s.mu.Unlock()
		return false
	}
	now := s.clock.Now().UTC()
	if entry.state == JobStateRunning {
		if !entry.pendingHint {
			entry.pendingHint = true
			entry.pendingHintAt = now
		}
		s.mu.Unlock()
		return true
	}
	if entry.state == JobStateBackoff {
		// Respect active backoff / Retry-After delay; job is already scheduled at nextRunAt.
		s.mu.Unlock()
		return true
	}
	if entry.nextRunAt.After(now) {
		entry.nextRunAt = now
	}
	entry.nextTrigger = TriggerHint
	started := s.started
	s.mu.Unlock()

	if started {
		s.signalWakeup()
	}
	return true
}

// Shutdown stops admitting new runs, cancels in-flight job contexts, and waits
// until all workers and coordinator goroutines exit or ctx expires.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if !s.started {
		alreadyStopped := s.stopped
		s.stopping = true
		s.stopped = true
		s.mu.Unlock()
		if !alreadyStopped {
			close(s.doneCh)
		}
		return nil
	}
	s.stopping = true
	cancel := s.cancel
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.signalWakeup()

	select {
	case <-s.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop shuts the scheduler down and waits until all goroutines exit.
func (s *Scheduler) Stop() {
	_ = s.Shutdown(context.Background())
}

// Done returns a channel that is closed once the scheduler has completely
// stopped and all worker goroutines have exited.
func (s *Scheduler) Done() <-chan struct{} {
	return s.doneCh
}

// Stats returns an immutable, deterministically sorted snapshot of scheduler
// health, worker usage, backlog ages, overrun/abandoned scan counts and budget state.
func (s *Scheduler) Stats() SchedulerStats {
	s.mu.Lock()
	now := s.clock.Now().UTC()
	jobs := make([]JobStatus, 0, len(s.jobs))
	readyJobs := 0
	suspendedJobs := 0
	var maxCurrentBacklog time.Duration

	for _, e := range s.jobs {
		var curBacklog time.Duration
		if e.state == JobStateRunning {
			curBacklog = e.lastBacklog
		} else if !e.nextRunAt.IsZero() && !e.nextRunAt.After(now) && e.state != JobStateSuspended {
			curBacklog = now.Sub(e.nextRunAt)
			readyJobs++
		}
		if e.state == JobStateSuspended {
			suspendedJobs++
		}
		if curBacklog > maxCurrentBacklog {
			maxCurrentBacklog = curBacklog
		}
		jobs = append(jobs, JobStatus{
			ID:                  e.id,
			Partition:           e.job.Partition,
			Organization:        e.org,
			Principal:           e.principal,
			Class:               e.job.Class,
			Interval:            e.job.Interval,
			State:               e.state,
			NextRunAt:           e.nextRunAt,
			LastScheduledAt:     e.lastScheduledAt,
			LastStartedAt:       e.lastStartedAt,
			LastCompletedAt:     e.lastCompletedAt,
			LastSuccessAt:       e.lastSuccessAt,
			LastDuration:        e.lastDuration,
			LastBacklog:         e.lastBacklog,
			CurrentBacklog:      curBacklog,
			MaxBacklog:          max(e.maxBacklog, curBacklog),
			SuspendedUntil:      e.suspendedUntil,
			ConsecutiveFailures: e.consecutiveFailures,
			TotalRuns:           e.totalRuns,
			TotalSuccesses:      e.totalSuccesses,
			TotalFailures:       e.totalFailures,
			OverrunScans:        e.overrunScans,
			AbandonedScans:      e.abandonedScans,
			PendingHint:         e.pendingHint,
			LastErrorClass:      e.lastErrorClass,
			LastError:           e.lastError,
		})
	}
	stats := SchedulerStats{
		Running:             s.started && !s.stopping && !s.stopped,
		Workers:             s.workers,
		ReservedWorkers:     s.reservedWorkers,
		ActiveWorkers:       s.activeTotal,
		ActiveReserved:      s.activeReserved,
		ActiveGeneral:       s.activeGeneral,
		ReadyJobs:           readyJobs,
		SuspendedJobs:       suspendedJobs,
		TotalDispatches:     s.totalDispatches,
		TotalOverrunScans:   s.totalOverrunScans,
		TotalAbandonedScans: s.totalAbandonedScans,
		MaxCurrentBacklog:   maxCurrentBacklog,
		MaxObservedBacklog:  max(s.maxObservedBacklog, maxCurrentBacklog),
		Jobs:                jobs,
	}
	budget := s.budget
	s.mu.Unlock()

	slices.SortFunc(stats.Jobs, func(a, b JobStatus) int {
		return cmp.Compare(a.ID, b.ID)
	})
	if budget != nil {
		bs := budget.Stats()
		stats.Budget = &bs
	}
	return stats
}

func (s *Scheduler) signalWakeup() {
	select {
	case s.wakeup <- struct{}{}:
	default:
	}
}

func (s *Scheduler) coordinatorLoop() {
	for {
		s.mu.Lock()
		if s.stopping || s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		now := s.clock.Now().UTC()
		for s.activeTotal < s.workers {
			item, ok := s.pickNextJobLocked(now)
			if !ok {
				break
			}
			// workCh has capacity s.workers and activeTotal <= s.workers, so
			// this send never blocks.
			s.workCh <- item
		}
		nextDue, hasNext := s.nextWakeupLocked(now)
		s.mu.Unlock()

		if hasNext {
			timer := newTimerAt(s.clock, nextDue)
			select {
			case <-s.ctx.Done():
				timer.Stop()
				return
			case <-s.wakeup:
				timer.Stop()
			case <-timer.C():
			}
		} else {
			select {
			case <-s.ctx.Done():
				return
			case <-s.wakeup:
			}
		}
	}
}

func (s *Scheduler) pickNextJobLocked(now time.Time) (dispatchItem, bool) {
	generalLimit := s.workers - s.reservedWorkers
	allowGeneral := s.activeGeneral < generalLimit

	readyReserved := make(map[string][]*jobEntry)
	readyGeneral := make(map[string][]*jobEntry)

	for _, e := range s.jobs {
		if e.state == JobStateRunning {
			continue
		}
		if e.nextRunAt.After(now) {
			continue
		}
		if e.job.Class.IsReserved() {
			readyReserved[e.org] = append(readyReserved[e.org], e)
		} else if allowGeneral {
			readyGeneral[e.org] = append(readyGeneral[e.org], e)
		}
	}

	hasReserved := len(readyReserved) > 0
	hasGeneral := allowGeneral && len(readyGeneral) > 0
	if !hasReserved && !hasGeneral {
		return dispatchItem{}, false
	}

	useReserved := false
	switch {
	case hasReserved && !hasGeneral:
		useReserved = true
		if allowGeneral {
			s.consecutiveReserved = 0
		}
	case !hasReserved && hasGeneral:
		useReserved = false
		s.consecutiveReserved = 0
	default:
		// Both tiers have ready jobs and a general slot is available.
		// Prefer reserved inventory/event jobs up to maxConsecutiveReserved
		// dispatches so general jobs have a strict starvation bound.
		if s.consecutiveReserved >= s.maxConsecutiveReserved {
			useReserved = false
			s.consecutiveReserved = 0
		} else {
			useReserved = true
			s.consecutiveReserved++
		}
	}

	var chosen *jobEntry
	if useReserved {
		chosen = selectFairEntry(readyReserved, &s.lastOrgReserved)
	} else {
		chosen = selectFairEntry(readyGeneral, &s.lastOrgGeneral)
	}

	scheduledAt := chosen.nextRunAt
	trigger := chosen.nextTrigger
	backlog := max(now.Sub(scheduledAt), 0)

	chosen.state = JobStateRunning
	chosen.lastScheduledAt = scheduledAt
	chosen.lastStartedAt = now
	chosen.lastBacklog = backlog
	if backlog > chosen.maxBacklog {
		chosen.maxBacklog = backlog
	}
	if backlog > s.maxObservedBacklog {
		s.maxObservedBacklog = backlog
	}

	s.activeTotal++
	if chosen.job.Class.IsReserved() {
		s.activeReserved++
	} else {
		s.activeGeneral++
	}
	s.totalDispatches++

	return dispatchItem{
		entry:       chosen,
		scheduledAt: scheduledAt,
		startedAt:   now,
		backlog:     backlog,
		trigger:     trigger,
		attempt:     chosen.consecutiveFailures + 1,
	}, true
}

func selectFairEntry(byOrg map[string][]*jobEntry, lastOrg *string) *jobEntry {
	orgs := rotatedKeys(byOrg, *lastOrg)
	org := orgs[0]
	*lastOrg = org
	candidates := byOrg[org]
	slices.SortFunc(candidates, func(a, b *jobEntry) int {
		if c := a.nextRunAt.Compare(b.nextRunAt); c != 0 {
			return c
		}
		if c := cmp.Compare(a.job.Class.priorityRank(), b.job.Class.priorityRank()); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	return candidates[0]
}

func (s *Scheduler) nextWakeupLocked(now time.Time) (time.Time, bool) {
	var earliest time.Time
	found := false
	for _, e := range s.jobs {
		if e.state == JobStateRunning {
			continue
		}
		if !e.nextRunAt.After(now) {
			continue
		}
		if !found || e.nextRunAt.Before(earliest) {
			earliest = e.nextRunAt
			found = true
		}
	}
	return earliest, found
}

func (s *Scheduler) workerLoop() {
	for item := range s.workCh {
		if s.ctx.Err() != nil {
			s.abortUnstarted(item.entry)
			continue
		}
		s.executeItem(item)
	}
}

func (s *Scheduler) abortUnstarted(entry *jobEntry) {
	s.mu.Lock()
	s.activeTotal--
	if entry.job.Class.IsReserved() {
		s.activeReserved--
	} else {
		s.activeGeneral--
	}
	entry.state = JobStateIdle
	s.mu.Unlock()
}

func (s *Scheduler) executeItem(item dispatchItem) {
	entry := item.entry

	tally := &errorTally{counts: make(map[ErrorKind]int)}
	runCtx, runCancel := context.WithCancel(context.WithValue(s.ctx, errorTallyKey{}, tally))
	var timedOut atomic.Bool
	var stopTimer func()
	if entry.job.Timeout > 0 {
		timer := s.clock.NewTimer(entry.job.Timeout)
		done := make(chan struct{})
		var watchWG sync.WaitGroup
		watchWG.Add(1)
		go func() {
			defer watchWG.Done()
			select {
			case <-timer.C():
				timedOut.Store(true)
				runCancel()
			case <-done:
			case <-runCtx.Done():
			}
		}()
		stopTimer = func() {
			close(done)
			timer.Stop()
			watchWG.Wait()
		}
	}

	rc := RunContext{
		JobID:        entry.id,
		Partition:    entry.job.Partition,
		Organization: entry.org,
		Principal:    entry.principal,
		Class:        entry.job.Class,
		Clock:        s.clock,
		ScheduledAt:  item.scheduledAt,
		StartedAt:    item.startedAt,
		Backlog:      item.backlog,
		Trigger:      item.trigger,
		Attempt:      item.attempt,
	}

	err := entry.job.Run(runCtx, rc)
	if stopTimer != nil {
		stopTimer()
	}
	runCancel()

	completedAt := s.clock.Now().UTC()
	duration := max(completedAt.Sub(item.startedAt), 0)

	s.finishItem(item, completedAt, duration, err, timedOut.Load(), tally)
}

func (s *Scheduler) finishItem(item dispatchItem, completedAt time.Time, duration time.Duration, err error, didTimeout bool, tally *errorTally) {
	entry := item.entry

	s.mu.Lock()
	s.activeTotal--
	if entry.job.Class.IsReserved() {
		s.activeReserved--
	} else {
		s.activeGeneral--
	}

	entry.lastCompletedAt = completedAt
	entry.lastDuration = duration
	entry.totalRuns++
	if duration > entry.job.Interval {
		entry.overrunScans++
		s.totalOverrunScans++
	}

	switch {
	case didTimeout && s.ctx.Err() == nil:
		entry.abandonedScans++
		s.totalAbandonedScans++
		entry.totalFailures++
		entry.consecutiveFailures++
		entry.lastErrorClass = ErrorTransient
		if err != nil {
			entry.lastError = err.Error()
		} else {
			entry.lastError = "job timed out"
		}
		entry.pendingHint = false
		entry.pendingHintAt = time.Time{}
		delay := entry.backoff.delay(entry.consecutiveFailures, 0, s.randFn)
		entry.state = JobStateBackoff
		entry.nextRunAt = completedAt.Add(delay)
		entry.nextTrigger = TriggerRetry

	case s.ctx.Err() != nil:
		if err != nil {
			entry.abandonedScans++
			s.totalAbandonedScans++
			entry.lastErrorClass = ErrorCanceled
			entry.lastError = err.Error()
		} else {
			entry.totalSuccesses++
			entry.lastSuccessAt = completedAt
			entry.consecutiveFailures = 0
			entry.lastErrorClass = ErrorNone
			entry.lastError = ""
		}
		entry.state = JobStateIdle

	case err == nil:
		entry.totalSuccesses++
		entry.lastSuccessAt = completedAt
		entry.consecutiveFailures = 0
		entry.lastErrorClass = ErrorNone
		entry.lastError = ""
		entry.suspendedUntil = time.Time{}
		entry.state = JobStateIdle
		if entry.pendingHint {
			entry.pendingHint = false
			entry.pendingHintAt = time.Time{}
			entry.nextRunAt = completedAt
			entry.nextTrigger = TriggerHint
		} else {
			nextAt := item.startedAt.Add(entry.job.Interval)
			if nextAt.Before(completedAt) {
				nextAt = completedAt
			}
			entry.nextRunAt = nextAt
			entry.nextTrigger = TriggerScheduled
		}

	default:
		cls := s.classify(err)
		entry.totalFailures++
		entry.lastErrorClass = cls.Kind
		entry.lastError = err.Error()
		entry.pendingHint = false
		entry.pendingHintAt = time.Time{}

		switch cls.Kind {
		case ErrorDenied, ErrorUnavailable:
			entry.consecutiveFailures++
			entry.state = JobStateSuspended
			entry.suspendedUntil = completedAt.Add(entry.recheckInterval)
			entry.nextRunAt = entry.suspendedUntil
			entry.nextTrigger = TriggerCapabilityRecheck
		case ErrorRateLimited, ErrorTransient:
			entry.consecutiveFailures++
			delay := entry.backoff.delay(entry.consecutiveFailures, cls.RetryAfter, s.randFn)
			entry.state = JobStateBackoff
			entry.nextRunAt = completedAt.Add(delay)
			entry.nextTrigger = TriggerRetry
		case ErrorCanceled:
			entry.abandonedScans++
			s.totalAbandonedScans++
			entry.consecutiveFailures++
			delay := entry.backoff.delay(entry.consecutiveFailures, 0, s.randFn)
			entry.state = JobStateBackoff
			entry.nextRunAt = completedAt.Add(delay)
			entry.nextTrigger = TriggerRetry
		default: // ErrorPermanent
			entry.consecutiveFailures++
			entry.state = JobStateIdle
			nextAt := item.startedAt.Add(entry.job.Interval)
			if nextAt.Before(completedAt) {
				nextAt = completedAt
			}
			entry.nextRunAt = nextAt
			entry.nextTrigger = TriggerScheduled
		}
	}
	resultClass := entry.lastErrorClass
	s.mu.Unlock()

	// A canceled run is a shutdown artefact, not a collector result.
	if s.onJobResult != nil && resultClass != ErrorCanceled {
		s.onJobResult(JobResult{
			JobID:       entry.id,
			Partition:   entry.job.Partition,
			CompletedAt: completedAt,
			Kind:        resultClass,
			Duration:    duration,
			Errors:      tally.result(resultClass),
		})
	}

	s.signalWakeup()
}

func (s *Scheduler) classify(err error) ErrorClassification {
	if err == nil {
		return ErrorClassification{Kind: ErrorNone}
	}
	if s.classifyError != nil {
		if cls := s.classifyError(err); cls.Kind != ErrorNone {
			cls.RetryAfter = max(cls.RetryAfter, 0)
			return cls
		}
	}
	return defaultClassifyError(err)
}
