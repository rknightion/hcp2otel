package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
)

const (
	// DefaultCapabilityRecheckInterval is how long a denied/hidden read stays
	// suspended before the scheduler probes access again.
	DefaultCapabilityRecheckInterval = 1 * time.Hour
	// DefaultMaxInitialJitter caps automatic per-job startup jitter.
	DefaultMaxInitialJitter = 5 * time.Second
	// DefaultBackoffInitial is the starting delay for transient/429 retry backoff.
	DefaultBackoffInitial = 1 * time.Second
	// DefaultBackoffMax caps exponential backoff delay.
	DefaultBackoffMax = 5 * time.Minute
	// DefaultBackoffFactor is the exponential multiplier applied on consecutive errors.
	DefaultBackoffFactor = 2.0
	// DefaultBackoffJitter is the jitter fraction applied to computed backoff delays.
	DefaultBackoffJitter = 0.25
	// DefaultRateLimitPause is the fallback cooldown applied when a 429 response
	// carries neither Retry-After nor X-RateLimit-Reset.
	DefaultRateLimitPause = 1 * time.Second
	// DefaultMaxConsecutiveReserved bounds how many consecutive reserved-class
	// dispatches may use general slots while a general-class job is ready.
	DefaultMaxConsecutiveReserved = 2
	// NoJitter explicitly disables startup jitter when assigned to Config.InitialJitter
	// or Job.MaxJitter.
	NoJitter time.Duration = -1
)

// Sentinel errors returned by scheduler and budget configuration or lifecycle operations.
var (
	ErrInvalidConfig  = errors.New("invalid scheduler configuration")
	ErrInvalidJob     = errors.New("invalid scheduler job")
	ErrDuplicateJob   = errors.New("duplicate scheduler job")
	ErrAlreadyStarted = errors.New("scheduler already started")
	ErrStopped        = errors.New("scheduler stopped")
)

// JobClass categorizes polling priority and reserved-worker eligibility.
type JobClass string

const (
	// ClassInventory covers bulk inventory scans (organisations, projects, workspaces).
	// Eligible for reserved worker capacity.
	ClassInventory JobClass = "inventory"
	// ClassEvent covers time-sensitive event streams (runs, audit trail).
	// Eligible for reserved worker capacity.
	ClassEvent JobClass = "event"
	// ClassStandard covers regular non-reserved collectors (assessments, agents).
	ClassStandard JobClass = "standard"
	// ClassDetail covers opt-in, deep, or lower-priority detail scans
	// (policy checks, cost estimates, team tokens, deep reconciliations).
	ClassDetail JobClass = "detail"
)

// IsValid reports whether c is a recognized JobClass.
func (c JobClass) IsValid() bool {
	switch c {
	case ClassInventory, ClassEvent, ClassStandard, ClassDetail:
		return true
	default:
		return false
	}
}

// IsReserved reports whether c may consume reserved high-priority worker slots.
func (c JobClass) IsReserved() bool {
	return c == ClassInventory || c == ClassEvent
}

// priorityRank orders classes from highest (0) to lowest (3).
func (c JobClass) priorityRank() int {
	switch c {
	case ClassInventory:
		return 0
	case ClassEvent:
		return 1
	case ClassStandard:
		return 2
	case ClassDetail:
		return 3
	default:
		return 3
	}
}

// TriggerKind explains why a particular job execution was dispatched.
type TriggerKind string

const (
	TriggerScheduled         TriggerKind = "scheduled"
	TriggerHint              TriggerKind = "hint"
	TriggerRetry             TriggerKind = "retry"
	TriggerCapabilityRecheck TriggerKind = "capability_recheck"
)

// ErrorKind tells the scheduler how to reschedule a job after Run returns an error.
type ErrorKind string

const (
	ErrorNone        ErrorKind = ""
	ErrorTransient   ErrorKind = "transient"
	ErrorRateLimited ErrorKind = "rate_limited"
	ErrorDenied      ErrorKind = "denied"
	ErrorCanceled    ErrorKind = "canceled"
	ErrorPermanent   ErrorKind = "permanent"
	// ErrorUnavailable is a stable "this capability is not offered" answer
	// (for example an HTTP 404 on a whole-feature list endpoint). The job
	// suspends until its capability recheck interval and is not retried with
	// backoff.
	ErrorUnavailable ErrorKind = "unavailable"
)

// ErrorClassification describes the scheduling action for a failed job execution.
type ErrorClassification struct {
	Kind       ErrorKind
	RetryAfter time.Duration
}

// ErrorClassifier inspects an error returned by a job and classifies how the
// scheduler should respond (backoff, Retry-After, denied suspension, etc.).
type ErrorClassifier func(err error) ErrorClassification

// ClassifiedError wraps an error with an explicit scheduler ErrorClassification.
// Product adapters can either return ClassifiedError or provide a custom
// ErrorClassifier in Config.
type ClassifiedError struct {
	Kind       ErrorKind
	RetryAfter time.Duration
	Err        error
}

// Error implements error.
func (e *ClassifiedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return string(e.Kind)
}

// Unwrap returns the wrapped error.
func (e *ClassifiedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// AsDenied wraps err as an access-denial error (suspends until capability recheck).
func AsDenied(err error) error {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Kind: ErrorDenied, Err: err}
}

// AsUnavailable wraps err as a stable capability-unavailable answer (suspends
// until capability recheck, like a denial, but reported as unavailable).
func AsUnavailable(err error) error {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Kind: ErrorUnavailable, Err: err}
}

// AsRateLimited wraps err as a rate-limit error carrying an optional Retry-After delay.
func AsRateLimited(err error, retryAfter time.Duration) error {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Kind: ErrorRateLimited, RetryAfter: max(retryAfter, 0), Err: err}
}

// AsTransient wraps err as a retryable transient error.
func AsTransient(err error) error {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Kind: ErrorTransient, Err: err}
}

// AsPermanent wraps err as a non-retryable error (reschedules at normal interval).
func AsPermanent(err error) error {
	if err == nil {
		return nil
	}
	return &ClassifiedError{Kind: ErrorPermanent, Err: err}
}

func defaultClassifyError(err error) ErrorClassification {
	if err == nil {
		return ErrorClassification{Kind: ErrorNone}
	}
	var ce *ClassifiedError
	if errors.As(err, &ce) {
		return ErrorClassification{
			Kind:       ce.Kind,
			RetryAfter: max(ce.RetryAfter, 0),
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrorClassification{Kind: ErrorCanceled}
	}
	return ErrorClassification{Kind: ErrorTransient}
}

// BackoffPolicy configures exponential backoff with jitter for transient and
// rate-limited job failures.
type BackoffPolicy struct {
	Initial time.Duration
	Max     time.Duration
	Factor  float64
	Jitter  float64
}

func (p BackoffPolicy) normalized() BackoffPolicy {
	out := p
	if out.Initial <= 0 {
		out.Initial = DefaultBackoffInitial
	}
	if out.Max <= 0 {
		out.Max = DefaultBackoffMax
	}
	if out.Max < out.Initial {
		out.Max = out.Initial
	}
	if out.Factor <= 1.0 || math.IsNaN(out.Factor) || math.IsInf(out.Factor, 0) {
		out.Factor = DefaultBackoffFactor
	}
	if out.Jitter < 0 || math.IsNaN(out.Jitter) || math.IsInf(out.Jitter, 0) {
		out.Jitter = 0
	} else if out.Jitter == 0 && p.Initial == 0 && p.Max == 0 && p.Factor == 0 {
		out.Jitter = DefaultBackoffJitter
	}
	if out.Jitter > 1.0 {
		out.Jitter = 1.0
	}
	return out
}

func (p BackoffPolicy) delay(attempt int, retryAfter time.Duration, randFn RandFunc) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	base := float64(p.Initial) * math.Pow(p.Factor, float64(attempt-1))
	if math.IsNaN(base) || math.IsInf(base, 0) || base > float64(p.Max) {
		base = float64(p.Max)
	}
	d := base
	if p.Jitter > 0 && randFn != nil {
		u := clampUnit(randFn())
		// Symmetric jitter around base: [1-Jitter, 1+Jitter].
		mult := (1.0 - p.Jitter) + u*(2.0*p.Jitter)
		d = base * mult
		if d > float64(p.Max) {
			d = float64(p.Max)
		}
		if d < 0 {
			d = 0
		}
	}
	computed := time.Duration(math.Round(d))
	if retryAfter > computed {
		return retryAfter
	}
	return computed
}

// RunContext carries scheduling metadata and the injected Clock into a job invocation.
type RunContext struct {
	JobID        string
	Partition    snapshot.PartitionKey
	Organization string
	Principal    string
	Class        JobClass
	Clock        Clock
	ScheduledAt  time.Time
	StartedAt    time.Time
	Backlog      time.Duration
	Trigger      TriggerKind
	Attempt      int
}

// JobFunc executes a single scan for a registered job.
type JobFunc func(ctx context.Context, rc RunContext) error

// Job describes one periodic, triggerable collector partition managed by Scheduler.
type Job struct {
	// ID optionally overrides the canonical job identifier derived from Partition.
	ID string
	// Partition uniquely identifies the collector snapshot partition.
	Partition snapshot.PartitionKey
	// Organization groups jobs for fair round-robin scheduling (defaults to Partition.OrganizationID).
	Organization string
	// Principal identifies the shared credential bucket (defaults to config.DefaultPrincipal).
	Principal string
	// Class determines priority and reserved-worker eligibility (defaults to ClassStandard).
	Class JobClass
	// Interval is the target polling interval (must be > 0).
	Interval time.Duration
	// Timeout optionally bounds a single execution using the scheduler's Clock.
	Timeout time.Duration
	// MaxJitter optionally overrides the scheduler's initial startup jitter for this job.
	// Use NoJitter (-1) to start immediately without initial jitter.
	MaxJitter time.Duration
	// Backoff optionally overrides the scheduler's default backoff policy for this job.
	Backoff *BackoffPolicy
	// CapabilityRecheckInterval optionally overrides the denied-read suspension duration.
	CapabilityRecheckInterval time.Duration
	// Run performs one scan for this job.
	Run JobFunc
}

// PartitionJobID returns a deterministic canonical job ID for a PartitionKey.
func PartitionJobID(k snapshot.PartitionKey) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s", k.Product, k.Host, k.OrganizationID, k.Collector, k.Scope)
}

// Config configures a Scheduler instance.
type Config struct {
	// Workers is the total number of bounded worker goroutines (defaults to config.DefaultWorkers = 4).
	Workers int
	// ReservedWorkers is the number of workers reserved exclusively for ClassInventory and ClassEvent.
	// When nil, defaults to 1 when Workers >= 2, and 0 when Workers == 1.
	ReservedWorkers *int
	// MaxConsecutiveReserved limits how many consecutive reserved-class dispatches
	// may occupy general slots while a general-class job is waiting (default 2).
	MaxConsecutiveReserved int
	// InitialJitter caps startup jitter across jobs. When 0, each job defaults to
	// min(job.Interval/10, DefaultMaxInitialJitter). Set to NoJitter (-1) to disable.
	InitialJitter time.Duration
	// Backoff configures default exponential backoff with jitter on transient/429 errors.
	Backoff BackoffPolicy
	// CapabilityRecheckInterval controls how long denied/hidden reads stay suspended
	// before rechecking access (default 1h).
	CapabilityRecheckInterval time.Duration
	// Clock supplies time and timers (defaults to SystemClock{}).
	Clock Clock
	// Rand supplies jitter randomness in [0, 1) (defaults to crypto/rand).
	Rand RandFunc
	// ClassifyError optionally classifies product-specific errors (e.g. Terraform transport errors).
	ClassifyError ErrorClassifier
	// OnJobResult, when set, is called after every job run with the job's partition
	// and its error class (ErrorNone on success). It runs outside the scheduler lock
	// and must not block.
	OnJobResult func(partition snapshot.PartitionKey, kind ErrorKind)
	// Budget optionally links a shared rolling Budget so Stats() surfaces live budget state.
	Budget *Budget
}

// JobState reports the current lifecycle state of a scheduled job.
type JobState string

const (
	JobStateIdle      JobState = "idle"
	JobStateRunning   JobState = "running"
	JobStateBackoff   JobState = "backoff"
	JobStateSuspended JobState = "suspended"
)

// JobStatus is an immutable diagnostic snapshot of a single scheduled job,
// suitable for admin status endpoints and health checks.
type JobStatus struct {
	ID                  string
	Partition           snapshot.PartitionKey
	Organization        string
	Principal           string
	Class               JobClass
	Interval            time.Duration
	State               JobState
	NextRunAt           time.Time
	LastScheduledAt     time.Time
	LastStartedAt       time.Time
	LastCompletedAt     time.Time
	LastSuccessAt       time.Time
	LastDuration        time.Duration
	LastBacklog         time.Duration
	CurrentBacklog      time.Duration
	MaxBacklog          time.Duration
	SuspendedUntil      time.Time
	ConsecutiveFailures int
	TotalRuns           uint64
	TotalSuccesses      uint64
	TotalFailures       uint64
	OverrunScans        uint64
	AbandonedScans      uint64
	PendingHint         bool
	LastErrorClass      ErrorKind
	LastError           string
}

// SchedulerStats is an immutable point-in-time snapshot of scheduler health,
// worker utilization, backlog age, abandoned/overrun scans and budget state.
type SchedulerStats struct {
	Running             bool
	Workers             int
	ReservedWorkers     int
	ActiveWorkers       int
	ActiveReserved      int
	ActiveGeneral       int
	ReadyJobs           int
	SuspendedJobs       int
	TotalDispatches     uint64
	TotalOverrunScans   uint64
	TotalAbandonedScans uint64
	MaxCurrentBacklog   time.Duration
	MaxObservedBacklog  time.Duration
	Jobs                []JobStatus
	Budget              *BudgetStats
}
