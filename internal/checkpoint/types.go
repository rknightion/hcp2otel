package checkpoint

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// CurrentSchemaVersion is the on-disk schema version written by this package.
	CurrentSchemaVersion uint32 = 1

	// DefaultDBFileName is the embedded database filename inside a store directory.
	DefaultDBFileName = "checkpoint.db"

	// DefaultLockFileName is the exclusive writer lock filename inside a store directory.
	DefaultLockFileName = "checkpoint.lock"

	// DefaultMaxOutboxBytes is the default per-stream pending outbox byte cap (16 MiB).
	DefaultMaxOutboxBytes int64 = 16 << 20

	// DefaultMaxParkedBatches is the default per-stream limit of retained parked batches.
	DefaultMaxParkedBatches = 100

	// DefaultDedupRetention is the default deduplication retention window.
	DefaultDedupRetention = 24 * time.Hour

	// DefaultMaxDedupEntries is the default maximum deduplication entries per stream.
	DefaultMaxDedupEntries = 100_000
)

var (
	// ErrInvalidKey indicates an empty or malformed StreamKey, event ID, entity ID, or counter name.
	ErrInvalidKey = errors.New("checkpoint: invalid key")

	// ErrLocked indicates another writer currently holds the store's exclusive lock.
	ErrLocked = errors.New("checkpoint: store locked by another writer")

	// ErrCorrupt indicates the on-disk checkpoint database failed integrity verification.
	ErrCorrupt = errors.New("checkpoint: corrupt store state")

	// ErrUnsupportedSchema indicates the database schema version is incompatible with this binary.
	ErrUnsupportedSchema = errors.New("checkpoint: unsupported schema version")

	// ErrOutboxFull indicates committing the page would exceed the configured outbox byte bound.
	ErrOutboxFull = errors.New("checkpoint: outbox byte limit exceeded")

	// ErrDiskFull indicates the underlying filesystem or configured file-size limit ran out of space.
	ErrDiskFull = errors.New("checkpoint: disk full")

	// ErrClosed indicates an operation was attempted after Close.
	ErrClosed = errors.New("checkpoint: store closed")

	// ErrNotFound indicates a requested outbox record or parked batch does not exist.
	ErrNotFound = errors.New("checkpoint: not found")
)

// StreamKey uniquely identifies an isolated checkpoint namespace.
type StreamKey struct {
	Product      string `json:"product"`
	Source       string `json:"source"`
	Organization string `json:"organization"`
	Stream       string `json:"stream"`
}

// Validate checks that all components of the StreamKey are non-empty and free of NUL bytes.
func (k StreamKey) Validate() error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{"product", k.Product},
		{"source", k.Source},
		{"organization", k.Organization},
		{"stream", k.Stream},
	} {
		if field.value == "" {
			return fmt.Errorf("%w: %s is required", ErrInvalidKey, field.name)
		}
		if strings.ContainsRune(field.value, '\x00') {
			return fmt.Errorf("%w: %s contains NUL byte", ErrInvalidKey, field.name)
		}
	}
	return nil
}

// String returns a readable representation for diagnostics and logs.
func (k StreamKey) String() string {
	return fmt.Sprintf("%s/%s/%s/%s", k.Product, k.Source, k.Organization, k.Stream)
}

// Cursor records durable polling progress for one stream.
type Cursor struct {
	// HighWaterMark is the durable source watermark (UTC). Advance only after a
	// complete interval is durable.
	HighWaterMark time.Time `json:"high_water_mark,omitempty"`
	// Token is an optional opaque continuation token (for example a page marker
	// or last committed item ID).
	Token string `json:"token,omitempty"`
	// RetentionGap records that history older than upstream retention could not
	// be recovered since the previous cursor.
	RetentionGap bool `json:"retention_gap,omitempty"`
	// RetentionGapDetail carries a short, non-sensitive diagnostic reason when
	// RetentionGap is true.
	RetentionGapDetail string `json:"retention_gap_detail,omitempty"`
	// UpdatedAt is the store clock time when this cursor was committed (UTC).
	UpdatedAt time.Time `json:"updated_at"`
}

// CounterDelta adds Delta to a named cumulative counter scoped to a stream.
type CounterDelta struct {
	Name  string `json:"name"`
	Delta uint64 `json:"delta"`
}

// OutboxPayload is an allowlisted pending event waiting for OTLP delivery.
// Callers must populate only allowlisted fields; credentials, raw upstream
// payloads, and unapproved PII must never be persisted.
type OutboxPayload struct {
	// EventID is the stable event identifier included for downstream deduplication.
	EventID string `json:"event_id"`
	// Kind identifies the event class (for example "run.transition" or "audit.event").
	Kind string `json:"kind"`
	// SourceTime is when the event occurred at the upstream source (UTC).
	SourceTime time.Time `json:"source_time,omitempty"`
	// ObservedTime is when the exporter observed the event (UTC). Defaults to
	// the store clock when zero.
	ObservedTime time.Time `json:"observed_time,omitempty"`
	// Attributes holds allowlisted string key-value attributes.
	Attributes map[string]string `json:"attributes,omitempty"`
	// Body holds an optional allowlisted structured payload.
	Body []byte `json:"body,omitempty"`
}

// OutboxRecord is a persisted pending outbox entry with a monotonically
// increasing per-stream sequence number.
type OutboxRecord struct {
	Seq        uint64        `json:"seq"`
	Stream     StreamKey     `json:"stream"`
	Payload    OutboxPayload `json:"payload"`
	EnqueuedAt time.Time     `json:"enqueued_at"`
	// SizeBytes is the exact on-disk encoded size accounted against outbox byte limits.
	SizeBytes int64 `json:"-"`
}

// ParkedBatch stores outbox records rejected during export so operators can
// inspect partial rejections without blocking the stream.
type ParkedBatch struct {
	BatchID  uint64         `json:"batch_id"`
	Stream   StreamKey      `json:"stream"`
	Reason   string         `json:"reason"`
	ParkedAt time.Time      `json:"parked_at"`
	Records  []OutboxRecord `json:"records"`
}

// EventRecord pairs a deduplication ID with the counter deltas and optional
// outbox payload that must be applied atomically if and only if ID has not
// already been recorded in the stream's deduplication set.
type EventRecord struct {
	// ID is the stable scoped event identifier within the stream.
	ID string
	// SourceTime is the upstream event timestamp (UTC, optional).
	SourceTime time.Time
	// CounterDeltas are applied only when ID is new.
	CounterDeltas []CounterDelta
	// Outbox is enqueued only when ID is new. If Outbox.EventID is empty, ID is used.
	Outbox *OutboxPayload
}

// DedupEntry records a standalone deduplication ID without coupled deltas or outbox records.
type DedupEntry struct {
	ID         string
	SourceTime time.Time
}

// ActiveEntity tracks an outstanding entity ID independently of the stream's
// creation watermark (for example active runs reconciled across ticks and restarts).
type ActiveEntity struct {
	ID        string    `json:"id"`
	FirstSeen time.Time `json:"first_seen,omitempty"`
	LastSeen  time.Time `json:"last_seen,omitempty"`
	Metadata  []byte    `json:"metadata,omitempty"`
}

// RetentionPolicy bounds how long and how many deduplication IDs are retained per stream.
type RetentionPolicy struct {
	// MaxAge prunes dedup entries whose RecordedAt is strictly older than
	// now - MaxAge. Zero uses DefaultDedupRetention; negative disables age pruning.
	MaxAge time.Duration
	// MaxEntries bounds the number of dedup entries per stream by evicting the
	// oldest entries (by RecordedAt, then ID). Zero uses DefaultMaxDedupEntries;
	// negative disables count pruning.
	MaxEntries int
}

// PageCommit describes all mutations applied atomically for one stream page.
type PageCommit struct {
	// Cursor replaces the stream's cursor when non-nil.
	Cursor *Cursor
	// Events are atomically deduplicated against persisted IDs and earlier entries
	// in this PageCommit. CounterDeltas and Outbox on each event apply only when
	// the event ID is new.
	Events []EventRecord
	// DedupEntries records standalone deduplication IDs.
	DedupEntries []DedupEntry
	// CounterDeltas applies unconditional cumulative counter deltas.
	CounterDeltas []CounterDelta
	// Outbox enqueues unconditional allowlisted outbox payloads.
	Outbox []OutboxPayload
	// ActiveUpserts inserts or updates active entity records independently of Cursor.
	ActiveUpserts []ActiveEntity
	// ActiveDeletes removes active entity IDs that have reached a terminal state.
	// When an ID appears in both ActiveUpserts and ActiveDeletes in one commit,
	// ActiveDeletes runs after ActiveUpserts so terminal removal wins.
	ActiveDeletes []string
	// Retention overrides the store's default deduplication retention policy for
	// this commit when non-nil.
	Retention *RetentionPolicy
}

// HasWork reports whether the page carries any mutations beyond retention pruning.
func (pc PageCommit) HasWork() bool {
	return pc.Cursor != nil ||
		len(pc.Events) > 0 ||
		len(pc.DedupEntries) > 0 ||
		len(pc.CounterDeltas) > 0 ||
		len(pc.Outbox) > 0 ||
		len(pc.ActiveUpserts) > 0 ||
		len(pc.ActiveDeletes) > 0
}

// CommitResult summarizes an atomic CommitPage operation.
type CommitResult struct {
	AppliedEvents   int
	DuplicateEvents int
	OutboxSeqs      []uint64
	PrunedDedup     int
	OutboxBytes     int64
}

// ResolveResult summarizes an atomic ResolveOutbox operation.
type ResolveResult struct {
	AckedCount  int
	ParkedBatch *ParkedBatch
}

// StreamSnapshot is a point-in-time consistent view of one stream's persisted state.
type StreamSnapshot struct {
	Stream         StreamKey
	HasCursor      bool
	Cursor         Cursor
	Counters       map[string]uint64
	ActiveEntities []ActiveEntity
	DedupCount     int64
	OutboxBytes    int64
	OutboxCount    int64
	ParkedBatches  int64
}

// StreamStats summarizes stored counts and byte usage for a stream.
type StreamStats struct {
	Stream        StreamKey
	DedupCount    int64
	OutboxBytes   int64
	OutboxCount   int64
	ParkedBatches int64
	ActiveCount   int64
}

// StoreStats summarizes global checkpoint store state.
type StoreStats struct {
	SchemaVersion    uint32
	StreamCount      int
	TotalOutboxBytes int64
	Streams          []StreamStats
}

// FaultHooks injects deterministic crash and storage faults at transaction
// boundaries for testing. Leave nil in production.
type FaultHooks struct {
	// AfterOutboxPeek reports envelopes decoded in a single peek transaction.
	AfterOutboxPeek func(int)
	// BeforeCommit runs inside a write transaction after all mutations are staged
	// and immediately before tx.Commit(). Returning an error rolls back the tx.
	BeforeCommit func() error
	// AfterCommit runs immediately after tx.Commit() succeeds and before the
	// Store method returns to the caller.
	AfterCommit func() error
}

// Options configures Open. Zero fields use safe production defaults.
type Options struct {
	// Clock returns the current time. Defaults to time.Now.
	Clock func() time.Time
	// LockTimeout is how long Open waits to acquire the exclusive writer lock
	// before returning ErrLocked. Zero fails immediately when locked.
	LockTimeout time.Duration
	// MaxOutboxBytes is the maximum pending outbox bytes per stream.
	// Defaults to DefaultMaxOutboxBytes (16 MiB).
	MaxOutboxBytes int64
	// MaxTotalOutboxBytes optionally caps total pending outbox bytes across all
	// streams. Zero disables the extra global cap.
	MaxTotalOutboxBytes int64
	// MaxParkedBatches caps stored parked batches per stream (oldest evicted
	// when exceeded). Defaults to DefaultMaxParkedBatches (100); negative disables pruning.
	MaxParkedBatches int
	// Retention sets the default deduplication retention policy per stream.
	Retention RetentionPolicy
	// MaxFileSizeBytes optionally caps the underlying database file size
	// (bbolt.Options.MaxSize), returning ErrDiskFull when exceeded.
	MaxFileSizeBytes int64
	// FaultHooks injects deterministic faults for crash and storage tests.
	FaultHooks *FaultHooks
}
