// Package checkpoint provides a single-writer, crash-safe embedded store for
// collector cursors, deduplication windows, cumulative counters, active entity
// tracking, and bounded pending outbox records.
//
// The package is product-generic: callers partition state by StreamKey
// (product, source, organization, stream) using versioned, length-prefixed
// keys on disk so overlapping IDs across organisations, streams, sources, or
// products never collide.
//
// Durability and recovery guarantees:
//   - Single writer: Open acquires an exclusive advisory lock on
//     checkpoint.lock before inspecting or opening checkpoint.db, failing
//     immediately with ErrLocked when another writer is active.
//   - Atomic page commits: CommitPage stages cursor updates, event
//     deduplication, cumulative counter deltas, active entity upserts/deletes,
//     bounded outbox enqueues, and retention pruning in one bbolt write
//     transaction. Any error (including ErrOutboxFull or ErrDiskFull) rolls
//     back the entire page commit atomically.
//   - Corruption detection: every stored value is wrapped in a versioned
//     CRC32C-checksummed envelope. Open verifies file existence/size, bbolt
//     structural consistency (tx.Check), schema version compatibility, and
//     record checksums and accounting invariants. Corrupt state fails with
//     ErrCorrupt (or ErrUnsupportedSchema) and is never silently wiped.
//   - Explicit recovery: operators recover via Restore (from a point-in-time
//     Backup verified before replacing the live file) or Reset (explicitly
//     clearing the store when no writer holds the lock).
package checkpoint
