package checkpoint

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
)

// Store is a single-writer, crash-safe embedded checkpoint and outbox store.
// All exported methods are safe for concurrent use by goroutines within the
// owning writer process.
type Store struct {
	mu                  sync.RWMutex
	dir                 string
	dbPath              string
	lockPath            string
	lockFile            *os.File
	db                  *bbolt.DB
	closed              bool
	clock               func() time.Time
	maxOutboxBytes      int64
	maxTotalOutboxBytes int64
	maxParkedBatches    int
	retention           RetentionPolicy
	faults              *FaultHooks
}

// Open opens or initializes a checkpoint store in dir under an exclusive writer lock.
//
// If another writer holds the lock, Open fails with ErrLocked.
// If checkpoint.db exists and fails structural, schema, or checksum validation,
// Open leaves the file untouched on disk and returns ErrCorrupt or
// ErrUnsupportedSchema.
func Open(dir string, opts *Options) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: store directory is required", ErrInvalidKey)
	}
	cfg, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, classifyStorageError(fmt.Errorf("checkpoint: create directory %s: %w", dir, err))
	}

	lockPath := filepath.Join(dir, DefaultLockFileName)
	dbPath := filepath.Join(dir, DefaultDBFileName)

	lockFile, err := acquireFileLock(lockPath, cfg.LockTimeout)
	if err != nil {
		return nil, err
	}

	releaseOnErr := true
	defer func() {
		if releaseOnErr {
			_ = releaseFileLock(lockFile)
		}
	}()

	info, statErr := os.Stat(dbPath)
	switch {
	case errors.Is(statErr, os.ErrNotExist):
		if err := initFreshDB(dir, dbPath, cfg); err != nil {
			return nil, err
		}
	case statErr != nil:
		return nil, fmt.Errorf("checkpoint: stat %s: %w", dbPath, statErr)
	case info.IsDir():
		return nil, fmt.Errorf("%w: %s is a directory", ErrCorrupt, dbPath)
	case info.Size() == 0:
		return nil, fmt.Errorf("%w: existing database file %s is empty (0 bytes)", ErrCorrupt, dbPath)
	}

	db, err := openBoltSafe(dbPath, boltOptions(cfg, false))
	if err != nil {
		return nil, classifyOpenError(err)
	}

	if err := verifyBoltDB(db); err != nil {
		_ = db.Close()
		return nil, err
	}

	releaseOnErr = false
	return &Store{
		dir:                 dir,
		dbPath:              dbPath,
		lockPath:            lockPath,
		lockFile:            lockFile,
		db:                  db,
		clock:               cfg.Clock,
		maxOutboxBytes:      cfg.MaxOutboxBytes,
		maxTotalOutboxBytes: cfg.MaxTotalOutboxBytes,
		maxParkedBatches:    cfg.MaxParkedBatches,
		retention:           cfg.Retention,
		faults:              cfg.FaultHooks,
	}, nil
}

func normalizeOptions(opts *Options) (Options, error) {
	var cfg Options
	if opts != nil {
		cfg = *opts
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.LockTimeout < 0 {
		return Options{}, fmt.Errorf("%w: negative lock timeout", ErrInvalidKey)
	}
	if cfg.MaxOutboxBytes < 0 {
		return Options{}, fmt.Errorf("%w: negative max outbox bytes", ErrInvalidKey)
	}
	if cfg.MaxOutboxBytes == 0 {
		cfg.MaxOutboxBytes = DefaultMaxOutboxBytes
	}
	if cfg.MaxTotalOutboxBytes < 0 {
		return Options{}, fmt.Errorf("%w: negative max total outbox bytes", ErrInvalidKey)
	}
	if cfg.MaxParkedBatches == 0 {
		cfg.MaxParkedBatches = DefaultMaxParkedBatches
	}
	if cfg.MaxFileSizeBytes < 0 {
		return Options{}, fmt.Errorf("%w: negative max file size bytes", ErrInvalidKey)
	}
	cfg.Retention = resolveRetention(cfg.Retention, nil)
	return cfg, nil
}

func resolveRetention(base RetentionPolicy, override *RetentionPolicy) RetentionPolicy {
	p := base
	if override != nil {
		p = *override
	}
	if p.MaxAge == 0 {
		p.MaxAge = DefaultDedupRetention
	}
	if p.MaxEntries == 0 {
		p.MaxEntries = DefaultMaxDedupEntries
	}
	return p
}

func boltOptions(cfg Options, readOnly bool) *bbolt.Options {
	// Open already holds checkpoint.lock exclusively before opening checkpoint.db.
	// Allow a short retry window on bbolt's own flock so an immediate restart
	// after SIGKILL/os.Exit does not race with the kernel's asynchronous mmap
	// teardown (__fput) releasing the dead process's flock on checkpoint.db.
	const minBoltLockTimeout = 500 * time.Millisecond
	timeout := cfg.LockTimeout
	if timeout < minBoltLockTimeout {
		timeout = minBoltLockTimeout
	}
	return &bbolt.Options{
		Timeout:  timeout,
		ReadOnly: readOnly,
		MaxSize:  int(cfg.MaxFileSizeBytes),
	}
}

func initFreshDB(dir, dbPath string, cfg Options) error {
	tmpFile, err := os.CreateTemp(dir, DefaultDBFileName+".init-*.tmp")
	if err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: create init temp file: %w", err))
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	db, err := openBoltSafe(tmpPath, boltOptions(cfg, false))
	if err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: initialize database: %w", err))
	}

	now := cfg.Clock().UTC()
	initErr := db.Update(func(tx *bbolt.Tx) error {
		mb, err := tx.CreateBucket(bucketMeta)
		if err != nil {
			return err
		}
		sm, err := encodeEnvelope(schemaMeta{
			Format:        schemaFormat,
			SchemaVersion: CurrentSchemaVersion,
			CreatedAt:     now,
		})
		if err != nil {
			return err
		}
		if err := mb.Put(keyMetaSchema, sm); err != nil {
			return err
		}

		v1, err := tx.CreateBucket(bucketV1)
		if err != nil {
			return err
		}
		gb, err := v1.CreateBucket(bucketGlobal)
		if err != nil {
			return err
		}
		gm, err := encodeEnvelope(globalMeta{})
		if err != nil {
			return err
		}
		if err := gb.Put(keyGlobalMeta, gm); err != nil {
			return err
		}
		if _, err := v1.CreateBucket(bucketStreams); err != nil {
			return err
		}
		return nil
	})
	closeErr := db.Close()
	if initErr != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: initialize schema: %w", initErr))
	}
	if closeErr != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: close initialized database: %w", closeErr))
	}

	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: chmod database: %w", err))
	}
	if err := os.Rename(tmpPath, dbPath); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: commit initial database: %w", err))
	}
	cleanup = false
	if err := syncDir(dir); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: sync directory: %w", err))
	}
	return nil
}

// openBoltSafe wraps bbolt.Open so structural panics on severely corrupted
// files are converted into ErrCorrupt instead of crashing the caller.
func openBoltSafe(path string, opts *bbolt.Options) (db *bbolt.DB, err error) {
	defer func() {
		if r := recover(); r != nil {
			if db != nil {
				_ = db.Close()
				db = nil
			}
			err = fmt.Errorf("%w: bbolt panic while opening database: %v", ErrCorrupt, r)
		}
	}()
	return bbolt.Open(path, 0o600, opts)
}

func classifyOpenError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupportedSchema) || errors.Is(err, ErrLocked) || errors.Is(err, ErrDiskFull) {
		return err
	}
	if errors.Is(err, bbolterrors.ErrTimeout) {
		return fmt.Errorf("%w: %w", ErrLocked, err)
	}
	if isDiskFullError(err) {
		return fmt.Errorf("%w: %w", ErrDiskFull, err)
	}
	if errors.Is(err, bbolterrors.ErrInvalid) ||
		errors.Is(err, bbolterrors.ErrChecksum) ||
		errors.Is(err, bbolterrors.ErrVersionMismatch) ||
		errors.Is(err, bbolterrors.ErrInvalidMapping) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	return fmt.Errorf("%w: %w", ErrCorrupt, err)
}

func isDiskFullError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrDiskFull) ||
		errors.Is(err, bbolterrors.ErrMaxSizeReached) ||
		isDiskFullPlatform(err)
}

func classifyStorageError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrDiskFull) {
		return err
	}
	if isDiskFullError(err) {
		return fmt.Errorf("%w: %w", ErrDiskFull, err)
	}
	return err
}

// Path returns the path to the underlying checkpoint database file.
func (s *Store) Path() string {
	return s.dbPath
}

// Close flushes and closes the database and releases the exclusive writer lock.
// Close is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	var dbErr, lockErr error
	if s.db != nil {
		dbErr = s.db.Close()
		s.db = nil
	}
	if s.lockFile != nil {
		lockErr = releaseFileLock(s.lockFile)
		s.lockFile = nil
	}
	return errors.Join(dbErr, lockErr)
}

// Verify performs a full structural, schema, checksum, and accounting check of the store.
func (s *Store) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return verifyBoltDB(s.db)
}

func verifyBoltDB(db *bbolt.DB) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: bbolt panic during verification: %v", ErrCorrupt, r)
		}
	}()
	return db.View(func(tx *bbolt.Tx) error {
		return verifyTx(tx)
	})
}

func verifyTx(tx *bbolt.Tx) error {
	var checkErrs []error
	for chkErr := range tx.Check() {
		checkErrs = append(checkErrs, chkErr)
	}
	if len(checkErrs) > 0 {
		return fmt.Errorf("%w: bbolt consistency check failed: %w", ErrCorrupt, errors.Join(checkErrs...))
	}

	mb := tx.Bucket(bucketMeta)
	if mb == nil {
		return fmt.Errorf("%w: missing meta bucket", ErrCorrupt)
	}
	rawSchema := mb.Get(keyMetaSchema)
	if rawSchema == nil {
		return fmt.Errorf("%w: missing schema metadata", ErrCorrupt)
	}
	var sm schemaMeta
	if err := decodeEnvelope(rawSchema, &sm); err != nil {
		return fmt.Errorf("schema metadata: %w", err)
	}
	if sm.Format != schemaFormat {
		return fmt.Errorf("%w: unexpected format %q", ErrCorrupt, sm.Format)
	}
	if sm.SchemaVersion != CurrentSchemaVersion {
		return fmt.Errorf("%w: found version %d, supported version %d", ErrUnsupportedSchema, sm.SchemaVersion, CurrentSchemaVersion)
	}

	v1 := tx.Bucket(bucketV1)
	if v1 == nil {
		return fmt.Errorf("%w: missing v1 root bucket", ErrCorrupt)
	}
	gb := v1.Bucket(bucketGlobal)
	if gb == nil {
		return fmt.Errorf("%w: missing global bucket", ErrCorrupt)
	}
	rawGlobal := gb.Get(keyGlobalMeta)
	if rawGlobal == nil {
		return fmt.Errorf("%w: missing global metadata", ErrCorrupt)
	}
	var gm globalMeta
	if err := decodeEnvelope(rawGlobal, &gm); err != nil {
		return fmt.Errorf("global metadata: %w", err)
	}

	streamsBucket := v1.Bucket(bucketStreams)
	if streamsBucket == nil {
		return fmt.Errorf("%w: missing streams bucket", ErrCorrupt)
	}

	var totalOutboxBytes int64
	err := streamsBucket.ForEach(func(k, v []byte) error {
		if v != nil {
			return fmt.Errorf("%w: non-bucket entry in streams bucket", ErrCorrupt)
		}
		sb := streamsBucket.Bucket(k)
		if sb == nil {
			return fmt.Errorf("%w: nil stream sub-bucket", ErrCorrupt)
		}
		streamBytes, err := verifyStreamBucket(k, sb)
		if err != nil {
			return err
		}
		totalOutboxBytes += streamBytes
		return nil
	})
	if err != nil {
		return err
	}
	if totalOutboxBytes != gm.TotalOutboxBytes {
		return fmt.Errorf("%w: global outbox bytes mismatch (meta=%d, actual=%d)", ErrCorrupt, gm.TotalOutboxBytes, totalOutboxBytes)
	}
	return nil
}

func verifyStreamBucket(encodedKey []byte, sb *bbolt.Bucket) (int64, error) {
	rawMeta := sb.Get(keyStreamMeta)
	if rawMeta == nil {
		return 0, fmt.Errorf("%w: stream missing metadata", ErrCorrupt)
	}
	var meta streamMeta
	if err := decodeEnvelope(rawMeta, &meta); err != nil {
		return 0, fmt.Errorf("stream metadata: %w", err)
	}
	if err := meta.Key.Validate(); err != nil {
		return 0, fmt.Errorf("%w: invalid stored stream key: %w", ErrCorrupt, err)
	}
	if !bytes.Equal(encodedKey, encodeStreamKey(meta.Key)) {
		return 0, fmt.Errorf("%w: stream bucket key does not match metadata key %s", ErrCorrupt, meta.Key)
	}

	if rawCursor := sb.Get(keyStreamCursor); rawCursor != nil {
		var cur Cursor
		if err := decodeEnvelope(rawCursor, &cur); err != nil {
			return 0, fmt.Errorf("stream %s cursor: %w", meta.Key, err)
		}
	}

	dedupBucket := sb.Bucket(bucketDedup)
	dedupIdxBucket := sb.Bucket(bucketDedupIdx)
	countersBucket := sb.Bucket(bucketCounters)
	activeBucket := sb.Bucket(bucketActive)
	outboxBucket := sb.Bucket(bucketOutbox)
	parkedBucket := sb.Bucket(bucketParked)
	if dedupBucket == nil || dedupIdxBucket == nil || countersBucket == nil || activeBucket == nil || outboxBucket == nil || parkedBucket == nil {
		return 0, fmt.Errorf("%w: stream %s missing required sub-buckets", ErrCorrupt, meta.Key)
	}

	var dedupCount int64
	if err := dedupBucket.ForEach(func(k, v []byte) error {
		var rec dedupRecord
		if err := decodeEnvelope(v, &rec); err != nil {
			return fmt.Errorf("stream %s dedup %q: %w", meta.Key, string(k), err)
		}
		if rec.ID != string(k) {
			return fmt.Errorf("%w: stream %s dedup key %q != record id %q", ErrCorrupt, meta.Key, string(k), rec.ID)
		}
		idxKey := encodeDedupIndexKey(rec.RecordedAt, rec.ID)
		if dedupIdxBucket.Get(idxKey) == nil {
			return fmt.Errorf("%w: stream %s missing dedup index for %q", ErrCorrupt, meta.Key, rec.ID)
		}
		dedupCount++
		return nil
	}); err != nil {
		return 0, err
	}
	if dedupCount != meta.DedupCount {
		return 0, fmt.Errorf("%w: stream %s dedup count mismatch (meta=%d, actual=%d)", ErrCorrupt, meta.Key, meta.DedupCount, dedupCount)
	}

	var dedupIdxCount int64
	if err := dedupIdxBucket.ForEach(func(k, _ []byte) error {
		if _, _, err := decodeDedupIndexKey(k); err != nil {
			return fmt.Errorf("stream %s dedup index: %w", meta.Key, err)
		}
		dedupIdxCount++
		return nil
	}); err != nil {
		return 0, err
	}
	if dedupIdxCount != dedupCount {
		return 0, fmt.Errorf("%w: stream %s dedup index count mismatch (index=%d, dedup=%d)", ErrCorrupt, meta.Key, dedupIdxCount, dedupCount)
	}

	if err := countersBucket.ForEach(func(k, v []byte) error {
		var rec counterRecord
		if err := decodeEnvelope(v, &rec); err != nil {
			return fmt.Errorf("stream %s counter %q: %w", meta.Key, string(k), err)
		}
		return nil
	}); err != nil {
		return 0, err
	}

	if err := activeBucket.ForEach(func(k, v []byte) error {
		var ent ActiveEntity
		if err := decodeEnvelope(v, &ent); err != nil {
			return fmt.Errorf("stream %s active entity %q: %w", meta.Key, string(k), err)
		}
		if ent.ID != string(k) {
			return fmt.Errorf("%w: stream %s active entity key %q != id %q", ErrCorrupt, meta.Key, string(k), ent.ID)
		}
		return nil
	}); err != nil {
		return 0, err
	}

	var outboxCount int64
	var outboxBytes int64
	if err := outboxBucket.ForEach(func(k, v []byte) error {
		seq, err := decodeSeqKey(k)
		if err != nil {
			return fmt.Errorf("stream %s outbox: %w", meta.Key, err)
		}
		var rec OutboxRecord
		if err := decodeEnvelope(v, &rec); err != nil {
			return fmt.Errorf("stream %s outbox seq %d: %w", meta.Key, seq, err)
		}
		if rec.Seq != seq {
			return fmt.Errorf("%w: stream %s outbox seq key %d != record seq %d", ErrCorrupt, meta.Key, seq, rec.Seq)
		}
		outboxCount++
		outboxBytes += int64(len(v))
		return nil
	}); err != nil {
		return 0, err
	}
	if outboxCount != meta.OutboxCount || outboxBytes != meta.OutboxBytes {
		return 0, fmt.Errorf("%w: stream %s outbox accounting mismatch (meta count=%d bytes=%d, actual count=%d bytes=%d)",
			ErrCorrupt, meta.Key, meta.OutboxCount, meta.OutboxBytes, outboxCount, outboxBytes)
	}

	var parkedCount int64
	if err := parkedBucket.ForEach(func(k, v []byte) error {
		batchID, err := decodeSeqKey(k)
		if err != nil {
			return fmt.Errorf("stream %s parked: %w", meta.Key, err)
		}
		var batch ParkedBatch
		if err := decodeEnvelope(v, &batch); err != nil {
			return fmt.Errorf("stream %s parked batch %d: %w", meta.Key, batchID, err)
		}
		if batch.BatchID != batchID {
			return fmt.Errorf("%w: stream %s parked batch key %d != batch id %d", ErrCorrupt, meta.Key, batchID, batch.BatchID)
		}
		parkedCount++
		return nil
	}); err != nil {
		return 0, err
	}
	if parkedCount != meta.ParkedBatches {
		return 0, fmt.Errorf("%w: stream %s parked count mismatch (meta=%d, actual=%d)", ErrCorrupt, meta.Key, meta.ParkedBatches, parkedCount)
	}

	return outboxBytes, nil
}

// Cursor returns the persisted cursor for key. ok is false if no cursor has
// been committed for this stream yet.
func (s *Store) Cursor(key StreamKey) (Cursor, bool, error) {
	if err := key.Validate(); err != nil {
		return Cursor{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Cursor{}, false, ErrClosed
	}

	var cur Cursor
	var ok bool
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		raw := sb.Get(keyStreamCursor)
		if raw == nil {
			return nil
		}
		if err := decodeEnvelope(raw, &cur); err != nil {
			return err
		}
		ok = true
		return nil
	})
	return cur, ok, err
}

// HasDedup reports whether eventID is currently present in key's deduplication set.
func (s *Store) HasDedup(key StreamKey, eventID string) (bool, error) {
	if err := key.Validate(); err != nil {
		return false, err
	}
	if eventID == "" {
		return false, fmt.Errorf("%w: event ID is required", ErrInvalidKey)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return false, ErrClosed
	}

	var found bool
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		db := sb.Bucket(bucketDedup)
		if db == nil {
			return nil
		}
		raw := db.Get([]byte(eventID))
		if raw == nil {
			return nil
		}
		var rec dedupRecord
		if err := decodeEnvelope(raw, &rec); err != nil {
			return err
		}
		found = true
		return nil
	})
	return found, err
}

// Counters returns a copy of all persisted cumulative counters for key.
func (s *Store) Counters(key StreamKey) (map[string]uint64, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	out := make(map[string]uint64)
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		return readCounters(sb, out)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ActiveEntities returns all outstanding active entities persisted for key,
// sorted by entity ID.
func (s *Store) ActiveEntities(key StreamKey) ([]ActiveEntity, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	var out []ActiveEntity
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		var err error
		out, err = readActiveEntities(sb)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// StreamSnapshot returns a consistent point-in-time snapshot of all state for key.
func (s *Store) StreamSnapshot(key StreamKey) (StreamSnapshot, error) {
	if err := key.Validate(); err != nil {
		return StreamSnapshot{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return StreamSnapshot{}, ErrClosed
	}

	snap := StreamSnapshot{
		Stream:   key,
		Counters: make(map[string]uint64),
	}
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		meta, err := readStreamMeta(sb)
		if err != nil {
			return err
		}
		snap.DedupCount = meta.DedupCount
		snap.OutboxBytes = meta.OutboxBytes
		snap.OutboxCount = meta.OutboxCount
		snap.ParkedBatches = meta.ParkedBatches

		if rawCursor := sb.Get(keyStreamCursor); rawCursor != nil {
			if err := decodeEnvelope(rawCursor, &snap.Cursor); err != nil {
				return err
			}
			snap.HasCursor = true
		}
		if err := readCounters(sb, snap.Counters); err != nil {
			return err
		}
		snap.ActiveEntities, err = readActiveEntities(sb)
		return err
	})
	return snap, err
}

// ListStreams returns all stream keys currently present in the store, sorted
// deterministically by (Product, Source, Organization, Stream).
func (s *Store) ListStreams() ([]StreamKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	var keys []StreamKey
	err := s.db.View(func(tx *bbolt.Tx) error {
		streamsBucket := tx.Bucket(bucketV1).Bucket(bucketStreams)
		return streamsBucket.ForEach(func(k, _ []byte) error {
			sb := streamsBucket.Bucket(k)
			if sb == nil {
				return fmt.Errorf("%w: nil stream bucket", ErrCorrupt)
			}
			meta, err := readStreamMeta(sb)
			if err != nil {
				return err
			}
			keys = append(keys, meta.Key)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	sortStreamKeys(keys)
	return keys, nil
}

// Stats returns a point-in-time summary of global and per-stream store usage.
func (s *Store) Stats() (StoreStats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return StoreStats{}, ErrClosed
	}

	stats := StoreStats{
		SchemaVersion: CurrentSchemaVersion,
	}
	err := s.db.View(func(tx *bbolt.Tx) error {
		gm, err := readGlobalMeta(tx)
		if err != nil {
			return err
		}
		stats.TotalOutboxBytes = gm.TotalOutboxBytes

		streamsBucket := tx.Bucket(bucketV1).Bucket(bucketStreams)
		return streamsBucket.ForEach(func(k, _ []byte) error {
			sb := streamsBucket.Bucket(k)
			if sb == nil {
				return fmt.Errorf("%w: nil stream bucket", ErrCorrupt)
			}
			meta, err := readStreamMeta(sb)
			if err != nil {
				return err
			}
			var activeCount int64
			if ab := sb.Bucket(bucketActive); ab != nil {
				_ = ab.ForEach(func(_, _ []byte) error {
					activeCount++
					return nil
				})
			}
			stats.Streams = append(stats.Streams, StreamStats{
				Stream:        meta.Key,
				DedupCount:    meta.DedupCount,
				OutboxBytes:   meta.OutboxBytes,
				OutboxCount:   meta.OutboxCount,
				ParkedBatches: meta.ParkedBatches,
				ActiveCount:   activeCount,
			})
			return nil
		})
	})
	if err != nil {
		return StoreStats{}, err
	}
	sort.Slice(stats.Streams, func(i, j int) bool {
		return compareStreamKey(stats.Streams[i].Stream, stats.Streams[j].Stream) < 0
	})
	stats.StreamCount = len(stats.Streams)
	return stats, nil
}

// Backup writes a consistent point-in-time snapshot of the store to destPath
// atomically (write to temp file, fsync, rename, fsync parent directory).
//
// Destinations resolving to the live database file or lock file (including via
// relative paths, symlinks, or hard links) are rejected with ErrInvalidKey
// before creating or renaming any files.
func (s *Store) Backup(destPath string) error {
	if destPath == "" {
		return fmt.Errorf("%w: backup destination path is required", ErrInvalidKey)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}

	if err := checkBackupDestination(destPath, s.dbPath, s.lockPath); err != nil {
		return err
	}

	destDir := filepath.Dir(destPath)
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: create backup directory: %w", err))
	}

	tmpFile, err := os.CreateTemp(destDir, ".checkpoint-backup-*.tmp")
	if err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: create backup temp file: %w", err))
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	writeErr := s.db.View(func(tx *bbolt.Tx) error {
		_, err := tx.WriteTo(tmpFile)
		return err
	})
	if writeErr != nil {
		_ = tmpFile.Close()
		return classifyStorageError(fmt.Errorf("checkpoint: write backup: %w", writeErr))
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return classifyStorageError(fmt.Errorf("checkpoint: sync backup: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: close backup: %w", err))
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: chmod backup: %w", err))
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: commit backup: %w", err))
	}
	cleanup = false
	if err := syncDir(destDir); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: sync backup directory: %w", err))
	}
	return nil
}

func checkBackupDestination(destPath, dbPath, lockPath string) error {
	destAbs, err := filepath.Abs(destPath)
	if err != nil {
		return fmt.Errorf("%w: resolve backup path %q: %w", ErrInvalidKey, destPath, err)
	}
	destResolved, err := resolvePathBestEffort(destAbs)
	if err != nil {
		return fmt.Errorf("%w: resolve backup path %q: %w", ErrInvalidKey, destPath, err)
	}
	destInfo, destStatErr := os.Stat(destAbs)
	if destStatErr == nil && destInfo.IsDir() {
		return fmt.Errorf("%w: backup destination %q is a directory", ErrInvalidKey, destPath)
	}

	for _, target := range []struct {
		label string
		path  string
	}{
		{"live database", dbPath},
		{"live lock file", lockPath},
	} {
		targetAbs, err := filepath.Abs(target.path)
		if err != nil {
			return fmt.Errorf("checkpoint: resolve %s path: %w", target.label, err)
		}
		targetResolved, err := resolvePathBestEffort(targetAbs)
		if err != nil {
			return fmt.Errorf("checkpoint: resolve %s path: %w", target.label, err)
		}
		if destAbs == targetAbs || destResolved == targetResolved {
			return fmt.Errorf("%w: backup destination %q resolves to %s", ErrInvalidKey, destPath, target.label)
		}
		if destStatErr == nil {
			if targetInfo, err := os.Stat(targetAbs); err == nil && os.SameFile(destInfo, targetInfo) {
				return fmt.Errorf("%w: backup destination %q refers to %s", ErrInvalidKey, destPath, target.label)
			}
		}
	}
	return nil
}

// resolvePathBestEffort resolves symlinks for absPath, falling back to
// resolving the nearest existing ancestor when the leaf or parent directories
// do not exist yet.
func resolvePathBestEffort(absPath string) (string, error) {
	resolved, err := filepath.EvalSymlinks(absPath)
	if err == nil {
		return filepath.Clean(resolved), nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	var tail []string
	cur := filepath.Clean(absPath)
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		resolvedAncestor, ancErr := filepath.EvalSymlinks(cur)
		if ancErr == nil {
			parts := make([]string, 0, 1+len(tail))
			parts = append(parts, resolvedAncestor)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...)), nil
		}
		if !errors.Is(ancErr, os.ErrNotExist) {
			return "", ancErr
		}
	}
	return filepath.Clean(absPath), nil
}

// Restore replaces the store in dir with a verified copy of backupPath.
//
// Restore acquires the exclusive store lock first (failing with ErrLocked if a
// writer is open) and validates backupPath completely (bbolt consistency,
// schema version, and record CRC32C checksums) before replacing checkpoint.db.
// If the backup is invalid, the existing store file is left untouched.
func Restore(dir, backupPath string) error {
	if dir == "" {
		return fmt.Errorf("%w: store directory is required", ErrInvalidKey)
	}
	if backupPath == "" {
		return fmt.Errorf("%w: backup path is required", ErrInvalidKey)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: create directory %s: %w", dir, err))
	}

	lockPath := filepath.Join(dir, DefaultLockFileName)
	lockFile, err := acquireFileLock(lockPath, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = releaseFileLock(lockFile)
	}()

	srcInfo, err := os.Stat(backupPath)
	if err != nil {
		return fmt.Errorf("checkpoint: stat backup %s: %w", backupPath, err)
	}
	if srcInfo.IsDir() || srcInfo.Size() == 0 {
		return fmt.Errorf("%w: backup %s is empty or a directory", ErrCorrupt, backupPath)
	}

	tmpFile, err := os.CreateTemp(dir, DefaultDBFileName+".restore-*.tmp")
	if err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: create restore temp file: %w", err))
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	src, err := os.Open(backupPath)
	if err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("checkpoint: open backup %s: %w", backupPath, err)
	}
	_, copyErr := io.Copy(tmpFile, src)
	closeSrcErr := src.Close()
	if copyErr != nil {
		_ = tmpFile.Close()
		return classifyStorageError(fmt.Errorf("checkpoint: copy backup: %w", copyErr))
	}
	if closeSrcErr != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("checkpoint: close backup: %w", closeSrcErr)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return classifyStorageError(fmt.Errorf("checkpoint: sync restored file: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: close restored file: %w", err))
	}

	verifyDB, err := openBoltSafe(tmpPath, &bbolt.Options{
		ReadOnly: true,
		Timeout:  time.Millisecond,
	})
	if err != nil {
		return classifyOpenError(err)
	}
	verifyErr := verifyBoltDB(verifyDB)
	closeVerifyErr := verifyDB.Close()
	if verifyErr != nil {
		return verifyErr
	}
	if closeVerifyErr != nil {
		return closeVerifyErr
	}

	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: chmod restored file: %w", err))
	}
	dbPath := filepath.Join(dir, DefaultDBFileName)
	if err := os.Rename(tmpPath, dbPath); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: replace database: %w", err))
	}
	cleanup = false
	if err := syncDir(dir); err != nil {
		return classifyStorageError(fmt.Errorf("checkpoint: sync directory: %w", err))
	}
	return nil
}

// Reset explicitly removes the persisted checkpoint database in dir so the next
// Open initializes a clean store. Reset refuses to run while a writer holds the
// store lock (returning ErrLocked).
func Reset(dir string) error {
	if dir == "" {
		return fmt.Errorf("%w: store directory is required", ErrInvalidKey)
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("checkpoint: stat directory %s: %w", dir, err)
	}

	lockPath := filepath.Join(dir, DefaultLockFileName)
	lockFile, err := acquireFileLock(lockPath, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = releaseFileLock(lockFile)
	}()

	dbPath := filepath.Join(dir, DefaultDBFileName)
	if err := os.Remove(dbPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("checkpoint: remove %s: %w", dbPath, err)
	}

	// Clean up any leftover init/restore temp files from interrupted operations.
	matches, _ := filepath.Glob(filepath.Join(dir, DefaultDBFileName+".*.tmp"))
	for _, m := range matches {
		_ = os.Remove(m)
	}

	return syncDir(dir)
}

func lookupStreamBucket(tx *bbolt.Tx, key StreamKey) *bbolt.Bucket {
	v1 := tx.Bucket(bucketV1)
	if v1 == nil {
		return nil
	}
	streams := v1.Bucket(bucketStreams)
	if streams == nil {
		return nil
	}
	return streams.Bucket(encodeStreamKey(key))
}

func readGlobalMeta(tx *bbolt.Tx) (globalMeta, error) {
	raw := tx.Bucket(bucketV1).Bucket(bucketGlobal).Get(keyGlobalMeta)
	if raw == nil {
		return globalMeta{}, fmt.Errorf("%w: missing global metadata", ErrCorrupt)
	}
	var gm globalMeta
	if err := decodeEnvelope(raw, &gm); err != nil {
		return globalMeta{}, err
	}
	return gm, nil
}

func writeGlobalMeta(tx *bbolt.Tx, gm globalMeta) error {
	raw, err := encodeEnvelope(gm)
	if err != nil {
		return err
	}
	return tx.Bucket(bucketV1).Bucket(bucketGlobal).Put(keyGlobalMeta, raw)
}

func readStreamMeta(sb *bbolt.Bucket) (streamMeta, error) {
	raw := sb.Get(keyStreamMeta)
	if raw == nil {
		return streamMeta{}, fmt.Errorf("%w: missing stream metadata", ErrCorrupt)
	}
	var meta streamMeta
	if err := decodeEnvelope(raw, &meta); err != nil {
		return streamMeta{}, err
	}
	return meta, nil
}

func writeStreamMeta(sb *bbolt.Bucket, meta streamMeta) error {
	raw, err := encodeEnvelope(meta)
	if err != nil {
		return err
	}
	return sb.Put(keyStreamMeta, raw)
}

func readCounters(sb *bbolt.Bucket, dst map[string]uint64) error {
	cb := sb.Bucket(bucketCounters)
	if cb == nil {
		return nil
	}
	return cb.ForEach(func(k, v []byte) error {
		var rec counterRecord
		if err := decodeEnvelope(v, &rec); err != nil {
			return err
		}
		dst[string(k)] = rec.Value
		return nil
	})
}

func readActiveEntities(sb *bbolt.Bucket) ([]ActiveEntity, error) {
	ab := sb.Bucket(bucketActive)
	if ab == nil {
		return nil, nil
	}
	var out []ActiveEntity
	err := ab.ForEach(func(_, v []byte) error {
		var ent ActiveEntity
		if err := decodeEnvelope(v, &ent); err != nil {
			return err
		}
		out = append(out, ent)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func compareStreamKey(a, b StreamKey) int {
	for _, pair := range [4][2]string{
		{a.Product, b.Product},
		{a.Source, b.Source},
		{a.Organization, b.Organization},
		{a.Stream, b.Stream},
	} {
		if pair[0] < pair[1] {
			return -1
		}
		if pair[0] > pair[1] {
			return 1
		}
	}
	return 0
}

func sortStreamKeys(keys []StreamKey) {
	sort.Slice(keys, func(i, j int) bool {
		return compareStreamKey(keys[i], keys[j]) < 0
	})
}
