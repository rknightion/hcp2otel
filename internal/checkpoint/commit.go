package checkpoint

import (
	"fmt"
	"math"
	"time"

	"go.etcd.io/bbolt"
)

// CommitPage atomically commits cursor progress, deduplicated event records,
// standalone deduplication IDs, cumulative counter deltas, active entity
// upserts/deletes, allowlisted outbox records, and bounded dedup retention
// pruning for key in a single durable transaction.
//
// If any validation, outbox capacity (ErrOutboxFull), or storage (ErrDiskFull)
// error occurs, the entire transaction is rolled back and existing state
// remains completely intact.
func (s *Store) CommitPage(key StreamKey, commit PageCommit) (CommitResult, error) {
	if err := key.Validate(); err != nil {
		return CommitResult{}, err
	}
	if err := validatePageCommit(commit); err != nil {
		return CommitResult{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return CommitResult{}, ErrClosed
	}

	tx, err := s.db.Begin(true)
	if err != nil {
		return CommitResult{}, classifyStorageError(err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	now := s.clock().UTC()
	gm, err := readGlobalMeta(tx)
	if err != nil {
		return CommitResult{}, err
	}
	sb, meta, err := ensureStreamBucket(tx, key)
	if err != nil {
		return CommitResult{}, err
	}

	dedupBucket := sb.Bucket(bucketDedup)
	dedupIdxBucket := sb.Bucket(bucketDedupIdx)
	countersBucket := sb.Bucket(bucketCounters)
	activeBucket := sb.Bucket(bucketActive)
	outboxBucket := sb.Bucket(bucketOutbox)

	var res CommitResult
	var addedOutboxBytes int64

	// 1. Process Events with atomic per-ID deduplication (against both persisted
	// state and earlier entries in this same PageCommit).
	for _, ev := range commit.Events {
		if dedupBucket.Get([]byte(ev.ID)) != nil {
			res.DuplicateEvents++
			continue
		}
		if err := insertDedup(dedupBucket, dedupIdxBucket, ev.ID, ev.SourceTime, now); err != nil {
			return CommitResult{}, err
		}
		meta.DedupCount++
		res.AppliedEvents++

		for _, delta := range ev.CounterDeltas {
			if err := applyCounterDelta(countersBucket, delta, now); err != nil {
				return CommitResult{}, err
			}
		}
		if ev.Outbox != nil {
			payload := *ev.Outbox
			if payload.EventID == "" {
				payload.EventID = ev.ID
			}
			seq, size, err := enqueueOutboxRecord(outboxBucket, key, payload, now, meta.OutboxBytes+addedOutboxBytes, gm.TotalOutboxBytes+addedOutboxBytes, s.maxOutboxBytes, s.maxTotalOutboxBytes)
			if err != nil {
				return CommitResult{}, err
			}
			addedOutboxBytes += size
			meta.OutboxCount++
			res.OutboxSeqs = append(res.OutboxSeqs, seq)
		}
	}

	// 2. Standalone deduplication entries.
	for _, entry := range commit.DedupEntries {
		if dedupBucket.Get([]byte(entry.ID)) != nil {
			continue
		}
		if err := insertDedup(dedupBucket, dedupIdxBucket, entry.ID, entry.SourceTime, now); err != nil {
			return CommitResult{}, err
		}
		meta.DedupCount++
	}

	// 3. Unconditional counter deltas.
	for _, delta := range commit.CounterDeltas {
		if err := applyCounterDelta(countersBucket, delta, now); err != nil {
			return CommitResult{}, err
		}
	}

	// 4. Unconditional outbox payloads.
	for _, payload := range commit.Outbox {
		seq, size, err := enqueueOutboxRecord(outboxBucket, key, payload, now, meta.OutboxBytes+addedOutboxBytes, gm.TotalOutboxBytes+addedOutboxBytes, s.maxOutboxBytes, s.maxTotalOutboxBytes)
		if err != nil {
			return CommitResult{}, err
		}
		addedOutboxBytes += size
		meta.OutboxCount++
		res.OutboxSeqs = append(res.OutboxSeqs, seq)
	}

	// 5. Active entity upserts followed by terminal deletes.
	for _, ent := range commit.ActiveUpserts {
		stored := ent
		if existingRaw := activeBucket.Get([]byte(ent.ID)); existingRaw != nil {
			var existing ActiveEntity
			if err := decodeEnvelope(existingRaw, &existing); err != nil {
				return CommitResult{}, err
			}
			if stored.FirstSeen.IsZero() {
				stored.FirstSeen = existing.FirstSeen
			}
		}
		if stored.FirstSeen.IsZero() {
			stored.FirstSeen = now
		} else {
			stored.FirstSeen = stored.FirstSeen.UTC()
		}
		if stored.LastSeen.IsZero() {
			stored.LastSeen = now
		} else {
			stored.LastSeen = stored.LastSeen.UTC()
		}
		raw, err := encodeEnvelope(stored)
		if err != nil {
			return CommitResult{}, err
		}
		if err := activeBucket.Put([]byte(stored.ID), raw); err != nil {
			return CommitResult{}, err
		}
	}
	for _, id := range commit.ActiveDeletes {
		if err := activeBucket.Delete([]byte(id)); err != nil {
			return CommitResult{}, err
		}
	}

	// 6. Cursor update.
	if commit.Cursor != nil {
		cur := *commit.Cursor
		if !cur.HighWaterMark.IsZero() {
			cur.HighWaterMark = cur.HighWaterMark.UTC()
		}
		if cur.UpdatedAt.IsZero() {
			cur.UpdatedAt = now
		} else {
			cur.UpdatedAt = cur.UpdatedAt.UTC()
		}
		rawCursor, err := encodeEnvelope(cur)
		if err != nil {
			return CommitResult{}, err
		}
		if err := sb.Put(keyStreamCursor, rawCursor); err != nil {
			return CommitResult{}, err
		}
	}

	// 7. Bounded dedup retention pruning.
	policy := resolveRetention(s.retention, commit.Retention)
	pruned, err := pruneDedupLocked(dedupBucket, dedupIdxBucket, &meta, policy, now)
	if err != nil {
		return CommitResult{}, err
	}
	res.PrunedDedup = pruned

	meta.OutboxBytes += addedOutboxBytes
	gm.TotalOutboxBytes += addedOutboxBytes
	res.OutboxBytes = meta.OutboxBytes

	if err := writeStreamMeta(sb, meta); err != nil {
		return CommitResult{}, err
	}
	if err := writeGlobalMeta(tx, gm); err != nil {
		return CommitResult{}, err
	}

	if s.faults != nil && s.faults.BeforeCommit != nil {
		if err := s.faults.BeforeCommit(); err != nil {
			return CommitResult{}, classifyStorageError(err)
		}
	}

	if err := tx.Commit(); err != nil {
		return CommitResult{}, classifyStorageError(err)
	}
	committed = true

	if s.faults != nil && s.faults.AfterCommit != nil {
		if err := s.faults.AfterCommit(); err != nil {
			return res, err
		}
	}

	return res, nil
}

// PruneDedup applies policy (or the store's default retention policy when
// policy is nil) to key's deduplication bucket and returns the number of
// pruned entries.
func (s *Store) PruneDedup(key StreamKey, policy *RetentionPolicy) (int, error) {
	if err := key.Validate(); err != nil {
		return 0, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, ErrClosed
	}

	tx, err := s.db.Begin(true)
	if err != nil {
		return 0, classifyStorageError(err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	sb := lookupStreamBucket(tx, key)
	if sb == nil {
		return 0, nil
	}
	meta, err := readStreamMeta(sb)
	if err != nil {
		return 0, err
	}
	now := s.clock().UTC()
	eff := resolveRetention(s.retention, policy)
	pruned, err := pruneDedupLocked(sb.Bucket(bucketDedup), sb.Bucket(bucketDedupIdx), &meta, eff, now)
	if err != nil {
		return 0, err
	}
	if pruned == 0 {
		return 0, nil
	}
	if err := writeStreamMeta(sb, meta); err != nil {
		return 0, err
	}
	if s.faults != nil && s.faults.BeforeCommit != nil {
		if err := s.faults.BeforeCommit(); err != nil {
			return 0, classifyStorageError(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, classifyStorageError(err)
	}
	committed = true
	if s.faults != nil && s.faults.AfterCommit != nil {
		if err := s.faults.AfterCommit(); err != nil {
			return pruned, err
		}
	}
	return pruned, nil
}

func validatePageCommit(c PageCommit) error {
	for i, ev := range c.Events {
		if ev.ID == "" {
			return fmt.Errorf("%w: event[%d] ID is required", ErrInvalidKey, i)
		}
		for j, d := range ev.CounterDeltas {
			if d.Name == "" {
				return fmt.Errorf("%w: event[%d] counter_delta[%d] name is required", ErrInvalidKey, i, j)
			}
		}
		if ev.Outbox != nil && ev.Outbox.Kind == "" {
			return fmt.Errorf("%w: event[%d] outbox kind is required", ErrInvalidKey, i)
		}
	}
	for i, entry := range c.DedupEntries {
		if entry.ID == "" {
			return fmt.Errorf("%w: dedup_entry[%d] ID is required", ErrInvalidKey, i)
		}
	}
	for i, d := range c.CounterDeltas {
		if d.Name == "" {
			return fmt.Errorf("%w: counter_delta[%d] name is required", ErrInvalidKey, i)
		}
	}
	for i, ob := range c.Outbox {
		if ob.EventID == "" {
			return fmt.Errorf("%w: outbox[%d] event_id is required", ErrInvalidKey, i)
		}
		if ob.Kind == "" {
			return fmt.Errorf("%w: outbox[%d] kind is required", ErrInvalidKey, i)
		}
	}
	for i, ent := range c.ActiveUpserts {
		if ent.ID == "" {
			return fmt.Errorf("%w: active_upsert[%d] ID is required", ErrInvalidKey, i)
		}
	}
	for i, id := range c.ActiveDeletes {
		if id == "" {
			return fmt.Errorf("%w: active_delete[%d] ID is required", ErrInvalidKey, i)
		}
	}
	return nil
}

func ensureStreamBucket(tx *bbolt.Tx, key StreamKey) (*bbolt.Bucket, streamMeta, error) {
	streamsBucket := tx.Bucket(bucketV1).Bucket(bucketStreams)
	encKey := encodeStreamKey(key)
	if sb := streamsBucket.Bucket(encKey); sb != nil {
		meta, err := readStreamMeta(sb)
		if err != nil {
			return nil, streamMeta{}, err
		}
		return sb, meta, nil
	}

	sb, err := streamsBucket.CreateBucket(encKey)
	if err != nil {
		return nil, streamMeta{}, err
	}
	for _, sub := range [][]byte{
		bucketDedup,
		bucketDedupIdx,
		bucketCounters,
		bucketActive,
		bucketOutbox,
		bucketParked,
	} {
		if _, err := sb.CreateBucket(sub); err != nil {
			return nil, streamMeta{}, err
		}
	}
	meta := streamMeta{Key: key}
	if err := writeStreamMeta(sb, meta); err != nil {
		return nil, streamMeta{}, err
	}
	return sb, meta, nil
}

func insertDedup(dedupBucket, dedupIdxBucket *bbolt.Bucket, id string, sourceTime, now time.Time) error {
	rec := dedupRecord{
		ID:         id,
		RecordedAt: now,
	}
	if !sourceTime.IsZero() {
		rec.SourceTime = sourceTime.UTC()
	}
	raw, err := encodeEnvelope(rec)
	if err != nil {
		return err
	}
	if err := dedupBucket.Put([]byte(id), raw); err != nil {
		return err
	}
	idxKey := encodeDedupIndexKey(now, id)
	return dedupIdxBucket.Put(idxKey, []byte{})
}

func applyCounterDelta(countersBucket *bbolt.Bucket, delta CounterDelta, now time.Time) error {
	var rec counterRecord
	if existingRaw := countersBucket.Get([]byte(delta.Name)); existingRaw != nil {
		if err := decodeEnvelope(existingRaw, &rec); err != nil {
			return err
		}
	}
	if delta.Delta > math.MaxUint64-rec.Value {
		return fmt.Errorf("checkpoint: counter %q overflow", delta.Name)
	}
	rec.Value += delta.Delta
	rec.UpdatedAt = now
	raw, err := encodeEnvelope(rec)
	if err != nil {
		return err
	}
	return countersBucket.Put([]byte(delta.Name), raw)
}

func enqueueOutboxRecord(
	outboxBucket *bbolt.Bucket,
	key StreamKey,
	payload OutboxPayload,
	now time.Time,
	currentStreamBytes int64,
	currentTotalBytes int64,
	maxStreamBytes int64,
	maxTotalBytes int64,
) (uint64, int64, error) {
	seq, err := outboxBucket.NextSequence()
	if err != nil {
		return 0, 0, err
	}
	normalized := payload
	if !normalized.SourceTime.IsZero() {
		normalized.SourceTime = normalized.SourceTime.UTC()
	}
	if normalized.ObservedTime.IsZero() {
		normalized.ObservedTime = now
	} else {
		normalized.ObservedTime = normalized.ObservedTime.UTC()
	}
	rec := OutboxRecord{
		Seq:        seq,
		Stream:     key,
		Payload:    normalized,
		EnqueuedAt: now,
	}
	raw, err := encodeEnvelope(rec)
	if err != nil {
		return 0, 0, err
	}
	size := int64(len(raw))
	if currentStreamBytes+size > maxStreamBytes {
		return 0, 0, fmt.Errorf("%w: stream %s outbox would use %d bytes (limit %d)",
			ErrOutboxFull, key, currentStreamBytes+size, maxStreamBytes)
	}
	if maxTotalBytes > 0 && currentTotalBytes+size > maxTotalBytes {
		return 0, 0, fmt.Errorf("%w: total outbox would use %d bytes (limit %d)",
			ErrOutboxFull, currentTotalBytes+size, maxTotalBytes)
	}
	if err := outboxBucket.Put(encodeSeqKey(seq), raw); err != nil {
		return 0, 0, err
	}
	return seq, size, nil
}

func pruneDedupLocked(
	dedupBucket *bbolt.Bucket,
	dedupIdxBucket *bbolt.Bucket,
	meta *streamMeta,
	policy RetentionPolicy,
	now time.Time,
) (int, error) {
	pruned := 0
	c := dedupIdxBucket.Cursor()

	// 1. Prune entries strictly older than now - MaxAge.
	if policy.MaxAge > 0 {
		cutoffNs := now.Add(-policy.MaxAge).UnixNano()
		for {
			k, _ := c.First()
			if k == nil {
				break
			}
			ns, id, err := decodeDedupIndexKey(k)
			if err != nil {
				return pruned, err
			}
			if ns >= cutoffNs {
				break
			}
			if err := c.Delete(); err != nil {
				return pruned, err
			}
			if err := dedupBucket.Delete([]byte(id)); err != nil {
				return pruned, err
			}
			meta.DedupCount--
			pruned++
		}
	}

	// 2. Evict oldest entries while DedupCount exceeds MaxEntries.
	if policy.MaxEntries > 0 {
		for meta.DedupCount > int64(policy.MaxEntries) {
			k, _ := c.First()
			if k == nil {
				break
			}
			_, id, err := decodeDedupIndexKey(k)
			if err != nil {
				return pruned, err
			}
			if err := c.Delete(); err != nil {
				return pruned, err
			}
			if err := dedupBucket.Delete([]byte(id)); err != nil {
				return pruned, err
			}
			meta.DedupCount--
			pruned++
		}
	}

	return pruned, nil
}
