package checkpoint

import (
	"container/heap"
	"fmt"
	"math"
	"slices"
	"sort"

	"go.etcd.io/bbolt"
)

// PeekOutbox returns up to limit oldest pending outbox records for key in FIFO
// sequence order without removing them. A limit <= 0 returns all pending records.
func (s *Store) PeekOutbox(key StreamKey, limit int) ([]OutboxRecord, error) {
	records, _, err := s.peekOutbox(key, 0, limit, 0, nil)
	return records, err
}

// PeekOutboxAfter returns up to limit matching records in FIFO order, starting
// strictly after the given sequence. Resume from the last scanned sequence,
// including skipped kinds. The limit must be positive; no kinds matches all.
// Each read transaction decodes at most 128 records.
func (s *Store) PeekOutboxAfter(key StreamKey, after uint64, limit int, kinds ...string) ([]OutboxRecord, uint64, error) {
	if limit <= 0 {
		return nil, after, fmt.Errorf("%w: positive outbox limit required", ErrInvalidKey)
	}
	return s.peekOutbox(key, after, limit, 128, kinds)
}

func (s *Store) peekOutbox(key StreamKey, after uint64, limit, budget int, kinds []string) ([]OutboxRecord, uint64, error) {
	if err := key.Validate(); err != nil {
		return nil, after, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, after, ErrClosed
	}

	var out []OutboxRecord
	for after != math.MaxUint64 {
		scanned := 0
		more := false
		err := s.db.View(func(tx *bbolt.Tx) error {
			sb := lookupStreamBucket(tx, key)
			if sb == nil {
				return nil
			}
			c := sb.Bucket(bucketOutbox).Cursor()
			for k, v := c.Seek(encodeSeqKey(after + 1)); k != nil; k, v = c.Next() {
				if budget > 0 && scanned == budget {
					more = true
					break
				}
				var rec OutboxRecord
				if err := decodeEnvelope(v, &rec); err != nil {
					return err
				}
				scanned++
				after = rec.Seq
				if len(kinds) > 0 && !slices.Contains(kinds, rec.Payload.Kind) {
					continue
				}
				rec.SizeBytes = int64(len(v))
				out = append(out, rec)
				if len(out) == limit {
					break
				}
			}
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
		if s.faults != nil && s.faults.AfterOutboxPeek != nil {
			s.faults.AfterOutboxPeek(scanned)
		}
		if !more {
			break
		}
	}
	return out, after, nil
}

// ListOutbox returns up to limit pending outbox records across all streams,
// ordered deterministically by EnqueuedAt, stream key, then sequence number.
// A limit <= 0 returns all pending records.
//
// When limit > 0, ListOutbox retains at most limit candidate records in memory
// during traversal using a bounded max-heap and returns a freshly sized slice
// without retaining discarded payloads.
func (s *Store) ListOutbox(limit int) ([]OutboxRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	var top outboxMaxHeap
	var all []OutboxRecord
	err := s.db.View(func(tx *bbolt.Tx) error {
		streamsBucket := tx.Bucket(bucketV1).Bucket(bucketStreams)
		return streamsBucket.ForEach(func(k, _ []byte) error {
			sb := streamsBucket.Bucket(k)
			if sb == nil {
				return fmt.Errorf("%w: nil stream bucket", ErrCorrupt)
			}
			ob := sb.Bucket(bucketOutbox)
			return ob.ForEach(func(_, v []byte) error {
				var rec OutboxRecord
				if err := decodeEnvelope(v, &rec); err != nil {
					return err
				}
				rec.SizeBytes = int64(len(v))
				if limit > 0 {
					if len(top) < limit {
						heap.Push(&top, rec)
					} else if outboxRecordBefore(rec, top[0]) {
						top[0] = rec
						heap.Fix(&top, 0)
					}
					return nil
				}
				all = append(all, rec)
				return nil
			})
		})
	})
	if err != nil {
		return nil, err
	}

	if limit > 0 {
		if len(top) == 0 {
			return nil, nil
		}
		out := make([]OutboxRecord, len(top))
		for i := len(out) - 1; i >= 0; i-- {
			out[i] = heap.Pop(&top).(OutboxRecord)
		}
		return out, nil
	}

	sort.Slice(all, func(i, j int) bool {
		return outboxRecordBefore(all[i], all[j])
	})
	return all, nil
}

func outboxRecordBefore(a, b OutboxRecord) bool {
	if !a.EnqueuedAt.Equal(b.EnqueuedAt) {
		return a.EnqueuedAt.Before(b.EnqueuedAt)
	}
	if cmp := compareStreamKey(a.Stream, b.Stream); cmp != 0 {
		return cmp < 0
	}
	return a.Seq < b.Seq
}

// outboxMaxHeap keeps the worst (latest-ordered) retained OutboxRecord at index 0
// so ListOutbox(limit) can evict it in O(log limit) time while retaining at most
// limit records in memory.
type outboxMaxHeap []OutboxRecord

func (h outboxMaxHeap) Len() int { return len(h) }

func (h outboxMaxHeap) Less(i, j int) bool {
	return outboxRecordBefore(h[j], h[i])
}

func (h outboxMaxHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *outboxMaxHeap) Push(x any) {
	*h = append(*h, x.(OutboxRecord))
}

func (h *outboxMaxHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = OutboxRecord{}
	*h = old[:n-1]
	return item
}

// AckOutbox retires the specified pending outbox sequence IDs for key after
// OTLP delivery succeeds, freeing their accounted bytes atomically.
// Acknowledging an already-retired sequence ID is idempotent.
func (s *Store) AckOutbox(key StreamKey, seqs []uint64) (int, error) {
	res, err := s.ResolveOutbox(key, seqs, nil, "")
	return res.AckedCount, err
}

// ParkOutbox moves the specified pending outbox sequence IDs for key into a
// durable ParkedBatch for operator inspection and frees their pending outbox
// bytes atomically.
func (s *Store) ParkOutbox(key StreamKey, seqs []uint64, reason string) (ParkedBatch, error) {
	if len(seqs) == 0 {
		return ParkedBatch{}, fmt.Errorf("%w: at least one sequence ID is required to park", ErrInvalidKey)
	}
	res, err := s.ResolveOutbox(key, nil, seqs, reason)
	if err != nil {
		return ParkedBatch{}, err
	}
	if res.ParkedBatch == nil {
		return ParkedBatch{}, ErrNotFound
	}
	return *res.ParkedBatch, nil
}

// ResolveOutbox atomically retires ackSeqs and parks parkSeqs (with parkReason)
// for key in a single transaction. This supports OTLP partial rejection without
// losing or duplicating records on crash.
func (s *Store) ResolveOutbox(key StreamKey, ackSeqs, parkSeqs []uint64, parkReason string) (ResolveResult, error) {
	if err := key.Validate(); err != nil {
		return ResolveResult{}, err
	}
	if len(ackSeqs) == 0 && len(parkSeqs) == 0 {
		return ResolveResult{}, nil
	}

	ackSet := make(map[uint64]struct{}, len(ackSeqs))
	for _, seq := range ackSeqs {
		ackSet[seq] = struct{}{}
	}
	parkSet := make(map[uint64]struct{}, len(parkSeqs))
	for _, seq := range parkSeqs {
		if _, overlap := ackSet[seq]; overlap {
			return ResolveResult{}, fmt.Errorf("%w: sequence %d cannot be both acknowledged and parked", ErrInvalidKey, seq)
		}
		parkSet[seq] = struct{}{}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ResolveResult{}, ErrClosed
	}

	tx, err := s.db.Begin(true)
	if err != nil {
		return ResolveResult{}, classifyStorageError(err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	sb := lookupStreamBucket(tx, key)
	if sb == nil {
		if len(parkSet) > 0 {
			return ResolveResult{}, ErrNotFound
		}
		return ResolveResult{}, nil
	}
	meta, err := readStreamMeta(sb)
	if err != nil {
		return ResolveResult{}, err
	}
	gm, err := readGlobalMeta(tx)
	if err != nil {
		return ResolveResult{}, err
	}

	outboxBucket := sb.Bucket(bucketOutbox)
	parkedBucket := sb.Bucket(bucketParked)

	var res ResolveResult
	var freedBytes int64
	var removedCount int64

	// Retire acknowledged records.
	ackList := sortedUniqueSeqs(ackSet)
	for _, seq := range ackList {
		seqKey := encodeSeqKey(seq)
		raw := outboxBucket.Get(seqKey)
		if raw == nil {
			continue
		}
		size := int64(len(raw))
		if err := outboxBucket.Delete(seqKey); err != nil {
			return ResolveResult{}, err
		}
		freedBytes += size
		removedCount++
		res.AckedCount++
	}

	// Collect and park rejected records.
	if len(parkSet) > 0 {
		parkList := sortedUniqueSeqs(parkSet)
		var parkedRecords []OutboxRecord
		for _, seq := range parkList {
			seqKey := encodeSeqKey(seq)
			raw := outboxBucket.Get(seqKey)
			if raw == nil {
				continue
			}
			var rec OutboxRecord
			if err := decodeEnvelope(raw, &rec); err != nil {
				return ResolveResult{}, err
			}
			size := int64(len(raw))
			rec.SizeBytes = size
			if err := outboxBucket.Delete(seqKey); err != nil {
				return ResolveResult{}, err
			}
			freedBytes += size
			removedCount++
			parkedRecords = append(parkedRecords, rec)
		}
		if len(parkedRecords) == 0 {
			return ResolveResult{}, ErrNotFound
		}

		batchID, err := parkedBucket.NextSequence()
		if err != nil {
			return ResolveResult{}, err
		}
		batch := ParkedBatch{
			BatchID:  batchID,
			Stream:   key,
			Reason:   parkReason,
			ParkedAt: s.clock().UTC(),
			Records:  parkedRecords,
		}
		rawBatch, err := encodeEnvelope(batch)
		if err != nil {
			return ResolveResult{}, err
		}
		if err := parkedBucket.Put(encodeSeqKey(batchID), rawBatch); err != nil {
			return ResolveResult{}, err
		}
		meta.ParkedBatches++

		if s.maxParkedBatches > 0 {
			c := parkedBucket.Cursor()
			for meta.ParkedBatches > int64(s.maxParkedBatches) {
				k, _ := c.First()
				if k == nil {
					break
				}
				if err := c.Delete(); err != nil {
					return ResolveResult{}, err
				}
				meta.ParkedBatches--
			}
		}
		res.ParkedBatch = &batch
	}

	if removedCount == 0 && res.ParkedBatch == nil {
		return res, nil
	}

	meta.OutboxBytes -= freedBytes
	meta.OutboxCount -= removedCount
	gm.TotalOutboxBytes -= freedBytes

	if err := writeStreamMeta(sb, meta); err != nil {
		return ResolveResult{}, err
	}
	if err := writeGlobalMeta(tx, gm); err != nil {
		return ResolveResult{}, err
	}

	if s.faults != nil && s.faults.BeforeCommit != nil {
		if err := s.faults.BeforeCommit(); err != nil {
			return ResolveResult{}, classifyStorageError(err)
		}
	}
	if err := tx.Commit(); err != nil {
		return ResolveResult{}, classifyStorageError(err)
	}
	committed = true

	if s.faults != nil && s.faults.AfterCommit != nil {
		if err := s.faults.AfterCommit(); err != nil {
			return res, err
		}
	}
	return res, nil
}

// AckOutboxAndUpsertActive atomically retires ackSeqs from outboxStream's
// pending outbox and upserts entity into stateStream's active bucket in a
// single durable bbolt transaction.
//
// If the transaction fails before commit, neither the outbox retirement nor
// the active entity upsert takes effect.
func (s *Store) AckOutboxAndUpsertActive(
	outboxStream StreamKey,
	ackSeqs []uint64,
	stateStream StreamKey,
	entity ActiveEntity,
) (int, error) {
	if err := outboxStream.Validate(); err != nil {
		return 0, err
	}
	if err := stateStream.Validate(); err != nil {
		return 0, err
	}
	if entity.ID == "" {
		return 0, fmt.Errorf("%w: active entity ID is required", ErrInvalidKey)
	}

	ackSet := make(map[uint64]struct{}, len(ackSeqs))
	for _, seq := range ackSeqs {
		ackSet[seq] = struct{}{}
	}
	ackList := sortedUniqueSeqs(ackSet)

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

	now := s.clock().UTC()
	var ackedCount int

	// 1. Retire acknowledged outbox records from outboxStream.
	if len(ackList) > 0 {
		if sb := lookupStreamBucket(tx, outboxStream); sb != nil {
			meta, err := readStreamMeta(sb)
			if err != nil {
				return 0, err
			}
			gm, err := readGlobalMeta(tx)
			if err != nil {
				return 0, err
			}
			outboxBucket := sb.Bucket(bucketOutbox)
			var freedBytes int64
			var removedCount int64
			for _, seq := range ackList {
				seqKey := encodeSeqKey(seq)
				raw := outboxBucket.Get(seqKey)
				if raw == nil {
					continue
				}
				size := int64(len(raw))
				if err := outboxBucket.Delete(seqKey); err != nil {
					return 0, err
				}
				freedBytes += size
				removedCount++
				ackedCount++
			}
			if removedCount > 0 {
				meta.OutboxBytes -= freedBytes
				meta.OutboxCount -= removedCount
				gm.TotalOutboxBytes -= freedBytes
				if err := writeStreamMeta(sb, meta); err != nil {
					return 0, err
				}
				if err := writeGlobalMeta(tx, gm); err != nil {
					return 0, err
				}
			}
		}
	}

	// 2. Upsert active entity into stateStream in the same transaction.
	stateSB, _, err := ensureStreamBucket(tx, stateStream)
	if err != nil {
		return 0, err
	}
	activeBucket := stateSB.Bucket(bucketActive)
	stored := entity
	if existingRaw := activeBucket.Get([]byte(entity.ID)); existingRaw != nil {
		var existing ActiveEntity
		if err := decodeEnvelope(existingRaw, &existing); err != nil {
			return 0, err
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
	rawEntity, err := encodeEnvelope(stored)
	if err != nil {
		return 0, err
	}
	if err := activeBucket.Put([]byte(stored.ID), rawEntity); err != nil {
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
			return ackedCount, err
		}
	}
	return ackedCount, nil
}

// ListParkedBatches returns all parked batches for key in ascending BatchID order.
func (s *Store) ListParkedBatches(key StreamKey) ([]ParkedBatch, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	var out []ParkedBatch
	err := s.db.View(func(tx *bbolt.Tx) error {
		sb := lookupStreamBucket(tx, key)
		if sb == nil {
			return nil
		}
		pb := sb.Bucket(bucketParked)
		return pb.ForEach(func(_, v []byte) error {
			var batch ParkedBatch
			if err := decodeEnvelope(v, &batch); err != nil {
				return err
			}
			out = append(out, batch)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DeleteParkedBatch removes an inspected parked batch for key.
func (s *Store) DeleteParkedBatch(key StreamKey, batchID uint64) error {
	if err := key.Validate(); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}

	tx, err := s.db.Begin(true)
	if err != nil {
		return classifyStorageError(err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	sb := lookupStreamBucket(tx, key)
	if sb == nil {
		return ErrNotFound
	}
	pb := sb.Bucket(bucketParked)
	bKey := encodeSeqKey(batchID)
	if pb.Get(bKey) == nil {
		return ErrNotFound
	}
	if err := pb.Delete(bKey); err != nil {
		return err
	}
	meta, err := readStreamMeta(sb)
	if err != nil {
		return err
	}
	meta.ParkedBatches--
	if err := writeStreamMeta(sb, meta); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return classifyStorageError(err)
	}
	committed = true
	return nil
}

func sortedUniqueSeqs(set map[uint64]struct{}) []uint64 {
	out := make([]uint64, 0, len(set))
	for seq := range set {
		out = append(out, seq)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
