package checkpoint

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"time"
)

const (
	envelopeVersion byte = 1
	envelopeHeader       = 1 + 4 // 1-byte version + 4-byte CRC32C checksum
	schemaFormat         = "hcp2otel-checkpoint"
)

var (
	bucketMeta      = []byte("meta")
	keyMetaSchema   = []byte("schema")
	bucketV1        = []byte("v1")
	bucketStreams   = []byte("streams")
	bucketGlobal    = []byte("global")
	keyGlobalMeta   = []byte("meta")
	keyStreamMeta   = []byte("meta")
	keyStreamCursor = []byte("cursor")
	bucketDedup     = []byte("dedup")
	bucketDedupIdx  = []byte("dedup_idx")
	bucketCounters  = []byte("counters")
	bucketActive    = []byte("active")
	bucketOutbox    = []byte("outbox")
	bucketParked    = []byte("parked")

	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
)

type schemaMeta struct {
	Format        string    `json:"format"`
	SchemaVersion uint32    `json:"schema_version"`
	CreatedAt     time.Time `json:"created_at"`
}

type globalMeta struct {
	TotalOutboxBytes int64 `json:"total_outbox_bytes"`
}

type streamMeta struct {
	Key           StreamKey `json:"key"`
	DedupCount    int64     `json:"dedup_count"`
	OutboxBytes   int64     `json:"outbox_bytes"`
	OutboxCount   int64     `json:"outbox_count"`
	ParkedBatches int64     `json:"parked_batches"`
}

type dedupRecord struct {
	ID         string    `json:"id"`
	SourceTime time.Time `json:"source_time,omitempty"`
	RecordedAt time.Time `json:"recorded_at"`
}

type counterRecord struct {
	Value     uint64    `json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
}

// encodeEnvelope marshals v as JSON and prepends a version byte and CRC32C checksum.
func encodeEnvelope(v any) ([]byte, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("checkpoint: marshal record: %w", err)
	}
	out := make([]byte, envelopeHeader+len(payload))
	out[0] = envelopeVersion
	binary.BigEndian.PutUint32(out[1:envelopeHeader], crc32.Checksum(payload, crc32cTable))
	copy(out[envelopeHeader:], payload)
	return out, nil
}

// decodeEnvelope verifies the envelope version and CRC32C checksum before unmarshalling.
func decodeEnvelope(raw []byte, dst any) error {
	if len(raw) < envelopeHeader {
		return fmt.Errorf("%w: truncated record envelope (%d bytes)", ErrCorrupt, len(raw))
	}
	if raw[0] != envelopeVersion {
		return fmt.Errorf("%w: unknown record envelope version %d", ErrCorrupt, raw[0])
	}
	wantCRC := binary.BigEndian.Uint32(raw[1:envelopeHeader])
	payload := raw[envelopeHeader:]
	gotCRC := crc32.Checksum(payload, crc32cTable)
	if gotCRC != wantCRC {
		return fmt.Errorf("%w: record checksum mismatch (got 0x%08x, want 0x%08x)", ErrCorrupt, gotCRC, wantCRC)
	}
	if err := json.Unmarshal(payload, dst); err != nil {
		return fmt.Errorf("%w: invalid record payload: %w", ErrCorrupt, err)
	}
	return nil
}

// encodeStreamKey builds a deterministic, versioned, length-prefixed bucket key.
// Because each component is length-prefixed, values containing delimiters
// (such as "/" or ":") cannot collide across components.
func encodeStreamKey(k StreamKey) []byte {
	parts := [4]string{k.Product, k.Source, k.Organization, k.Stream}
	size := 2 + 4*4 // "v1" + four uint32 lengths
	for _, p := range parts {
		size += len(p)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, 'v', '1')
	var lenBuf [4]byte
	for _, p := range parts {
		if len(p) > math.MaxUint32 {
			panic("checkpoint: stream key component exceeds uint32 length")
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(p))) //nolint:gosec // bounds checked above
		buf = append(buf, lenBuf[:]...)
		buf = append(buf, p...)
	}
	return buf
}

// encodeSeqKey encodes a uint64 sequence ID as 8 big-endian bytes for FIFO ordering.
func encodeSeqKey(seq uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq)
	return buf[:]
}

// decodeSeqKey decodes an 8-byte big-endian sequence key.
func decodeSeqKey(k []byte) (uint64, error) {
	if len(k) != 8 {
		return 0, fmt.Errorf("%w: invalid sequence key length %d", ErrCorrupt, len(k))
	}
	return binary.BigEndian.Uint64(k), nil
}

// encodeOrderedUnixNano encodes a signed int64 UnixNano timestamp so unsigned
// big-endian byte comparison preserves chronological order across negative and
// positive timestamps.
func encodeOrderedUnixNano(ns int64) uint64 {
	// Flip the sign bit on the two's-complement bit pattern so unsigned byte
	// order matches signed chronological order.
	return uint64(ns) ^ (1 << 63) //nolint:gosec // intentional bit-pattern reinterpretation
}

// encodeDedupIndexKey builds the ordered index key [orderedUnixNano:8][eventID].
func encodeDedupIndexKey(recordedAt time.Time, eventID string) []byte {
	buf := make([]byte, 8+len(eventID))
	binary.BigEndian.PutUint64(buf[:8], encodeOrderedUnixNano(recordedAt.UTC().UnixNano()))
	copy(buf[8:], eventID)
	return buf
}

// decodeDedupIndexKey parses a dedup_idx key into its UnixNano timestamp and event ID.
func decodeDedupIndexKey(k []byte) (int64, string, error) {
	if len(k) <= 8 {
		return 0, "", fmt.Errorf("%w: truncated dedup index key (%d bytes)", ErrCorrupt, len(k))
	}
	ordered := binary.BigEndian.Uint64(k[:8])
	ns := int64(ordered ^ (1 << 63)) //nolint:gosec // inverse of encodeOrderedUnixNano bit-pattern encoding
	return ns, string(k[8:]), nil
}
