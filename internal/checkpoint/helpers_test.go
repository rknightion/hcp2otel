package checkpoint_test

import (
	"encoding/binary"
	"hash/crc32"
)

func makeValidEnvelopeForTest(payload []byte) []byte {
	table := crc32.MakeTable(crc32.Castagnoli)
	out := make([]byte, 5+len(payload))
	out[0] = 1
	binary.BigEndian.PutUint32(out[1:5], crc32.Checksum(payload, table))
	copy(out[5:], payload)
	return out
}
