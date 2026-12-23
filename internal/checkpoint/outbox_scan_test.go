package checkpoint_test

import (
	"errors"
	"math"
	"testing"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
)

func TestPeekOutboxAfter(t *testing.T) {
	store, err := checkpoint.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	key := testStream("example", "mixed")
	_, err = store.CommitPage(key, checkpoint.PageCommit{Outbox: []checkpoint.OutboxPayload{
		{EventID: "first", Kind: "a"}, {EventID: "second", Kind: "b"}, {EventID: "last", Kind: "c"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	records, after, err := store.PeekOutboxAfter(key, 0, 1, "b", "a")
	if err != nil || len(records) != 1 || records[0].Payload.EventID != "first" || after != 1 {
		t.Fatalf("first: %v after %d: %v", records, after, err)
	}
	records, after, err = store.PeekOutboxAfter(key, after, 2, "a", "b")
	if err != nil || len(records) != 1 || records[0].Payload.EventID != "second" || after != 3 {
		t.Fatalf("resume: %v after %d: %v", records, after, err)
	}
	records, after, err = store.PeekOutboxAfter(key, math.MaxUint64, 1)
	if err != nil || len(records) != 0 || after != math.MaxUint64 {
		t.Fatalf("wrapped: %v after %d: %v", records, after, err)
	}
	if _, _, err := store.PeekOutboxAfter(key, 0, 0); !errors.Is(err, checkpoint.ErrInvalidKey) {
		t.Fatalf("zero limit: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.PeekOutboxAfter(key, 0, 1); !errors.Is(err, checkpoint.ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}
