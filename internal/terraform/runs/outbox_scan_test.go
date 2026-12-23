package runs_test

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
)

func TestMetricOutboxScanRecovery(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Unix(1800000000, 0).UTC())
	server := httptest.NewServer(newDynamicRunServer())
	defer server.Close()
	org := config.OrganizationConfig{Name: "example-org", ID: "org-example", APIURL: server.URL}
	client := newTestClient(t, server.URL, org.EffectiveName(), clk)
	host := mustURLHost(t, server.URL)
	key := runs.StreamKey(host, org.ID)
	inv := buildTestInventory(t, org.Name, org.ID, host, nil, 100)
	dir := t.TempDir()
	seed := openTestCheckpointStore(t, dir, clk, nil)
	var page checkpoint.PageCommit
	var want []uint64
	for i := range 500 {
		page.Outbox = append(page.Outbox, checkpoint.OutboxPayload{EventID: fmt.Sprintf("log-%d", i), Kind: runs.OutboxKindRunTransition})
		if i >= 300 {
			body := []byte(fmt.Sprintf(`[{"value":%d}]`, i))
			page.Outbox = append(page.Outbox, checkpoint.OutboxPayload{EventID: fmt.Sprintf("metric-%d", i), Kind: runs.OutboxKindRunMetricDelta, Body: body})
			want = append(want, uint64(len(page.Outbox)))
		}
	}
	queued, err := seed.CommitPage(key, page)
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("synthetic commit failure")
	for _, fail := range []bool{true, false} {
		largest, commits := 0, 0
		store := openTestCheckpointStore(t, dir, clk, &checkpoint.Options{MaxOutboxBytes: queued.OutboxBytes, FaultHooks: &checkpoint.FaultHooks{AfterOutboxPeek: func(n int) { largest = max(largest, n) }}})
		defer store.Close()
		extra := checkpoint.PageCommit{Outbox: page.Outbox[:1]}
		if _, err := store.CommitPage(key, extra); !errors.Is(err, checkpoint.ErrOutboxFull) {
			t.Fatalf("expected backpressure before ack: %v", err)
		}
		writer, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
		if err != nil {
			t.Fatal(err)
		}
		collector, err := runs.NewCollector(runs.Config{Writer: writer, Checkpoints: store, Inventory: newStaticInventoryProvider(inv), Clock: clk.Now,
			CommitMetricDeltas: func(sk checkpoint.StreamKey, seqs []uint64, obs []telemetry.Observation) error {
				commits++
				if sk != key || !slices.Equal(seqs, want) || len(obs) != len(want) {
					t.Fatalf("expected one atomic replay, got %v %d observations", seqs, len(obs))
				}
				for i, o := range obs {
					if o.Value != float64(300+i) {
						t.Fatalf("observation %d value %g", i, o.Value)
					}
				}
				if fail {
					return failure
				}
				state := key
				state.Stream = "snapshot"
				_, err := store.AckOutboxAndUpsertActive(sk, seqs, state, checkpoint.ActiveEntity{ID: "snapshot"})
				return err
			}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = collector.Collect(t.Context(), org, client)
		if commits != 1 || (fail && !errors.Is(err, failure)) || (!fail && err != nil) {
			t.Fatalf("failed commit=%t: %d commits, %v", fail, commits, err)
		}
		if largest == 0 || largest > 128 {
			t.Errorf("decoded %d envelopes in one peek, want at most 128", largest)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	store := openTestCheckpointStore(t, dir, clk, &checkpoint.Options{MaxOutboxBytes: queued.OutboxBytes})
	defer store.Close()
	pending, err := store.PeekOutbox(key, 0)
	if err != nil || len(pending) != 500 {
		t.Fatalf("pending %d: %v", len(pending), err)
	}
	for i, rec := range pending {
		if rec.Payload.EventID != fmt.Sprintf("log-%d", i) {
			t.Fatalf("log %d: %s", i, rec.Payload.EventID)
		}
	}
	if _, err := store.CommitPage(key, checkpoint.PageCommit{Outbox: page.Outbox[:1]}); err != nil {
		t.Fatalf("no capacity after ack: %v", err)
	}
}
