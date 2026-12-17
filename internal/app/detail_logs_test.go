package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
)

type snapshotReceiver struct {
	otlp.LogSink
	batches [][]otlp.LogEvent
	refuse  int
}

func (r *snapshotReceiver) ExportLogs(_ context.Context, events []otlp.LogEvent) (otlp.LogExportResult, error) {
	r.batches = append(r.batches, append([]otlp.LogEvent(nil), events...))
	if len(r.batches) == r.refuse {
		return otlp.LogExportResult{}, fmt.Errorf("receiver unavailable")
	}
	return otlp.LogExportResult{Status: otlp.LogDeliveryAccepted}, nil
}

func TestSnapshotBatchRecovery(t *testing.T) {
	r := &snapshotReceiver{refuse: 2}
	d := &detailLogs{LogSink: r}
	s := snapshotStream{interval: time.Hour}
	records := make([]otlp.LogEvent, outboxDrainBatchSize+1)
	for i := range records {
		records[i].WorkspaceID = fmt.Sprintf("ws-test-%d", i)
	}
	start := time.Unix(42, 0)
	s.replace(&snapshotScan{at: start, records: records})
	if err := s.send(t.Context(), d, nil); err == nil {
		t.Fatal("refused tail reported success")
	}
	if err := s.send(t.Context(), d, nil); err != nil {
		t.Fatal(err)
	}
	if len(r.batches) != 3 || len(r.batches[2]) != 1 || r.batches[1][0].EventID != r.batches[2][0].EventID {
		t.Fatal("retry must send only the unacknowledged tail with its original ID")
	}
	for i, rows := range [][]otlp.LogEvent{records[:1], records[:2]} {
		s.replace(&snapshotScan{at: start.Add(time.Duration(i+1) * time.Minute), records: rows})
		if err := s.send(t.Context(), d, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(r.batches) != 4 || len(r.batches[3]) != 1 || r.batches[3][0].WorkspaceID != records[1].WorkspaceID {
		t.Fatal("a workspace that left and returned should be exported again")
	}
}

func TestSnapshotRefreshStartsOnDelivery(t *testing.T) {
	r := &snapshotReceiver{}
	d := &detailLogs{LogSink: r}
	s := snapshotStream{interval: time.Hour}
	start := time.Unix(42, 0)
	records := []otlp.LogEvent{{WorkspaceID: "ws-test"}}
	s.replace(&snapshotScan{at: start})
	if err := s.send(t.Context(), d, func(time.Time) []otlp.LogEvent {
		s.replace(&snapshotScan{at: start.Add(30 * time.Minute), records: records})
		return records
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.send(t.Context(), d, nil); err != nil {
		t.Fatal(err)
	}
	s.replace(&snapshotScan{at: start.Add(time.Hour), records: records})
	if err := s.send(t.Context(), d, nil); err != nil {
		t.Fatal(err)
	}
	if len(r.batches) != 1 || !r.batches[0][0].ObservedTime.Equal(start.Add(30*time.Minute)) {
		t.Fatalf("superseded scan started the refresh timer, got %d batches", len(r.batches))
	}
}
