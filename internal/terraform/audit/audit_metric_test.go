package audit_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
)

func newAuditMetricStore(t *testing.T, clk func() time.Time) *snapshot.Store {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(audit.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("catalogue with audit instruments: %v", err)
	}
	snap, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk))
	if err != nil {
		t.Fatalf("snapshot.NewStore: %v", err)
	}
	return snap
}

// eventCounts returns audit event counter values keyed "resource_type/action"
// and fails if a series carries any attribute beyond the two documented ones.
func eventCounts(t *testing.T, snap *snapshot.Store) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for _, cp := range snap.ExportState().Counters {
		obs := cp.Observation
		if obs.Instrument != audit.MetricEventCount {
			continue
		}
		if obs.Scope != telemetry.ScopeOrganization {
			t.Errorf("scope = %v, want organization", obs.Scope)
		}
		attrs := map[string]string{}
		for _, a := range obs.Attributes {
			attrs[a.Key] = a.Value
		}
		if len(attrs) != 2 {
			t.Errorf("series attributes = %v, want only resource_type and action", attrs)
		}
		out[attrs[audit.AttrResourceType]+"/"+attrs[audit.AttrAction]] += obs.Value
	}
	return out
}

func wantCounts(t *testing.T, got, want map[string]float64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("series = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("series = %v, want %v", got, want)
		}
	}
}

func TestAuditEventCount_CountsEachEventOnceAcrossOverlapReplayAndRestart(t *testing.T) {
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(base)
	at := func(m int) time.Time { return base.Add(-time.Duration(m) * time.Minute) }

	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-fe-1", at(9), "run", "run-1", "force_execute", "user-1"),
		makeAuditEvent("aud-fe-2", at(8), "run", "run-2", "force_execute", "user-1"),
		makeAuditEvent("aud-fe-3", at(7), "run", "run-3", "force_execute", "user-2"),
		makeAuditEvent("aud-po-1", at(6), "policy_check", "polchk-1", "override", "user-1"),
		makeAuditEvent("aud-saml-1", at(5), "saml_configuration", "saml-1", "update", "user-1"),
		makeAuditEvent("aud-new-1", at(4), "brand_new_thing", "x-1", "explode", "user-1"),
		makeAuditEvent("aud-odd-1", at(3), "run", "run-4", "frobnicate", "user-1"),
	})

	cpDir := t.TempDir()
	cpStore, err := checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	snap := newAuditMetricStore(t, clk.Now)
	otlpRecv := newLocalLogReceiver(t)
	logExp := newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now)
	client := newTestAuditClient(t, srv.URL(), "audit-tok", clk)
	newCollector := func(store *checkpoint.Store) *audit.Collector {
		col, err := audit.NewCollector(audit.Config{
			OrganizationID: "org-metric",
			Client:         client,
			Checkpoints:    store,
			Logs:           logExp,
			Snapshot:       snap,
			Clock:          clk.Now,
			PageSize:       2,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}
		return col
	}
	ctx := context.Background()

	col := newCollector(cpStore)
	res, err := col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #1: %v", err)
	}
	if res.EventsApplied != 7 {
		t.Fatalf("Collect #1 applied = %d, want 7", res.EventsApplied)
	}
	first := map[string]float64{
		"run/force_execute":         3,
		"policy_check/override":     1,
		"saml_configuration/update": 1,
		"unknown/unknown":           1,
		"run/unknown":               1,
	}
	wantCounts(t, eventCounts(t, snap), first)

	// Overlap replay: the default 5m overlap re-fetches recent events, which must
	// be recognised as duplicates and not counted again.
	clk.Advance(time.Minute)
	res, err = col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #2: %v", err)
	}
	if res.EventsDuplicate == 0 || res.EventsApplied != 0 {
		t.Fatalf("Collect #2 must replay duplicates only, got %+v", res)
	}
	wantCounts(t, eventCounts(t, snap), first)

	// Restart: reopen the checkpoint store, add one new event, replay the rest.
	if err := cpStore.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	cpStore, err = checkpoint.Open(cpDir, &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = cpStore.Close() }()
	srv.AddEvents(makeAuditEvent("aud-fe-4", at(0), "run", "run-5", "force_execute", "user-3"))
	clk.Advance(time.Minute)
	col = newCollector(cpStore)
	res, err = col.Collect(ctx)
	if err != nil {
		t.Fatalf("Collect #3: %v", err)
	}
	if res.EventsApplied != 1 {
		t.Fatalf("Collect #3 applied = %d, want 1 (%+v)", res.EventsApplied, res)
	}
	first["run/force_execute"] = 4
	wantCounts(t, eventCounts(t, snap), first)
}

type failingLogSink struct{}

func (failingLogSink) ExportLogs(context.Context, []otlp.LogEvent) (otlp.LogExportResult, error) {
	return otlp.LogExportResult{}, errors.New("sink down")
}
func (failingLogSink) Flush(context.Context) error    { return nil }
func (failingLogSink) Shutdown(context.Context) error { return nil }

func TestAuditEventCount_CountedOnCommitNotDeliveryAndNeverTwice(t *testing.T) {
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(base)
	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-a", base.Add(-3*time.Minute), "organization_user", "ou-1", "create", "user-1"),
		makeAuditEvent("aud-b", base.Add(-2*time.Minute), "organization_user", "ou-2", "create", "user-1"),
	})
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()
	snap := newAuditMetricStore(t, clk.Now)
	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-metric",
		Client:         newTestAuditClient(t, srv.URL(), "audit-tok", clk),
		Checkpoints:    cpStore,
		Logs:           failingLogSink{},
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	for range 3 {
		_, _ = col.Collect(context.Background()) // delivery fails every tick
		wantCounts(t, eventCounts(t, snap), map[string]float64{"organization_user/create": 2})
		clk.Advance(time.Minute)
	}
}

func TestAuditEventCount_CollectsWithoutAuditInstrumentRegistered(t *testing.T) {
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(base)
	srv := newProgrammableAuditServer(t, []map[string]any{
		makeAuditEvent("aud-a", base.Add(-time.Minute), "run", "run-1", "apply", "user-1"),
	})
	cpStore, err := checkpoint.Open(t.TempDir(), &checkpoint.Options{Clock: clk.Now})
	if err != nil {
		t.Fatalf("checkpoint.Open: %v", err)
	}
	defer func() { _ = cpStore.Close() }()
	snap, err := snapshot.NewStore(snapshot.WithClock(clk.Now)) // default catalogue only
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	otlpRecv := newLocalLogReceiver(t)
	col, err := audit.NewCollector(audit.Config{
		OrganizationID: "org-metric",
		Client:         newTestAuditClient(t, srv.URL(), "audit-tok", clk),
		Checkpoints:    cpStore,
		Logs:           newTestLogExporter(t, otlpRecv.URL(), snap, clk.Now),
		Snapshot:       snap,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	res, err := col.Collect(context.Background())
	if err != nil || res.EventsApplied != 1 {
		t.Fatalf("Collect must still ship logs without the metric registered: res=%+v err=%v", res, err)
	}
	if len(otlpRecv.AllRecords()) != 1 {
		t.Fatalf("delivered records = %d, want 1", len(otlpRecv.AllRecords()))
	}
}

func TestAuditEventCount_InstrumentEnumsPinned(t *testing.T) {
	insts := audit.ExtraInstruments()
	if len(insts) != 1 {
		t.Fatalf("ExtraInstruments() = %d instruments, want 1", len(insts))
	}
	inst := insts[0]
	if inst.Name != "hcp.terraform.audit.event.count" || inst.Name != audit.MetricEventCount {
		t.Fatalf("name = %q", inst.Name)
	}
	if inst.Kind != telemetry.KindCounter || inst.Unit != "{event}" || inst.Collector != "audit" {
		t.Fatalf("kind/unit/collector = %v %q %q", inst.Kind, inst.Unit, inst.Collector)
	}
	if inst.Default != telemetry.DefaultOptIn {
		t.Fatalf("default = %v, want opt-in", inst.Default)
	}
	if !slices.Equal(inst.AllowedScopes, []telemetry.Scope{telemetry.ScopeOrganization}) {
		t.Fatalf("scopes = %v, want organization only", inst.AllowedScopes)
	}
	if len(inst.Dimensions) != 2 || inst.Dimensions[0].Key != "resource_type" || inst.Dimensions[1].Key != "action" {
		t.Fatalf("dimensions = %+v", inst.Dimensions)
	}
	for _, d := range inst.Dimensions {
		if d.Kind != telemetry.DimensionEnum || !d.Required {
			t.Errorf("%s: kind=%v required=%v, want required enum", d.Key, d.Kind, d.Required)
		}
		if !slices.Contains(d.AllowedValues, telemetry.ValueUnknown) {
			t.Errorf("%s: missing unknown", d.Key)
		}
		seen := map[string]bool{}
		for _, v := range d.AllowedValues {
			if seen[v] {
				t.Errorf("%s: duplicate value %q", d.Key, v)
			}
			seen[v] = true
		}
	}
	// Security-relevant values named in the issue must be enumerated.
	for _, v := range []string{"run", "policy_check", "saml_configuration", "organization_user", "organization", "authentication_token", "task_stage"} {
		if !slices.Contains(inst.Dimensions[0].AllowedValues, v) {
			t.Errorf("resource_type missing %q", v)
		}
	}
	for _, v := range []string{"force_execute", "override", "create", "update", "destroy", "enable", "disable"} {
		if !slices.Contains(inst.Dimensions[1].AllowedValues, v) {
			t.Errorf("action missing %q", v)
		}
	}
	// Free text and identifiers must never be admitted.
	for _, v := range []string{"", "run-abc123", "user-1", "Run"} {
		if slices.Contains(inst.Dimensions[0].AllowedValues, v) || slices.Contains(inst.Dimensions[1].AllowedValues, v) {
			t.Errorf("unexpected allowed value %q", v)
		}
	}
	// Worst-case series is bounded by the two enums.
	if n := len(inst.Dimensions[0].AllowedValues) * len(inst.Dimensions[1].AllowedValues); n > 2500 {
		t.Errorf("worst-case series per organisation = %d, too high", n)
	}
	if _, err := telemetry.DefaultCatalogue().WithExtra(insts...); err != nil {
		t.Fatalf("catalogue rejects instrument: %v", err)
	}
}
