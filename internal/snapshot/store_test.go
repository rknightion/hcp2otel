package snapshot_test

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type fakeClock struct {
	mu  sync.RWMutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

func findGauge(t *testing.T, view *snapshot.ReadView, instrument string, scope telemetry.Scope, orgID, wsID string, attrs ...telemetry.Attribute) (telemetry.Observation, bool) {
	t.Helper()
	wantAttrs := slices.Clone(attrs)
	slices.SortFunc(wantAttrs, func(a, b telemetry.Attribute) int {
		if a.Key < b.Key {
			return -1
		}
		if a.Key > b.Key {
			return 1
		}
		if a.Value < b.Value {
			return -1
		}
		if a.Value > b.Value {
			return 1
		}
		return 0
	})

	matches := 0
	var found telemetry.Observation
	for _, obs := range view.Gauges {
		if obs.Instrument != instrument || obs.Scope != scope || obs.OrganizationID != orgID || obs.WorkspaceID != wsID {
			continue
		}
		if slices.Equal(obs.Attributes, wantAttrs) {
			found = obs
			matches++
		}
	}
	if matches > 1 {
		t.Fatalf("found %d duplicate gauges for %s (%s, org=%s, ws=%s, attrs=%v)", matches, instrument, scope, orgID, wsID, wantAttrs)
	}
	return found, matches == 1
}

func assertCollectionStatus(t *testing.T, view *snapshot.ReadView, orgID, collector string, wantActive snapshot.Coverage) {
	t.Helper()
	for _, state := range telemetry.CoverageStates {
		obs, ok := findGauge(t, view, telemetry.MetricCollectionStatus, telemetry.ScopeOrganization, orgID, "",
			telemetry.Attribute{Key: telemetry.AttrCollector, Value: collector},
			telemetry.Attribute{Key: telemetry.AttrCoverage, Value: state},
		)
		if !ok {
			t.Fatalf("missing %s for org=%s collector=%s coverage=%s", telemetry.MetricCollectionStatus, orgID, collector, state)
		}
		want := 0.0
		if state == string(wantActive) {
			want = 1.0
		}
		if obs.Value != want {
			t.Errorf("%s{org=%s,collector=%s,coverage=%s} = %v, want %v", telemetry.MetricCollectionStatus, orgID, collector, state, obs.Value, want)
		}
	}
}

func assertViewInvariants(t *testing.T, cat *telemetry.Catalogue, view *snapshot.ReadView) {
	t.Helper()

	seenGauges := make(map[string]struct{}, len(view.Gauges))
	for i, obs := range view.Gauges {
		if err := cat.ValidateObservation(obs); err != nil {
			t.Errorf("view.Gauges[%d] (%s) failed catalogue validation: %v", i, obs.Instrument, err)
		}
		key := obs.Instrument + "|" + obs.Scope.String() + "|" + obs.OrganizationID + "|" + obs.ProjectID + "|" + obs.WorkspaceID
		for _, a := range obs.Attributes {
			key += "|" + a.Key + "=" + a.Value
		}
		if _, dup := seenGauges[key]; dup {
			t.Errorf("duplicate gauge series in ReadView: %s", key)
		}
		seenGauges[key] = struct{}{}
	}

	for i, cp := range view.Counters {
		if err := cat.ValidateObservation(cp.Observation); err != nil {
			t.Errorf("view.Counters[%d] (%s) failed catalogue validation: %v", i, cp.Observation.Instrument, err)
		}
		if cp.StartTime.IsZero() {
			t.Errorf("view.Counters[%d] (%s) has zero StartTime", i, cp.Observation.Instrument)
		}
	}

	for i, hp := range view.Histograms {
		if err := cat.ValidateObservation(hp.Observation); err != nil {
			t.Errorf("view.Histograms[%d] (%s) failed catalogue validation: %v", i, hp.Observation.Instrument, err)
		}
		if hp.StartTime.IsZero() {
			t.Errorf("view.Histograms[%d] (%s) has zero StartTime", i, hp.Observation.Instrument)
		}
		var sum uint64
		for _, c := range hp.Observation.Histogram.BucketCounts {
			sum += c
		}
		if sum != hp.Observation.Histogram.Count {
			t.Errorf("view.Histograms[%d] bucket sum %d != count %d", i, sum, hp.Observation.Histogram.Count)
		}
	}
}

func TestStoreConfiguration(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC))
	res, err := telemetry.NewResource("0.1.0", "11111111-1111-4111-8111-111111111111")
	if err != nil {
		t.Fatalf("NewResource: %v", err)
	}

	store, err := snapshot.NewStore(
		snapshot.WithClock(clk.Now),
		snapshot.WithResource(res),
		snapshot.WithStaleMultiplier(4),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if !store.StartedAt().Equal(clk.Now()) {
		t.Fatalf("StartedAt = %v, want %v", store.StartedAt(), clk.Now())
	}
	view := store.Read()
	if view.Resource != res {
		t.Fatalf("ReadView.Resource = %+v, want %+v", view.Resource, res)
	}
	if store.Catalogue() != telemetry.DefaultCatalogue() {
		t.Fatalf("expected default catalogue")
	}

	invalidCases := []struct {
		name string
		opt  snapshot.Option
	}{
		{name: "nil catalogue", opt: snapshot.WithCatalogue(nil)},
		{name: "nil clock", opt: snapshot.WithClock(nil)},
		{name: "zero stale multiplier", opt: snapshot.WithStaleMultiplier(0)},
		{name: "negative stale multiplier", opt: snapshot.WithStaleMultiplier(-2)},
		{name: "invalid resource", opt: snapshot.WithResource(telemetry.Resource{ServiceName: "other"})},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := snapshot.NewStore(tc.opt); !errors.Is(err, snapshot.ErrInvalidConfig) {
				t.Fatalf("NewStore(%s) err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

func TestPartitionLifecycleReplacementPartialFailureAndWorkspaceDeletion(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	key := snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: "org-alpha",
		Collector:      "inventory",
		Scope:          telemetry.ScopeOrganization,
	}
	interval := 5 * time.Minute

	// Scan 1: complete healthy scan with two workspaces ws-1 and ws-2.
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         key,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: t0,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", 15),
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", 10).WithWorkspace("ws-1"),
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", 5).WithWorkspace("ws-2"),
		},
	})
	if err != nil {
		t.Fatalf("Publish scan 1: %v", err)
	}

	clk.Advance(1 * time.Minute)
	v1 := store.Read()
	assertViewInvariants(t, store.Catalogue(), v1)
	assertCollectionStatus(t, v1, "org-alpha", "inventory", snapshot.CoverageHealthy)

	if obs, ok := findGauge(t, v1, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-2"); !ok || obs.Value != 5 {
		t.Fatalf("scan 1 ws-2 = (%+v, %v), want value 5", obs, ok)
	}
	if ls, ok := findGauge(t, v1, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-alpha", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "inventory"}); !ok || ls.Value != float64(clk.Now().Add(-time.Minute).Unix()) {
		t.Fatalf("scan 1 last success = (%+v, %v), want one minute ago", ls, ok)
	}

	// Scan 2: partial page failure (Complete: false) MUST retain ws-1 and ws-2 intact.
	t2 := clk.Advance(4 * time.Minute) // t0 + 5m
	if err := store.RecordFailure(key, snapshot.CoveragePartial, interval, t2, "page 2 returned 502"); err != nil {
		t.Fatalf("RecordFailure: %v", err)
	}

	v2 := store.Read()
	assertViewInvariants(t, store.Catalogue(), v2)
	assertCollectionStatus(t, v2, "org-alpha", "inventory", snapshot.CoveragePartial)
	if obs, ok := findGauge(t, v2, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-1"); !ok || obs.Value != 10 {
		t.Fatalf("partial failure must retain ws-1=10, got (%+v, %v)", obs, ok)
	}
	if obs, ok := findGauge(t, v2, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-2"); !ok || obs.Value != 5 {
		t.Fatalf("partial failure must retain ws-2=5, got (%+v, %v)", obs, ok)
	}
	if ls, ok := findGauge(t, v2, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-alpha", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "inventory"}); !ok || ls.Value != float64(t0.Unix()) {
		t.Fatalf("partial failure must keep last_success=%d, got (%+v, %v)", t0.Unix(), ls, ok)
	}
	if len(v2.Partitions) != 1 || v2.Partitions[0].LastError != "page 2 returned 502" || v2.Partitions[0].Generation != 1 {
		t.Fatalf("unexpected partition status after failure: %+v", v2.Partitions)
	}

	// Validation failure before swap MUST leave prior generation untouched.
	tInvalid := clk.Advance(1 * time.Minute)
	badUpdates := []struct {
		name   string
		update snapshot.PartitionUpdate
		want   error
	}{
		{
			name: "forbidden attribute run_id",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", 1,
						telemetry.Attribute{Key: "run_id", Value: "run-123"}),
				},
			},
			want: telemetry.ErrForbiddenAttribute,
		},
		{
			name: "NaN gauge value",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", math.NaN()),
				},
			},
			want: telemetry.ErrInvalidValue,
		},
		{
			name: "counter inside gauge partition",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewCounter(telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-alpha", 1,
						telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
						telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
					),
				},
			},
			want: snapshot.ErrInvalidObservationKind,
		},
		{
			name: "reserved freshness instrument",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-alpha", 0,
						telemetry.Attribute{Key: telemetry.AttrCollector, Value: "inventory"}),
				},
			},
			want: snapshot.ErrReservedInstrument,
		},
		{
			name: "cross-organization observation",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-other", 1),
				},
			},
			want: snapshot.ErrScopeMismatch,
		},
		{
			name: "duplicate series in same partition",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", 1),
					telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", 2),
				},
			},
			want: snapshot.ErrDuplicateSeries,
		},
		{
			name: "non-positive interval",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: 0, Complete: true,
			},
			want: snapshot.ErrInvalidPartition,
		},
		{
			name: "invalid coverage",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.Coverage("bogus"), CollectedAt: tInvalid, Interval: interval, Complete: true,
			},
			want: snapshot.ErrInvalidPartition,
		},
		{
			name: "incomplete partition claiming healthy",
			update: snapshot.PartitionUpdate{
				Key: key, Coverage: snapshot.CoverageHealthy, CollectedAt: tInvalid, Interval: interval, Complete: false,
			},
			want: snapshot.ErrInvalidPartition,
		},
	}
	for _, tc := range badUpdates {
		t.Run(tc.name, func(t *testing.T) {
			if err := store.Publish(tc.update); !errors.Is(err, tc.want) {
				t.Fatalf("Publish(%s) err = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	// Verify prior state is still completely intact after all rejected publishes.
	vAfterReject := store.Read()
	if vAfterReject.Generation != v2.Generation {
		t.Fatalf("rejected Publish mutated store generation: got %d, want %d", vAfterReject.Generation, v2.Generation)
	}
	if _, ok := findGauge(t, vAfterReject, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-2"); !ok {
		t.Fatalf("rejected Publish dropped ws-2")
	}

	// Scan 3: complete healthy scan where ws-2 was deleted.
	t3 := clk.Advance(4 * time.Minute) // t0 + 10m
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         key,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: t3,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-alpha", 12),
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", 12).WithWorkspace("ws-1"),
		},
	})
	if err != nil {
		t.Fatalf("Publish scan 3: %v", err)
	}

	v3 := store.Read()
	assertViewInvariants(t, store.Catalogue(), v3)
	assertCollectionStatus(t, v3, "org-alpha", "inventory", snapshot.CoverageHealthy)
	if obs, ok := findGauge(t, v3, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-1"); !ok || obs.Value != 12 {
		t.Fatalf("scan 3 ws-1 = (%+v, %v), want 12", obs, ok)
	}
	if _, ok := findGauge(t, v3, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-alpha", "ws-2"); ok {
		t.Fatalf("deleted workspace ws-2 must be removed on complete scan")
	}
	if ls, ok := findGauge(t, v3, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-alpha", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "inventory"}); !ok || ls.Value != float64(t3.Unix()) {
		t.Fatalf("scan 3 last_success = (%+v, %v), want %d", ls, ok, t3.Unix())
	}

	// RemovePartition removes partition cleanly.
	if !store.RemovePartition(key) {
		t.Fatalf("RemovePartition returned false for existing partition")
	}
	if store.RemovePartition(key) {
		t.Fatalf("RemovePartition returned true for already removed partition")
	}
	v4 := store.Read()
	if len(v4.Gauges) != 0 || len(v4.Partitions) != 0 {
		t.Fatalf("expected empty view after RemovePartition, got %d gauges, %d partitions", len(v4.Gauges), len(v4.Partitions))
	}
}

func TestEmptyVsUnknownSemantics(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	interval := 5 * time.Minute

	// 1. Valid empty organization publishes explicit zero gauge and healthy status.
	emptyKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-empty", Collector: "inventory", Scope: telemetry.ScopeOrganization,
	}
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         emptyKey,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: t0,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricWorkspaceCount, telemetry.ScopeOrganization, "org-empty", 0,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
			),
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-empty", 0),
		},
	})
	if err != nil {
		t.Fatalf("Publish empty org: %v", err)
	}

	// 2. Denied organization publishes NO fabricated zeros; status is denied.
	deniedKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-denied", Collector: "tokens", Scope: telemetry.ScopeOrganization,
	}
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         deniedKey,
		Coverage:    snapshot.CoverageDenied,
		CollectedAt: t0,
		Interval:    time.Hour,
		Complete:    true,
		Err:         "403 forbidden",
	})
	if err != nil {
		t.Fatalf("Publish denied org: %v", err)
	}

	// 3. Unavailable surface publishes NO fabricated zeros; status is unavailable.
	unavailKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-unavail", Collector: "assessments", Scope: telemetry.ScopeOrganization,
	}
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         unavailKey,
		Coverage:    snapshot.CoverageUnavailable,
		CollectedAt: t0,
		Interval:    15 * time.Minute,
		Complete:    true,
		Err:         "health assessments disabled",
	})
	if err != nil {
		t.Fatalf("Publish unavailable org: %v", err)
	}

	// 4. Scoped token complete scan with partial visibility omits unknown resource_count
	// (null Explorer value) while publishing known workspace_count with partial status.
	partialKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-partial", Collector: "inventory", Scope: telemetry.ScopeOrganization,
	}
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         partialKey,
		Coverage:    snapshot.CoveragePartial,
		CollectedAt: t0,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricWorkspaceCount, telemetry.ScopeOrganization, "org-partial", 4,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
				telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
			),
		},
	})
	if err != nil {
		t.Fatalf("Publish partial org: %v", err)
	}

	view := store.Read()
	assertViewInvariants(t, store.Catalogue(), view)

	// Empty org: explicit zeros + healthy + age/last_success present.
	if obs, ok := findGauge(t, view, telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-empty", ""); !ok || obs.Value != 0 {
		t.Fatalf("org-empty resource_count = (%+v, %v), want explicit 0", obs, ok)
	}
	assertCollectionStatus(t, view, "org-empty", "inventory", snapshot.CoverageHealthy)

	// Denied org: no domain token_count fabricated, denied=1, healthy=0, last_success and age omitted.
	for _, obs := range view.Gauges {
		if obs.OrganizationID == "org-denied" && obs.Instrument == telemetry.MetricTokenCount {
			t.Fatalf("denied org must not fabricate %s: got %+v", telemetry.MetricTokenCount, obs)
		}
	}
	assertCollectionStatus(t, view, "org-denied", "tokens", snapshot.CoverageDenied)
	if ls, ok := findGauge(t, view, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-denied", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "tokens"}); ok {
		t.Fatalf("org-denied must omit last_success before the first success, got %+v", ls)
	}

	// Unavailable org: no assessment_count fabricated, unavailable=1, healthy=0.
	for _, obs := range view.Gauges {
		if obs.OrganizationID == "org-unavail" && obs.Instrument == telemetry.MetricAssessmentCount {
			t.Fatalf("unavailable org must not fabricate %s: got %+v", telemetry.MetricAssessmentCount, obs)
		}
	}
	assertCollectionStatus(t, view, "org-unavail", "assessments", snapshot.CoverageUnavailable)

	// Partial visibility org: workspace_count=4 present, resource_count absent (unknown), partial=1, HasSuccess=true.
	if obs, ok := findGauge(t, view, telemetry.MetricWorkspaceCount, telemetry.ScopeOrganization, "org-partial", "",
		telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
		telemetry.Attribute{Key: telemetry.AttrLockState, Value: "unlocked"},
	); !ok || obs.Value != 4 {
		t.Fatalf("org-partial workspace_count = (%+v, %v), want 4", obs, ok)
	}
	if _, ok := findGauge(t, view, telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-partial", ""); ok {
		t.Fatalf("org-partial must leave unknown resource_count absent")
	}
	assertCollectionStatus(t, view, "org-partial", "inventory", snapshot.CoveragePartial)
}

func TestStaleGaugeExpiryAndRecovery(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	interval := 1 * time.Minute
	key := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-silent", Collector: "runs", Scope: telemetry.ScopeOrganization,
	}

	err = store.Publish(snapshot.PartitionUpdate{
		Key:         key,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: t0,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", 3,
				telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"}),
		},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Exactly at 3 * interval: still valid (expires strictly after 3 intervals).
	clk.Set(t0.Add(3 * interval))
	vBoundary := store.Read()
	assertViewInvariants(t, store.Catalogue(), vBoundary)
	if obs, ok := findGauge(t, vBoundary, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", "",
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"}); !ok || obs.Value != 3 {
		t.Fatalf("at 3*interval gauge should still be present, got (%+v, %v)", obs, ok)
	}
	assertCollectionStatus(t, vBoundary, "org-silent", "runs", snapshot.CoverageHealthy)

	// One nanosecond past 3 * interval: gauge expires and status flips to stale.
	clk.Set(t0.Add(3*interval + time.Nanosecond))
	vExpired := store.Read()
	assertViewInvariants(t, store.Catalogue(), vExpired)
	if _, ok := findGauge(t, vExpired, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", "",
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"}); ok {
		t.Fatalf("stale gauge must expire after 3 scheduled intervals")
	}
	assertCollectionStatus(t, vExpired, "org-silent", "runs", snapshot.CoverageStale)

	// Freshness metrics must STILL be emitted so a silent org never looks healthy.
	ls, ok := findGauge(t, vExpired, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-silent", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "runs"})
	if !ok || ls.Value != float64(t0.Unix()) {
		t.Fatalf("expected collection.last_success=%d after expiry, got (%+v, %v)", t0.Unix(), ls, ok)
	}
	if len(vExpired.Partitions) != 1 || !vExpired.Partitions[0].Expired || vExpired.Partitions[0].ObservationCount != 0 || vExpired.Partitions[0].RetainedCount != 1 {
		t.Fatalf("unexpected expired PartitionStatus: %+v", vExpired.Partitions)
	}

	// Recovery: fresh complete scan restores gauges and healthy status.
	tRecover := clk.Advance(2 * time.Minute)
	err = store.Publish(snapshot.PartitionUpdate{
		Key:         key,
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: tRecover,
		Interval:    interval,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", 1,
				telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"}),
		},
	})
	if err != nil {
		t.Fatalf("Publish recovery: %v", err)
	}

	vRecovered := store.Read()
	assertViewInvariants(t, store.Catalogue(), vRecovered)
	assertCollectionStatus(t, vRecovered, "org-silent", "runs", snapshot.CoverageHealthy)
	if obs, ok := findGauge(t, vRecovered, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", "",
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"}); !ok || obs.Value != 1 {
		t.Fatalf("recovered gauge missing or wrong: (%+v, %v)", obs, ok)
	}
	if _, ok := findGauge(t, vRecovered, telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-silent", "",
		telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"}); ok {
		t.Fatalf("old applying gauge should be replaced on recovery")
	}
}

func TestStaleExpiryForUnavailableAndDeniedPartitions(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now), snapshot.WithStaleMultiplier(2))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	interval := 1 * time.Minute
	unavailKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "agents", Scope: telemetry.ScopeOrganization,
	}
	deniedKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "tokens", Scope: telemetry.ScopeOrganization,
	}

	// Both initially succeed.
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: unavailKey, Coverage: snapshot.CoverageHealthy, CollectedAt: t0, Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricAgentCount, telemetry.ScopeOrganization, "org-1", 2,
				telemetry.Attribute{Key: telemetry.AttrPool, Value: "pool-1"},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"},
			),
		},
	}); err != nil {
		t.Fatalf("Publish agents: %v", err)
	}
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: deniedKey, Coverage: snapshot.CoverageHealthy, CollectedAt: t0, Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricTokenCount, telemetry.ScopeOrganization, "org-1", 4,
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "later"}),
		},
	}); err != nil {
		t.Fatalf("Publish tokens: %v", err)
	}

	// At t0 + 2m30s (past 2*interval expiry):
	// - agents reports unavailable at t0+2m (recently attempted -> stays unavailable, gauges expired)
	// - tokens reports denied at t0+1m (suspended -> stays denied, gauges expired)
	if err := store.RecordFailure(deniedKey, snapshot.CoverageDenied, interval, t0.Add(1*time.Minute), "403"); err != nil {
		t.Fatalf("RecordFailure denied: %v", err)
	}
	if err := store.RecordFailure(unavailKey, snapshot.CoverageUnavailable, interval, t0.Add(2*time.Minute), "503"); err != nil {
		t.Fatalf("RecordFailure unavailable: %v", err)
	}

	clk.Set(t0.Add(2*time.Minute + 30*time.Second))
	v1 := store.Read()
	assertViewInvariants(t, store.Catalogue(), v1)
	assertCollectionStatus(t, v1, "org-1", "agents", snapshot.CoverageUnavailable)
	assertCollectionStatus(t, v1, "org-1", "tokens", snapshot.CoverageDenied)
	if _, ok := findGauge(t, v1, telemetry.MetricAgentCount, telemetry.ScopeOrganization, "org-1", "",
		telemetry.Attribute{Key: telemetry.AttrPool, Value: "pool-1"},
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"}); ok {
		t.Fatalf("expired agent gauge should be omitted")
	}
	if _, ok := findGauge(t, v1, telemetry.MetricTokenCount, telemetry.ScopeOrganization, "org-1", "",
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "later"}); ok {
		t.Fatalf("expired token gauge should be omitted")
	}

	// Advance further to t0 + 5m: agents has stopped attempting (> 2*interval since LastAttemptAt) -> stale.
	// tokens stays denied because denied reads are suspended until next capability check.
	clk.Set(t0.Add(5 * time.Minute))
	v2 := store.Read()
	assertViewInvariants(t, store.Catalogue(), v2)
	assertCollectionStatus(t, v2, "org-1", "agents", snapshot.CoverageStale)
	assertCollectionStatus(t, v2, "org-1", "tokens", snapshot.CoverageDenied)

	// Brand-new partition whose first attempt fails with CoveragePartial (no prior success):
	// reports partial within stale window, then stale once attempts cease past 2*interval.
	firstFailKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "policy", Scope: telemetry.ScopeOrganization,
	}
	tFail := clk.Now()
	if err := store.RecordFailure(firstFailKey, snapshot.CoveragePartial, interval, tFail, "page 1 timeout"); err != nil {
		t.Fatalf("RecordFailure first-attempt partial: %v", err)
	}
	clk.Set(tFail.Add(30 * time.Second))
	vFirstPartial := store.Read()
	assertViewInvariants(t, store.Catalogue(), vFirstPartial)
	assertCollectionStatus(t, vFirstPartial, "org-1", "policy", snapshot.CoveragePartial)

	clk.Set(tFail.Add(2*interval + time.Second))
	vFirstStale := store.Read()
	assertViewInvariants(t, store.Catalogue(), vFirstStale)
	assertCollectionStatus(t, vFirstStale, "org-1", "policy", snapshot.CoverageStale)
}

func TestMultiPartitionRollupGlobalPartitionAndDeduplication(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)

	// Extend catalogue with a custom global gauge so we also test global partitions.
	cat, err := telemetry.DefaultCatalogue().WithExtra(telemetry.Instrument{
		Name:          "hcp.vault.cluster.count",
		Description:   "Synthetic global cluster count for generic partition testing.",
		Kind:          telemetry.KindGauge,
		Unit:          "{cluster}",
		AllowedScopes: []telemetry.Scope{telemetry.ScopeGlobal},
		Collector:     "vault_clusters",
		Default:       telemetry.DefaultOptIn,
		Availability:  "Synthetic test instrument.",
		Sensitivity:   telemetry.SensitivityLow,
	})
	if err != nil {
		t.Fatalf("WithExtra: %v", err)
	}

	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	interval := 1 * time.Minute
	orgPart := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "inventory", Scope: telemetry.ScopeOrganization,
	}
	wsPart := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "inventory", Scope: telemetry.ScopeWorkspace,
	}
	assessPart := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-1", Collector: "assessments", Scope: telemetry.ScopeOrganization,
	}
	globalPart := snapshot.PartitionKey{
		Product: "vault", Host: "api.cloud.hashicorp.com", Collector: "vault_clusters", Scope: telemetry.ScopeGlobal,
	}

	// Publish wsPart at t0, orgPart at t0+2m, and overlapping cardinality.excluded from assessPart at t0+2m30s.
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: wsPart, Coverage: snapshot.CoverageHealthy, CollectedAt: t0, Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-1", 7).WithWorkspace("ws-1"),
		},
	}); err != nil {
		t.Fatalf("Publish wsPart: %v", err)
	}
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: orgPart, Coverage: snapshot.CoverageHealthy, CollectedAt: t0.Add(2 * time.Minute), Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-1", 7),
			telemetry.NewGauge(telemetry.MetricCardinalityExcluded, telemetry.ScopeOrganization, "org-1", 2,
				telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "workspace"}),
		},
	}); err != nil {
		t.Fatalf("Publish orgPart: %v", err)
	}
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: assessPart, Coverage: snapshot.CoverageHealthy, CollectedAt: t0.Add(2*time.Minute + 30*time.Second), Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricCardinalityExcluded, telemetry.ScopeOrganization, "org-1", 3,
				telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "workspace"}),
		},
	}); err != nil {
		t.Fatalf("Publish assessPart: %v", err)
	}
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: globalPart, Coverage: snapshot.CoverageHealthy, CollectedAt: t0.Add(2 * time.Minute), Interval: interval, Complete: true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge("hcp.vault.cluster.count", telemetry.ScopeGlobal, "", 2),
		},
	}); err != nil {
		t.Fatalf("Publish globalPart: %v", err)
	}

	// At t0 + 3m10s: wsPart is stale (age 190s > 180s), orgPart is still fresh (age 70s).
	// Combined (org-1, inventory) status MUST be stale (worst-case wins), with oldest last_success = t0,
	// and zero duplicate freshness or cardinality.excluded series!
	clk.Set(t0.Add(3*time.Minute + 10*time.Second))
	view := store.Read()
	assertViewInvariants(t, cat, view)

	assertCollectionStatus(t, view, "org-1", "inventory", snapshot.CoverageStale)
	if ls, ok := findGauge(t, view, telemetry.MetricCollectionLastSuccess, telemetry.ScopeOrganization, "org-1", "",
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "inventory"}); !ok || ls.Value != float64(t0.Unix()) {
		t.Fatalf("expected the oldest inventory last success %d, got (%+v, %v)", t0.Unix(), ls, ok)
	}
	// Fresh org rollup still emitted; expired ws-1 omitted.
	if obs, ok := findGauge(t, view, telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-1", ""); !ok || obs.Value != 7 {
		t.Fatalf("expected fresh org resource_count=7, got (%+v, %v)", obs, ok)
	}
	if _, ok := findGauge(t, view, telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-1", "ws-1"); ok {
		t.Fatalf("expired wsPart gauge ws-1 must be omitted")
	}
	// Overlapping cardinality.excluded deduplicates deterministically (latest ObservedAt=t0+2m30s -> 3).
	if obs, ok := findGauge(t, view, telemetry.MetricCardinalityExcluded, telemetry.ScopeOrganization, "org-1", "",
		telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "workspace"}); !ok || obs.Value != 3 {
		t.Fatalf("expected latest deduplicated cardinality.excluded=3, got (%+v, %v)", obs, ok)
	}
	// Global gauge present.
	if obs, ok := findGauge(t, view, "hcp.vault.cluster.count", telemetry.ScopeGlobal, "", ""); !ok || obs.Value != 2 {
		t.Fatalf("expected global gauge=2, got (%+v, %v)", obs, ok)
	}
}

func TestCumulativeCountersHistogramsAndSharedReaderConsistency(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	runCounter := func(val float64) telemetry.Observation {
		return telemetry.NewCounter(
			telemetry.MetricRunCompleted,
			telemetry.ScopeOrganization,
			"org-1",
			val,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
			telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
		)
	}
	durBase := telemetry.Observation{
		Instrument:     telemetry.MetricRunDuration,
		Scope:          telemetry.ScopeOrganization,
		OrganizationID: "org-1",
		Attributes: []telemetry.Attribute{
			{Key: telemetry.AttrPhase, Value: "apply"},
			{Key: telemetry.AttrOutcome, Value: "applied"},
		},
	}

	// Record counter increments and exact histogram bucket boundary samples:
	// DefaultRunDurationBuckets = [1, 5, 10, 30, 60, 120, 300, 600, 1200, 1800, 3600]
	// Samples: 0 (b0), 1.0 (b0), 1.0001 (b1), 30.0 (b3), 3600.0 (b10), 4000.0 (b11/+Inf)
	samples := []float64{0, 1.0, 1.0001, 30.0, 3600.0, 4000.0}
	for _, s := range samples {
		clk.Advance(10 * time.Second)
		if err := store.AddCounter(runCounter(1)); err != nil {
			t.Fatalf("AddCounter: %v", err)
		}
		if err := store.RecordHistogramSample(durBase, s); err != nil {
			t.Fatalf("RecordHistogramSample(%v): %v", s, err)
		}
	}

	// ApplyDeltas applies counter + histogram atomically.
	clk.Advance(10 * time.Second)
	hvDelta, err := telemetry.NewHistogramValue(telemetry.DefaultRunDurationBuckets, 5.0, 60.0)
	if err != nil {
		t.Fatalf("NewHistogramValue: %v", err)
	}
	if err := store.ApplyDeltas(
		runCounter(2),
		telemetry.NewHistogram(telemetry.MetricRunDuration, telemetry.ScopeOrganization, "org-1", hvDelta, durBase.Attributes...),
	); err != nil {
		t.Fatalf("ApplyDeltas valid: %v", err)
	}

	// ApplyDeltas with one invalid entry MUST mutate nothing.
	if err := store.ApplyDeltas(
		runCounter(100),
		telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-1", 1),
	); !errors.Is(err, snapshot.ErrInvalidObservationKind) {
		t.Fatalf("ApplyDeltas with gauge err = %v, want ErrInvalidObservationKind", err)
	}
	if err := store.RecordHistogramSample(durBase, -1); !errors.Is(err, telemetry.ErrInvalidValue) {
		t.Fatalf("negative histogram sample err = %v, want ErrInvalidValue", err)
	}
	if err := store.AddCounter(runCounter(-1)); !errors.Is(err, telemetry.ErrInvalidValue) {
		t.Fatalf("negative counter err = %v, want ErrInvalidValue", err)
	}

	// Two independent readers (OTLP push and Prometheus pull) read the exact same
	// cumulative totals and bucket counts without mutating shared state.
	readAt := clk.Now()
	otlpView := store.ReadAt(readAt)
	promView := store.ReadAt(readAt)
	assertViewInvariants(t, store.Catalogue(), otlpView)
	assertViewInvariants(t, store.Catalogue(), promView)

	if len(otlpView.Counters) != 1 || len(promView.Counters) != 1 {
		t.Fatalf("expected 1 counter in both views, got otlp=%d prom=%d", len(otlpView.Counters), len(promView.Counters))
	}
	if otlpView.Counters[0].Observation.Value != 8 || promView.Counters[0].Observation.Value != 8 {
		t.Fatalf("expected counter=8 in both views, got otlp=%v prom=%v", otlpView.Counters[0].Observation.Value, promView.Counters[0].Observation.Value)
	}
	if !otlpView.Counters[0].StartTime.Equal(t0) || !promView.Counters[0].StartTime.Equal(t0) {
		t.Fatalf("expected StartTime=%v in both views, got otlp=%v prom=%v", t0, otlpView.Counters[0].StartTime, promView.Counters[0].StartTime)
	}

	if len(otlpView.Histograms) != 1 || len(promView.Histograms) != 1 {
		t.Fatalf("expected 1 histogram in both views, got otlp=%d prom=%d", len(otlpView.Histograms), len(promView.Histograms))
	}
	oh := otlpView.Histograms[0].Observation.Histogram
	ph := promView.Histograms[0].Observation.Histogram
	// Bucket counts for [1, 5, 10, 30, 60, 120, 300, 600, 1200, 1800, 3600, +Inf]:
	// 0, 1.0 -> b0 (2)
	// 1.0001, 5.0 -> b1 (2)
	// 30.0 -> b3 (1)
	// 60.0 -> b4 (1)
	// 3600.0 -> b10 (1)
	// 4000.0 -> b11 (1)
	wantBuckets := []uint64{2, 2, 0, 1, 1, 0, 0, 0, 0, 0, 1, 1}
	wantCum := []uint64{2, 4, 4, 5, 6, 6, 6, 6, 6, 6, 7, 8}
	wantSum := 0 + 1.0 + 1.0001 + 30.0 + 3600.0 + 4000.0 + 5.0 + 60.0

	if oh.Count != 8 || ph.Count != 8 {
		t.Fatalf("histogram count otlp=%d prom=%d, want 8", oh.Count, ph.Count)
	}
	if math.Abs(oh.Sum-wantSum) > 1e-9 || math.Abs(ph.Sum-wantSum) > 1e-9 {
		t.Fatalf("histogram sum otlp=%v prom=%v, want %v", oh.Sum, ph.Sum, wantSum)
	}
	if !slices.Equal(oh.BucketCounts, wantBuckets) || !slices.Equal(ph.BucketCounts, wantBuckets) {
		t.Fatalf("bucket counts otlp=%v prom=%v, want %v", oh.BucketCounts, ph.BucketCounts, wantBuckets)
	}
	if !slices.Equal(ph.CumulativeCounts(), wantCum) {
		t.Fatalf("Prometheus cumulative bucket counts = %v, want %v", ph.CumulativeCounts(), wantCum)
	}

	// Mutating otlpView MUST NOT affect promView or future reads from store.
	otlpView.Counters[0].Observation.Value = 9999
	otlpView.Histograms[0].Observation.Histogram.BucketCounts[0] = 9999
	otlpView.Histograms[0].Buckets[0] = 9999

	checkView := store.ReadAt(readAt)
	if checkView.Counters[0].Observation.Value != 8 {
		t.Fatalf("mutating ReadView counter leaked into store: got %v", checkView.Counters[0].Observation.Value)
	}
	if checkView.Histograms[0].Observation.Histogram.BucketCounts[0] != 2 || checkView.Histograms[0].Buckets[0] != 1 {
		t.Fatalf("mutating ReadView histogram leaked into store: buckets=%v counts=%v",
			checkView.Histograms[0].Buckets, checkView.Histograms[0].Observation.Histogram.BucketCounts)
	}
}

func TestCounterAndHistogramRestartResetsAndRestore(t *testing.T) {
	t1 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk1 := newFakeClock(t1)
	store1, err := snapshot.NewStore(snapshot.WithClock(clk1.Now))
	if err != nil {
		t.Fatalf("NewStore 1: %v", err)
	}

	counterObs := func(val float64) telemetry.Observation {
		return telemetry.NewCounter(
			telemetry.MetricRunCompleted,
			telemetry.ScopeOrganization,
			"org-1",
			val,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
			telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
		)
	}
	histBase := telemetry.Observation{
		Instrument:     telemetry.MetricRunDuration,
		Scope:          telemetry.ScopeOrganization,
		OrganizationID: "org-1",
		Attributes: []telemetry.Attribute{
			{Key: telemetry.AttrPhase, Value: "plan"},
			{Key: telemetry.AttrOutcome, Value: "errored"},
		},
	}

	clk1.Advance(30 * time.Second)
	if err := store1.AddCounter(counterObs(3)); err != nil {
		t.Fatalf("AddCounter store1: %v", err)
	}
	if err := store1.RecordHistogramSample(histBase, 12.5); err != nil {
		t.Fatalf("RecordHistogramSample store1: %v", err)
	}

	exported := store1.ExportState()
	rawJSON, err := json.Marshal(exported)
	if err != nil {
		t.Fatalf("json.Marshal CumulativeState: %v", err)
	}

	// Scenario A: Cold restart at T2 without restoring persisted state -> explicit counter reset.
	t2 := t1.Add(1 * time.Hour)
	clkCold := newFakeClock(t2)
	coldStore, err := snapshot.NewStore(snapshot.WithClock(clkCold.Now))
	if err != nil {
		t.Fatalf("NewStore cold: %v", err)
	}
	clkCold.Advance(5 * time.Second)
	if err := coldStore.AddCounter(counterObs(1)); err != nil {
		t.Fatalf("AddCounter cold: %v", err)
	}
	if err := coldStore.RecordHistogramSample(histBase, 2.0); err != nil {
		t.Fatalf("RecordHistogramSample cold: %v", err)
	}

	coldView := coldStore.Read()
	if coldView.Counters[0].Observation.Value != 1 {
		t.Fatalf("cold restart counter = %v, want 1", coldView.Counters[0].Observation.Value)
	}
	if !coldView.Counters[0].StartTime.Equal(t2) || !coldView.Counters[0].StartTime.After(t1) {
		t.Fatalf("cold restart counter StartTime = %v, want %v (> %v)", coldView.Counters[0].StartTime, t2, t1)
	}
	if coldView.Histograms[0].Observation.Histogram.Count != 1 || !coldView.Histograms[0].StartTime.Equal(t2) {
		t.Fatalf("cold restart histogram = %+v, want count=1 start=%v", coldView.Histograms[0], t2)
	}

	// Scenario B: Warm restart at T2 restoring JSON-persisted state -> preserves totals and T1 StartTime without double-counting.
	clkWarm := newFakeClock(t2)
	warmStore, err := snapshot.NewStore(snapshot.WithClock(clkWarm.Now))
	if err != nil {
		t.Fatalf("NewStore warm: %v", err)
	}
	var decoded snapshot.CumulativeState
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal CumulativeState: %v", err)
	}
	if err := warmStore.RestoreState(decoded); err != nil {
		t.Fatalf("RestoreState: %v", err)
	}
	// Restoring again or seeding again must NOT double-count.
	if err := warmStore.RestoreState(decoded); err != nil {
		t.Fatalf("RestoreState second call: %v", err)
	}
	if err := warmStore.SeedCounter(counterObs(3), t1); err != nil {
		t.Fatalf("SeedCounter: %v", err)
	}
	hvSeed, err := telemetry.NewHistogramValue(telemetry.DefaultRunDurationBuckets, 12.5)
	if err != nil {
		t.Fatalf("NewHistogramValue seed: %v", err)
	}
	if err := warmStore.SeedHistogram(
		telemetry.NewHistogram(telemetry.MetricRunDuration, telemetry.ScopeOrganization, "org-1", hvSeed, histBase.Attributes...),
		telemetry.DefaultRunDurationBuckets,
		t1,
	); err != nil {
		t.Fatalf("SeedHistogram: %v", err)
	}

	clkWarm.Advance(15 * time.Second)
	if err := warmStore.AddCounter(counterObs(2)); err != nil {
		t.Fatalf("AddCounter warm: %v", err)
	}
	if err := warmStore.RecordHistogramSample(histBase, 2.0); err != nil {
		t.Fatalf("RecordHistogramSample warm: %v", err)
	}

	warmView := warmStore.Read()
	assertViewInvariants(t, warmStore.Catalogue(), warmView)
	if warmView.Counters[0].Observation.Value != 5 {
		t.Fatalf("warm restart counter = %v, want 5 (3 restored + 2 new)", warmView.Counters[0].Observation.Value)
	}
	if !warmView.Counters[0].StartTime.Equal(t1) {
		t.Fatalf("warm restart counter StartTime = %v, want original %v", warmView.Counters[0].StartTime, t1)
	}
	if warmView.Histograms[0].Observation.Histogram.Count != 2 || math.Abs(warmView.Histograms[0].Observation.Histogram.Sum-14.5) > 1e-9 {
		t.Fatalf("warm restart histogram = %+v, want count=2 sum=14.5", warmView.Histograms[0].Observation.Histogram)
	}
	if !warmView.Histograms[0].StartTime.Equal(t1) {
		t.Fatalf("warm restart histogram StartTime = %v, want original %v", warmView.Histograms[0].StartTime, t1)
	}

	// Invalid RestoreState must fail atomically without overwriting existing state.
	badState := snapshot.CumulativeState{
		StoreStartedAt: t1,
		Counters: []snapshot.CounterPoint{
			{Observation: counterObs(10), StartTime: t1},
			{Observation: counterObs(20), StartTime: t1}, // duplicate series
		},
	}
	if err := warmStore.RestoreState(badState); !errors.Is(err, snapshot.ErrDuplicateSeries) {
		t.Fatalf("RestoreState duplicate err = %v, want ErrDuplicateSeries", err)
	}
	afterBad := warmStore.Read()
	if afterBad.Counters[0].Observation.Value != 5 {
		t.Fatalf("failed RestoreState corrupted counter: got %v, want 5", afterBad.Counters[0].Observation.Value)
	}
}

func TestRestoreStateRejectsIncompatibleHistogramBuckets(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)

	// Case 1: Custom histogram whose single bucket bound changes from [10] to [1]
	// while keeping the exact same bucket count (len(BucketCounts) == 2).
	makeCustomCat := func(bounds []float64) *telemetry.Catalogue {
		t.Helper()
		cat, err := telemetry.NewCatalogue(
			telemetry.Instrument{
				Name:          "hcp.synthetic.event.count",
				Description:   "Synthetic counter for restore atomicity check.",
				Kind:          telemetry.KindCounter,
				Unit:          "{event}",
				AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
				Collector:     "runs",
				Default:       telemetry.DefaultEnabled,
				Availability:  "Synthetic.",
				Sensitivity:   telemetry.SensitivityLow,
			},
			telemetry.Instrument{
				Name:          "hcp.synthetic.event.duration",
				Description:   "Synthetic histogram for bucket-bounds drift check.",
				Kind:          telemetry.KindHistogram,
				Unit:          "s",
				AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
				Buckets:       bounds,
				Collector:     "runs",
				Default:       telemetry.DefaultEnabled,
				Availability:  "Synthetic.",
				Sensitivity:   telemetry.SensitivityLow,
			},
		)
		if err != nil {
			t.Fatalf("NewCatalogue(%v): %v", bounds, err)
		}
		return cat
	}

	oldStore, err := snapshot.NewStore(snapshot.WithCatalogue(makeCustomCat([]float64{10})), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore old: %v", err)
	}
	histBase := telemetry.Observation{
		Instrument:     "hcp.synthetic.event.duration",
		Scope:          telemetry.ScopeOrganization,
		OrganizationID: "org-1",
	}
	if err := oldStore.RecordHistogramSample(histBase, 5.0); err != nil {
		t.Fatalf("RecordHistogramSample old: %v", err)
	}
	exportedOld := oldStore.ExportState()

	newStore, err := snapshot.NewStore(snapshot.WithCatalogue(makeCustomCat([]float64{1})), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore new: %v", err)
	}
	existingCounter := telemetry.NewCounter("hcp.synthetic.event.count", telemetry.ScopeOrganization, "org-1", 7)
	if err := newStore.AddCounter(existingCounter); err != nil {
		t.Fatalf("AddCounter new: %v", err)
	}
	if err := newStore.RecordHistogramSample(histBase, 0.5); err != nil {
		t.Fatalf("RecordHistogramSample new: %v", err)
	}

	// Restoring state exported under [10] into a store configured with [1] must fail
	// and preserve newStore's existing counter and histogram untouched.
	exportedOld.Counters = []snapshot.CounterPoint{
		{Observation: telemetry.NewCounter("hcp.synthetic.event.count", telemetry.ScopeOrganization, "org-1", 99), StartTime: t0},
	}
	if err := newStore.RestoreState(exportedOld); !errors.Is(err, snapshot.ErrIncompatibleBuckets) {
		t.Fatalf("RestoreState with shifted bounds [10] under [1] err = %v, want ErrIncompatibleBuckets", err)
	}
	if err := newStore.SeedHistogram(exportedOld.Histograms[0].Observation, []float64{10}, t0); !errors.Is(err, snapshot.ErrIncompatibleBuckets) {
		t.Fatalf("SeedHistogram with shifted bounds [10] under [1] err = %v, want ErrIncompatibleBuckets", err)
	}
	if err := newStore.SeedHistogram(exportedOld.Histograms[0].Observation, nil, t0); !errors.Is(err, snapshot.ErrIncompatibleBuckets) {
		t.Fatalf("SeedHistogram with missing bounds err = %v, want ErrIncompatibleBuckets", err)
	}
	view := newStore.Read()
	if len(view.Counters) != 1 || view.Counters[0].Observation.Value != 7 {
		t.Fatalf("failed RestoreState modified counters: got %+v, want 7", view.Counters)
	}
	if len(view.Histograms) != 1 || view.Histograms[0].Observation.Histogram.Count != 1 || view.Histograms[0].Observation.Histogram.Sum != 0.5 {
		t.Fatalf("failed RestoreState modified histograms: got %+v, want count=1 sum=0.5", view.Histograms)
	}

	// Case 2: Default catalogue histogram with altered DefaultRunDurationBuckets (same length) and missing bounds.
	defStore, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore default: %v", err)
	}
	runDurBase := telemetry.Observation{
		Instrument:     telemetry.MetricRunDuration,
		Scope:          telemetry.ScopeOrganization,
		OrganizationID: "org-1",
		Attributes: []telemetry.Attribute{
			{Key: telemetry.AttrPhase, Value: "plan"},
			{Key: telemetry.AttrOutcome, Value: "applied"},
		},
	}
	if err := defStore.RecordHistogramSample(runDurBase, 25.0); err != nil {
		t.Fatalf("RecordHistogramSample default: %v", err)
	}
	defState := defStore.ExportState()

	shifted := slices.Clone(telemetry.DefaultRunDurationBuckets)
	shifted[0] = 2 // same count (11 finite bounds), shifted first bound 1 -> 2
	shiftedState := defState
	shiftedState.Histograms = []snapshot.HistogramPoint{defState.Histograms[0].Clone()}
	shiftedState.Histograms[0].Buckets = shifted

	if err := defStore.RestoreState(shiftedState); !errors.Is(err, snapshot.ErrIncompatibleBuckets) {
		t.Fatalf("RestoreState with altered DefaultRunDurationBuckets err = %v, want ErrIncompatibleBuckets", err)
	}

	missingState := defState
	missingState.Histograms = []snapshot.HistogramPoint{defState.Histograms[0].Clone()}
	missingState.Histograms[0].Buckets = nil

	if err := defStore.RestoreState(missingState); !errors.Is(err, snapshot.ErrIncompatibleBuckets) {
		t.Fatalf("RestoreState with missing persisted Buckets err = %v, want ErrIncompatibleBuckets", err)
	}

	// Confirm default store still holds original histogram untouched.
	afterDef := defStore.Read()
	if len(afterDef.Histograms) != 1 || afterDef.Histograms[0].Observation.Histogram.Count != 1 || afterDef.Histograms[0].Observation.Histogram.Sum != 25.0 {
		t.Fatalf("failed RestoreState mutated default store: %+v", afterDef.Histograms)
	}
}

func TestConcurrentReadersDuringReplacementExpiryAndWorkspaceDeletion(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)
	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	invKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-race", Collector: "inventory", Scope: telemetry.ScopeOrganization,
	}
	runsKey := snapshot.PartitionKey{
		Product: "terraform", Host: "app.terraform.io", OrganizationID: "org-race", Collector: "runs", Scope: telemetry.ScopeOrganization,
	}
	interval := 1 * time.Minute

	const (
		numReaders = 12
		iterations = 200
	)

	var done atomic.Bool
	var wg sync.WaitGroup

	// Concurrent readers simulating OTLP push and Prometheus pull scrapes.
	for r := 0; r < numReaders; r++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for !done.Load() {
				view := store.Read()
				assertViewInvariants(t, store.Catalogue(), view)

				// Verify every org collector status sums to exactly 1 active state.
				statusSum := make(map[string]float64)
				for _, g := range view.Gauges {
					if g.Instrument == telemetry.MetricCollectionStatus {
						for _, a := range g.Attributes {
							if a.Key == telemetry.AttrCollector {
								statusSum[a.Value] += g.Value
							}
						}
					}
				}
				for col, sum := range statusSum {
					if sum != 1.0 {
						t.Errorf("reader %d: collector %q status indicator sum = %v, want 1", readerID, col, sum)
					}
				}

				// Mutate returned view slices to confirm zero shared aliasing under -race.
				if len(view.Gauges) > 0 && len(view.Gauges[0].Attributes) > 0 {
					view.Gauges[0].Attributes[0].Value = "mutated"
				}
				if len(view.Counters) > 0 {
					view.Counters[0].Observation.Value = -999
				}
				if len(view.Histograms) > 0 && len(view.Histograms[0].Buckets) > 0 {
					view.Histograms[0].Buckets[0] = -1
					view.Histograms[0].Observation.Histogram.BucketCounts[0] = 999999
				}
			}
		}(r)
	}

	// Writer 1: replaces inventory partition, adding/deleting workspaces and injecting partial failures.
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; i < iterations; i++ {
			now := clk.Advance(20 * time.Second)
			switch i % 5 {
			case 0:
				// Complete scan with ws-a, ws-b, ws-c.
				_ = store.Publish(snapshot.PartitionUpdate{
					Key: invKey, Coverage: snapshot.CoverageHealthy, CollectedAt: now, Interval: interval, Complete: true,
					Observations: []telemetry.Observation{
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-race", 30),
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-race", 10).WithWorkspace("ws-a"),
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-race", 10).WithWorkspace("ws-b"),
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-race", 10).WithWorkspace("ws-c"),
					},
				})
			case 1:
				// Partial failure retains prior workspaces.
				_ = store.RecordFailure(invKey, snapshot.CoveragePartial, interval, now, "transient 502")
			case 2:
				// Workspace ws-b and ws-c deleted on complete scan.
				_ = store.Publish(snapshot.PartitionUpdate{
					Key: invKey, Coverage: snapshot.CoverageHealthy, CollectedAt: now, Interval: interval, Complete: true,
					Observations: []telemetry.Observation{
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-race", 12),
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-race", 12).WithWorkspace("ws-a"),
					},
				})
			case 3:
				// Advance clock past 3*interval to force stale gauge expiry!
				clk.Advance(4 * interval)
			case 4:
				// Valid empty scan (all workspaces deleted) recovers cleanly.
				_ = store.Publish(snapshot.PartitionUpdate{
					Key: invKey, Coverage: snapshot.CoverageHealthy, CollectedAt: clk.Now(), Interval: interval, Complete: true,
					Observations: []telemetry.Observation{
						telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-race", 0),
					},
				})
			}
		}
	}()

	// Writer 2: concurrent runs partition + cumulative counter/histogram deltas + state export.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		runCounter := telemetry.NewCounter(
			telemetry.MetricRunCompleted,
			telemetry.ScopeOrganization,
			"org-race",
			1,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
			telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
		)
		durBase := telemetry.Observation{
			Instrument:     telemetry.MetricRunDuration,
			Scope:          telemetry.ScopeOrganization,
			OrganizationID: "org-race",
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrPhase, Value: "total"},
				{Key: telemetry.AttrOutcome, Value: "applied"},
			},
		}
		for i := 0; i < iterations; i++ {
			now := clk.Now()
			_ = store.Publish(snapshot.PartitionUpdate{
				Key: runsKey, Coverage: snapshot.CoverageHealthy, CollectedAt: now, Interval: interval, Complete: true,
				Observations: []telemetry.Observation{
					telemetry.NewGauge(telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-race", float64(i%4),
						telemetry.Attribute{Key: telemetry.AttrPhase, Value: "applying"}),
				},
			})
			hv, err := telemetry.NewHistogramValue(telemetry.DefaultRunDurationBuckets, float64(1+(i%4000)))
			if err != nil {
				t.Errorf("NewHistogramValue: %v", err)
				continue
			}
			if err := store.ApplyDeltas(
				runCounter,
				telemetry.NewHistogram(telemetry.MetricRunDuration, telemetry.ScopeOrganization, "org-race", hv, durBase.Attributes...),
			); err != nil {
				t.Errorf("ApplyDeltas: %v", err)
			}
			if i%25 == 0 {
				_ = store.ExportState()
			}
		}
	}()

	writerWG.Wait()
	done.Store(true)
	wg.Wait()

	// Final deterministic verification: exact cumulative totals after all writes complete.
	finalView := store.Read()
	assertViewInvariants(t, store.Catalogue(), finalView)
	if len(finalView.Counters) != 1 || finalView.Counters[0].Observation.Value != float64(iterations) {
		t.Fatalf("final counter = %+v, want %d", finalView.Counters, iterations)
	}
	if len(finalView.Histograms) != 1 || finalView.Histograms[0].Observation.Histogram.Count != uint64(iterations) {
		t.Fatalf("final histogram = %+v, want count %d", finalView.Histograms, iterations)
	}
}

func TestRemoveCountersScopesByOrgAndInstrument(t *testing.T) {
	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	c1 := telemetry.NewCounter(telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-1", 3,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)
	c2 := telemetry.NewCounter(telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-2", 5,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)
	c3 := telemetry.NewCounter(telemetry.MetricCollectionErrors, telemetry.ScopeOrganization, "org-1", 7,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: "runs"},
		telemetry.Attribute{Key: telemetry.AttrErrorType, Value: "transient"},
	)
	if err := store.ApplyDeltas(c1, c2, c3); err != nil {
		t.Fatalf("ApplyDeltas: %v", err)
	}

	genBefore := store.Read().Generation
	removed := store.RemoveCounters("org-1", telemetry.MetricRunCompleted)
	if removed != 1 {
		t.Fatalf("RemoveCounters = %d, want 1", removed)
	}
	if again := store.RemoveCounters("org-1", telemetry.MetricRunCompleted); again != 0 {
		t.Fatalf("second RemoveCounters = %d, want 0", again)
	}

	view := store.Read()
	if view.Generation <= genBefore {
		t.Fatalf("expected generation increment after RemoveCounters, before=%d after=%d", genBefore, view.Generation)
	}
	if len(view.Counters) != 2 {
		t.Fatalf("remaining counters = %d, want 2 (%+v)", len(view.Counters), view.Counters)
	}
	for _, cp := range view.Counters {
		if cp.Observation.OrganizationID == "org-1" && cp.Observation.Instrument == telemetry.MetricRunCompleted {
			t.Fatalf("removed counter still present in ReadView: %+v", cp.Observation)
		}
	}
}

func TestRetainCountersPrunesEvictedWorkspacesWhileKeepingRollups(t *testing.T) {
	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	orgObs := telemetry.NewCounter(telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-1", 10,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)
	projObs := telemetry.NewCounter(telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "org-1", 10,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"},
	)
	projObs.Scope = telemetry.ScopeProject
	projObs.ProjectID = "prj-1"

	wsAObs := projObs.Clone()
	wsAObs.Scope = telemetry.ScopeWorkspace
	wsAObs.WorkspaceID = "ws-a"
	wsAObs.Value = 4

	wsBObs := projObs.Clone()
	wsBObs.Scope = telemetry.ScopeWorkspace
	wsBObs.WorkspaceID = "ws-b"
	wsBObs.Value = 6

	if err := store.ApplyDeltas(orgObs, projObs, wsAObs, wsBObs); err != nil {
		t.Fatalf("ApplyDeltas: %v", err)
	}

	removed := store.RetainCounters("org-1", telemetry.MetricRunCompleted, func(obs telemetry.Observation) bool {
		if obs.Scope != telemetry.ScopeWorkspace {
			return true
		}
		return obs.WorkspaceID == "ws-b"
	})
	if removed != 1 {
		t.Fatalf("RetainCounters removed = %d, want 1", removed)
	}

	view := store.Read()
	if len(view.Counters) != 3 {
		t.Fatalf("counters = %d, want 3 (org, proj, ws-b)", len(view.Counters))
	}
	for _, cp := range view.Counters {
		if cp.Observation.WorkspaceID == "ws-a" {
			t.Fatalf("evicted workspace counter ws-a still present")
		}
	}
}

func TestRestoreStateExcludingDropsNameLabelledSeries(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	seed, err := snapshot.NewStore(snapshot.WithClock(newFakeClock(t0).Now))
	if err != nil {
		t.Fatalf("NewStore seed: %v", err)
	}
	counter := func(orgID string, val float64) telemetry.Observation {
		return telemetry.NewCounter(
			telemetry.MetricRunCompleted,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
			telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
		)
	}
	hist := func(orgID string) telemetry.Observation {
		return telemetry.Observation{
			Instrument:     telemetry.MetricRunDuration,
			Scope:          telemetry.ScopeOrganization,
			OrganizationID: orgID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrPhase, Value: "plan"},
				{Key: telemetry.AttrOutcome, Value: "errored"},
			},
		}
	}
	// A name-labelled series left by a build older than the fix, beside a
	// correctly labelled one.
	for orgID, val := range map[string]float64{"example-org": 4, "org-example1": 9} {
		if err := seed.AddCounter(counter(orgID, val)); err != nil {
			t.Fatalf("AddCounter %s: %v", orgID, err)
		}
		if err := seed.RecordHistogramSample(hist(orgID), 3); err != nil {
			t.Fatalf("RecordHistogramSample %s: %v", orgID, err)
		}
	}
	state := seed.ExportState()
	state.Version = 0 // written by a build older than the fix

	restored, err := snapshot.NewStore(snapshot.WithClock(newFakeClock(t0.Add(time.Hour)).Now))
	if err != nil {
		t.Fatalf("NewStore restored: %v", err)
	}
	dropped, err := restored.RestoreStateExcluding(state, map[string]struct{}{"example-org": {}})
	if err != nil {
		t.Fatalf("RestoreStateExcluding: %v", err)
	}
	if dropped != 2 {
		t.Fatalf("dropped = %d, want 2 (one counter, one histogram)", dropped)
	}
	view := restored.Read()
	if len(view.Counters) != 1 || view.Counters[0].Observation.OrganizationID != "org-example1" || view.Counters[0].Observation.Value != 9 {
		t.Fatalf("counters after restore = %+v, want only org-example1 value 9", view.Counters)
	}
	if len(view.Histograms) != 1 || view.Histograms[0].Observation.OrganizationID != "org-example1" {
		t.Fatalf("histograms after restore = %+v, want only org-example1", view.Histograms)
	}
}

func TestRestoreStateExcludingIsAOneOffMigration(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	seed, err := snapshot.NewStore(snapshot.WithClock(newFakeClock(t0).Now))
	if err != nil {
		t.Fatalf("NewStore seed: %v", err)
	}
	// An id that legitimately equals the organisation name.
	if err := seed.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "example-org", 5,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
	)); err != nil {
		t.Fatalf("AddCounter: %v", err)
	}
	stale := map[string]struct{}{"example-org": {}}
	newStore := func() *snapshot.Store {
		s, err := snapshot.NewStore(snapshot.WithClock(newFakeClock(t0.Add(time.Hour)).Now))
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		return s
	}

	current := seed.ExportState()
	if current.Version != snapshot.StateVersion {
		t.Fatalf("ExportState version = %d, want %d", current.Version, snapshot.StateVersion)
	}
	kept := newStore()
	if dropped, err := kept.RestoreStateExcluding(current, stale); err != nil || dropped != 0 {
		t.Fatalf("current-format restore dropped=%d err=%v, want 0 nil", dropped, err)
	}
	if got := kept.Read().Counters; len(got) != 1 || got[0].Observation.Value != 5 {
		t.Fatalf("current-format counters = %+v, want the id-equals-name series kept", got)
	}

	// Old format: dropped once; the next persist is current format and a
	// restart then keeps whatever has been counted since.
	old := current
	old.Version = 0
	migrated := newStore()
	if dropped, err := migrated.RestoreStateExcluding(old, stale); err != nil || dropped != 1 {
		t.Fatalf("old-format restore dropped=%d err=%v, want 1 nil", dropped, err)
	}
	if err := migrated.AddCounter(telemetry.NewCounter(
		telemetry.MetricRunCompleted, telemetry.ScopeOrganization, "example-org", 2,
		telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "errored"},
		telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_only"},
	)); err != nil {
		t.Fatalf("AddCounter after migration: %v", err)
	}
	restarted := newStore()
	if dropped, err := restarted.RestoreStateExcluding(migrated.ExportState(), stale); err != nil || dropped != 0 {
		t.Fatalf("restart after migration dropped=%d err=%v, want 0 nil", dropped, err)
	}
	if got := restarted.Read().Counters; len(got) != 1 || got[0].Observation.Value != 2 {
		t.Fatalf("counters after restart = %+v, want value 2 kept", got)
	}
}

// State from a 0.2 build holds counters this build no longer has. Any other
// unknown name must still be refused, because it can mean a newer build wrote it.
func TestRestoreStateLeavesOutRetiredCounters(t *testing.T) {
	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	counter := func(name string, value float64, attrs ...telemetry.Attribute) snapshot.CounterPoint {
		return snapshot.CounterPoint{Observation: telemetry.NewCounter(name, telemetry.ScopeOrganization, "org-1", value, attrs...)}
	}
	reason := telemetry.Attribute{Key: "reason", Value: "timeout"}
	signal := telemetry.Attribute{Key: "signal", Value: "metrics"}
	state := snapshot.CumulativeState{
		Version: snapshot.StateVersion,
		Counters: []snapshot.CounterPoint{
			counter("hcp2otel.request.count", 7,
				telemetry.Attribute{Key: telemetry.AttrRouteTemplate, Value: "organizations_runs"},
				telemetry.Attribute{Key: "status_class", Value: "2xx"}),
			counter("hcp2otel.export.dropped", 3, reason, signal),
			counter("hcp2otel.export.failed", 2, reason, signal),
			counter(telemetry.MetricRunCompleted, 5,
				telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
				telemetry.Attribute{Key: telemetry.AttrOperation, Value: "plan_apply"}),
		},
	}
	if err := store.RestoreState(state); err != nil {
		t.Fatalf("RestoreState with counters of an earlier build: %v", err)
	}
	got := store.Read().Counters
	if len(got) != 1 || got[0].Observation.Instrument != telemetry.MetricRunCompleted || got[0].Observation.Value != 5 {
		t.Fatalf("restored counters = %+v, want only the 5 completed runs", got)
	}

	state.Counters = append(state.Counters, counter("hcp2otel.future.count", 1))
	if err := store.RestoreState(state); !errors.Is(err, telemetry.ErrUnknownInstrument) {
		t.Fatalf("RestoreState with an unknown counter = %v, want ErrUnknownInstrument", err)
	}
}
