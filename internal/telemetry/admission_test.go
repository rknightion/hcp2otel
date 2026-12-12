package telemetry_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func TestWorkspaceAdmission10000Shuffle(t *testing.T) {
	const (
		totalWorkspaces = 10000
		projectCount    = 20
		orgID           = "org-scale-synth"
	)

	cat := telemetry.DefaultCatalogue()
	ts := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	baseWSPoints := make([]telemetry.EntityPoint, totalWorkspaces)
	baseResPoints := make([]telemetry.EntityPoint, totalWorkspaces)
	expectedProjectWS := make(map[string]float64, projectCount)
	expectedProjectRes := make(map[string]float64, projectCount)
	var expectedTotalRes float64

	execModes := []string{"remote", "local", "agent", telemetry.ValueUnknown}
	lockStates := []string{"locked", "unlocked", telemetry.ValueUnknown}

	for i := 0; i < totalWorkspaces; i++ {
		wsID := fmt.Sprintf("ws-%05d", i)
		projID := fmt.Sprintf("prj-%02d", i%projectCount)
		resCount := float64((i % 50) + 1)

		baseWSPoints[i] = telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      projID,
			EntityID:       wsID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrExecutionMode, Value: execModes[i%len(execModes)]},
				{Key: telemetry.AttrLockState, Value: lockStates[(i/4)%len(lockStates)]},
			},
			Value: 1,
		}
		baseResPoints[i] = telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      projID,
			EntityID:       wsID,
			Value:          resCount,
		}
		expectedProjectWS[projID]++
		expectedProjectRes[projID] += resCount
		expectedTotalRes += resCount
	}

	admitter, err := telemetry.NewEntityAdmitter(telemetry.DefaultWorkspaceLimit)
	if err != nil {
		t.Fatalf("NewEntityAdmitter: %v", err)
	}

	var baselineAdmitted []string
	var baselineWSObs []telemetry.Observation

	const shuffleRounds = 15
	for round := 0; round < shuffleRounds; round++ {
		rng := rand.New(rand.NewPCG(uint64(round+1), 0x9e3779b97f4a7c15))
		wsShuffled := slices.Clone(baseWSPoints)
		resShuffled := slices.Clone(baseResPoints)
		rng.Shuffle(len(wsShuffled), func(i, j int) {
			wsShuffled[i], wsShuffled[j] = wsShuffled[j], wsShuffled[i]
		})
		rng.Shuffle(len(resShuffled), func(i, j int) {
			resShuffled[i], resShuffled[j] = resShuffled[j], resShuffled[i]
		})

		wsObs, wsAdm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricWorkspaceCount, orgID, admitter, wsShuffled, ts)
		if err != nil {
			t.Fatalf("round %d BuildWorkspaceRollups(workspace.count): %v", round, err)
		}
		resObs, resAdm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricResourceCount, orgID, admitter, resShuffled, ts)
		if err != nil {
			t.Fatalf("round %d BuildWorkspaceRollups(resource.count): %v", round, err)
		}

		// Stable admission counts and identical admitted set across both metrics and all shuffles.
		if wsAdm.TotalCount != totalWorkspaces || wsAdm.AdmittedCount != telemetry.DefaultWorkspaceLimit || wsAdm.ExcludedCount != totalWorkspaces-telemetry.DefaultWorkspaceLimit {
			t.Fatalf("round %d unexpected admission counts: %+v", round, wsAdm)
		}
		admitted := wsAdm.AdmittedIDs()
		if !slices.Equal(admitted, resAdm.AdmittedIDs()) {
			t.Fatalf("round %d workspace and resource admitted sets diverged", round)
		}
		if round == 0 {
			baselineAdmitted = admitted
			baselineWSObs = wsObs
		} else {
			if !slices.Equal(admitted, baselineAdmitted) {
				t.Fatalf("round %d admitted workspace set changed after shuffle", round)
			}
			if !observationsEqual(wsObs, baselineWSObs) {
				t.Fatalf("round %d emitted workspace.count observations changed after shuffle", round)
			}
		}

		// Verify workspace.count rollups, overflow count, and absence of forbidden keys.
		verifyRollupTotals(t, cat, telemetry.MetricWorkspaceCount, wsObs, float64(totalWorkspaces), expectedProjectWS, wsAdm, totalWorkspaces-telemetry.DefaultWorkspaceLimit)

		// Verify resource.count rollups, overflow count, and absence of forbidden keys.
		verifyRollupTotals(t, cat, telemetry.MetricResourceCount, resObs, expectedTotalRes, expectedProjectRes, resAdm, totalWorkspaces-telemetry.DefaultWorkspaceLimit)
	}

	// Verify limit=0 suppresses workspace-scoped series while preserving 100% of
	// organization and project rollups and reporting excluded=10000.
	t.Run("limit zero keeps complete rollups", func(t *testing.T) {
		zeroAdmitter, err := telemetry.NewEntityAdmitter(0)
		if err != nil {
			t.Fatalf("NewEntityAdmitter(0): %v", err)
		}
		obs, adm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricResourceCount, orgID, zeroAdmitter, baseResPoints, ts)
		if err != nil {
			t.Fatalf("BuildWorkspaceRollups(limit=0): %v", err)
		}
		if adm.AdmittedCount != 0 || adm.ExcludedCount != totalWorkspaces {
			t.Fatalf("unexpected limit=0 admission: %+v", adm)
		}
		verifyRollupTotals(t, cat, telemetry.MetricResourceCount, obs, expectedTotalRes, expectedProjectRes, adm, totalWorkspaces)
	})

	// Verify limit >= total admits all workspaces with zero overflow.
	t.Run("limit at total admits all with zero overflow", func(t *testing.T) {
		fullAdmitter, err := telemetry.NewEntityAdmitter(totalWorkspaces)
		if err != nil {
			t.Fatalf("NewEntityAdmitter(%d): %v", totalWorkspaces, err)
		}
		obs, adm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricResourceCount, orgID, fullAdmitter, baseResPoints, ts)
		if err != nil {
			t.Fatalf("BuildWorkspaceRollups(limit=10000): %v", err)
		}
		if adm.AdmittedCount != totalWorkspaces || adm.ExcludedCount != 0 {
			t.Fatalf("unexpected full admission: %+v", adm)
		}
		verifyRollupTotals(t, cat, telemetry.MetricResourceCount, obs, expectedTotalRes, expectedProjectRes, adm, 0)
	})

	// Verify that a run_id attached to ANY workspace (even one that would be
	// excluded by cardinality limit=0) is rejected with ErrForbiddenAttribute.
	t.Run("rejects run_id even on excluded workspace", func(t *testing.T) {
		zeroAdmitter, err := telemetry.NewEntityAdmitter(0)
		if err != nil {
			t.Fatalf("NewEntityAdmitter(0): %v", err)
		}
		poisoned := slices.Clone(baseWSPoints)
		poisoned[len(poisoned)-1].Attributes = append(
			slices.Clone(poisoned[len(poisoned)-1].Attributes),
			telemetry.Attribute{Key: "run_id", Value: "run-forbidden123"},
		)
		_, _, err = telemetry.BuildWorkspaceRollups(cat, telemetry.MetricWorkspaceCount, orgID, zeroAdmitter, poisoned, ts)
		if !errors.Is(err, telemetry.ErrForbiddenAttribute) {
			t.Fatalf("expected ErrForbiddenAttribute for run_id, got %v", err)
		}
	})
}

func verifyRollupTotals(
	t *testing.T,
	cat *telemetry.Catalogue,
	metricName string,
	obs []telemetry.Observation,
	wantOrgTotal float64,
	wantProjectTotals map[string]float64,
	adm telemetry.AdmissionResult,
	wantExcluded int,
) {
	t.Helper()

	var orgSum float64
	gotProjectTotals := make(map[string]float64, len(wantProjectTotals))
	seenWS := make(map[string]struct{}, adm.AdmittedCount)
	var sawExcluded bool
	var gotExcluded float64

	for _, o := range obs {
		if err := cat.ValidateObservation(o); err != nil {
			t.Fatalf("emitted invalid observation %+v: %v", o, err)
		}
		// Double-check both OTLP and Prometheus attribute surfaces contain zero forbidden keys.
		for _, a := range o.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("emitted forbidden OTLP attribute %q on %s", a.Key, o.Instrument)
			}
		}
		promLabels, err := o.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("emitted forbidden Prometheus label %q on %s", a.Key, o.Instrument)
			}
		}

		if o.Instrument == telemetry.MetricCardinalityExcluded {
			if sawExcluded {
				t.Fatal("duplicate hcp2otel.cardinality.excluded observation")
			}
			sawExcluded = true
			gotExcluded = o.Value
			continue
		}
		if o.Instrument != metricName {
			t.Fatalf("unexpected instrument %q in rollup output", o.Instrument)
		}

		switch o.Scope {
		case telemetry.ScopeOrganization:
			orgSum += o.Value
		case telemetry.ScopeProject:
			gotProjectTotals[o.ProjectID] += o.Value
		case telemetry.ScopeWorkspace:
			if !adm.IsAdmitted(o.WorkspaceID) {
				t.Fatalf("unadmitted workspace %q leaked into workspace scope", o.WorkspaceID)
			}
			seenWS[o.WorkspaceID] = struct{}{}
		default:
			t.Fatalf("unexpected scope %q", o.Scope)
		}
	}

	if orgSum != wantOrgTotal {
		t.Fatalf("%s organization total = %v, want %v", metricName, orgSum, wantOrgTotal)
	}
	if len(gotProjectTotals) != len(wantProjectTotals) {
		t.Fatalf("%s project count = %d, want %d", metricName, len(gotProjectTotals), len(wantProjectTotals))
	}
	for projID, want := range wantProjectTotals {
		if got := gotProjectTotals[projID]; got != want {
			t.Fatalf("%s project %s total = %v, want %v", metricName, projID, got, want)
		}
	}
	if len(seenWS) != adm.AdmittedCount {
		t.Fatalf("%s admitted workspace series count = %d, want %d", metricName, len(seenWS), adm.AdmittedCount)
	}
	if !sawExcluded {
		t.Fatal("missing hcp2otel.cardinality.excluded observation")
	}
	if gotExcluded != float64(wantExcluded) {
		t.Fatalf("cardinality excluded = %v, want %d", gotExcluded, wantExcluded)
	}
}

func observationsEqual(a, b []telemetry.Observation) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Instrument != b[i].Instrument ||
			a[i].Scope != b[i].Scope ||
			a[i].OrganizationID != b[i].OrganizationID ||
			a[i].ProjectID != b[i].ProjectID ||
			a[i].WorkspaceID != b[i].WorkspaceID ||
			a[i].Value != b[i].Value ||
			!a[i].ObservedAt.Equal(b[i].ObservedAt) ||
			!slices.Equal(a[i].Attributes, b[i].Attributes) {
			return false
		}
	}
	return true
}

func TestEntityAdmitterEdgeCases(t *testing.T) {
	if _, err := telemetry.NewEntityAdmitter(-1); !errors.Is(err, telemetry.ErrInvalidLimit) {
		t.Fatalf("negative limit error = %v, want ErrInvalidLimit", err)
	}

	admitter, err := telemetry.NewEntityAdmitter(2)
	if err != nil {
		t.Fatalf("NewEntityAdmitter(2): %v", err)
	}

	// Deduplicates repeated workspace IDs before counting and admission.
	res, err := admitter.Admit("org-1", []string{"ws-a", "ws-b", "ws-a", "ws-c", "ws-b"})
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if res.TotalCount != 3 || res.AdmittedCount != 2 || res.ExcludedCount != 1 {
		t.Fatalf("unexpected deduped admission: %+v", res)
	}

	// Empty list publishes explicit known-zero organization rollup and excluded=0.
	cat := telemetry.DefaultCatalogue()
	ts := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	obs, emptyAdm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricResourceCount, "org-empty", admitter, nil, ts)
	if err != nil {
		t.Fatalf("BuildWorkspaceRollups(empty): %v", err)
	}
	if emptyAdm.TotalCount != 0 || emptyAdm.ExcludedCount != 0 {
		t.Fatalf("unexpected empty admission: %+v", emptyAdm)
	}
	if len(obs) != 2 {
		t.Fatalf("expected 2 observations (zero org resource rollup + excluded=0), got %d: %+v", len(obs), obs)
	}
	if obs[0].Instrument != telemetry.MetricResourceCount || obs[0].Scope != telemetry.ScopeOrganization || obs[0].OrganizationID != "org-empty" || obs[0].Value != 0 {
		t.Fatalf("expected explicit zero org resource.count rollup, got %+v", obs[0])
	}
	if obs[1].Instrument != telemetry.MetricCardinalityExcluded || obs[1].Scope != telemetry.ScopeOrganization || obs[1].Value != 0 {
		t.Fatalf("expected excluded=0 observation, got %+v", obs[1])
	}

	// Empty collection with required enum dimensions supports explicit zero default dimensions.
	emptyWSObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		cat,
		telemetry.MetricWorkspaceCount,
		emptyAdm,
		nil,
		ts,
		[]telemetry.Attribute{
			{Key: telemetry.AttrExecutionMode, Value: telemetry.ValueUnknown},
			{Key: telemetry.AttrLockState, Value: telemetry.ValueUnknown},
		},
	)
	if err != nil {
		t.Fatalf("BuildWorkspaceRollupsWithAdmission(empty workspace.count): %v", err)
	}
	if len(emptyWSObs) != 1 || emptyWSObs[0].Instrument != telemetry.MetricWorkspaceCount || emptyWSObs[0].Scope != telemetry.ScopeOrganization || emptyWSObs[0].Value != 0 {
		t.Fatalf("expected single explicit zero org workspace.count rollup, got %+v", emptyWSObs)
	}

	// Forbidden attribute in emptyDefaultAttrs is rejected.
	_, err = telemetry.BuildWorkspaceRollupsWithAdmission(
		cat,
		telemetry.MetricResourceCount,
		emptyAdm,
		nil,
		ts,
		[]telemetry.Attribute{{Key: "run_id", Value: "run-forbidden"}},
	)
	if !errors.Is(err, telemetry.ErrForbiddenAttribute) {
		t.Fatalf("expected ErrForbiddenAttribute for forbidden empty default attr, got %v", err)
	}

	// Uninitialized AdmissionResult is rejected cleanly.
	if _, err := telemetry.BuildWorkspaceRollupsWithAdmission(cat, telemetry.MetricResourceCount, telemetry.AdmissionResult{}, nil, ts); !errors.Is(err, telemetry.ErrInvalidScope) {
		t.Fatalf("expected ErrInvalidScope for zero AdmissionResult, got %v", err)
	}
}

func TestSharedWorkspaceAdmissionAcrossFamilies(t *testing.T) {
	cat := telemetry.DefaultCatalogue()
	ts := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	const orgID = "org-shared-limit"

	admitter, err := telemetry.NewEntityAdmitter(1)
	if err != nil {
		t.Fatalf("NewEntityAdmitter(1): %v", err)
	}

	// Compute admission once from the complete visible workspace inventory.
	inventoryIDs := []string{"ws-a", "ws-b"}
	sharedAdm, err := admitter.Admit(orgID, inventoryIDs)
	if err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if sharedAdm.TotalCount != 2 || sharedAdm.AdmittedCount != 1 || sharedAdm.ExcludedCount != 1 {
		t.Fatalf("unexpected shared admission: %+v", sharedAdm)
	}

	admittedID := sharedAdm.AdmittedIDs()[0]
	excludedID := "ws-a"
	if admittedID == "ws-a" {
		excludedID = "ws-b"
	}

	// Family 1: complete workspace inventory (both ws-a and ws-b).
	wsPoints := []telemetry.EntityPoint{
		{
			OrganizationID: orgID,
			ProjectID:      "prj-1",
			EntityID:       admittedID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrExecutionMode, Value: "remote"},
				{Key: telemetry.AttrLockState, Value: "unlocked"},
			},
			Value: 1,
		},
		{
			OrganizationID: orgID,
			ProjectID:      "prj-2",
			EntityID:       excludedID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrExecutionMode, Value: "remote"},
				{Key: telemetry.AttrLockState, Value: "unlocked"},
			},
			Value: 1,
		},
	}

	// Family 2: sparse family where only the EXCLUDED workspace has a non-null
	// resource count (e.g. admittedID had a null Explorer resource count).
	sparseResPoints := []telemetry.EntityPoint{
		{
			OrganizationID: orgID,
			ProjectID:      "prj-2",
			EntityID:       excludedID,
			Value:          17,
		},
	}

	// Family 3: sparse active runs where only the ADMITTED workspace has a run.
	sparseRunPoints := []telemetry.EntityPoint{
		{
			OrganizationID: orgID,
			ProjectID:      "prj-1",
			EntityID:       admittedID,
			Attributes:     []telemetry.Attribute{{Key: telemetry.AttrPhase, Value: "planning"}},
			Value:          1,
		},
	}

	wsObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(cat, telemetry.MetricWorkspaceCount, sharedAdm, wsPoints, ts)
	if err != nil {
		t.Fatalf("BuildWorkspaceRollupsWithAdmission(workspace.count): %v", err)
	}
	resObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(cat, telemetry.MetricResourceCount, sharedAdm, sparseResPoints, ts)
	if err != nil {
		t.Fatalf("BuildWorkspaceRollupsWithAdmission(resource.count): %v", err)
	}
	runObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(cat, telemetry.MetricRunActive, sharedAdm, sparseRunPoints, ts)
	if err != nil {
		t.Fatalf("BuildWorkspaceRollupsWithAdmission(run.active): %v", err)
	}

	// Combine all family observations plus the single authoritative overflow metric.
	excludedObs := sharedAdm.ExcludedObservation("workspace", ts)
	if err := cat.ValidateObservation(excludedObs); err != nil {
		t.Fatalf("ValidateObservation(excludedObs): %v", err)
	}

	allObs := make([]telemetry.Observation, 0, len(wsObs)+len(resObs)+len(runObs)+1)
	allObs = append(allObs, wsObs...)
	allObs = append(allObs, resObs...)
	allObs = append(allObs, runObs...)
	allObs = append(allObs, excludedObs)

	admittedAcrossAllFamilies := make(map[string]struct{})
	var (
		wsOrgTotal     float64
		resOrgTotal    float64
		resProjTotal   float64
		resWSSeries    int
		runOrgTotal    float64
		excludedSeries int
		excludedValue  float64
	)

	for _, o := range allObs {
		if err := cat.ValidateObservation(o); err != nil {
			t.Fatalf("ValidateObservation(%s): %v", o.Instrument, err)
		}
		if o.Scope == telemetry.ScopeWorkspace {
			admittedAcrossAllFamilies[o.WorkspaceID] = struct{}{}
		}
		switch o.Instrument {
		case telemetry.MetricWorkspaceCount:
			if o.Scope == telemetry.ScopeOrganization {
				wsOrgTotal += o.Value
			}
		case telemetry.MetricResourceCount:
			switch o.Scope {
			case telemetry.ScopeOrganization:
				resOrgTotal += o.Value
			case telemetry.ScopeProject:
				resProjTotal += o.Value
			case telemetry.ScopeWorkspace:
				resWSSeries++
			}
		case telemetry.MetricRunActive:
			if o.Scope == telemetry.ScopeOrganization {
				runOrgTotal += o.Value
			}
		case telemetry.MetricCardinalityExcluded:
			excludedSeries++
			excludedValue = o.Value
		}
	}

	// Across all 3 families under limit=1, only admittedID may appear in workspace scope.
	if len(admittedAcrossAllFamilies) != 1 {
		t.Fatalf("unique workspace IDs across all families = %v, want only [%s]", admittedAcrossAllFamilies, admittedID)
	}
	if _, ok := admittedAcrossAllFamilies[admittedID]; !ok {
		t.Fatalf("expected admitted workspace %q, got %v", admittedID, admittedAcrossAllFamilies)
	}
	if resWSSeries != 0 {
		t.Fatalf("sparse resource.count leaked %d workspace series for excluded workspace %q", resWSSeries, excludedID)
	}
	// Organization and project rollups stay complete even for the excluded workspace.
	if wsOrgTotal != 2 || resOrgTotal != 17 || resProjTotal != 17 || runOrgTotal != 1 {
		t.Fatalf("unexpected totals: wsOrg=%v resOrg=%v resProj=%v runOrg=%v", wsOrgTotal, resOrgTotal, resProjTotal, runOrgTotal)
	}
	// Exactly one consistent org-wide cardinality.excluded observation is emitted.
	if excludedSeries != 1 || excludedValue != 1 {
		t.Fatalf("excluded series count=%d value=%v, want count=1 value=1", excludedSeries, excludedValue)
	}
}
