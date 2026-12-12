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

	// Empty list publishes zero excluded count cleanly.
	cat := telemetry.DefaultCatalogue()
	obs, emptyAdm, err := telemetry.BuildWorkspaceRollups(cat, telemetry.MetricResourceCount, "org-empty", admitter, nil, time.Now().UTC())
	if err != nil {
		t.Fatalf("BuildWorkspaceRollups(empty): %v", err)
	}
	if emptyAdm.TotalCount != 0 || emptyAdm.ExcludedCount != 0 {
		t.Fatalf("unexpected empty admission: %+v", emptyAdm)
	}
	if len(obs) != 1 || obs[0].Instrument != telemetry.MetricCardinalityExcluded || obs[0].Value != 0 {
		t.Fatalf("expected single excluded=0 observation for empty list, got %+v", obs)
	}
}
