package access_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/access"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-access-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
		Retry: transport.RetryPolicy{
			MaxAttempts:       1,
			DisableRetryOn429: true,
		},
	})
	if err != nil {
		t.Fatalf("NewClient(%s): %v", orgName, err)
	}
	return c
}

func newExtendedStore(t *testing.T, clk *scheduler.FakeClock) (*telemetry.Catalogue, *snapshot.Store) {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(access.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("WithExtra: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return cat, store
}

func TestExtraInstrumentsCompatibleWithCatalogueAndPrometheus(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	cat, store := newExtendedStore(t, clk)

	extra := access.ExtraInstruments()
	if len(extra) != 4 {
		t.Fatalf("len(ExtraInstruments()) = %d, want 4", len(extra))
	}
	// Mutate returned slice to confirm defensive copy.
	extra[0].Dimensions[0].AllowedValues[0] = "mutated"
	if access.ExtraInstruments()[0].Dimensions[0].AllowedValues[0] == "mutated" {
		t.Fatal("ExtraInstruments() returned mutable shared state")
	}

	if err := store.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-synth-01",
			Collector:      "tokens",
			Scope:          telemetry.ScopeOrganization,
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: start,
		Interval:    time.Hour,
		Complete:    true,
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricTokenCount, telemetry.ScopeOrganization, "org-synth-01", 3,
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"}),
			telemetry.NewGauge(access.MetricRevokedTokenCount, telemetry.ScopeOrganization, "org-synth-01", 1),
			telemetry.NewGauge(access.MetricTeamCount, telemetry.ScopeOrganization, "org-synth-01", 2,
				telemetry.Attribute{Key: access.AttrVisibility, Value: "organization"},
				telemetry.Attribute{Key: access.AttrTokenAccess, Value: "accessible"}),
			telemetry.NewGauge(access.MetricMembershipCount, telemetry.ScopeOrganization, "org-synth-01", 5,
				telemetry.Attribute{Key: access.AttrMemberType, Value: "user"}),
			telemetry.NewGauge(access.MetricGrantCount, telemetry.ScopeOrganization, "org-synth-01", 4,
				telemetry.Attribute{Key: access.AttrGrantType, Value: "organization_access"}),
		},
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	promColl, err := promexporter.NewCollector(store)
	if err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(promColl); err != nil {
		t.Fatalf("reg.Register: %v", err)
	}
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather: %v", err)
	}

	found := make(map[string]bool)
	for _, mf := range mfs {
		found[mf.GetName()] = true
	}
	for _, otlpName := range []string{
		telemetry.MetricTokenCount,
		access.MetricRevokedTokenCount,
		access.MetricTeamCount,
		access.MetricMembershipCount,
		access.MetricGrantCount,
	} {
		tr, ok := cat.Prometheus(otlpName)
		if !ok {
			t.Fatalf("missing Prometheus translation for %q", otlpName)
		}
		if !found[tr.FamilyName] {
			t.Fatalf("gathered metrics missing %q", tr.FamilyName)
		}
	}
}

func TestFixtureIntegrationAndInventoryOrgResolution(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-access-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat, store := newExtendedStore(t, clk)

	invColl, err := inventory.NewCollector(inventory.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}

	accColl, err := access.NewCollector(access.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: invColl,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("access.NewCollector: %v", err)
	}

	orgExample := config.OrganizationConfig{
		Name:   "example-org",
		APIURL: ts.URL,
	}
	clientExample := newTestClient(t, ts.URL, orgExample.EffectiveName(), clk)
	ctx := context.Background()

	if _, err := invColl.Collect(ctx, orgExample, clientExample); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}
	orgHitsBeforeAccess := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}")

	summary, err := accColl.Collect(ctx, orgExample, clientExample)
	if err != nil {
		t.Fatalf("access.Collect: %v", err)
	}
	// OrganizationID must come from inventory.Provider without an extra org GET call.
	if hits := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}"); hits != orgHitsBeforeAccess {
		t.Fatalf("expected 0 extra org lookup calls when inventory snapshot exists, got %d", hits-orgHitsBeforeAccess)
	}

	if summary.OrganizationID != "org-example-01" || summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("unexpected summary header: %+v", summary)
	}
	if summary.VisibleTeams != 2 || summary.AccessibleTokenTeams != 2 || summary.InaccessibleTokenTeams != 0 {
		t.Fatalf("unexpected team counts: %+v", summary)
	}
	if summary.KnownMemberships != 7 || summary.RevokedTokens != 0 {
		t.Fatalf("unexpected membership/revoked counts: %+v", summary)
	}
	if summary.GrantsByType["token_management"] != 1 {
		t.Fatalf("unexpected grant counts: %+v", summary.GrantsByType)
	}
	// Fixture tokens at 2026-12-12T12:00:00Z:
	// ttok-expired-01 (2026-12-10) -> expired
	// ttok-soon-02 (2026-12-19) -> 0-7d (exact 7d)
	// ttok-mid-03 (2027-01-01) -> 7-30d
	// ttok-later-04 (2027-03-12) -> later
	// ttok-never-05 (null) -> none
	wantBands := map[string]int{
		"expired": 1,
		"0-7d":    1,
		"7-30d":   1,
		"later":   1,
		"none":    1,
		"unknown": 0,
	}
	for band, want := range wantBands {
		if summary.ActiveTokensByBand[band] != want {
			t.Fatalf("ActiveTokensByBand[%q] = %d, want %d", band, summary.ActiveTokensByBand[band], want)
		}
	}

	rv := store.ReadAt(start)
	for band, want := range wantBands {
		assertGauge(t, rv.Gauges, telemetry.MetricTokenCount, "org-example-01", float64(want),
			telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: band})
	}
	assertGauge(t, rv.Gauges, access.MetricRevokedTokenCount, "org-example-01", 0)
	assertGauge(t, rv.Gauges, access.MetricTeamCount, "org-example-01", 2,
		telemetry.Attribute{Key: access.AttrVisibility, Value: "organization"},
		telemetry.Attribute{Key: access.AttrTokenAccess, Value: "accessible"})
	assertGauge(t, rv.Gauges, access.MetricMembershipCount, "org-example-01", 7,
		telemetry.Attribute{Key: access.AttrMemberType, Value: telemetry.ValueUnknown})
	assertGauge(t, rv.Gauges, access.MetricGrantCount, "org-example-01", 1,
		telemetry.Attribute{Key: access.AttrGrantType, Value: "token_management"})
	assertCollectionStatus(t, rv.Gauges, "org-example-01", "tokens", snapshot.CoverageHealthy, 1)

	// Sandbox org: 1 team, 0 tokens -> explicit 0 across all expiry bands, CoverageHealthy.
	orgSbx := config.OrganizationConfig{Name: "sandbox-org", APIURL: ts.URL}
	clientSbx := newTestClient(t, ts.URL, orgSbx.EffectiveName(), clk)
	sbxSummary, err := accColl.Collect(ctx, orgSbx, clientSbx)
	if err != nil {
		t.Fatalf("access.Collect(sandbox-org): %v", err)
	}
	if sbxSummary.OrganizationID != "org-sandbox-02" || sbxSummary.VisibleTeams != 1 || sbxSummary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("unexpected sandbox summary: %+v", sbxSummary)
	}
	rvSbx := store.ReadAt(start)
	for _, band := range telemetry.TokenExpiryBands {
		assertGauge(t, rvSbx.Gauges, telemetry.MetricTokenCount, "org-sandbox-02", 0,
			telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: band})
	}
}

func TestExactUTCBoundariesAndRevokedSeparation(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{
			ID:                         "team-a",
			Visibility:                 "organization",
			UsersCount:                 intPtr(4),
			NonServiceUsersCount:       intPtr(3),
			AllowMemberTokenManagement: boolPtr(true),
			OrgAccess:                  map[string]*bool{"manage-workspaces": boolPtr(true), "manage-policies": boolPtr(false)},
			HasOrgAccess:               true,
		},
	}

	// Token page 1 and page 2 share a duplicate ID (ttok-dup) to verify page-churn deduplication.
	sevenDays := now.Add(7 * 24 * time.Hour)
	thirtyDays := now.Add(30 * 24 * time.Hour)
	srv.teamTokens["team-a"] = [][]syntheticToken{
		{
			{ID: "ttok-expired-1ns", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(-time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-expired-exact", HasExpiredAt: true, ExpiredAt: strPtr(now.Format(time.RFC3339Nano))},
			{ID: "ttok-0-7d-1ns", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-0-7d-exact", HasExpiredAt: true, ExpiredAt: strPtr(sevenDays.Format(time.RFC3339Nano))},
			{ID: "ttok-7-30d-1ns", HasExpiredAt: true, ExpiredAt: strPtr(sevenDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-7-30d-exact", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Format(time.RFC3339Nano))},
			{ID: "ttok-dup", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
		},
		{
			// Duplicate from page 1 must not be double-counted.
			{ID: "ttok-dup", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			// Old created-at but future expired-at: proves expiry is NEVER inferred from age.
			{ID: "ttok-old-created-later", CreatedAt: "2020-01-01T00:00:00Z", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(90 * 24 * time.Hour).Format(time.RFC3339))},
			// Explicit null -> none.
			{ID: "ttok-none", HasExpiredAt: true, ExpiredAt: nil},
			// Missing field -> unknown.
			{ID: "ttok-missing", HasExpiredAt: false},
			// Malformed date -> unknown.
			{ID: "ttok-malformed", HasExpiredAt: true, ExpiredAt: strPtr("not-a-timestamp")},
			// Empty date -> unknown.
			{ID: "ttok-empty", HasExpiredAt: true, ExpiredAt: strPtr("")},
			// Revoked via boolean (even with 0-7d expiry) -> excluded from active bands!
			{ID: "ttok-revoked-bool", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(24 * time.Hour).Format(time.RFC3339)), Revoked: boolPtr(true)},
			// Revoked via revoked-at (even with null expiry) -> excluded from active bands!
			{ID: "ttok-revoked-at", HasExpiredAt: true, ExpiredAt: nil, RevokedAt: strPtr("2026-12-11T00:00:00Z")},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	wantBands := map[string]int{
		"expired": 2, // now-1ns, now
		"0-7d":    2, // now+1ns, now+7d
		"7-30d":   2, // now+7d+1ns, now+30d
		"later":   2, // now+30d+1ns (deduped), now+90d
		"none":    1, // explicit null
		"unknown": 3, // omitted, malformed, empty
	}
	for band, want := range wantBands {
		if summary.ActiveTokensByBand[band] != want {
			t.Errorf("ActiveTokensByBand[%q] = %d, want %d", band, summary.ActiveTokensByBand[band], want)
		}
	}
	if summary.RevokedTokens != 2 {
		t.Fatalf("RevokedTokens = %d, want 2", summary.RevokedTokens)
	}

	rv := store.ReadAt(now)
	for band, want := range wantBands {
		assertGauge(t, rv.Gauges, telemetry.MetricTokenCount, "org-synth-1", float64(want),
			telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: band})
	}
	assertGauge(t, rv.Gauges, access.MetricRevokedTokenCount, "org-synth-1", 2)
	assertGauge(t, rv.Gauges, access.MetricMembershipCount, "org-synth-1", 3,
		telemetry.Attribute{Key: access.AttrMemberType, Value: "user"})
	assertGauge(t, rv.Gauges, access.MetricMembershipCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrMemberType, Value: "service_account"})
	assertGauge(t, rv.Gauges, access.MetricGrantCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrGrantType, Value: "organization_access"})
	assertGauge(t, rv.Gauges, access.MetricGrantCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrGrantType, Value: "token_management"})
}

func TestInaccessibleTeamsPartialAndAllDeniedCoverage(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{ID: "team-open", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
		{ID: "team-denied", Visibility: "secret", UsersCount: intPtr(3), AllowMemberTokenManagement: boolPtr(false)},
	}
	srv.teamTokens["team-open"] = [][]syntheticToken{
		{{ID: "ttok-1", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(48 * time.Hour).Format(time.RFC3339))}},
	}
	srv.teamStatus["team-denied"] = http.StatusForbidden

	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	ctx := context.Background()

	// 1. One accessible team + one 403 team -> CoveragePartial.
	summary, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(partial): %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial || summary.AccessibleTokenTeams != 1 || summary.InaccessibleTokenTeams != 1 {
		t.Fatalf("unexpected partial summary: %+v", summary)
	}
	rvPartial := store.ReadAt(now)
	assertCollectionStatus(t, rvPartial.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
	assertGauge(t, rvPartial.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
	assertGauge(t, rvPartial.Gauges, access.MetricTeamCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrVisibility, Value: "organization"},
		telemetry.Attribute{Key: access.AttrTokenAccess, Value: "accessible"})
	assertGauge(t, rvPartial.Gauges, access.MetricTeamCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrVisibility, Value: "secret"},
		telemetry.Attribute{Key: access.AttrTokenAccess, Value: "denied"})

	// 2. 404 on team-denied must also be treated as hidden/denied -> CoveragePartial.
	srv.setTeamStatus("team-denied", http.StatusNotFound)
	t2 := now.Add(time.Hour)
	clk.Set(t2)
	summary404, err := coll.Collect(ctx, org, client)
	if err != nil || summary404.Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial on 404 team tokens, got summary=%+v err=%v", summary404, err)
	}

	// 3. All teams return 403 -> CoverageDenied and NO fabricated zero token metrics!
	_, storeDenied := newExtendedStore(t, clk)
	collDenied, err := access.NewCollector(access.Config{Writer: storeDenied, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector(all denied): %v", err)
	}
	srv.setTeamStatus("team-open", http.StatusForbidden)
	srv.setTeamStatus("team-denied", http.StatusForbidden)
	_, err = collDenied.Collect(ctx, org, client)
	if err == nil || !transport.IsDeniedOrHidden(err) {
		t.Fatalf("expected denied error when all team token reads fail, got %v", err)
	}
	rvDenied := storeDenied.ReadAt(t2)
	if len(rvDenied.Partitions) != 1 || rvDenied.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied partition, got %+v", rvDenied.Partitions)
	}
	assertCollectionStatus(t, rvDenied.Gauges, "org-synth-1", "tokens", snapshot.CoverageDenied, 1)
	for _, g := range rvDenied.Gauges {
		if g.Instrument == telemetry.MetricTokenCount || g.Instrument == access.MetricRevokedTokenCount {
			t.Fatalf("fabricated token metric when all teams denied: %+v", g)
		}
	}

	// 4. 503 transient failure on an existing partition preserves prior generation and surfaces CoverageUnavailable.
	srv.setTeamStatus("team-open", http.StatusServiceUnavailable)
	t3 := t2.Add(time.Hour)
	clk.Set(t3)
	_, err = coll.Collect(ctx, org, client)
	if err == nil || !transport.IsTransient(err) {
		t.Fatalf("expected transient error on 503, got %v", err)
	}
	rvUnavail := store.ReadAt(t3)
	assertCollectionStatus(t, rvUnavail.Gauges, "org-synth-1", "tokens", snapshot.CoverageUnavailable, 1)
	assertGauge(t, rvUnavail.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
}

func TestSchedulerJobClassStandardSuspensionAndRecovery(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv := newSyntheticAccessServer()
	srv.teamsListStatus = http.StatusForbidden
	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{
		Writer:                    store,
		Interval:                  1 * time.Hour,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:   "synth-org",
		ID:     "org-synth-1",
		APIURL: ts.URL,
		Collectors: config.OrganizationCollectorsConfig{
			Tokens: true,
		},
	}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	job := coll.Job(org, client, access.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassStandard || job.Interval != 1*time.Hour {
		t.Fatalf("unexpected job config: class=%s interval=%v", job.Class, job.Interval)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:                   2,
		InitialJitter:             scheduler.NoJitter,
		CapabilityRecheckInterval: 1 * time.Hour,
		Clock:                     clk,
		Rand:                      scheduler.ZeroRand,
		ClassifyError:             schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return len(st.Jobs) == 1 && st.Jobs[0].TotalRuns == 1 && st.Jobs[0].State == scheduler.JobStateSuspended
	})

	rvDenied := store.ReadAt(clk.Now())
	assertCollectionStatus(t, rvDenied.Gauges, "org-synth-1", "tokens", snapshot.CoverageDenied, 1)

	// Restore teams visibility and advance past 1h recheck.
	srv.setTeamsListStatus(http.StatusOK)
	srv.setTeams([]syntheticTeam{
		{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
	})
	srv.setTeamTokens("team-a", [][]syntheticToken{
		{{ID: "ttok-recovered", HasExpiredAt: true, ExpiredAt: nil}},
	})

	clk.Advance(1 * time.Hour)
	waitUntil(t, ctx, func() bool {
		st := sched.Stats()
		return st.Jobs[0].TotalSuccesses == 1 && st.Jobs[0].State == scheduler.JobStateIdle
	})

	rvHealthy := store.ReadAt(clk.Now())
	assertCollectionStatus(t, rvHealthy.Gauges, "org-synth-1", "tokens", snapshot.CoverageHealthy, 1)
	assertGauge(t, rvHealthy.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "none"})
}

func TestFilteredMembershipAndGrantPartialVisibility(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{
			ID:                         "team-visible",
			Visibility:                 "organization",
			UsersCount:                 intPtr(5),
			NonServiceUsersCount:       intPtr(3),
			AllowMemberTokenManagement: boolPtr(true),
			OrgAccess:                  map[string]*bool{"manage-workspaces": boolPtr(true), "read-projects": boolPtr(true)},
			HasOrgAccess:               true,
		},
		{
			ID:           "team-filtered",
			Visibility:   "secret",
			UsersCount:   nil, // Filtered/hidden membership count
			HasOrgAccess: false,
		},
	}
	srv.teamTokens["team-visible"] = [][]syntheticToken{{}}
	srv.teamTokens["team-filtered"] = [][]syntheticToken{{}}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Coverage = %s, want partial", summary.Coverage)
	}
	if summary.KnownMemberships != 5 || summary.UnknownMembershipTeams != 1 || summary.UnknownGrantTeams != 1 {
		t.Fatalf("unexpected partial visibility counts: %+v", summary)
	}

	rv := store.ReadAt(now)
	assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
	assertGauge(t, rv.Gauges, access.MetricMembershipCount, "org-synth-1", 3,
		telemetry.Attribute{Key: access.AttrMemberType, Value: "user"})
	assertGauge(t, rv.Gauges, access.MetricMembershipCount, "org-synth-1", 2,
		telemetry.Attribute{Key: access.AttrMemberType, Value: "service_account"})
	assertGauge(t, rv.Gauges, access.MetricGrantCount, "org-synth-1", 2,
		telemetry.Attribute{Key: access.AttrGrantType, Value: "organization_access"})
	assertGauge(t, rv.Gauges, access.MetricGrantCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrGrantType, Value: "token_management"})

	// When ALL teams omit membership and grant metadata, do not fabricate 0s for those instruments.
	srv.setTeams([]syntheticTeam{
		{ID: "team-opaque", Visibility: "organization", UsersCount: nil, HasOrgAccess: false},
	})
	srv.setTeamTokens("team-opaque", [][]syntheticToken{{}})
	t2 := now.Add(time.Hour)
	clk.Set(t2)
	if _, err := coll.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(all opaque): %v", err)
	}
	rvOpaque := store.ReadAt(t2)
	for _, g := range rvOpaque.Gauges {
		if g.Instrument == access.MetricMembershipCount || g.Instrument == access.MetricGrantCount {
			t.Fatalf("expected %s to be omitted when all teams lack metadata, got %+v", g.Instrument, g)
		}
	}

	// Empty org (0 teams) publishes explicit zeros and CoverageHealthy.
	srv.setTeams(nil)
	t3 := t2.Add(time.Hour)
	clk.Set(t3)
	emptySummary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(empty): %v", err)
	}
	if emptySummary.Coverage != snapshot.CoverageHealthy || emptySummary.VisibleTeams != 0 {
		t.Fatalf("unexpected empty summary: %+v", emptySummary)
	}
	rvEmpty := store.ReadAt(t3)
	assertCollectionStatus(t, rvEmpty.Gauges, "org-synth-1", "tokens", snapshot.CoverageHealthy, 1)
	assertGauge(t, rvEmpty.Gauges, access.MetricMembershipCount, "org-synth-1", 0,
		telemetry.Attribute{Key: access.AttrMemberType, Value: telemetry.ValueUnknown})
	assertGauge(t, rvEmpty.Gauges, access.MetricGrantCount, "org-synth-1", 0,
		telemetry.Attribute{Key: access.AttrGrantType, Value: telemetry.ValueUnknown})
}

func TestCanarySecretsAndIdentitiesExcludedFromOutputsAndErrors(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	const (
		canaryTokenValue = "synth-canary-secret-value-991"
		canaryTokenDesc  = "Canary CI Deploy Token Name"
		canaryTokenID    = "ttok-canary-991"
		canaryTeamName   = "canary-secret-team-alpha"
		canaryTeamID     = "team-canary-991"
		canaryTeamDesc   = "Canary team description"
		canaryUsername   = "canary-username-42"
		canaryUserID     = "user-canary-42"
	)
	canaryEmail := "canary-user" + "@example.invalid"

	canaries := []string{
		canaryTokenValue,
		canaryTokenDesc,
		canaryTokenID,
		canaryTeamName,
		canaryTeamID,
		canaryTeamDesc,
		canaryEmail,
		canaryUsername,
		canaryUserID,
	}

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{
			ID:                         canaryTeamID,
			Name:                       canaryTeamName,
			Description:                canaryTeamDesc,
			Visibility:                 "organization",
			UsersCount:                 intPtr(2),
			AllowMemberTokenManagement: boolPtr(true),
			ExtraAttributes: map[string]any{
				"sso-team-id":     "sso-" + canaryTeamName,
				"scim-group-name": canaryTeamName,
			},
		},
		{
			ID:                         "team-canary-denied",
			Name:                       canaryTeamName + "-denied",
			Visibility:                 "secret",
			UsersCount:                 intPtr(1),
			AllowMemberTokenManagement: boolPtr(false),
		},
	}
	srv.teamTokens[canaryTeamID] = [][]syntheticToken{
		{
			{
				ID:           canaryTokenID,
				Description:  canaryTokenDesc,
				TokenValue:   canaryTokenValue,
				HasExpiredAt: true,
				ExpiredAt:    strPtr(now.Add(48 * time.Hour).Format(time.RFC3339)),
				ExtraAttributes: map[string]any{
					"created-by-email": canaryEmail,
					"username":         canaryUsername,
				},
				CreatedByID: canaryUserID,
			},
		},
	}
	srv.teamStatus["team-canary-denied"] = http.StatusForbidden
	srv.errorDetail = fmt.Sprintf("team %s (%s) denied for %s token %s", canaryTeamName, canaryTeamID, canaryEmail, canaryTokenValue)

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{Writer: store, Catalogue: cat, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(partial with canaries): %v", err)
	}

	assertNoCanaries(t, fmt.Sprintf("%+v", summary), canaries)

	rv := store.ReadAt(now)
	for _, g := range rv.Gauges {
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("observation failed catalogue validation: %v", err)
		}
		for _, a := range g.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden OTLP attribute %q on %s", a.Key, g.Instrument)
			}
			assertNoCanaries(t, a.Key+"="+a.Value, canaries)
		}
		promLabels, err := g.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden Prometheus label %q on %s", a.Key, g.Instrument)
			}
			assertNoCanaries(t, a.Key+"="+a.Value, canaries)
		}
		assertNoCanaries(t, fmt.Sprintf("%+v", g), canaries)
	}

	// Verify 403 error string & PartitionStatus.LastError strip upstream canary detail!
	srv.setTeamStatus(canaryTeamID, http.StatusForbidden)
	t2 := now.Add(time.Hour)
	clk.Set(t2)
	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error when all teams denied")
	}
	assertNoCanaries(t, err.Error(), canaries)
	rvErr := store.ReadAt(t2)
	for _, ps := range rvErr.Partitions {
		assertNoCanaries(t, ps.LastError, canaries)
	}

	// Verify 500 error body with canaries is also stripped from returned error and LastError.
	srv.setTeamsListStatus(http.StatusInternalServerError)
	t3 := t2.Add(time.Hour)
	clk.Set(t3)
	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error on 500")
	}
	assertNoCanaries(t, err.Error(), canaries)
	rv500 := store.ReadAt(t3)
	for _, ps := range rv500.Partitions {
		assertNoCanaries(t, ps.LastError, canaries)
	}
}

func assertNoCanaries(t *testing.T, haystack string, canaries []string) {
	t.Helper()
	for _, canary := range canaries {
		if strings.Contains(haystack, canary) {
			t.Fatalf("canary %q leaked into output/error: %q", canary, haystack)
		}
	}
}

func assertGauge(t *testing.T, obs []telemetry.Observation, instrument, orgID string, want float64, wantAttrs ...telemetry.Attribute) {
	t.Helper()
	for _, o := range obs {
		if o.Instrument != instrument || o.OrganizationID != orgID || o.Scope != telemetry.ScopeOrganization {
			continue
		}
		attrs := o.AllAttributes()
		matched := true
		for _, wa := range wantAttrs {
			if !slices.Contains(attrs, wa) {
				matched = false
				break
			}
		}
		if matched {
			if o.Value != want {
				t.Fatalf("%s %v = %v, want %v", instrument, wantAttrs, o.Value, want)
			}
			return
		}
	}
	t.Fatalf("missing gauge %s org=%s attrs=%v", instrument, orgID, wantAttrs)
}

func assertCollectionStatus(t *testing.T, obs []telemetry.Observation, orgID, collector string, cov snapshot.Coverage, want float64) {
	t.Helper()
	assertGauge(t, obs, telemetry.MetricCollectionStatus, orgID, want,
		telemetry.Attribute{Key: telemetry.AttrCollector, Value: collector},
		telemetry.Attribute{Key: telemetry.AttrCoverage, Value: cov.String()})
}

func waitUntil(t *testing.T, ctx context.Context, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context canceled while waiting: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	t.Fatal("timed out waiting for condition")
}

func intPtr(v int) *int       { return &v }
func boolPtr(v bool) *bool    { return &v }
func strPtr(v string) *string { return &v }

type syntheticTeam struct {
	ID                         string
	Name                       string
	Description                string
	Visibility                 string
	UsersCount                 *int
	NonServiceUsersCount       *int
	AllowMemberTokenManagement *bool
	OrgAccess                  map[string]*bool
	HasOrgAccess               bool
	ExtraAttributes            map[string]any
}

type syntheticToken struct {
	ID              string
	Description     string
	TokenValue      string
	CreatedAt       string
	HasExpiredAt    bool
	ExpiredAt       *string
	Revoked         *bool
	RevokedAt       *string
	CreatedByID     string
	ExtraAttributes map[string]any
}

type syntheticAccessServer struct {
	mu              sync.RWMutex
	teamsListStatus int
	teams           []syntheticTeam
	teamTokens      map[string][][]syntheticToken
	teamStatus      map[string]int
	errorDetail     string
}

func newSyntheticAccessServer() *syntheticAccessServer {
	return &syntheticAccessServer{
		teamsListStatus: http.StatusOK,
		teamTokens:      make(map[string][][]syntheticToken),
		teamStatus:      make(map[string]int),
		errorDetail:     "Access denied by test server",
	}
}

func (s *syntheticAccessServer) setTeamsListStatus(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teamsListStatus = code
}

func (s *syntheticAccessServer) setTeamStatus(teamID string, code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teamStatus[teamID] = code
}

func (s *syntheticAccessServer) setTeams(teams []syntheticTeam) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teams = slices.Clone(teams)
}

func (s *syntheticAccessServer) setTeamTokens(teamID string, pages [][]syntheticToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teamTokens[teamID] = pages
}

func (s *syntheticAccessServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/vnd.api+json")

	s.mu.RLock()
	defer s.mu.RUnlock()

	if r.URL.Path == "/api/v2/organizations/synth-org/teams" {
		if s.teamsListStatus != http.StatusOK {
			w.WriteHeader(s.teamsListStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.teamsListStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		data := make([]map[string]any, 0, len(s.teams))
		for _, tm := range s.teams {
			attrs := map[string]any{
				"visibility": tm.Visibility,
			}
			if tm.Name != "" {
				attrs["name"] = tm.Name
			}
			if tm.Description != "" {
				attrs["description"] = tm.Description
			}
			if tm.UsersCount != nil {
				attrs["users-count"] = *tm.UsersCount
			} else {
				attrs["users-count"] = nil
			}
			if tm.NonServiceUsersCount != nil {
				attrs["non-service-users-count"] = *tm.NonServiceUsersCount
			}
			if tm.AllowMemberTokenManagement != nil {
				attrs["allow-member-token-management"] = *tm.AllowMemberTokenManagement
			}
			if tm.HasOrgAccess {
				attrs["organization-access"] = tm.OrgAccess
			}
			for k, v := range tm.ExtraAttributes {
				attrs[k] = v
			}
			data = append(data, map[string]any{
				"id":         tm.ID,
				"type":       "teams",
				"attributes": attrs,
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		return
	}

	if strings.HasPrefix(r.URL.Path, "/api/v2/teams/") && strings.HasSuffix(r.URL.Path, "/authentication-tokens") {
		teamID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/teams/"), "/authentication-tokens")
		if code, ok := s.teamStatus[teamID]; ok && code != http.StatusOK {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", code), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		pages := s.teamTokens[teamID]
		if len(pages) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		pageIdx := 0
		if rawPage := r.URL.Query().Get("page[number]"); rawPage != "" {
			if n := parseInt(rawPage); n > 0 {
				pageIdx = n - 1
			}
		}
		if pageIdx >= len(pages) {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		items := make([]map[string]any, 0, len(pages[pageIdx]))
		for _, tok := range pages[pageIdx] {
			attrs := map[string]any{}
			if tok.Description != "" {
				attrs["description"] = tok.Description
			}
			if tok.TokenValue != "" {
				attrs["token"] = tok.TokenValue
			}
			if tok.CreatedAt != "" {
				attrs["created-at"] = tok.CreatedAt
			}
			if tok.HasExpiredAt {
				if tok.ExpiredAt == nil {
					attrs["expired-at"] = nil
				} else {
					attrs["expired-at"] = *tok.ExpiredAt
				}
			}
			if tok.Revoked != nil {
				attrs["revoked"] = *tok.Revoked
			}
			if tok.RevokedAt != nil {
				attrs["revoked-at"] = *tok.RevokedAt
			}
			for k, v := range tok.ExtraAttributes {
				attrs[k] = v
			}
			item := map[string]any{
				"id":         tok.ID,
				"type":       "authentication-tokens",
				"attributes": attrs,
			}
			if tok.CreatedByID != "" {
				item["relationships"] = map[string]any{
					"created-by": map[string]any{
						"data": map[string]any{"id": tok.CreatedByID, "type": "users"},
					},
				}
			}
			items = append(items, item)
		}
		resp := map[string]any{"data": items}
		if pageIdx+1 < len(pages) {
			resp["meta"] = map[string]any{
				"pagination": map[string]any{
					"current-page": pageIdx + 1,
					"page-size":    len(items),
					"next-page":    pageIdx + 2,
					"total-pages":  len(pages),
				},
			}
		}
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"errors": []map[string]any{{"status": "404", "title": "Not Found"}},
	})
}

func parseInt(s string) int {
	var n int
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n
}
