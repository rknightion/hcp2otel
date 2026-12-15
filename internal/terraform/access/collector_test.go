package access_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	if len(extra) != 10 {
		t.Fatalf("len(ExtraInstruments()) = %d, want 10", len(extra))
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
			telemetry.NewGauge(access.MetricTypedTokenCount, telemetry.ScopeOrganization, "org-synth-01", 2,
				telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "7-30d"}),
			telemetry.NewGauge(access.MetricTokenTTLPolicyCount, telemetry.ScopeOrganization, "org-synth-01", 1,
				telemetry.Attribute{Key: access.AttrTokenType, Value: "team"}),
			telemetry.NewGauge(access.MetricTokenTTLMaxSeconds, telemetry.ScopeOrganization, "org-synth-01", 86400,
				telemetry.Attribute{Key: access.AttrTokenType, Value: "team"}),
			telemetry.NewGauge(access.MetricProjectTeamAccessCount, telemetry.ScopeOrganization, "org-synth-01", 3,
				telemetry.Attribute{Key: access.AttrAccess, Value: "admin"}),
			telemetry.NewGauge(access.MetricProjectTeamAccessCount, telemetry.ScopeProject, "org-synth-01", 1,
				telemetry.Attribute{Key: access.AttrAccess, Value: "admin"}).WithProject("prj-synth-01"),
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
		access.MetricTypedTokenCount,
		access.MetricTokenTTLPolicyCount,
		access.MetricTokenTTLMaxSeconds,
		access.MetricProjectTeamAccessCount,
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
	// OrganizationID comes from inventory.Provider, so the only org GET is the
	// one permission read (can-manage-users) that gates the membership read.
	if hits := srv.Accounting().RouteCount("/api/v2/organizations/{organization_name}"); hits-orgHitsBeforeAccess != 1 {
		t.Fatalf("expected exactly 1 org GET (permission read) when inventory snapshot exists, got %d", hits-orgHitsBeforeAccess)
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

	// Inject 403 on example-org /team-tokens on fixture server -> CoveragePartial on fresh store, no token zeros.
	srv.AddFault(fixture.FaultRule{
		Route: "/api/v2/organizations/example-org/team-tokens",
		Kind:  fixture.FaultForbidden,
	})
	_, storePartial := newExtendedStore(t, clk)
	collPartial, err := access.NewCollector(access.Config{Writer: storePartial, Catalogue: cat, Inventory: invColl, Clock: clk.Now})
	if err != nil {
		t.Fatalf("access.NewCollector(partial): %v", err)
	}
	partialSummary, err := collPartial.Collect(ctx, orgExample, clientExample)
	if err != nil {
		t.Fatalf("access.Collect(fixture team-tokens 403): %v", err)
	}
	if !partialSummary.TokensDenied || partialSummary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected TokensDenied + CoveragePartial, got %+v", partialSummary)
	}
	rvFixPartial := storePartial.ReadAt(start)
	assertCollectionStatus(t, rvFixPartial.Gauges, "org-example-01", "tokens", snapshot.CoveragePartial, 1)
	for _, g := range rvFixPartial.Gauges {
		if g.Instrument == telemetry.MetricTokenCount || g.Instrument == access.MetricRevokedTokenCount {
			t.Fatalf("fabricated token metric when fixture /team-tokens returned 403: %+v", g)
		}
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
	srv.orgTokenPages = [][]syntheticToken{
		{
			{ID: "ttok-expired-1ns", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(-time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-expired-exact", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Format(time.RFC3339Nano))},
			{ID: "ttok-0-7d-1ns", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-0-7d-exact", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(sevenDays.Format(time.RFC3339Nano))},
			{ID: "ttok-7-30d-1ns", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(sevenDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			{ID: "ttok-7-30d-exact", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Format(time.RFC3339Nano))},
			{ID: "ttok-dup", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
		},
		{
			// Duplicate from page 1 must not be double-counted.
			{ID: "ttok-dup", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(thirtyDays.Add(time.Nanosecond).Format(time.RFC3339Nano))},
			// Old created-at but future expired-at: proves expiry is NEVER inferred from age.
			{ID: "ttok-old-created-later", TeamID: "team-a", CreatedAt: "2020-01-01T00:00:00Z", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(90 * 24 * time.Hour).Format(time.RFC3339))},
			// Explicit null -> none.
			{ID: "ttok-none", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: nil},
			// Missing field -> unknown.
			{ID: "ttok-missing", TeamID: "team-a", HasExpiredAt: false},
			// Malformed date -> unknown.
			{ID: "ttok-malformed", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr("not-a-timestamp")},
			// Empty date -> unknown.
			{ID: "ttok-empty", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr("")},
			// Revoked via boolean (even with 0-7d expiry) -> excluded from active bands!
			{ID: "ttok-revoked-bool", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(24 * time.Hour).Format(time.RFC3339)), Revoked: boolPtr(true)},
			// Revoked via revoked-at (even with null expiry) -> excluded from active bands!
			{ID: "ttok-revoked-at", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: nil, RevokedAt: strPtr("2026-12-11T00:00:00Z")},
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
		{ID: "team-secret", Visibility: "secret", UsersCount: intPtr(3), AllowMemberTokenManagement: boolPtr(false)},
	}
	srv.orgTokenPages = [][]syntheticToken{
		{{ID: "ttok-1", TeamID: "team-open", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(48 * time.Hour).Format(time.RFC3339))}},
	}
	srv.teamTokensStatus = http.StatusForbidden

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

	// 1. /teams accessible + /team-tokens 403 -> CoveragePartial, team/membership/grant emitted, NO fabricated token zeros!
	summary, err := coll.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(team-tokens 403): %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial || !summary.TokensDenied || summary.AccessibleTokenTeams != 0 || summary.InaccessibleTokenTeams != 2 {
		t.Fatalf("unexpected partial summary: %+v", summary)
	}
	rvPartial := store.ReadAt(now)
	assertCollectionStatus(t, rvPartial.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
	assertGauge(t, rvPartial.Gauges, access.MetricTeamCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrVisibility, Value: "organization"},
		telemetry.Attribute{Key: access.AttrTokenAccess, Value: "denied"})
	assertGauge(t, rvPartial.Gauges, access.MetricTeamCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrVisibility, Value: "secret"},
		telemetry.Attribute{Key: access.AttrTokenAccess, Value: "denied"})
	for _, g := range rvPartial.Gauges {
		if g.Instrument == telemetry.MetricTokenCount || g.Instrument == access.MetricRevokedTokenCount {
			t.Fatalf("fabricated token metric when /team-tokens denied: %+v", g)
		}
	}

	// 2. 404 on /team-tokens must also be treated as hidden/denied -> CoveragePartial.
	srv.setTeamTokensStatus(http.StatusNotFound)
	t2 := now.Add(time.Hour)
	clk.Set(t2)
	summary404, err := coll.Collect(ctx, org, client)
	if err != nil || summary404.Coverage != snapshot.CoveragePartial || !summary404.TokensDenied {
		t.Fatalf("expected CoveragePartial on 404 team-tokens, got summary=%+v err=%v", summary404, err)
	}

	// 3. /teams 403 + /team-tokens 200 -> CoveragePartial, token counts emitted, NO fabricated team/membership/grant zeros!
	_, storeTeamsDenied := newExtendedStore(t, clk)
	collTeamsDenied, err := access.NewCollector(access.Config{Writer: storeTeamsDenied, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector(teams denied): %v", err)
	}
	srv.setTeamsListStatus(http.StatusForbidden)
	srv.setTeamTokensStatus(http.StatusOK)
	summaryTD, err := collTeamsDenied.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("Collect(teams 403, team-tokens 200): %v", err)
	}
	if !summaryTD.TeamsDenied || summaryTD.TokensDenied || summaryTD.Coverage != snapshot.CoveragePartial {
		t.Fatalf("unexpected teams-denied summary: %+v", summaryTD)
	}
	rvTD := storeTeamsDenied.ReadAt(t2)
	assertCollectionStatus(t, rvTD.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
	assertGauge(t, rvTD.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
	for _, g := range rvTD.Gauges {
		if g.Instrument == access.MetricTeamCount || g.Instrument == access.MetricMembershipCount || g.Instrument == access.MetricGrantCount {
			t.Fatalf("fabricated team/membership/grant metric when /teams denied: %+v", g)
		}
	}

	// 4. Both /teams and /team-tokens return 403 -> CoverageDenied and NO fabricated zeros!
	_, storeDenied := newExtendedStore(t, clk)
	collDenied, err := access.NewCollector(access.Config{Writer: storeDenied, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector(all denied): %v", err)
	}
	srv.setTeamsListStatus(http.StatusForbidden)
	srv.setTeamTokensStatus(http.StatusForbidden)
	_, err = collDenied.Collect(ctx, org, client)
	if err == nil || !transport.IsDeniedOrHidden(err) {
		t.Fatalf("expected denied error when both endpoints denied, got %v", err)
	}
	rvDenied := storeDenied.ReadAt(t2)
	if len(rvDenied.Partitions) != 1 || rvDenied.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected CoverageDenied partition, got %+v", rvDenied.Partitions)
	}
	assertCollectionStatus(t, rvDenied.Gauges, "org-synth-1", "tokens", snapshot.CoverageDenied, 1)
	for _, g := range rvDenied.Gauges {
		if g.Instrument == telemetry.MetricTokenCount || g.Instrument == access.MetricRevokedTokenCount || g.Instrument == access.MetricTeamCount {
			t.Fatalf("fabricated metric when all endpoints denied: %+v", g)
		}
	}

	// 5. Healthy tick followed by 503 transient failure on /team-tokens preserves prior generation and surfaces CoverageUnavailable.
	srv.setTeamsListStatus(http.StatusOK)
	srv.setTeamTokensStatus(http.StatusOK)
	t3 := t2.Add(time.Hour)
	clk.Set(t3)
	if _, err := coll.Collect(ctx, org, client); err != nil {
		t.Fatalf("Collect(healthy): %v", err)
	}
	srv.setTeamTokensStatus(http.StatusServiceUnavailable)
	t4 := t3.Add(time.Hour)
	clk.Set(t4)
	_, err = coll.Collect(ctx, org, client)
	if err == nil || !transport.IsTransient(err) {
		t.Fatalf("expected transient error on 503, got %v", err)
	}
	rvUnavail := store.ReadAt(t4)
	assertCollectionStatus(t, rvUnavail.Gauges, "org-synth-1", "tokens", snapshot.CoverageUnavailable, 1)
	assertGauge(t, rvUnavail.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
}

func TestSchedulerJobClassStandardSuspensionAndRecovery(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv := newSyntheticAccessServer()
	srv.teamsListStatus = http.StatusForbidden
	srv.teamTokensStatus = http.StatusForbidden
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

	// Restore visibility and advance past 1h recheck.
	srv.setTeamsListStatus(http.StatusOK)
	srv.setTeamTokensStatus(http.StatusOK)
	srv.setTeams([]syntheticTeam{
		{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
	})
	srv.setOrgTokenPages([][]syntheticToken{
		{{ID: "ttok-recovered", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: nil}},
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
	srv.orgTokenPages = [][]syntheticToken{{}}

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

	// Token referencing a hidden team not returned in /teams -> CoveragePartial.
	srv.setTeams([]syntheticTeam{
		{ID: "team-visible", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
	})
	srv.setOrgTokenPages([][]syntheticToken{
		{{ID: "ttok-hidden-team", TeamID: "team-hidden-01", HasExpiredAt: true, ExpiredAt: nil}},
	})
	tHidden := t2.Add(time.Hour)
	clk.Set(tHidden)
	hiddenTeamSummary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(hidden team ref): %v", err)
	}
	if hiddenTeamSummary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("expected CoveragePartial when token references team missing from /teams, got %+v", hiddenTeamSummary)
	}

	// Empty org (0 teams, 0 tokens) publishes explicit zeros and CoverageHealthy.
	srv.setTeams(nil)
	srv.setOrgTokenPages(nil)
	t3 := tHidden.Add(time.Hour)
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
	srv.orgTokenPages = [][]syntheticToken{
		{
			{
				ID:           canaryTokenID,
				TeamID:       canaryTeamID,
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
	srv.teamTokensStatus = http.StatusOK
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
		t.Fatalf("Collect(with canaries): %v", err)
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
	srv.setTeamsListStatus(http.StatusForbidden)
	srv.setTeamTokensStatus(http.StatusForbidden)
	t2 := now.Add(time.Hour)
	clk.Set(t2)
	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error when both endpoints denied")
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
	TeamID          string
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

type syntheticTTLPolicy struct {
	ID        string
	TokenType string
	MaxTTLMs  *int64
}

type syntheticAgentPool struct {
	ID   string
	Name string
}

type syntheticAccessServer struct {
	mu                    sync.RWMutex
	teamsListStatus       int
	teamTokensStatus      int
	ttlPoliciesStatus     int
	orgTokenStatus        int
	agentPoolsStatus      int
	agentPoolTokensStatus map[string]int
	teams                 []syntheticTeam
	orgTokenPages         [][]syntheticToken
	ttlPolicies           []syntheticTTLPolicy
	orgAuthToken          *syntheticToken
	agentPoolPages        [][]syntheticAgentPool
	agentTokenPagesByPool map[string][][]syntheticToken
	errorDetail           string

	membershipsStatus int
	membershipCounts  map[string]any
	membershipQueries []string
	// canManageUsers is the organization's permissions.can-manage-users value;
	// nil leaves the field out of the response.
	canManageUsers any
	orgReads       int
	tasksStatus    int
	tasks          []syntheticRunTask

	// projectAccess holds the access level of each team grant by project ID;
	// projectAccessStatus overrides the response status for one project.
	projectAccess       map[string][]string
	projectAccessStatus map[string]int
	teamProjectQueries  []string
}

type syntheticRunTask struct {
	ID         string
	Attributes map[string]any
}

func newSyntheticAccessServer() *syntheticAccessServer {
	return &syntheticAccessServer{
		membershipsStatus:     http.StatusOK,
		membershipCounts:      map[string]any{"total": 0, "active": 0, "invited": 0},
		canManageUsers:        true,
		tasksStatus:           http.StatusOK,
		teamsListStatus:       http.StatusOK,
		teamTokensStatus:      http.StatusOK,
		ttlPoliciesStatus:     http.StatusOK,
		orgTokenStatus:        http.StatusOK,
		agentPoolsStatus:      http.StatusOK,
		agentPoolTokensStatus: make(map[string]int),
		agentTokenPagesByPool: make(map[string][][]syntheticToken),
		errorDetail:           "Access denied by test server",
	}
}

func (s *syntheticAccessServer) setTeamsListStatus(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teamsListStatus = code
}

func (s *syntheticAccessServer) setTeamTokensStatus(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teamTokensStatus = code
}

func (s *syntheticAccessServer) setTeams(teams []syntheticTeam) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.teams = slices.Clone(teams)
}

func (s *syntheticAccessServer) setOrgTokenPages(pages [][]syntheticToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orgTokenPages = pages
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

	if r.URL.Path == "/api/v2/organizations/synth-org/team-tokens" {
		if s.teamTokensStatus != http.StatusOK {
			w.WriteHeader(s.teamTokensStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.teamTokensStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		pages := s.orgTokenPages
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
			rels := map[string]any{}
			if tok.TeamID != "" {
				rels["team"] = map[string]any{
					"data": map[string]any{"id": tok.TeamID, "type": "teams"},
				}
			}
			if tok.CreatedByID != "" {
				rels["created-by"] = map[string]any{
					"data": map[string]any{"id": tok.CreatedByID, "type": "users"},
				}
			}
			if len(rels) > 0 {
				item["relationships"] = rels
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

	if r.URL.Path == "/api/v2/organizations/synth-org/token-ttl-policies" {
		if s.ttlPoliciesStatus != http.StatusOK {
			w.WriteHeader(s.ttlPoliciesStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.ttlPoliciesStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		items := make([]map[string]any, 0, len(s.ttlPolicies))
		for _, pol := range s.ttlPolicies {
			attrs := map[string]any{
				"token-type": pol.TokenType,
			}
			if pol.MaxTTLMs != nil {
				attrs["max-ttl-ms"] = *pol.MaxTTLMs
			} else {
				attrs["max-ttl-ms"] = nil
			}
			items = append(items, map[string]any{
				"id":         pol.ID,
				"type":       "organization-token-ttl-policies",
				"attributes": attrs,
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": items})
		return
	}

	if r.URL.Path == "/api/v2/organizations/synth-org/authentication-token" {
		if s.orgTokenStatus != http.StatusOK {
			w.WriteHeader(s.orgTokenStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.orgTokenStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		if s.orgAuthToken == nil {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": "404", "title": "Not Found", "detail": s.errorDetail}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": encodeSyntheticToken(*s.orgAuthToken)})
		return
	}

	if r.URL.Path == "/api/v2/organizations/synth-org/agent-pools" {
		if s.agentPoolsStatus != http.StatusOK {
			w.WriteHeader(s.agentPoolsStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.agentPoolsStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		pages := s.agentPoolPages
		if len(pages) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		pageIdx := pageIndexFromRequest(r)
		if pageIdx >= len(pages) {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		items := make([]map[string]any, 0, len(pages[pageIdx]))
		for _, pool := range pages[pageIdx] {
			items = append(items, map[string]any{
				"id":   pool.ID,
				"type": "agent-pools",
				"attributes": map[string]any{
					"name": pool.Name,
				},
			})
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

	if strings.HasPrefix(r.URL.Path, "/api/v2/agent-pools/") && strings.HasSuffix(r.URL.Path, "/authentication-tokens") {
		poolID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/agent-pools/"), "/authentication-tokens")
		if code := s.agentPoolTokensStatus[poolID]; code != 0 && code != http.StatusOK {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", code), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		pages := s.agentTokenPagesByPool[poolID]
		if len(pages) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		pageIdx := pageIndexFromRequest(r)
		if pageIdx >= len(pages) {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		items := make([]map[string]any, 0, len(pages[pageIdx]))
		for _, tok := range pages[pageIdx] {
			items = append(items, encodeSyntheticToken(tok))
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

	if r.URL.Path == "/api/v2/organizations/synth-org" {
		s.orgReads++
		perms := map[string]any{}
		if s.canManageUsers != nil {
			perms["can-manage-users"] = s.canManageUsers
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
			"id":         "synth-org",
			"type":       "organizations",
			"attributes": map[string]any{"external-id": "org-synth-1", "permissions": perms},
		}})
		return
	}

	if r.URL.Path == "/api/v2/organizations/synth-org/organization-memberships" {
		s.membershipQueries = append(s.membershipQueries, r.URL.RawQuery)
		if s.membershipsStatus != http.StatusOK {
			w.WriteHeader(s.membershipsStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.membershipsStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{
				"id":         "ou-synth-1",
				"type":       "organization-memberships",
				"attributes": map[string]any{"status": "active", "email": "canary-member@example.invalid"},
			}},
			"meta": map[string]any{"status-counts": s.membershipCounts},
		})
		return
	}

	if r.URL.Path == "/api/v2/organizations/synth-org/tasks" {
		if s.tasksStatus != http.StatusOK {
			w.WriteHeader(s.tasksStatus)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", s.tasksStatus), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		items := make([]map[string]any, 0, len(s.tasks))
		for _, tk := range s.tasks {
			items = append(items, map[string]any{"id": tk.ID, "type": "tasks", "attributes": tk.Attributes})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": items})
		return
	}

	if r.URL.Path == "/api/v2/team-projects" {
		s.teamProjectQueries = append(s.teamProjectQueries, r.URL.RawQuery)
		projectID := r.URL.Query().Get("filter[project][id]")
		if code := s.projectAccessStatus[projectID]; code != 0 {
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"status": fmt.Sprintf("%d", code), "title": "Error", "detail": s.errorDetail}},
			})
			return
		}
		levels := s.projectAccess[projectID]
		size := 100
		if n := parseInt(r.URL.Query().Get("page[size]")); n > 0 {
			size = n
		}
		page := 1
		if n := parseInt(r.URL.Query().Get("page[number]")); n > 0 {
			page = n
		}
		totalPages := max(1, (len(levels)+size-1)/size)
		lo, hi := min((page-1)*size, len(levels)), min(page*size, len(levels))
		items := make([]map[string]any, 0, hi-lo)
		for i, lvl := range levels[lo:hi] {
			items = append(items, map[string]any{
				"id":   fmt.Sprintf("tprj-%s-%d", projectID, lo+i),
				"type": "team-projects",
				"attributes": map[string]any{
					"access":         lvl,
					"project-access": map[string]any{"settings": "canary-project-settings", "teams": "none"},
				},
				"relationships": map[string]any{
					"team":    map[string]any{"data": map[string]any{"id": "team-canary-id", "type": "teams"}},
					"project": map[string]any{"data": map[string]any{"id": projectID, "type": "projects"}},
				},
			})
		}
		pagination := map[string]any{"current-page": page, "page-size": size, "total-pages": totalPages, "total-count": len(levels), "next-page": nil, "prev-page": nil}
		if page < totalPages {
			pagination["next-page"] = page + 1
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": items, "meta": map[string]any{"pagination": pagination}})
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

func pageIndexFromRequest(r *http.Request) int {
	if rawPage := r.URL.Query().Get("page[number]"); rawPage != "" {
		if n := parseInt(rawPage); n > 0 {
			return n - 1
		}
	}
	return 0
}

func encodeSyntheticToken(tok syntheticToken) map[string]any {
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
	rels := map[string]any{}
	if tok.TeamID != "" {
		rels["team"] = map[string]any{
			"data": map[string]any{"id": tok.TeamID, "type": "teams"},
		}
	}
	if tok.CreatedByID != "" {
		rels["created-by"] = map[string]any{
			"data": map[string]any{"id": tok.CreatedByID, "type": "users"},
		}
	}
	if len(rels) > 0 {
		item["relationships"] = rels
	}
	return item
}

func int64Ptr(v int64) *int64 { return &v }

func TestTokenTTLPoliciesAndOrgAndAgentTokens(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
	}
	srv.orgTokenPages = [][]syntheticToken{
		{{ID: "ttok-1", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(48 * time.Hour).Format(time.RFC3339))}},
	}
	srv.ttlPolicies = []syntheticTTLPolicy{
		{ID: "ttl-org", TokenType: "ORGANIZATION", MaxTTLMs: int64Ptr(30 * 24 * 3600 * 1000)},
		{ID: "ttl-team", TokenType: "team", MaxTTLMs: int64Ptr(7 * 24 * 3600 * 1000)},
		{ID: "ttl-audit", TokenType: "audit-trails", MaxTTLMs: int64Ptr(90 * 24 * 3600 * 1000)},
		{ID: "ttl-unset", TokenType: "user", MaxTTLMs: nil},
		{ID: "ttl-weird", TokenType: "service-mesh", MaxTTLMs: int64Ptr(60000)},
	}
	srv.orgAuthToken = &syntheticToken{
		ID:           "orgtok-1",
		HasExpiredAt: true,
		ExpiredAt:    strPtr(now.Add(5 * 24 * time.Hour).Format(time.RFC3339)),
	}
	srv.agentPoolPages = [][]syntheticAgentPool{
		{{ID: "apool-1", Name: "pool-one"}},
		{{ID: "apool-2", Name: "pool-two"}},
	}
	srv.agentTokenPagesByPool["apool-1"] = [][]syntheticToken{
		{
			{ID: "atok-1", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(-time.Hour).Format(time.RFC3339))},
			{ID: "atok-dup", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(15 * 24 * time.Hour).Format(time.RFC3339))},
		},
		{
			{ID: "atok-dup", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(15 * 24 * time.Hour).Format(time.RFC3339))},
			{ID: "atok-revoked", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(24 * time.Hour).Format(time.RFC3339)), Revoked: boolPtr(true)},
		},
	}
	srv.agentTokenPagesByPool["apool-2"] = [][]syntheticToken{
		{
			{ID: "atok-2", HasExpiredAt: true, ExpiredAt: nil},
		},
	}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{
		Writer:                   store,
		Clock:                    clk.Now,
		CollectTokenTTLPolicies:  true,
		CollectOrganizationToken: true,
		CollectAgentTokens:       true,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", summary.Coverage)
	}
	if summary.AgentPoolsScanned != 2 || summary.AccessibleAgentTokenPools != 2 || summary.RevokedAgentTokens != 1 {
		t.Fatalf("unexpected agent pool summary: %+v", summary)
	}

	rv := store.ReadAt(now)
	// Team token still on built-in MetricTokenCount.
	assertGauge(t, rv.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})

	// Organization token on MetricTypedTokenCount (token_type="organization").
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "organization"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 0,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "organization"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "expired"})

	// Agent pool tokens across 2 pools & multi-page dedup on MetricTypedTokenCount (token_type="agent").
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "expired"})
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "7-30d"})
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "none"})
	assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 0,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})

	// TTL policy counts & max seconds.
	assertGauge(t, rv.Gauges, access.MetricTokenTTLPolicyCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "organization"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLPolicyCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "team"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLPolicyCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "audit"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLPolicyCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: "user"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLPolicyCount, "org-synth-1", 1,
		telemetry.Attribute{Key: access.AttrTokenType, Value: telemetry.ValueUnknown})

	assertGauge(t, rv.Gauges, access.MetricTokenTTLMaxSeconds, "org-synth-1", float64(30*24*3600),
		telemetry.Attribute{Key: access.AttrTokenType, Value: "organization"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLMaxSeconds, "org-synth-1", float64(7*24*3600),
		telemetry.Attribute{Key: access.AttrTokenType, Value: "team"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLMaxSeconds, "org-synth-1", float64(90*24*3600),
		telemetry.Attribute{Key: access.AttrTokenType, Value: "audit"})
	assertGauge(t, rv.Gauges, access.MetricTokenTTLMaxSeconds, "org-synth-1", 60,
		telemetry.Attribute{Key: access.AttrTokenType, Value: telemetry.ValueUnknown})
	// Null max-ttl-ms on "user" policy must NOT fabricate 0s on MetricTokenTTLMaxSeconds.
	for _, g := range rv.Gauges {
		if g.Instrument == access.MetricTokenTTLMaxSeconds &&
			slices.Contains(g.Attributes, telemetry.Attribute{Key: access.AttrTokenType, Value: "user"}) {
			t.Fatalf("unexpected MetricTokenTTLMaxSeconds for nil max-ttl-ms: %+v", g)
		}
	}
}

// A 404 on the organisation token read is ambiguous (no token, or not
// authorised): coverage stays healthy but no organisation count is emitted.
func TestOrganizationToken404KeepsCoverageAndEmitsNoCount(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{
		{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
	}
	srv.orgTokenPages = [][]syntheticToken{
		{{ID: "ttok-1", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(48 * time.Hour).Format(time.RFC3339))}},
	}
	srv.orgTokenStatus = http.StatusNotFound

	ts := httptest.NewServer(srv)
	defer ts.Close()

	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{
		Writer:                   store,
		Clock:                    clk.Now,
		CollectOrganizationToken: true,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.OrgTokenDenied || summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("404 must keep coverage healthy: denied=%v coverage=%q", summary.OrgTokenDenied, summary.Coverage)
	}
	if summary.OrgTokensByBand != nil {
		t.Fatalf("OrgTokensByBand = %v, want nil (unknown)", summary.OrgTokensByBand)
	}

	rv := store.ReadAt(now)
	assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoverageHealthy, 1)
	// Team tokens are still collected.
	assertGauge(t, rv.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
		telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
	for _, g := range rv.Gauges {
		if g.Instrument == access.MetricTypedTokenCount {
			t.Fatalf("typed token count emitted for an unknown organisation token: %+v", g)
		}
	}
}

func TestExtendedTokenEndpoints403And404CleanDegradation(t *testing.T) {
	for _, code := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(fmt.Sprintf("status_%d", code), func(t *testing.T) {
			now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
			clk := scheduler.NewFakeClock(now)

			srv := newSyntheticAccessServer()
			srv.teams = []syntheticTeam{
				{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)},
			}
			srv.orgTokenPages = [][]syntheticToken{
				{{ID: "ttok-1", TeamID: "team-a", HasExpiredAt: true, ExpiredAt: strPtr(now.Add(48 * time.Hour).Format(time.RFC3339))}},
			}
			srv.ttlPoliciesStatus = code
			// A 404 on the organisation token read means "no token" and is
			// covered by TestOrganizationToken404MeansNoToken; denial is 403.
			srv.orgTokenStatus = http.StatusForbidden
			srv.agentPoolsStatus = code

			ts := httptest.NewServer(srv)
			defer ts.Close()

			_, store := newExtendedStore(t, clk)
			coll, err := access.NewCollector(access.Config{
				Writer:                   store,
				Clock:                    clk.Now,
				CollectTokenTTLPolicies:  true,
				CollectOrganizationToken: true,
				CollectAgentTokens:       true,
			})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
			client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

			summary, err := coll.Collect(context.Background(), org, client)
			if err != nil {
				t.Fatalf("Collect should not fail when extended endpoints return %d: %v", code, err)
			}
			if !summary.TokenTTLPoliciesDenied || !summary.OrgTokenDenied || !summary.AgentTokensDenied || summary.Coverage != snapshot.CoveragePartial {
				t.Fatalf("unexpected degradation summary: %+v", summary)
			}

			rv := store.ReadAt(now)
			// Team tokens still collected!
			assertGauge(t, rv.Gauges, telemetry.MetricTokenCount, "org-synth-1", 1,
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "0-7d"})
			assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)

			// No fabricated zeros for denied extended instruments.
			for _, g := range rv.Gauges {
				switch g.Instrument {
				case access.MetricTypedTokenCount, access.MetricTokenTTLPolicyCount, access.MetricTokenTTLMaxSeconds:
					t.Fatalf("fabricated metric %s when endpoint returned %d: %+v", g.Instrument, code, g)
				}
			}
		})
	}

	// Partial agent-pool token denial: pool-1 accessible, pool-2 returns 403 -> CoveragePartial + visible agent tokens counted.
	t.Run("partial_agent_pool_denial", func(t *testing.T) {
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		clk := scheduler.NewFakeClock(now)
		srv := newSyntheticAccessServer()
		srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(1), AllowMemberTokenManagement: boolPtr(true)}}
		srv.agentPoolPages = [][]syntheticAgentPool{{{ID: "apool-ok"}, {ID: "apool-denied"}}}
		srv.agentTokenPagesByPool["apool-ok"] = [][]syntheticToken{{{ID: "atok-ok", HasExpiredAt: true, ExpiredAt: nil}}}
		srv.agentPoolTokensStatus["apool-denied"] = http.StatusForbidden

		ts := httptest.NewServer(srv)
		defer ts.Close()
		_, store := newExtendedStore(t, clk)
		coll, _ := access.NewCollector(access.Config{Writer: store, Clock: clk.Now, CollectAgentTokens: true})
		org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
		client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

		summary, err := coll.Collect(context.Background(), org, client)
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial || summary.AccessibleAgentTokenPools != 1 || summary.InaccessibleAgentTokenPools != 1 {
			t.Fatalf("unexpected partial pool summary: %+v", summary)
		}
		rv := store.ReadAt(now)
		assertGauge(t, rv.Gauges, access.MetricTypedTokenCount, "org-synth-1", 1,
			telemetry.Attribute{Key: access.AttrTokenType, Value: "agent"},
			telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "none"})
	})
}

func TestExtendedTokenCanaryPrivacyExclusions(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)

	canaries := []string{
		"CANARY_ORG_TOKEN_SECRET_VALUE",
		"CANARY_ORG_TOKEN_DESC",
		"CANARY_AGENT_TOKEN_SECRET_VALUE",
		"CANARY_AGENT_TOKEN_DESC",
		"CANARY_AGENT_POOL_NAME",
		"canary-creator@example.invalid",
		"CANARY_CREATOR_USERNAME",
		"user-canary-creator-99",
		"CANARY_TTL_UPSTREAM_ERR_TEXT",
	}

	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(1), AllowMemberTokenManagement: boolPtr(true)}}
	srv.ttlPolicies = []syntheticTTLPolicy{{ID: "ttl-1", TokenType: "organization", MaxTTLMs: int64Ptr(86400000)}}
	srv.orgAuthToken = &syntheticToken{
		ID:           "orgtok-canary",
		TokenValue:   canaries[0],
		Description:  canaries[1],
		CreatedByID:  canaries[7],
		HasExpiredAt: true,
		ExpiredAt:    strPtr(now.Add(48 * time.Hour).Format(time.RFC3339)),
		ExtraAttributes: map[string]any{
			"created-by-email": canaries[5],
			"username":         canaries[6],
		},
	}
	srv.agentPoolPages = [][]syntheticAgentPool{{{ID: "apool-canary", Name: canaries[4]}}}
	srv.agentTokenPagesByPool["apool-canary"] = [][]syntheticToken{{
		{
			ID:           "atok-canary",
			TokenValue:   canaries[2],
			Description:  canaries[3],
			CreatedByID:  canaries[7],
			HasExpiredAt: true,
			ExpiredAt:    nil,
			ExtraAttributes: map[string]any{
				"email":    canaries[5],
				"username": canaries[6],
			},
		},
	}}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	cat, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{
		Writer:                   store,
		Catalogue:                cat,
		Clock:                    clk.Now,
		CollectTokenTTLPolicies:  true,
		CollectOrganizationToken: true,
		CollectAgentTokens:       true,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	summary, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	assertNoCanaries(t, fmt.Sprintf("%+v", summary), canaries)

	rv := store.ReadAt(now)
	for _, g := range rv.Gauges {
		if err := cat.ValidateObservation(g); err != nil {
			t.Fatalf("observation failed catalogue validation: %v", err)
		}
		for _, a := range g.AllAttributes() {
			if telemetry.IsForbiddenAttributeKey(a.Key) {
				t.Fatalf("forbidden attribute %q on %s", a.Key, g.Instrument)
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

	// Verify 500 error body with canary is scrubbed when all enabled surfaces fail.
	srv.setTeamsListStatus(http.StatusForbidden)
	srv.setTeamTokensStatus(http.StatusForbidden)
	srv.mu.Lock()
	srv.ttlPoliciesStatus = http.StatusInternalServerError
	srv.orgTokenStatus = http.StatusForbidden
	srv.agentPoolsStatus = http.StatusForbidden
	srv.errorDetail = canaries[8]
	srv.mu.Unlock()

	t2 := now.Add(time.Hour)
	clk.Set(t2)
	_, err = coll.Collect(context.Background(), org, client)
	if err == nil {
		t.Fatal("expected error when all enabled surfaces failed/denied")
	}
	assertNoCanaries(t, err.Error(), canaries)
	for _, ps := range store.ReadAt(t2).Partitions {
		assertNoCanaries(t, ps.LastError, canaries)
	}
}

func runTaskAttrs(enabled bool, global *bool, enforcement string) map[string]any {
	attrs := map[string]any{
		"enabled":     enabled,
		"name":        "canary-task-name",
		"description": "canary-task-description",
		"url":         "https://canary-task.example.invalid/hook",
		"hmac-key":    "canary-hmac-key",
	}
	if global != nil {
		attrs["global-configuration"] = map[string]any{
			"enabled":           *global,
			"stages":            []string{"pre-plan", "post-plan"},
			"enforcement-level": enforcement,
		}
	}
	return attrs
}

func collectPosture(t *testing.T, srv *syntheticAccessServer) (access.OrgAccessSummary, *snapshot.Store, time.Time, error) {
	t.Helper()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	summary, err := coll.Collect(context.Background(), org, client)
	return summary, store, now, err
}

func countInstrument(rv *snapshot.ReadView, instrument string) int {
	n := 0
	for _, g := range rv.Gauges {
		if g.Instrument == instrument {
			n++
		}
	}
	return n
}

func TestOrganizationMembershipAndRunTaskPosture(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
	srv.membershipCounts = map[string]any{"total": 14, "active": 11, "invited": 2}
	yes, no := boolPtr(true), boolPtr(false)
	srv.tasks = []syntheticRunTask{
		{ID: "task-1", Attributes: runTaskAttrs(true, nil, "")},
		{ID: "task-2", Attributes: runTaskAttrs(true, nil, "")},
		{ID: "task-3", Attributes: runTaskAttrs(false, no, "mandatory")},
		{ID: "task-4", Attributes: runTaskAttrs(true, yes, "mandatory")},
		{ID: "task-5", Attributes: runTaskAttrs(true, yes, "advisory")},
		{ID: "task-6", Attributes: runTaskAttrs(false, yes, "advisory")},
		{ID: "task-7", Attributes: runTaskAttrs(true, yes, "surprise-level")},
	}

	summary, store, now, err := collectPosture(t, srv)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %v, want healthy: %+v", summary.Coverage, summary)
	}
	rv := store.ReadAt(now)

	status := func(v string) telemetry.Attribute { return telemetry.Attribute{Key: telemetry.AttrStatus, Value: v} }
	assertGauge(t, rv.Gauges, access.MetricOrganizationMembershipCount, "org-synth-1", 11, status("active"))
	assertGauge(t, rv.Gauges, access.MetricOrganizationMembershipCount, "org-synth-1", 2, status("invited"))
	assertGauge(t, rv.Gauges, access.MetricOrganizationMembershipCount, "org-synth-1", 1, status("unknown"))
	if n := countInstrument(rv, access.MetricOrganizationMembershipCount); n != 3 {
		t.Fatalf("membership series = %d, want 3 (active, invited, unknown remainder; total is derived, never emitted)", n)
	}

	task := func(enabled, global, enf string, want float64) {
		t.Helper()
		assertGauge(t, rv.Gauges, access.MetricRunTaskCount, "org-synth-1", want,
			telemetry.Attribute{Key: access.AttrRunTaskEnabled, Value: enabled},
			telemetry.Attribute{Key: access.AttrRunTaskGlobal, Value: global},
			telemetry.Attribute{Key: access.AttrRunTaskEnforcement, Value: enf})
	}
	task("true", "false", "none", 2)
	task("false", "false", "none", 1)
	task("true", "true", "mandatory", 1)
	task("false", "true", "mandatory", 0)
	task("true", "true", "advisory", 1)
	task("false", "true", "advisory", 1)
	task("true", "true", "unknown", 1)
	// 6 zero-filled valid combinations plus the one unexpected enforcement level.
	if n := countInstrument(rv, access.MetricRunTaskCount); n != 7 {
		t.Fatalf("run task series = %d, want 7", n)
	}

	if q := srv.membershipQueries; len(q) != 1 {
		t.Fatalf("membership queries = %v, want exactly one request", q)
	} else if v, _ := url.ParseQuery(q[0]); v.Get("page[size]") != "1" || v.Has("include") {
		t.Fatalf("membership query = %q, want page[size]=1 and no include", q[0])
	}
	for _, q := range srv.membershipQueries {
		if strings.Contains(q, "include") {
			t.Fatalf("membership read must never include=user: %q", q)
		}
	}

	// Task names, descriptions, URLs, HMAC keys and member emails never surface.
	blob := fmt.Sprintf("%+v %+v", summary, rv.Gauges)
	assertNoCanaries(t, blob, []string{"canary-task-name", "canary-task-description", "canary-task.example", "canary-hmac-key", "canary-member"})
}

func TestOrganizationMembershipAndRunTaskDenialIsPartialPerRead(t *testing.T) {
	for _, code := range []int{http.StatusForbidden, http.StatusNotFound} {
		t.Run(fmt.Sprintf("memberships_%d", code), func(t *testing.T) {
			srv := newSyntheticAccessServer()
			srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
			srv.membershipsStatus = code
			srv.tasks = []syntheticRunTask{{ID: "task-1", Attributes: runTaskAttrs(true, nil, "")}}
			summary, store, now, err := collectPosture(t, srv)
			if err != nil {
				t.Fatalf("Collect must not fail on %d: %v", code, err)
			}
			if summary.Coverage != snapshot.CoveragePartial || !summary.MembershipsDenied || summary.RunTasksDenied {
				t.Fatalf("unexpected summary: %+v", summary)
			}
			rv := store.ReadAt(now)
			if n := countInstrument(rv, access.MetricOrganizationMembershipCount); n != 0 {
				t.Fatalf("fabricated %d membership series for a %d read", n, code)
			}
			assertGauge(t, rv.Gauges, access.MetricRunTaskCount, "org-synth-1", 1,
				telemetry.Attribute{Key: access.AttrRunTaskEnabled, Value: "true"},
				telemetry.Attribute{Key: access.AttrRunTaskGlobal, Value: "false"})
			assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
		})
		t.Run(fmt.Sprintf("tasks_%d", code), func(t *testing.T) {
			srv := newSyntheticAccessServer()
			srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
			srv.membershipCounts = map[string]any{"total": 3, "active": 3, "invited": 0}
			srv.tasksStatus = code
			summary, store, now, err := collectPosture(t, srv)
			if err != nil {
				t.Fatalf("Collect must not fail on %d: %v", code, err)
			}
			if summary.Coverage != snapshot.CoveragePartial || !summary.RunTasksDenied || summary.MembershipsDenied {
				t.Fatalf("unexpected summary: %+v", summary)
			}
			rv := store.ReadAt(now)
			if n := countInstrument(rv, access.MetricRunTaskCount); n != 0 {
				t.Fatalf("fabricated %d run task series for a %d read", n, code)
			}
			assertGauge(t, rv.Gauges, access.MetricOrganizationMembershipCount, "org-synth-1", 3,
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "active"})
		})
	}
}

func TestMembershipStatusCountsMissingIsPartialNotZero(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
	srv.membershipCounts = nil
	summary, store, now, err := collectPosture(t, srv)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("coverage = %v, want partial", summary.Coverage)
	}
	if n := countInstrument(store.ReadAt(now), access.MetricOrganizationMembershipCount); n != 0 {
		t.Fatalf("fabricated %d membership series without status-counts", n)
	}
}

func TestOrganizationMembershipSkippedWithoutCanManageUsers(t *testing.T) {
	cases := map[string]any{"false": false, "missing": nil}
	for name, perm := range cases {
		t.Run(name, func(t *testing.T) {
			srv := newSyntheticAccessServer()
			srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
			// Without the permission the real API lists only the caller.
			srv.membershipCounts = map[string]any{"total": 1, "active": 1, "invited": 0}
			srv.canManageUsers = perm
			srv.tasks = []syntheticRunTask{{ID: "task-1", Attributes: runTaskAttrs(true, nil, "")}}
			summary, store, now, err := collectPosture(t, srv)
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if len(srv.membershipQueries) != 0 {
				t.Fatalf("membership endpoint called without can-manage-users: %v", srv.membershipQueries)
			}
			if summary.Coverage != snapshot.CoveragePartial || !summary.MembershipsDenied || summary.RunTasksDenied {
				t.Fatalf("unexpected summary: %+v", summary)
			}
			rv := store.ReadAt(now)
			if n := countInstrument(rv, access.MetricOrganizationMembershipCount); n != 0 {
				t.Fatalf("published %d membership series without can-manage-users", n)
			}
			assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
		})
	}
}

type fakeInventory map[string]inventory.OrgInventory

func (f fakeInventory) Snapshot(name string) (inventory.OrgInventory, bool) {
	s, ok := f[name]
	return s, ok
}

func inventoryWithProjects(ids ...string) fakeInventory {
	projects := make(map[string]inventory.ProjectRecord, len(ids))
	for _, id := range ids {
		projects[id] = inventory.ProjectRecord{ID: id, Name: "canary-project-name-" + id}
	}
	return fakeInventory{"synth-org": {OrganizationName: "synth-org", OrganizationID: "org-synth-1", Projects: projects}}
}

func collectProjectTeamAccess(t *testing.T, srv *syntheticAccessServer, inv inventory.Provider, enabled bool, pageSize int) (access.OrgAccessSummary, *snapshot.ReadView, error) {
	t.Helper()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	_, store := newExtendedStore(t, clk)
	coll, err := access.NewCollector(access.Config{
		Writer:                   store,
		Clock:                    clk.Now,
		Inventory:                inv,
		PageSize:                 pageSize,
		CollectProjectTeamAccess: enabled,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-1", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	summary, err := coll.Collect(context.Background(), org, client)
	return summary, store.ReadAt(now), err
}

func projectAccessGauge(t *testing.T, rv *snapshot.ReadView, scope telemetry.Scope, projectID, level string) (float64, bool) {
	t.Helper()
	for _, g := range rv.Gauges {
		if g.Instrument != access.MetricProjectTeamAccessCount || g.Scope != scope || g.ProjectID != projectID {
			continue
		}
		for _, a := range g.Attributes {
			if a.Key == access.AttrAccess && a.Value == level {
				return g.Value, true
			}
		}
	}
	return 0, false
}

func wantProjectAccess(t *testing.T, rv *snapshot.ReadView, scope telemetry.Scope, projectID string, want map[string]float64) {
	t.Helper()
	for _, level := range access.ProjectTeamAccessLevels {
		got, ok := projectAccessGauge(t, rv, scope, projectID, level)
		w, wantOK := want[level]
		if ok != wantOK || got != w {
			t.Errorf("%s %q access=%s: got (%v, present=%v), want (%v, present=%v)", scope, projectID, level, got, ok, w, wantOK)
		}
	}
}

func TestProjectTeamAccessAggregatesAcrossProjects(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.teams = []syntheticTeam{{ID: "team-a", Visibility: "organization", UsersCount: intPtr(2), AllowMemberTokenManagement: boolPtr(true)}}
	srv.projectAccess = map[string][]string{
		"prj-a": {"read", "admin", "admin", "custom"},
		"prj-b": {"read", "write", "write", "surprise-level"},
	}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects("prj-a", "prj-b"), true, 0)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %v, want healthy: %+v", summary.Coverage, summary)
	}
	wantProjectAccess(t, rv, telemetry.ScopeProject, "prj-a", map[string]float64{"read": 1, "write": 0, "maintain": 0, "admin": 2, "custom": 1})
	wantProjectAccess(t, rv, telemetry.ScopeProject, "prj-b", map[string]float64{"read": 1, "write": 2, "maintain": 0, "admin": 0, "custom": 0, "unknown": 1})
	wantProjectAccess(t, rv, telemetry.ScopeOrganization, "", map[string]float64{"read": 2, "write": 2, "maintain": 0, "admin": 2, "custom": 1, "unknown": 1})

	if len(srv.teamProjectQueries) != 2 {
		t.Fatalf("team-projects requests = %v, want one per project", srv.teamProjectQueries)
	}
	seen := map[string]bool{}
	for _, q := range srv.teamProjectQueries {
		v, _ := url.ParseQuery(q)
		seen[v.Get("filter[project][id]")] = true
		if v.Has("include") {
			t.Fatalf("team-projects query must not include relations: %q", q)
		}
	}
	if !seen["prj-a"] || !seen["prj-b"] {
		t.Fatalf("filter[project][id] values = %v", seen)
	}
	blob := fmt.Sprintf("%+v %+v", summary, rv.Gauges)
	assertNoCanaries(t, blob, []string{"canary-project-settings", "canary-project-name", "team-canary-id"})
}

func TestProjectTeamAccessPaginates(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.projectAccess = map[string][]string{"prj-a": {"read", "read", "write", "admin", "maintain"}}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects("prj-a"), true, 2)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(srv.teamProjectQueries) != 3 {
		t.Fatalf("team-projects requests = %v, want 3 pages", srv.teamProjectQueries)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %v, want healthy", summary.Coverage)
	}
	want := map[string]float64{"read": 2, "write": 1, "maintain": 1, "admin": 1, "custom": 0}
	wantProjectAccess(t, rv, telemetry.ScopeProject, "prj-a", want)
	wantProjectAccess(t, rv, telemetry.ScopeOrganization, "", want)
}

func TestProjectTeamAccessDeniedIsPartialWithNoSeries(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.projectAccess = map[string][]string{"prj-a": {"read"}, "prj-b": {"admin"}}
	srv.projectAccessStatus = map[string]int{"prj-a": http.StatusForbidden, "prj-b": http.StatusForbidden}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects("prj-a", "prj-b"), true, 0)
	if err != nil {
		t.Fatalf("Collect must not fail on 403: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial || !summary.ProjectTeamAccessDenied {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if n := countInstrument(rv, access.MetricProjectTeamAccessCount); n != 0 {
		t.Fatalf("fabricated %d project team access series for a denied read", n)
	}
	if len(srv.teamProjectQueries) != 1 {
		t.Fatalf("a 403 must stop the fan-out, got %d requests: %v", len(srv.teamProjectQueries), srv.teamProjectQueries)
	}
	assertCollectionStatus(t, rv.Gauges, "org-synth-1", "tokens", snapshot.CoveragePartial, 1)
}

func TestProjectTeamAccessHiddenProjectKeepsOthersButNoOrgTotal(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.projectAccess = map[string][]string{"prj-a": {"read"}, "prj-b": {"admin"}}
	srv.projectAccessStatus = map[string]int{"prj-a": http.StatusNotFound}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects("prj-a", "prj-b"), true, 0)
	if err != nil {
		t.Fatalf("Collect must not fail on 404: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial || !summary.ProjectTeamAccessDenied {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	wantProjectAccess(t, rv, telemetry.ScopeProject, "prj-a", nil)
	wantProjectAccess(t, rv, telemetry.ScopeProject, "prj-b", map[string]float64{"read": 0, "write": 0, "maintain": 0, "admin": 1, "custom": 0})
	// An organisation total over a subset of projects would read as complete.
	wantProjectAccess(t, rv, telemetry.ScopeOrganization, "", nil)
}

func TestProjectTeamAccessWithoutProjectInventoryIsPartialAndMakesNoRequests(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.projectAccess = map[string][]string{"prj-a": {"read"}}
	summary, rv, err := collectProjectTeamAccess(t, srv, nil, true, 0)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("coverage = %v, want partial without a project list", summary.Coverage)
	}
	if len(srv.teamProjectQueries) != 0 || countInstrument(rv, access.MetricProjectTeamAccessCount) != 0 {
		t.Fatalf("no project list must mean no requests and no series: %v", srv.teamProjectQueries)
	}
}

func TestProjectTeamAccessCapsFanOutAtProjectLimit(t *testing.T) {
	srv := newSyntheticAccessServer()
	ids := make([]string, 0, access.ProjectTeamAccessProjectLimit+5)
	srv.projectAccess = map[string][]string{}
	for i := range access.ProjectTeamAccessProjectLimit + 5 {
		id := fmt.Sprintf("prj-%03d", i)
		ids = append(ids, id)
		srv.projectAccess[id] = []string{"read"}
	}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects(ids...), true, 0)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(srv.teamProjectQueries) != access.ProjectTeamAccessProjectLimit {
		t.Fatalf("requests = %d, want the limit %d", len(srv.teamProjectQueries), access.ProjectTeamAccessProjectLimit)
	}
	if summary.Coverage != snapshot.CoveragePartial {
		t.Fatalf("coverage = %v, want partial when projects are excluded", summary.Coverage)
	}
	wantProjectAccess(t, rv, telemetry.ScopeOrganization, "", nil)
}

func TestProjectTeamAccessFlagOffMakesNoRequests(t *testing.T) {
	srv := newSyntheticAccessServer()
	srv.projectAccess = map[string][]string{"prj-a": {"read"}}
	summary, rv, err := collectProjectTeamAccess(t, srv, inventoryWithProjects("prj-a"), false, 0)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(srv.teamProjectQueries) != 0 {
		t.Fatalf("team-projects requested with the flag off: %v", srv.teamProjectQueries)
	}
	if countInstrument(rv, access.MetricProjectTeamAccessCount) != 0 {
		t.Fatal("project team access series published with the flag off")
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("flag off must not degrade coverage: %v", summary.Coverage)
	}
}
