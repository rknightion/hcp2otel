package registry_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type stubInventory struct {
	mu        sync.RWMutex
	snapshots map[string]inventory.OrgInventory
}

func (s *stubInventory) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	inv, ok := s.snapshots[orgName]
	if !ok {
		return inventory.OrgInventory{}, false
	}
	return inv.Clone(), true
}

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "test-registry-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-registry-token"),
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

func newExtendedStore(t *testing.T, clk *scheduler.FakeClock) (*snapshot.Store, *telemetry.Catalogue) {
	t.Helper()
	cat, err := telemetry.DefaultCatalogue().WithExtra(registry.ExtraInstruments()...)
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
	return store, cat
}

func writeJSONAPIPage(w http.ResponseWriter, items []map[string]any, nextURL *string, currentPage, pageSize int, nextPage *int) {
	w.Header().Set("Content-Type", "application/vnd.api+json")
	doc := map[string]any{
		"data": items,
		"links": map[string]any{
			"next": nextURL,
		},
		"meta": map[string]any{
			"pagination": map[string]any{
				"current-page": currentPage,
				"page-size":    pageSize,
				"next-page":    nextPage,
			},
		},
	}
	_ = json.NewEncoder(w).Encode(doc)
}

func TestExtraInstrumentsCatalogueAndSeriesBudget(t *testing.T) {
	extra := registry.ExtraInstruments()
	if len(extra) != 7 {
		t.Fatalf("len(ExtraInstruments) = %d, want 7", len(extra))
	}
	cat, err := telemetry.DefaultCatalogue().WithExtra(extra...)
	if err != nil {
		t.Fatalf("DefaultCatalogue().WithExtra(ExtraInstruments()) failed: %v", err)
	}

	// The default budget includes module usage and excludes the opt-in registry instruments.
	defProfile := telemetry.DefaultBudgetProfile()
	defProfile.ProjectsPerOrg, defProfile.ModulePairLimit = 2, 3
	defReport, err := cat.EstimateSeries(defProfile)
	if err != nil {
		t.Fatalf("EstimateSeries(default): %v", err)
	}
	var usage, latest, adoption int
	for _, b := range defReport.Instruments {
		switch b.Instrument {
		case registry.MetricModuleWorkspaceCount:
			usage = b.TotalSeries
		case registry.MetricModuleLatestVersionInfo:
			latest = b.TotalSeries
		case registry.MetricModuleAdoptionCount:
			adoption = b.TotalSeries
		case registry.MetricRegistryCount, registry.MetricDependencyCount, registry.MetricDependencyOutdatedCount, registry.MetricVersionCount:
			t.Fatalf("opt-in registry instrument %s included by default", b.Instrument)
		}
	}
	if latest != 4 || usage != 4*3*4*5 || adoption != 4*3*3 {
		t.Fatalf("expected one shared cap per module/version pair, got latest=%d usage=%d adoption=%d", latest, usage, adoption)
	}
	optIn := defProfile
	optIn.IncludeOptIn = true
	optInReport, err := cat.EstimateSeries(optIn)
	if err != nil {
		t.Fatalf("EstimateSeries(opt-in): %v", err)
	}
	if optInReport.TotalSeries <= defReport.TotalSeries {
		t.Fatalf("expected opt-in series (%d) > default series (%d)", optInReport.TotalSeries, defReport.TotalSeries)
	}

	// Ensure default catalogue remains unmodified.
	if _, ok := telemetry.DefaultCatalogue().Lookup(registry.MetricDependencyCount); ok {
		t.Fatal("DefaultCatalogue was mutated")
	}
}

func TestCollectPrivatePublicPrereleasesUnavailableRepeatedAndLabelHygiene(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	const (
		canaryVCSURL      = "https://vcs.example/org/mod"
		canaryModulePath  = "app.terraform.io/org/vpc/aws"
		canaryPublicMod   = "terraform-aws-modules/eks/aws"
		canaryProviderURL = "registry.terraform.io/hashicorp/aws"
		canaryPrivateProv = "app.terraform.io/org/internal"
	)

	// Paginated fake upstream serving private registry and Explorer module/provider rows.
	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page[number]")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org/registry-modules":
			if page == "" || page == "1" {
				next := fmt.Sprintf("%s%s?page%%5Bnumber%%5D=2", ts.URL, r.URL.Path)
				nextNum := 2
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "mod-priv-vpc",
						"type": "registry-modules",
						"attributes": map[string]any{
							"name":          "vpc",
							"namespace":     "org",
							"provider":      "aws",
							"registry-name": "private",
							"status":        "setup_complete",
							"version-statuses": []map[string]any{
								{"version": "1.0.0", "status": "ok"},
								{"version": "1.5.0", "status": "ok"},
								// Newer prerelease MUST NOT make 1.5.0 look outdated!
								{"version": "2.0.0-beta.1", "status": "ok"},
							},
						},
					},
					{
						"id":   "mod-priv-only-pre",
						"type": "registry-modules",
						"attributes": map[string]any{
							"name":          "only-pre",
							"namespace":     "org",
							"provider":      "aws",
							"registry-name": "private",
							"status":        "setup_complete",
							"version-statuses": []map[string]any{
								// Only prerelease or failed -> NO comparable latest stable version.
								{"version": "0.1.0-alpha.1", "status": "ok"},
								{"version": "0.2.0", "status": "setup_failed"},
							},
						},
					},
				}, &next, 1, 2, &nextNum)
				return
			}
			// Page 2 includes a duplicate of mod-priv-vpc plus one imported public module.
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "mod-priv-vpc",
					"type": "registry-modules",
					"attributes": map[string]any{
						"name":          "vpc",
						"namespace":     "org",
						"provider":      "aws",
						"registry-name": "private",
						"status":        "setup_complete",
						"version-statuses": []map[string]any{
							{"version": "1.5.0", "status": "ok"},
						},
					},
				},
				{
					"id":   "mod-pub-eks",
					"type": "registry-modules",
					"attributes": map[string]any{
						"name":          "eks",
						"namespace":     "terraform-aws-modules",
						"provider":      "aws",
						"registry-name": "public",
						"status":        "setup_complete",
						"version-statuses": []map[string]any{
							{"version": "20.1.0", "status": "ok"},
						},
					},
				},
			}, nil, 2, 2, nil)

		case "/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "prov-priv-1",
					"type": "registry-providers",
					"attributes": map[string]any{
						"name":          "internal",
						"namespace":     "org",
						"registry-name": "private",
						"version-statuses": []map[string]any{
							{"version": "1.2.0", "status": "ok"},
						},
					},
				},
				{
					"id":   "prov-pub-1",
					"type": "registry-providers",
					"attributes": map[string]any{
						"name":          "aws",
						"namespace":     "hashicorp",
						"registry-name": "public",
					},
				},
			}, nil, 1, 20, nil)

		case "/api/v2/organizations/example-org/explorer":
			switch r.URL.Query().Get("type") {
			case "modules":
				if page == "" || page == "1" {
					next := fmt.Sprintf("%s%s?type=modules&page%%5Bnumber%%5D=2", ts.URL, r.URL.Path)
					nextNum := 2
					writeJSONAPIPage(w, []map[string]any{
						{
							"id":   "exp-mod-1",
							"type": "explorer-results",
							"attributes": map[string]any{
								"name":            "vpc",
								"source":          canaryModulePath,
								"version":         "1.5.0", // matches latest stable despite 2.0.0-beta.1 in registry
								"workspace-count": 2,
								// Repeated ws-1 in CSV and relationship must deduplicate to 1 (ws-1 + ws-2 = 2).
								"workspaces": "ws-1, ws-1, ws-2",
							},
						},
						{
							"id":   "exp-mod-2",
							"type": "explorer-results",
							"attributes": map[string]any{
								"name":       "vpc",
								"source":     canaryModulePath + "//modules/subnet",
								"version":    "1.0.0", // outdated (< 1.5.0)
								"workspaces": "ws-3",
							},
						},
						{
							"id":   "exp-mod-3",
							"type": "explorer-results",
							"attributes": map[string]any{
								"name":       "vpc",
								"source":     canaryModulePath,
								"version":    "2.0.0-beta.1", // prerelease -> NOT outdated
								"workspaces": "ws-4",
							},
						},
					}, &next, 1, 3, &nextNum)
					return
				}
				// Page 2 repeats exp-mod-1 (ws-1) to verify cross-page deduplication, plus public, VCS, and unavailable entries.
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-mod-1-dup",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "vpc",
							"source":     canaryModulePath,
							"version":    "1.5.0",
							"workspaces": "ws-1",
						},
					},
					{
						"id":   "exp-mod-4",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "eks",
							"source":     canaryPublicMod,
							"version":    "19.0.0", // public outdated (< 20.1.0)
							"workspaces": "ws-1, ws-2",
						},
					},
					{
						"id":   "exp-mod-5",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "only-pre",
							"source":     "app.terraform.io/org/only-pre/aws",
							"version":    "0.1.0", // private registry has no stable "ok" version -> unavailable
							"workspaces": "ws-5",
						},
					},
					{
						"id":   "exp-mod-6",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "vcs-mod",
							"source":     canaryVCSURL,
							"version":    "", // unavailable
							"workspaces": "ws-6",
						},
					},
					{
						"id":   "exp-mod-7",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "unpinned-public",
							"source":     "hashicorp/consul/aws",
							"version":    "~> 0.11.0", // non-semver constraint -> unknown
							"workspaces": "ws-7",
						},
					},
				}, nil, 2, 5, nil)

			case "providers":
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-prov-1",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":            "internal",
							"source":          canaryPrivateProv,
							"version":         "1.1.0", // outdated (< 1.2.0)
							"workspace_count": 2,
						},
					},
					{
						"id":   "exp-prov-1-dup",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":            "internal",
							"source":          canaryPrivateProv,
							"version":         "1.1.0",
							"workspace_count": 2, // duplicate row -> must stay 2!
						},
					},
					{
						"id":   "exp-prov-2",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "aws",
							"source":     canaryProviderURL,
							"version":    "5.80.0", // public provider with no latest version -> unavailable (NOT outdated!)
							"workspaces": "ws-1, ws-2",
						},
					},
					{
						"id":   "exp-prov-3",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "random",
							"source":     "hashicorp/random",
							"version":    "3.6.0-rc.1", // prerelease
							"workspaces": "ws-3",
						},
					},
				}, nil, 1, 20, nil)
			}

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	inv := &stubInventory{
		snapshots: map[string]inventory.OrgInventory{
			"example-org": {
				OrganizationName: "example-org",
				OrganizationID:   "org-example-01",
				Host:             "127.0.0.1",
				CollectedAt:      start,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", TerraformVersion: "1.9.8"},
					"ws-2": {ID: "ws-2", TerraformVersion: "1.9.8"},
					"ws-3": {ID: "ws-3", TerraformVersion: "1.8.5"},        // outdated
					"ws-4": {ID: "ws-4", TerraformVersion: "1.10.0-alpha"}, // prerelease (must NOT raise latest stable!)
					"ws-5": {ID: "ws-5", TerraformVersion: ""},             // unavailable
					"ws-6": {ID: "ws-6", TerraformVersion: "~> 1.9.0"},     // unknown
				},
			},
		},
	}

	coll, err := registry.NewCollector(registry.Config{
		Writer:    store,
		Catalogue: cat,
		Inventory: inv,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage = %q, want healthy", snap.Coverage)
	}

	// Verify Terraform versions: 2 current (1.9.8), 1 outdated (1.8.5), 1 prerelease (1.10.0-alpha), 1 unavailable (""), 1 unknown ("~> 1.9.0").
	if snap.TerraformVersions[registry.StatusCurrent] != 2 ||
		snap.TerraformVersions[registry.StatusOutdated] != 1 ||
		snap.TerraformVersions[registry.StatusPrerelease] != 1 ||
		snap.TerraformVersions[registry.StatusUnavailable] != 1 ||
		snap.TerraformVersions[registry.StatusUnknown] != 1 {
		t.Fatalf("unexpected TerraformVersions: %+v", snap.TerraformVersions)
	}

	// Verify Registry counts (deduplicated across pages): 2 private modules, 1 public module, 1 private provider, 1 public provider.
	if snap.RegistryModules[registry.SourcePrivate] != 2 || snap.RegistryModules[registry.SourcePublic] != 1 {
		t.Fatalf("unexpected RegistryModules: %+v", snap.RegistryModules)
	}
	if snap.RegistryProviders[registry.SourcePrivate] != 1 || snap.RegistryProviders[registry.SourcePublic] != 1 {
		t.Fatalf("unexpected RegistryProviders: %+v", snap.RegistryProviders)
	}

	// Verify Module adoption (deduplicated across ws-1 duplicates & page 2):
	// - private/current: 2 (ws-1, ws-2 at 1.5.0)
	// - private/outdated: 1 (ws-3 at 1.0.0)
	// - private/prerelease: 1 (ws-4 at 2.0.0-beta.1)
	// - private/unavailable: 1 (ws-5 at 0.1.0 where only prerelease/failed exist)
	// - public/outdated: 2 (ws-1, ws-2 at 19.0.0 < 20.1.0)
	// - public/unknown: 1 (ws-7 at "~> 0.11.0")
	// - unknown/unavailable: 1 (ws-6 VCS source with "")
	wantMod := map[registry.DependencyBucket]int{
		{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusCurrent}:     2,
		{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}:    1,
		{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusPrerelease}:  1,
		{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusUnavailable}: 1,
		{SourceType: registry.SourcePublic, VersionStatus: registry.StatusOutdated}:     2,
		{SourceType: registry.SourcePublic, VersionStatus: registry.StatusUnknown}:      1,
		{SourceType: registry.SourceUnknown, VersionStatus: registry.StatusUnavailable}: 1,
	}
	for k, wv := range wantMod {
		if snap.ModuleAdoption[k] != wv {
			t.Fatalf("ModuleAdoption[%+v] = %d, want %d (full=%+v)", k, snap.ModuleAdoption[k], wv, snap.ModuleAdoption)
		}
	}

	// Verify Provider adoption (deduplicated across duplicate rows):
	// - private/outdated: 2 (internal@1.1.0 < 1.2.0)
	// - public/unavailable: 2 (aws@5.80.0 with no latest version)
	// - public/prerelease: 1 (random@3.6.0-rc.1)
	wantProv := map[registry.DependencyBucket]int{
		{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}:   2,
		{SourceType: registry.SourcePublic, VersionStatus: registry.StatusUnavailable}: 2,
		{SourceType: registry.SourcePublic, VersionStatus: registry.StatusPrerelease}:  1,
	}
	for k, wv := range wantProv {
		if snap.ProviderAdoption[k] != wv {
			t.Fatalf("ProviderAdoption[%+v] = %d, want %d (full=%+v)", k, snap.ProviderAdoption[k], wv, snap.ProviderAdoption)
		}
	}

	// Verify Outdated counts include ONLY comparable versions where current < latestStable.
	if snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindTerraform, SourceType: registry.SourcePublic}] != 1 ||
		snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindModule, SourceType: registry.SourcePrivate}] != 1 ||
		snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindModule, SourceType: registry.SourcePublic}] != 2 ||
		snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindProvider, SourceType: registry.SourcePrivate}] != 2 ||
		snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindProvider, SourceType: registry.SourcePublic}] != 0 {
		t.Fatalf("unexpected OutdatedCounts: %+v", snap.OutdatedCounts)
	}

	// Canary hygiene check: inspect EVERY emitted gauge observation, OTLP attribute, and Prometheus label.
	rv := store.ReadAt(clk.Now())
	canaries := []string{
		canaryVCSURL,
		"vcs.example",
		canaryModulePath,
		"app.terraform.io",
		canaryPublicMod,
		"terraform-aws-modules",
		canaryProviderURL,
		"registry.terraform.io",
		canaryPrivateProv,
		"1.9.8", "1.8.5", "1.5.0", "1.0.0", "2.0.0-beta.1", "19.0.0", "5.80.0",
	}
	var seenRegistryGauges int
	for _, obs := range rv.Gauges {
		if strings.HasPrefix(obs.Instrument, "hcp.terraform.") {
			seenRegistryGauges++
		}
		for _, a := range obs.AllAttributes() {
			for _, canary := range canaries {
				if strings.Contains(a.Key, canary) || strings.Contains(a.Value, canary) {
					t.Fatalf("canary %q leaked into OTLP attribute %s=%q on %s", canary, a.Key, a.Value, obs.Instrument)
				}
			}
		}
		promLabels, err := obs.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels(%s): %v", obs.Instrument, err)
		}
		for _, a := range promLabels {
			for _, canary := range canaries {
				if strings.Contains(a.Key, canary) || strings.Contains(a.Value, canary) {
					t.Fatalf("canary %q leaked into Prometheus label %s=%q on %s", canary, a.Key, a.Value, obs.Instrument)
				}
			}
		}
	}
	if seenRegistryGauges == 0 {
		t.Fatal("expected emitted registry/version/dependency gauges")
	}
}

func TestExplorerAndRegistry403PartialAndDeniedAndEmpty200(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	var (
		regModStatus  atomic.Int32
		regProvStatus atomic.Int32
		expModStatus  atomic.Int32
		expProvStatus atomic.Int32
	)
	regModStatus.Store(http.StatusOK)
	regProvStatus.Store(http.StatusOK)
	expModStatus.Store(http.StatusForbidden)
	expProvStatus.Store(http.StatusForbidden)

	var hits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":   "example-org",
					"type": "organizations",
					"attributes": map[string]any{
						"external-id": "org-example-01",
					},
				},
			})
		case "/api/v2/organizations/example-org/registry-modules":
			st := int(regModStatus.Load())
			if st != http.StatusOK {
				w.WriteHeader(st)
				_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden"}]}`))
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/registry-providers":
			st := int(regProvStatus.Load())
			if st != http.StatusOK {
				w.WriteHeader(st)
				_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden"}]}`))
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			var st int
			if r.URL.Query().Get("type") == "modules" {
				st = int(expModStatus.Load())
			} else {
				st = int(expProvStatus.Load())
			}
			if st != http.StatusOK {
				w.WriteHeader(st)
				_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden"}]}`))
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	// Case 1: Registry 200 (valid empty) + Explorer 403 -> CoveragePartial, explicit zeros ONLY for registry, NO fabricated zeros for Explorer!
	storePartial, cat := newExtendedStore(t, clk)
	collPartial, err := registry.NewCollector(registry.Config{
		Writer:                    storePartial,
		Catalogue:                 cat,
		Clock:                     clk.Now,
		CapabilityRecheckInterval: 1 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewCollector(partial): %v", err)
	}
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	snap, err := collPartial.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(partial): %v", err)
	}
	if snap.Coverage != snapshot.CoveragePartial || !snap.ExplorerModulesDenied || !snap.ExplorerProvidersDenied {
		t.Fatalf("unexpected partial snapshot: %+v", snap)
	}
	rv := storePartial.ReadAt(clk.Now())
	var sawRegistry, sawDependency, sawOutdated bool
	for _, obs := range rv.Gauges {
		switch obs.Instrument {
		case registry.MetricRegistryCount:
			sawRegistry = true
			if obs.Value != 0 {
				t.Fatalf("expected valid empty registry.count=0, got %v", obs.Value)
			}
		case registry.MetricDependencyCount:
			sawDependency = true
		case registry.MetricDependencyOutdatedCount:
			sawOutdated = true
		}
	}
	if !sawRegistry || sawDependency || sawOutdated {
		t.Fatalf("expected registry zero only (no fabricated explorer zeros); got registry=%v dep=%v outdated=%v", sawRegistry, sawDependency, sawOutdated)
	}

	// While suspended (< 1h), Explorer is not probed again.
	beforeHits := hits.Load()
	clk.Advance(30 * time.Minute)
	if _, err := collPartial.Collect(context.Background(), org, client); err != nil {
		t.Fatalf("Collect(during suspension): %v", err)
	}
	// Only the 2 registry endpoints should have been hit (not /organizations again since orgID cached, and not explorer).
	if got := hits.Load() - beforeHits; got != 2 {
		t.Fatalf("expected 2 HTTP hits during explorer suspension, got %d", got)
	}

	// After CapabilityRecheckInterval, Explorer recovers to 200 (empty) and CoverageHealthy + zero outdated counts.
	expModStatus.Store(http.StatusOK)
	expProvStatus.Store(http.StatusOK)
	clk.Advance(31 * time.Minute)
	snapRecovered, err := collPartial.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(recovered): %v", err)
	}
	if snapRecovered.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("expected CoverageHealthy after recovery, got %q", snapRecovered.Coverage)
	}

	// Case 2: All 4 endpoints 403 -> CoverageDenied, zero observations, ErrorDenied classification for scheduler.
	regModStatus.Store(http.StatusForbidden)
	regProvStatus.Store(http.StatusForbidden)
	expModStatus.Store(http.StatusForbidden)
	expProvStatus.Store(http.StatusForbidden)

	storeDenied, _ := newExtendedStore(t, clk)
	collDenied, err := registry.NewCollector(registry.Config{
		Writer:    storeDenied,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(denied): %v", err)
	}
	_, err = collDenied.Collect(context.Background(), org, client)
	if err == nil || !transport.IsDenied(err) {
		t.Fatalf("expected transport.ClassDenied error when all sources return 403, got %v", err)
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorDenied {
		t.Fatalf("schedule.ClassifyError = %q, want ErrorDenied", cls.Kind)
	}
	rvDenied := storeDenied.ReadAt(clk.Now())
	if len(rvDenied.Partitions) != 1 || rvDenied.Partitions[0].Coverage != snapshot.CoverageDenied {
		t.Fatalf("expected single CoverageDenied partition, got %+v", rvDenied.Partitions)
	}
	for _, obs := range rvDenied.Gauges {
		if strings.HasPrefix(obs.Instrument, "hcp.terraform.") {
			t.Fatalf("expected no fabricated metrics on CoverageDenied, found %s=%v", obs.Instrument, obs.Value)
		}
	}
}

func TestSchedulerJobClassDetailAndTransientPreservesPriorPartition(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	var fail500 atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail500.Load() {
			w.Header().Set("Content-Type", "application/vnd.api+json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"errors":[{"status":"500","title":"Internal Server Error"}]}`))
			return
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":         "example-org",
					"type":       "organizations",
					"attributes": map[string]any{"external-id": "org-example-01"},
				},
			})
		case "/api/v2/organizations/example-org/registry-modules":
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "mod-1",
					"type": "registry-modules",
					"attributes": map[string]any{
						"name":          "net",
						"namespace":     "org",
						"provider":      "aws",
						"registry-name": "private",
						"version-statuses": []map[string]any{
							{"version": "2.0.0", "status": "ok"},
						},
					},
				},
			}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			if r.URL.Query().Get("type") == "modules" {
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-1",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "net",
							"source":     "app.terraform.io/org/net/aws",
							"version":    "1.5.0",
							"workspaces": "ws-1",
						},
					},
				}, nil, 1, 20, nil)
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		}
	}))
	defer ts.Close()

	coll, err := registry.NewCollector(registry.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
		LatestProviderVersions: map[string]string{
			"hashicorp/aws": "5.80.0",
		},
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	job := coll.Job(org, client, registry.WithJobMaxJitter(scheduler.NoJitter))
	if job.Class != scheduler.ClassDetail {
		t.Fatalf("job.Class = %q, want ClassDetail", job.Class)
	}
	if job.Interval != 30*time.Minute {
		t.Fatalf("job.Interval = %v, want 30m", job.Interval)
	}

	sched, err := scheduler.New(scheduler.Config{
		Workers:       1,
		Clock:         clk,
		InitialJitter: scheduler.NoJitter,
		ClassifyError: schedule.ClassifyError,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(job); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}
	if err := sched.Start(context.Background()); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rv := store.ReadAt(clk.Now())
		if len(rv.Partitions) == 1 && rv.Partitions[0].HasSuccess {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	rv := store.ReadAt(clk.Now())
	if len(rv.Partitions) != 1 || rv.Partitions[0].Coverage != snapshot.CoverageHealthy {
		t.Fatalf("expected healthy partition after first scheduled run, got %+v", rv.Partitions)
	}

	// Subsequent 500 error leaves prior good generation intact while reporting CoverageUnavailable.
	fail500.Store(true)
	if _, err := coll.Collect(context.Background(), org, client); err == nil || !transport.IsTransient(err) {
		t.Fatalf("expected transient error on 500, got %v", err)
	}
	rvAfterErr := store.ReadAt(clk.Now())
	if len(rvAfterErr.Partitions) != 1 || rvAfterErr.Partitions[0].Coverage != snapshot.CoverageUnavailable || !rvAfterErr.Partitions[0].HasSuccess {
		t.Fatalf("expected prior success preserved with CoverageUnavailable, got %+v", rvAfterErr.Partitions)
	}
	var foundOutdated bool
	for _, obs := range rvAfterErr.Gauges {
		if obs.Instrument == registry.MetricDependencyOutdatedCount && obs.Value == 1 {
			foundOutdated = true
		}
	}
	if !foundOutdated {
		t.Fatal("expected prior outdated=1 gauge preserved after transient 500")
	}
}

func TestConfigValidationUnderscoredExplorerAndRegistry403(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	// Invalid configs must be rejected.
	if _, err := registry.NewCollector(registry.Config{}); err == nil {
		t.Fatal("expected error for nil writer")
	}
	if _, err := registry.NewCollector(registry.Config{Writer: store, Catalogue: telemetry.DefaultCatalogue()}); err == nil {
		t.Fatal("expected error when catalogue lacks ExtraInstruments")
	}
	if _, err := registry.NewCollector(registry.Config{Writer: store, Catalogue: cat, LatestTerraformVersion: "1.10.0-alpha"}); err == nil {
		t.Fatal("expected error when LatestTerraformVersion is a prerelease")
	}
	if _, err := registry.NewCollector(registry.Config{Writer: store, Catalogue: cat, LatestModuleVersions: map[string]string{"org/mod/aws": "~> 1.0"}}); err == nil {
		t.Fatal("expected error when LatestModuleVersions contains non-semver constraint")
	}

	// Test Registry 403 + Explorer 200 with underscored keys & relationships.workspaces deduplication.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org/registry-modules",
			"/api/v2/organizations/example-org/registry-providers":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errors":[{"status":"403","title":"Forbidden"}]}`))
		case "/api/v2/organizations/example-org/explorer":
			if r.URL.Query().Get("type") == "modules" {
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-u-1",
						"type": "explorer-results",
						"attributes": map[string]any{
							"module_name":    "vpc",
							"module_source":  "app.terraform.io/org/vpc/aws",
							"module_version": "1.2.0",
							"registry_type":  "private",
						},
						"relationships": map[string]any{
							"workspaces": map[string]any{
								"data": []map[string]any{
									{"id": "ws-1", "type": "workspaces"},
									{"id": "ws-1", "type": "workspaces"},
									{"id": "ws-2", "type": "workspaces"},
								},
							},
						},
					},
					{
						"id":   "exp-u-2",
						"type": "explorer-results",
						"attributes": map[string]any{
							"module_name":     "zero-use",
							"module_source":   "terraform-aws-modules/iam/aws",
							"module_version":  "5.0.0",
							"workspace_count": 0,
						},
					},
				}, nil, 1, 20, nil)
				return
			}
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "exp-p-1",
					"type": "explorer-results",
					"attributes": map[string]any{
						"provider_name":    "aws",
						"provider_source":  "registry.terraform.io/hashicorp/aws",
						"provider_version": "5.70.0",
						"workspaces":       "ws-1",
					},
				},
			}, nil, 1, 20, nil)
		}
	}))
	defer ts.Close()

	inv := &stubInventory{
		snapshots: map[string]inventory.OrgInventory{
			"example-org": {
				OrganizationName: "example-org",
				OrganizationID:   "org-example-01",
				Host:             "127.0.0.1",
				CollectedAt:      start,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", TerraformVersion: "1.9.8"},
				},
			},
		},
	}

	coll, err := registry.NewCollector(registry.Config{
		Writer:                 store,
		Catalogue:              cat,
		Inventory:              inv,
		Clock:                  clk.Now,
		LatestTerraformVersion: "1.10.0",
		LatestModuleVersions: map[string]string{
			"app.terraform.io/org/vpc/aws": "1.5.0",
		},
		LatestProviderVersions: map[string]string{
			"hashicorp/aws": "5.80.0",
		},
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if snap.Coverage != snapshot.CoveragePartial || !snap.RegistryModulesDenied || !snap.RegistryProvidersDenied {
		t.Fatalf("unexpected coverage/denial flags: %+v", snap)
	}
	if snap.TerraformVersions[registry.StatusOutdated] != 1 {
		t.Fatalf("expected 1 outdated Terraform workspace against configured 1.10.0, got %+v", snap.TerraformVersions)
	}
	if snap.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}] != 2 {
		t.Fatalf("expected 2 deduplicated private outdated modules, got %+v", snap.ModuleAdoption)
	}
	if snap.ProviderAdoption[registry.DependencyBucket{SourceType: registry.SourcePublic, VersionStatus: registry.StatusOutdated}] != 1 {
		t.Fatalf("expected 1 public outdated provider, got %+v", snap.ProviderAdoption)
	}

	// Ensure no MetricRegistryCount was fabricated while Registry returned 403.
	rv := store.ReadAt(clk.Now())
	for _, obs := range rv.Gauges {
		if obs.Instrument == registry.MetricRegistryCount {
			t.Fatalf("expected no MetricRegistryCount when registry endpoints returned 403, got %+v", obs)
		}
	}
}

func TestPublicAndPrivateSameCoordinatesIsolationAndPrecedence(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":         "example-org",
					"type":       "organizations",
					"attributes": map[string]any{"external-id": "org-example-01"},
				},
			})
		case "/api/v2/organizations/example-org/registry-modules":
			// Only the PRIVATE package example/vpc/aws has metadata (2.0.0).
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "mod-priv-shared",
					"type": "registry-modules",
					"attributes": map[string]any{
						"name":          "vpc",
						"namespace":     "example",
						"provider":      "aws",
						"registry-name": "private",
						"status":        "setup_complete",
						"version-statuses": []map[string]any{
							{"version": "2.0.0", "status": "ok"},
						},
					},
				},
			}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			if r.URL.Query().Get("type") == "modules" {
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-pub-shared",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "vpc",
							"source":     "example/vpc/aws", // public registry
							"version":    "1.0.0",
							"workspaces": "ws-1",
						},
					},
					{
						"id":   "exp-priv-shared",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "vpc",
							"source":     "app.terraform.io/example/vpc/aws", // private org registry
							"version":    "1.0.0",
							"workspaces": "ws-2",
						},
					},
				}, nil, 1, 20, nil)
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		}
	}))
	defer ts.Close()

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	// Subtest 1: Without configured public reference, public example/vpc/aws@1.0.0 MUST stay unavailable
	// and MUST NOT be marked outdated by private example/vpc/aws@2.0.0.
	store1, cat := newExtendedStore(t, clk)
	coll1, err := registry.NewCollector(registry.Config{
		Writer:    store1,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector(1): %v", err)
	}
	snap1, err := coll1.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(1): %v", err)
	}
	if snap1.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePublic, VersionStatus: registry.StatusUnavailable}] != 1 {
		t.Fatalf("expected public example/vpc/aws@1.0.0 to be unavailable, got %+v", snap1.ModuleAdoption)
	}
	if snap1.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePublic, VersionStatus: registry.StatusOutdated}] != 0 {
		t.Fatalf("public example/vpc/aws must not be marked outdated by private metadata: %+v", snap1.ModuleAdoption)
	}
	if snap1.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}] != 1 {
		t.Fatalf("expected private app.terraform.io/example/vpc/aws@1.0.0 to be outdated against 2.0.0, got %+v", snap1.ModuleAdoption)
	}

	// Subtest 2: Host-qualified configured reference takes precedence over unqualified fallback and
	// applies strictly within its own registry host.
	store2, _ := newExtendedStore(t, clk)
	coll2, err := registry.NewCollector(registry.Config{
		Writer:    store2,
		Catalogue: cat,
		Clock:     clk.Now,
		LatestModuleVersions: map[string]string{
			"registry.terraform.io/example/vpc/aws": "1.0.0",
			"example/vpc/aws":                       "3.0.0",
		},
	})
	if err != nil {
		t.Fatalf("NewCollector(2): %v", err)
	}
	snap2, err := coll2.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(2): %v", err)
	}
	if snap2.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePublic, VersionStatus: registry.StatusCurrent}] != 1 {
		t.Fatalf("expected host-qualified public reference 1.0.0 to win and classify as current, got %+v", snap2.ModuleAdoption)
	}
	if snap2.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}] != 1 {
		t.Fatalf("expected private module to stay outdated against org registry 2.0.0, got %+v", snap2.ModuleAdoption)
	}
}

func TestDistinctPrivateRegistryHostsNotCollapsed(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	const (
		hostOne = "one.example.com"
		hostTwo = "two.example.com"
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":         "example-org",
					"type":       "organizations",
					"attributes": map[string]any{"external-id": "org-example-01"},
				},
			})
		case "/api/v2/organizations/example-org/registry-modules":
			// Org's own registry has team/module/aws at 3.0.0; must NOT apply to one.example.com / two.example.com.
			writeJSONAPIPage(w, []map[string]any{
				{
					"id":   "mod-org-own",
					"type": "registry-modules",
					"attributes": map[string]any{
						"name":          "module",
						"namespace":     "team",
						"provider":      "aws",
						"registry-name": "private",
						"status":        "setup_complete",
						"version-statuses": []map[string]any{
							{"version": "3.0.0", "status": "ok"},
						},
					},
				},
			}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			if r.URL.Query().Get("type") == "modules" {
				writeJSONAPIPage(w, []map[string]any{
					{
						"id":   "exp-host-1",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "module",
							"source":     hostOne + "/team/module/aws",
							"version":    "1.0.0",
							"workspaces": "ws-1",
						},
					},
					{
						"id":   "exp-host-2",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "module",
							"source":     hostTwo + "/team/module/aws",
							"version":    "1.0.0",
							"workspaces": "ws-1",
						},
					},
				}, nil, 1, 20, nil)
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		}
	}))
	defer ts.Close()

	coll, err := registry.NewCollector(registry.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
		LatestModuleVersions: map[string]string{
			hostOne + "/team/module/aws": "1.0.0",
			hostTwo + "/team/module/aws": "2.0.0",
		},
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if snap.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusCurrent}] != 1 ||
		snap.ModuleAdoption[registry.DependencyBucket{SourceType: registry.SourcePrivate, VersionStatus: registry.StatusOutdated}] != 1 {
		t.Fatalf("expected 2 distinct private adoptions (1 current, 1 outdated), got %+v", snap.ModuleAdoption)
	}
	if snap.OutdatedCounts[registry.OutdatedBucket{Kind: registry.KindModule, SourceType: registry.SourcePrivate}] != 1 {
		t.Fatalf("expected 1 outdated private module, got %+v", snap.OutdatedCounts)
	}

	rv := store.ReadAt(clk.Now())
	for _, obs := range rv.Gauges {
		for _, a := range obs.AllAttributes() {
			if strings.Contains(a.Value, hostOne) || strings.Contains(a.Value, hostTwo) || strings.Contains(a.Value, "team/module") {
				t.Fatalf("host/coordinate leaked into OTLP attribute %s=%q", a.Key, a.Value)
			}
		}
		promLabels, err := obs.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if strings.Contains(a.Value, hostOne) || strings.Contains(a.Value, hostTwo) || strings.Contains(a.Value, "team/module") {
				t.Fatalf("host/coordinate leaked into Prometheus label %s=%q", a.Key, a.Value)
			}
		}
	}
}

func TestStaleInventoryOmitsTerraformVersionsAndDegradesCoverage(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org/registry-modules",
			"/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	inv := &stubInventory{
		snapshots: map[string]inventory.OrgInventory{
			"example-org": {
				OrganizationName: "example-org",
				OrganizationID:   "org-example-01",
				Host:             "127.0.0.1",
				CollectedAt:      start,
				Workspaces: map[string]inventory.WorkspaceRecord{
					"ws-1": {ID: "ws-1", TerraformVersion: "1.9.8"},
					"ws-2": {ID: "ws-2", TerraformVersion: "1.8.5"},
				},
			},
		},
	}

	coll, err := registry.NewCollector(registry.Config{
		Writer:          store,
		Catalogue:       cat,
		Inventory:       inv,
		InventoryMaxAge: 15 * time.Minute,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)

	// Fresh inventory at t=0 -> healthy coverage with Terraform version gauges emitted.
	snap1, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(fresh): %v", err)
	}
	if snap1.Coverage != snapshot.CoverageHealthy || !snap1.InventoryAvailable || snap1.InventoryStale {
		t.Fatalf("unexpected fresh snapshot: %+v", snap1)
	}
	if snap1.TerraformVersions[registry.StatusOutdated] != 1 {
		t.Fatalf("expected 1 outdated Terraform version while fresh, got %+v", snap1.TerraformVersions)
	}

	// Advance clock past InventoryMaxAge (15m) without refreshing inventory.
	clk.Advance(16 * time.Minute)
	snap2, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect(stale inventory): %v", err)
	}
	if snap2.Coverage != snapshot.CoveragePartial || snap2.InventoryAvailable || !snap2.InventoryStale {
		t.Fatalf("expected CoveragePartial and InventoryStale=true when inventory expired, got %+v", snap2)
	}
	if len(snap2.TerraformVersions) != 0 {
		t.Fatalf("expected stale TerraformVersions to be omitted, got %+v", snap2.TerraformVersions)
	}

	rv := store.ReadAt(clk.Now())
	for _, obs := range rv.Gauges {
		if obs.Instrument == registry.MetricVersionCount {
			t.Fatalf("expected stale MetricVersionCount to be omitted from store, got %+v", obs)
		}
		for _, a := range obs.Attributes {
			if a.Key == registry.AttrDependencyKind && a.Value == registry.KindTerraform {
				t.Fatalf("expected stale KindTerraform gauge to be omitted from store, got %+v", obs)
			}
		}
	}
}

func TestNonRegistrySourceCaseSensitivityAndDeduplication(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	store, cat := newExtendedStore(t, clk)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		switch r.URL.Path {
		case "/api/v2/organizations/example-org":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"id":         "example-org",
					"type":       "organizations",
					"attributes": map[string]any{"external-id": "org-example-01"},
				},
			})
		case "/api/v2/organizations/example-org/registry-modules",
			"/api/v2/organizations/example-org/registry-providers":
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		case "/api/v2/organizations/example-org/explorer":
			if r.URL.Query().Get("type") == "modules" {
				writeJSONAPIPage(w, []map[string]any{
					// Path case differs (Foo vs foo) -> MUST count as 2 separate adoptions.
					{
						"id":   "exp-git-upper",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "mod-a",
							"source":     "git::https://example.com/repo.git//modules/Foo",
							"version":    "",
							"workspaces": "ws-1",
						},
					},
					{
						"id":   "exp-git-lower",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "mod-b",
							"source":     "git::https://example.com/repo.git//modules/foo",
							"version":    "",
							"workspaces": "ws-1",
						},
					},
					// Scheme/host case differs only -> MUST deduplicate to 1 adoption.
					{
						"id":   "exp-https-upper",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "mod-c",
							"source":     "HTTPS://EXAMPLE.COM/repo.git//modules/Foo",
							"version":    "",
							"workspaces": "ws-1",
						},
					},
					{
						"id":   "exp-https-lower",
						"type": "explorer-results",
						"attributes": map[string]any{
							"name":       "mod-c-dup",
							"source":     "https://example.com/repo.git//modules/Foo",
							"version":    "",
							"workspaces": "ws-1",
						},
					},
				}, nil, 1, 20, nil)
				return
			}
			writeJSONAPIPage(w, []map[string]any{}, nil, 1, 20, nil)
		}
	}))
	defer ts.Close()

	coll, err := registry.NewCollector(registry.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk)
	snap, err := coll.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	// 2 distinct git:: modules (Foo vs foo) + 1 deduplicated https module = 3 unknown/unavailable adoptions.
	wantBucket := registry.DependencyBucket{SourceType: registry.SourceUnknown, VersionStatus: registry.StatusUnavailable}
	if got := snap.ModuleAdoption[wantBucket]; got != 3 {
		t.Fatalf("ModuleAdoption[%+v] = %d, want 3 (2 distinct case-sensitive paths + 1 deduplicated scheme/host pair); full=%+v", wantBucket, got, snap.ModuleAdoption)
	}

	rv := store.ReadAt(clk.Now())
	for _, obs := range rv.Gauges {
		for _, a := range obs.AllAttributes() {
			if strings.Contains(strings.ToLower(a.Value), "example.com") || strings.Contains(strings.ToLower(a.Value), "modules/foo") {
				t.Fatalf("non-registry source path leaked into OTLP attribute %s=%q", a.Key, a.Value)
			}
		}
		promLabels, err := obs.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels: %v", err)
		}
		for _, a := range promLabels {
			if strings.Contains(strings.ToLower(a.Value), "example.com") || strings.Contains(strings.ToLower(a.Value), "modules/foo") {
				t.Fatalf("non-registry source path leaked into Prometheus label %s=%q", a.Key, a.Value)
			}
		}
	}
}
