package subscription_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/subscription"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func newTestClient(t *testing.T, origin, orgName string, clk *scheduler.FakeClock) *transport.Client {
	t.Helper()
	c, err := transport.NewClient(transport.ClientConfig{
		Origin:       origin,
		Organization: orgName,
		Principal:    "subscription-reader",
		AuthScope:    transport.AuthScopeAPI,
		Token:        config.NewSecret("synthetic-subscription-token"),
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

func newTestStore(t *testing.T, clk *scheduler.FakeClock) (*snapshot.Store, *telemetry.Catalogue) {
	t.Helper()
	cat, err := subscription.ExtendCatalogue(telemetry.DefaultCatalogue())
	if err != nil {
		t.Fatalf("ExtendCatalogue: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithClock(clk.Now),
		snapshot.WithCatalogue(cat),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store, cat
}

type mockSubscriptionServer struct {
	mu              sync.RWMutex
	orgName         string
	orgID           string
	subscriptionID  string
	nullSubRel      bool
	omitSubRel      bool
	featureSets     []map[string]any
	subscription    map[string]any
	pageSize        int
	statusOverrides map[string]int
	errorTitle      string
	errorDetail     string
	recordedPaths   []string
	recordedMethods []string
}

func newMockSubscriptionServer(orgName, orgID, subID string) *mockSubscriptionServer {
	return &mockSubscriptionServer{
		orgName:         orgName,
		orgID:           orgID,
		subscriptionID:  subID,
		statusOverrides: make(map[string]int),
	}
}

func (m *mockSubscriptionServer) setStatus(path string, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if status == 0 {
		delete(m.statusOverrides, path)
		return
	}
	m.statusOverrides[path] = status
}

func (m *mockSubscriptionServer) paths() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.recordedPaths)
}

func (m *mockSubscriptionServer) methods() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.recordedMethods)
}

func (m *mockSubscriptionServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.recordedPaths = append(m.recordedPaths, r.URL.Path)
	m.recordedMethods = append(m.recordedMethods, r.Method)
	status, hasErr := m.statusOverrides[r.URL.Path]
	errTitle := m.errorTitle
	errDetail := m.errorDetail
	orgName := m.orgName
	orgID := m.orgID
	subID := m.subscriptionID
	nullSubRel := m.nullSubRel
	omitSubRel := m.omitSubRel
	featureSets := slices.Clone(m.featureSets)
	subAttrs := m.subscription
	pageSize := m.pageSize
	m.mu.Unlock()

	if hasErr {
		if errTitle == "" {
			errTitle = http.StatusText(status)
		}
		if errDetail == "" {
			errDetail = errTitle
		}
		writeErr(w, status, errTitle, errDetail)
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName {
		rels := map[string]any{}
		if !omitSubRel {
			if nullSubRel || subID == "" {
				rels["subscription"] = map[string]any{"data": nil}
			} else {
				rels["subscription"] = map[string]any{
					"data": map[string]any{
						"id":   subID,
						"type": "subscriptions",
					},
				}
			}
		}
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":   orgName,
				"type": "organizations",
				"attributes": map[string]any{
					"external-id": orgID,
					"email":       "canary-org-email@example.com",
				},
				"relationships": rels,
			},
		})
		return
	}

	if r.URL.Path == "/api/v2/organizations/"+orgName+"/feature-sets" {
		writePaginated(w, r, featureSets, pageSize)
		return
	}

	if subID != "" && r.URL.Path == "/api/v2/subscriptions/"+subID {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"id":         subID,
				"type":       "subscriptions",
				"attributes": subAttrs,
			},
		})
		return
	}

	writeErr(w, http.StatusNotFound, "Not Found", "Not Found")
}

func writeErr(w http.ResponseWriter, status int, title, detail string) {
	w.Header().Set("Content-Type", "application/vnd.api+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"errors": []map[string]any{{
			"status": strconv.Itoa(status),
			"title":  title,
			"detail": detail,
		}},
	})
}

func writePaginated(w http.ResponseWriter, r *http.Request, items []map[string]any, defaultPageSize int) {
	size := defaultPageSize
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			size = n
		}
	}
	if size <= 0 {
		size = 20
	}
	page := 1
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			page = n
		}
	}

	total := len(items)
	totalPages := 1
	if total > 0 {
		totalPages = (total + size - 1) / size
	}
	start := (page - 1) * size
	var slice []map[string]any
	if start < total {
		end := min(start+size, total)
		slice = items[start:end]
	} else {
		slice = []map[string]any{}
	}

	var nextPage *int
	if page < totalPages {
		np := page + 1
		nextPage = &np
	}
	var prevPage *int
	if page > 1 {
		pp := page - 1
		prevPage = &pp
	}

	w.Header().Set("Content-Type", "application/vnd.api+json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": slice,
		"meta": map[string]any{
			"pagination": map[string]any{
				"current-page": page,
				"page-size":    size,
				"prev-page":    prevPage,
				"next-page":    nextPage,
				"total-pages":  totalPages,
				"total-count":  total,
			},
		},
	})
}

func makeFeatureSet(id string, attrs map[string]any) map[string]any {
	return map[string]any{
		"id":         id,
		"type":       "feature-sets",
		"attributes": attrs,
	}
}

func fullCurrentFeatureSetAttrs() map[string]any {
	return map[string]any{
		"default-agents-ceiling":   5,
		"default-runs-ceiling":     10,
		"policy-limit":             50,
		"policy-set-limit":         15,
		"run-task-limit":           20,
		"user-limit":               250,
		"is-current":               true,
		"is-free-tier":             false,
		"is-managed-resource-plan": true,
		"assessments":              true,
		"audit-logging":            true,
		"cost-estimation":          true,
		"hyok":                     false,
		"policy-enforcement":       true,
		"recoverable-items":        true,
		"run-tasks":                true,
		"sentinel":                 true,
		"sso":                      true,
		"stacks":                   false,
		"teams":                    true,
	}
}

func fullSubscriptionAttrs(endAt string) map[string]any {
	return map[string]any{
		"agents-ceiling":                   12,
		"runs-ceiling":                     25,
		"contract-managed-resources-limit": 5000,
		"rum-alert-threshold":              4500,
		"contract-apply-limit":             10000,
		"contract-user-limit":              300,
		"is-active":                        true,
		"end-at":                           endAt,
	}
}

func findGauge(t *testing.T, view *snapshot.ReadView, instrument, orgID string, attrs ...telemetry.Attribute) (telemetry.Observation, bool) {
	t.Helper()
	for _, g := range view.Gauges {
		if g.Instrument != instrument || g.Scope != telemetry.ScopeOrganization || g.OrganizationID != orgID {
			continue
		}
		if len(attrs) == 0 && len(g.Attributes) == 0 {
			return g, true
		}
		if len(attrs) != len(g.Attributes) {
			continue
		}
		matched := true
		for _, want := range attrs {
			found := false
			for _, got := range g.Attributes {
				if got.Key == want.Key && got.Value == want.Value {
					found = true
					break
				}
			}
			if !found {
				matched = false
				break
			}
		}
		if matched {
			return g, true
		}
	}
	return telemetry.Observation{}, false
}

func assertGaugeValue(t *testing.T, view *snapshot.ReadView, instrument, orgID string, want float64, attrs ...telemetry.Attribute) {
	t.Helper()
	obs, ok := findGauge(t, view, instrument, orgID, attrs...)
	if !ok {
		t.Fatalf("missing gauge %s{org=%s, attrs=%v}", instrument, orgID, attrs)
	}
	if obs.Value != want {
		t.Errorf("%s{org=%s, attrs=%v} = %v, want %v", instrument, orgID, attrs, obs.Value, want)
	}
}

func TestExtraInstrumentsAndCatalogueValidation(t *testing.T) {
	cat, err := subscription.ExtendCatalogue(nil)
	if err != nil {
		t.Fatalf("ExtendCatalogue(nil): %v", err)
	}
	cat2, err := subscription.ExtendCatalogue(cat)
	if err != nil {
		t.Fatalf("ExtendCatalogue idempotent: %v", err)
	}
	if cat2 != cat {
		t.Errorf("ExtendCatalogue should return existing catalogue when instruments are already present")
	}

	instruments := subscription.ExtraInstruments()
	if len(instruments) != 5 {
		t.Fatalf("len(ExtraInstruments()) = %d, want 5", len(instruments))
	}
	for _, inst := range instruments {
		if inst.Collector != subscription.CollectorName {
			t.Errorf("instrument %q collector = %q, want %q", inst.Name, inst.Collector, subscription.CollectorName)
		}
		if inst.Default != telemetry.DefaultOptIn {
			t.Errorf("instrument %q default = %q, want %q", inst.Name, inst.Default, telemetry.DefaultOptIn)
		}
		if !slices.Equal(inst.AllowedScopes, []telemetry.Scope{telemetry.ScopeOrganization}) {
			t.Errorf("instrument %q allowed scopes = %v, want [organization]", inst.Name, inst.AllowedScopes)
		}
		if _, ok := cat.Lookup(inst.Name); !ok {
			t.Errorf("catalogue missing instrument %q", inst.Name)
		}
		tr, ok := cat.Prometheus(inst.Name)
		if !ok {
			t.Errorf("catalogue missing prometheus translation for %q", inst.Name)
		} else if tr.FamilyName == "" {
			t.Errorf("empty prometheus family name for %q", inst.Name)
		}
	}
}

func TestNewCollectorValidationAndJobMetadata(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	store, cat := newTestStore(t, clk)

	if _, err := subscription.NewCollector(subscription.Config{}); err == nil {
		t.Fatal("expected error for nil Writer")
	}
	if _, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Catalogue: telemetry.DefaultCatalogue(),
	}); err == nil {
		t.Fatal("expected error when catalogue lacks subscription instruments")
	}
	if _, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Catalogue: cat,
		PageSize:  101,
	}); err == nil {
		t.Fatal("expected error for PageSize > 100")
	}

	col, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	org := config.OrganizationConfig{
		Name:      "synth-org",
		ID:        "org-synth-1",
		Principal: "sub-reader",
		APIURL:    "https://app.terraform.io",
	}
	job := col.Job(org, nil)
	if job.Class != scheduler.ClassStandard {
		t.Errorf("job.Class = %q, want %q", job.Class, scheduler.ClassStandard)
	}
	if job.Interval != subscription.DefaultInterval {
		t.Errorf("job.Interval = %v, want %v", job.Interval, subscription.DefaultInterval)
	}
	if subscription.DefaultInterval != time.Hour {
		t.Errorf("DefaultInterval = %v, want 1h", subscription.DefaultInterval)
	}
	if job.Partition.Collector != subscription.CollectorName {
		t.Errorf("job.Partition.Collector = %q, want %q", job.Partition.Collector, subscription.CollectorName)
	}
	if job.Partition.Scope != telemetry.ScopeOrganization {
		t.Errorf("job.Partition.Scope = %q, want %q", job.Partition.Scope, telemetry.ScopeOrganization)
	}
	if job.Partition.OrganizationID != "org-synth-1" {
		t.Errorf("job.Partition.OrganizationID = %q, want org-synth-1", job.Partition.OrganizationID)
	}

	customJob := col.Job(
		org,
		nil,
		subscription.WithJobInterval(15*time.Minute),
		subscription.WithJobTimeout(20*time.Second),
		subscription.WithJobMaxJitter(scheduler.NoJitter),
		subscription.WithJobCapabilityRecheckInterval(2*time.Hour),
	)
	if customJob.Interval != 15*time.Minute || customJob.Timeout != 20*time.Second ||
		customJob.MaxJitter != scheduler.NoJitter || customJob.CapabilityRecheckInterval != 2*time.Hour {
		t.Errorf("JobOptions not applied: %+v", customJob)
	}
}

func TestCollectNormalSubscriptionAndFeatureSets(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	endAt := now.Add(48 * time.Hour)
	clk := scheduler.NewFakeClock(now)
	store, cat := newTestStore(t, clk)

	srv := newMockSubscriptionServer("synth-org", "org-synth-100", "sub-synth-42")
	srv.pageSize = 1
	srv.featureSets = []map[string]any{
		makeFeatureSet("fs-free", map[string]any{
			"default-agents-ceiling": 0,
			"default-runs-ceiling":   1,
			"is-current":             false,
			"is-free-tier":           true,
			"teams":                  false,
		}),
		makeFeatureSet("fs-ent", fullCurrentFeatureSetAttrs()),
	}
	srv.subscription = fullSubscriptionAttrs(endAt.Format(time.RFC3339))

	ts := httptest.NewServer(srv)
	defer ts.Close()

	col, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	client := newTestClient(t, ts.URL, "synth-org", clk)
	org := config.OrganizationConfig{Name: "synth-org"}

	summary, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if summary.OrganizationID != "org-synth-100" {
		t.Errorf("OrganizationID = %q, want org-synth-100", summary.OrganizationID)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Errorf("Coverage = %q, want healthy", summary.Coverage)
	}
	if summary.FeatureSetsStatus != subscription.SurfaceAvailable || summary.SubscriptionStatus != subscription.SurfaceAvailable {
		t.Errorf("statuses = (%q, %q), want (available, available)", summary.FeatureSetsStatus, summary.SubscriptionStatus)
	}
	if !summary.HasCurrentFeatureSet || !summary.HasSubscription {
		t.Errorf("HasCurrentFeatureSet=%v HasSubscription=%v, want true,true", summary.HasCurrentFeatureSet, summary.HasSubscription)
	}
	if summary.SubscriptionState != subscription.StatusActive {
		t.Errorf("SubscriptionState = %q, want active", summary.SubscriptionState)
	}

	for _, m := range srv.methods() {
		if m != http.MethodGet {
			t.Errorf("expected GET-only requests, saw %s", m)
		}
	}

	view := store.Read()
	wantCeilings := map[string]float64{
		subscription.CeilingAgents:                   12,
		subscription.CeilingRuns:                     25,
		subscription.CeilingContractManagedResources: 5000,
		subscription.CeilingRUMAlertThreshold:        4500,
		subscription.CeilingContractApply:            10000,
		subscription.CeilingContractUser:             300,
		subscription.CeilingDefaultAgents:            5,
		subscription.CeilingDefaultRuns:              10,
		subscription.CeilingPolicy:                   50,
		subscription.CeilingPolicySet:                15,
		subscription.CeilingRunTask:                  20,
		subscription.CeilingUser:                     250,
	}
	for k, v := range wantCeilings {
		assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-100", v,
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: k})
	}

	wantFeatures := map[string]float64{
		subscription.FeatureAssessments:         1,
		subscription.FeatureAuditLogging:        1,
		subscription.FeatureCostEstimation:      1,
		subscription.FeatureHYOK:                0,
		subscription.FeaturePolicyEnforcement:   1,
		subscription.FeatureRecoverableItems:    1,
		subscription.FeatureRunTasks:            1,
		subscription.FeatureSentinel:            1,
		subscription.FeatureSSO:                 1,
		subscription.FeatureStacks:              0,
		subscription.FeatureTeams:               1,
		subscription.FeatureFreeTier:            0,
		subscription.FeatureManagedResourcePlan: 1,
	}
	for k, v := range wantFeatures {
		assertGaugeValue(t, view, subscription.MetricSubscriptionFeature, "org-synth-100", v,
			telemetry.Attribute{Key: subscription.AttrFeature, Value: k})
	}

	assertGaugeValue(t, view, subscription.MetricSubscriptionStatus, "org-synth-100", 1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: subscription.StatusActive})
	assertGaugeValue(t, view, subscription.MetricSubscriptionExpiryRemaining, "org-synth-100", (48 * time.Hour).Seconds())
	assertGaugeValue(t, view, subscription.MetricSubscriptionExpiryTimestamp, "org-synth-100", float64(endAt.Unix()))

	// Verify Job.Run delegates through CollectAt using RunContext.Clock.
	clk.Advance(time.Hour)
	job := col.Job(org, client)
	if err := job.Run(context.Background(), scheduler.RunContext{Clock: clk}); err != nil {
		t.Fatalf("job.Run: %v", err)
	}
	view2 := store.Read()
	assertGaugeValue(t, view2, subscription.MetricSubscriptionExpiryRemaining, "org-synth-100", (47 * time.Hour).Seconds())
}

func TestPartialAndDeniedIsolationWithoutZeroFabrication(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	t.Run("subscription 403/404 leaves feature-sets healthy with partial coverage and no zero ceilings", func(t *testing.T) {
		for _, statusCode := range []int{http.StatusForbidden, http.StatusNotFound} {
			t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
				clk := scheduler.NewFakeClock(now)
				store, cat := newTestStore(t, clk)

				srv := newMockSubscriptionServer("synth-org", "org-synth-200", "sub-denied-1")
				srv.featureSets = []map[string]any{makeFeatureSet("fs-1", fullCurrentFeatureSetAttrs())}
				srv.setStatus("/api/v2/subscriptions/sub-denied-1", statusCode)

				ts := httptest.NewServer(srv)
				defer ts.Close()

				col, err := subscription.NewCollector(subscription.Config{
					Writer:    store,
					Catalogue: cat,
					Clock:     clk.Now,
				})
				if err != nil {
					t.Fatalf("NewCollector: %v", err)
				}

				summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
				if err != nil {
					t.Fatalf("Collect: %v", err)
				}
				if summary.Coverage != snapshot.CoveragePartial {
					t.Errorf("Coverage = %q, want partial", summary.Coverage)
				}
				if summary.FeatureSetsStatus != subscription.SurfaceAvailable {
					t.Errorf("FeatureSetsStatus = %q, want available", summary.FeatureSetsStatus)
				}
				if summary.SubscriptionStatus != subscription.SurfaceDenied {
					t.Errorf("SubscriptionStatus = %q, want denied", summary.SubscriptionStatus)
				}

				view := store.Read()
				assertGaugeValue(t, view, subscription.MetricSubscriptionStatus, "org-synth-200", 1,
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: subscription.StatusDenied})
				assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-200", 5,
					telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingDefaultAgents})

				for _, forbiddenCeiling := range []string{
					subscription.CeilingAgents,
					subscription.CeilingRuns,
					subscription.CeilingContractManagedResources,
					subscription.CeilingRUMAlertThreshold,
					subscription.CeilingContractApply,
					subscription.CeilingContractUser,
				} {
					if _, ok := findGauge(t, view, subscription.MetricSubscriptionCeiling, "org-synth-200",
						telemetry.Attribute{Key: subscription.AttrCeiling, Value: forbiddenCeiling}); ok {
						t.Errorf("fabricated subscription ceiling %q when /subscriptions/{id} returned %d", forbiddenCeiling, statusCode)
					}
				}
				if _, ok := findGauge(t, view, subscription.MetricSubscriptionExpiryRemaining, "org-synth-200"); ok {
					t.Errorf("fabricated expiry remaining gauge on %d", statusCode)
				}
				if _, ok := findGauge(t, view, subscription.MetricSubscriptionExpiryTimestamp, "org-synth-200"); ok {
					t.Errorf("fabricated expiry timestamp gauge on %d", statusCode)
				}
			})
		}
	})

	t.Run("feature-sets 403/404 keeps subscription metrics with partial coverage", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		srv := newMockSubscriptionServer("synth-org", "org-synth-201", "sub-ok-1")
		srv.subscription = fullSubscriptionAttrs(now.Add(24 * time.Hour).Format(time.RFC3339))
		srv.setStatus("/api/v2/organizations/synth-org/feature-sets", http.StatusForbidden)

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.Coverage != snapshot.CoveragePartial {
			t.Errorf("Coverage = %q, want partial", summary.Coverage)
		}
		if summary.FeatureSetsStatus != subscription.SurfaceDenied {
			t.Errorf("FeatureSetsStatus = %q, want denied", summary.FeatureSetsStatus)
		}
		if summary.SubscriptionStatus != subscription.SurfaceAvailable {
			t.Errorf("SubscriptionStatus = %q, want available", summary.SubscriptionStatus)
		}

		view := store.Read()
		assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-201", 12,
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingAgents})
		if _, ok := findGauge(t, view, subscription.MetricSubscriptionCeiling, "org-synth-201",
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingDefaultAgents}); ok {
			t.Error("fabricated feature-set ceiling when /feature-sets was denied")
		}
		if _, ok := findGauge(t, view, subscription.MetricSubscriptionFeature, "org-synth-201",
			telemetry.Attribute{Key: subscription.AttrFeature, Value: subscription.FeatureSSO}); ok {
			t.Error("fabricated feature entitlement when /feature-sets was denied")
		}
	})

	t.Run("both feature-sets and subscription denied records CoverageDenied failure", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		srv := newMockSubscriptionServer("synth-org", "org-synth-202", "sub-denied-all")
		srv.setStatus("/api/v2/organizations/synth-org/feature-sets", http.StatusForbidden)
		srv.setStatus("/api/v2/subscriptions/sub-denied-all", http.StatusForbidden)

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		_, err = col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err == nil {
			t.Fatal("expected error when both sub-surfaces are denied")
		}
		if !transport.IsDeniedOrHidden(err) {
			t.Errorf("expected denied/hidden error, got %v", err)
		}

		view := store.Read()
		if len(view.Partitions) != 1 || view.Partitions[0].Coverage != snapshot.CoverageDenied {
			t.Fatalf("partitions = %+v, want 1 partition with CoverageDenied", view.Partitions)
		}
		if _, ok := findGauge(t, view, subscription.MetricSubscriptionCeiling, "org-synth-202",
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingAgents}); ok {
			t.Error("fabricated ceiling gauge on total denial")
		}
	})
}

func TestMissingSubscriptionRelationshipGracefulHandling(t *testing.T) {
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name       string
		nullSubRel bool
		omitSubRel bool
	}{
		{name: "null_relationship", nullSubRel: true},
		{name: "omitted_relationship", omitSubRel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := scheduler.NewFakeClock(now)
			store, cat := newTestStore(t, clk)

			srv := newMockSubscriptionServer("synth-org", "org-synth-300", "")
			srv.nullSubRel = tc.nullSubRel
			srv.omitSubRel = tc.omitSubRel
			srv.featureSets = []map[string]any{makeFeatureSet("fs-free", map[string]any{
				"default-agents-ceiling": 0,
				"default-runs-ceiling":   1,
				"user-limit":             5,
				"is-current":             true,
				"is-free-tier":           true,
				"teams":                  false,
			})}

			ts := httptest.NewServer(srv)
			defer ts.Close()

			col, err := subscription.NewCollector(subscription.Config{
				Writer:    store,
				Catalogue: cat,
				Clock:     clk.Now,
			})
			if err != nil {
				t.Fatalf("NewCollector: %v", err)
			}

			summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}

			if summary.HasSubscription {
				t.Error("HasSubscription = true, want false")
			}
			if summary.SubscriptionStatus != subscription.SurfaceUnavailable {
				t.Errorf("SubscriptionStatus = %q, want unavailable", summary.SubscriptionStatus)
			}
			if summary.Coverage != snapshot.CoverageHealthy {
				t.Errorf("Coverage = %q, want healthy", summary.Coverage)
			}
			for _, p := range srv.paths() {
				if strings.HasPrefix(p, "/api/v2/subscriptions/") {
					t.Errorf("unexpected subscription lookup %q when relationship is absent/null", p)
				}
			}

			view := store.Read()
			assertGaugeValue(t, view, subscription.MetricSubscriptionStatus, "org-synth-300", 1,
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: subscription.StatusUnavailable})
			assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-300", 0,
				telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingDefaultAgents})
			assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-300", 5,
				telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingUser})
			assertGaugeValue(t, view, subscription.MetricSubscriptionFeature, "org-synth-300", 1,
				telemetry.Attribute{Key: subscription.AttrFeature, Value: subscription.FeatureFreeTier})
		})
	}
}

func TestExpiryCalculationAndNullVsZeroCeilings(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("expired_subscription_clamps_remaining_to_zero_and_omits_null_ceilings", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		pastEnd := now.Add(-2 * time.Hour)
		srv := newMockSubscriptionServer("synth-org", "org-synth-400", "sub-exp-1")
		srv.featureSets = []map[string]any{makeFeatureSet("fs-1", fullCurrentFeatureSetAttrs())}
		srv.subscription = map[string]any{
			"agents-ceiling":                   nil,
			"runs-ceiling":                     0,
			"contract-managed-resources-limit": nil,
			"is-active":                        true,
			"end-at":                           pastEnd.Format(time.RFC3339),
		}

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}

		if summary.SubscriptionState != subscription.StatusExpired {
			t.Errorf("SubscriptionState = %q, want expired", summary.SubscriptionState)
		}
		if summary.ExpiryRemainingSeconds == nil || *summary.ExpiryRemainingSeconds != 0 {
			t.Errorf("ExpiryRemainingSeconds = %v, want 0", summary.ExpiryRemainingSeconds)
		}

		view := store.Read()
		assertGaugeValue(t, view, subscription.MetricSubscriptionStatus, "org-synth-400", 1,
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: subscription.StatusExpired})
		assertGaugeValue(t, view, subscription.MetricSubscriptionExpiryRemaining, "org-synth-400", 0)
		assertGaugeValue(t, view, subscription.MetricSubscriptionExpiryTimestamp, "org-synth-400", float64(pastEnd.Unix()))

		// Explicit 0 ceiling MUST be emitted; null ceiling MUST be omitted.
		assertGaugeValue(t, view, subscription.MetricSubscriptionCeiling, "org-synth-400", 0,
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingRuns})
		if _, ok := findGauge(t, view, subscription.MetricSubscriptionCeiling, "org-synth-400",
			telemetry.Attribute{Key: subscription.AttrCeiling, Value: subscription.CeilingAgents}); ok {
			t.Error("null agents-ceiling should be omitted, not fabricated as 0")
		}
	})

	t.Run("inactive_subscription_with_future_end_at", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		futureEnd := now.Add(72 * time.Hour)
		srv := newMockSubscriptionServer("synth-org", "org-synth-401", "sub-inact-1")
		srv.featureSets = []map[string]any{makeFeatureSet("fs-1", fullCurrentFeatureSetAttrs())}
		srv.subscription = map[string]any{
			"agents-ceiling": 2,
			"is-active":      false,
			"end-at":         futureEnd.Format(time.RFC3339),
		}

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		if summary.SubscriptionState != subscription.StatusInactive {
			t.Errorf("SubscriptionState = %q, want inactive", summary.SubscriptionState)
		}

		view := store.Read()
		assertGaugeValue(t, view, subscription.MetricSubscriptionStatus, "org-synth-401", 1,
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: subscription.StatusInactive})
		assertGaugeValue(t, view, subscription.MetricSubscriptionExpiryRemaining, "org-synth-401", (72 * time.Hour).Seconds())
	})
}

func TestAdversarialCanaryExclusionInMetricsAndErrors(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	canaries := []string{
		"canary-billing@example.com",
		"canary-org-email@example.com",
		"CANARY_CUSTOMER_CORP",
		"CANARY_INVOICE_987654",
		"$12,345.67",
		"CANARY_FREE_TEXT_DESCRIPTION",
		"CANARY_PLAN_IDENTIFIER",
		"CANARY_SECRET_TOKEN",
		"sub-canary-id-999",
	}

	t.Run("success_payload_strips_all_canaries", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		srv := newMockSubscriptionServer("synth-org", "org-synth-500", "sub-canary-id-999")
		fs := fullCurrentFeatureSetAttrs()
		fs["description"] = "CANARY_FREE_TEXT_DESCRIPTION"
		fs["identifier"] = "CANARY_PLAN_IDENTIFIER"
		fs["name"] = "CANARY_CUSTOMER_CORP"
		fs["plan"] = "CANARY_PLAN_IDENTIFIER"
		srv.featureSets = []map[string]any{makeFeatureSet("fs-canary", fs)}

		sub := fullSubscriptionAttrs(now.Add(24 * time.Hour).Format(time.RFC3339))
		sub["billing-email"] = "canary-billing@example.com"
		sub["customer-name"] = "CANARY_CUSTOMER_CORP"
		sub["invoice-id"] = "CANARY_INVOICE_987654"
		sub["amount-cents"] = 987654
		sub["price"] = "$12,345.67"
		sub["notes"] = "CANARY_FREE_TEXT_DESCRIPTION"
		sub["secret"] = "CANARY_SECRET_TOKEN"
		srv.subscription = sub

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}

		summaryJSON, err := json.Marshal(summary)
		if err != nil {
			t.Fatalf("marshal summary: %v", err)
		}
		view := store.Read()
		viewJSON, err := json.Marshal(view)
		if err != nil {
			t.Fatalf("marshal view: %v", err)
		}
		combined := string(summaryJSON) + "\n" + string(viewJSON)
		for _, canary := range canaries {
			if strings.Contains(combined, canary) {
				t.Errorf("canary %q leaked into summary or snapshot view", canary)
			}
		}
	})

	t.Run("upstream_error_bodies_do_not_leak_canaries", func(t *testing.T) {
		clk := scheduler.NewFakeClock(now)
		store, cat := newTestStore(t, clk)

		srv := newMockSubscriptionServer("synth-org", "org-synth-501", "sub-canary-id-999")
		srv.errorTitle = "Forbidden for canary-billing@example.com ($12,345.67)"
		srv.errorDetail = "Customer CANARY_CUSTOMER_CORP invoice CANARY_INVOICE_987654 token CANARY_SECRET_TOKEN"
		srv.setStatus("/api/v2/organizations/synth-org", http.StatusForbidden)

		ts := httptest.NewServer(srv)
		defer ts.Close()

		col, err := subscription.NewCollector(subscription.Config{
			Writer:    store,
			Catalogue: cat,
			Clock:     clk.Now,
		})
		if err != nil {
			t.Fatalf("NewCollector: %v", err)
		}

		_, err = col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
		if err == nil {
			t.Fatal("expected error")
		}

		view := store.Read()
		var lastErr string
		if len(view.Partitions) > 0 {
			lastErr = view.Partitions[0].LastError
		}
		combined := err.Error() + "\n" + lastErr
		for _, canary := range canaries {
			if strings.Contains(combined, canary) {
				t.Errorf("canary %q leaked into error string or PartitionStatus.LastError: %s", canary, combined)
			}
		}
	})
}

func TestOrgFallbackWithInventoryProviderAndSummaryClone(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	store, cat := newTestStore(t, clk)

	inv := staticInventory{
		snaps: map[string]inventory.OrgInventory{
			"synth-org": {
				OrganizationName: "synth-org",
				OrganizationID:   "org-inv-99",
			},
		},
	}

	srv := newMockSubscriptionServer("synth-org", "org-inv-99", "")
	srv.setStatus("/api/v2/organizations/synth-org", http.StatusForbidden)
	srv.featureSets = []map[string]any{makeFeatureSet("fs-1", fullCurrentFeatureSetAttrs())}

	ts := httptest.NewServer(srv)
	defer ts.Close()

	col, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Inventory: inv,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	summary, err := col.Collect(context.Background(), config.OrganizationConfig{Name: "synth-org"}, newTestClient(t, ts.URL, "synth-org", clk))
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoveragePartial {
		t.Errorf("Coverage = %q, want partial", summary.Coverage)
	}
	if summary.SubscriptionStatus != subscription.SurfaceDenied {
		t.Errorf("SubscriptionStatus = %q, want denied", summary.SubscriptionStatus)
	}

	cloned := summary.Clone()
	cloned.Ceilings[subscription.CeilingDefaultAgents] = 999
	cloned.Features[subscription.FeatureSSO] = false
	if summary.Ceilings[subscription.CeilingDefaultAgents] == 999 {
		t.Error("Clone shared Ceilings map")
	}
	if !summary.Features[subscription.FeatureSSO] {
		t.Error("Clone shared Features map")
	}
}

func TestContextCancellationPreservesSentinelAndHealthyPartition(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(now)
	store, cat := newTestStore(t, clk)

	srv := newMockSubscriptionServer("synth-org", "org-synth-cancel", "sub-cancel-1")
	srv.featureSets = []map[string]any{makeFeatureSet("fs-1", fullCurrentFeatureSetAttrs())}
	srv.subscription = fullSubscriptionAttrs(now.Add(24 * time.Hour).Format(time.RFC3339))

	ts := httptest.NewServer(srv)
	defer ts.Close()

	col, err := subscription.NewCollector(subscription.Config{
		Writer:    store,
		Catalogue: cat,
		Clock:     clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	client := newTestClient(t, ts.URL, "synth-org", clk)
	org := config.OrganizationConfig{Name: "synth-org", ID: "org-synth-cancel"}

	// Initial healthy collection populates the partition.
	summary, err := col.Collect(context.Background(), org, client)
	if err != nil {
		t.Fatalf("initial Collect: %v", err)
	}
	if summary.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("initial Coverage = %q, want healthy", summary.Coverage)
	}

	// Cancel context before a subsequent collection; transport returns *transport.Error
	// wrapping context.Canceled. Sanitization must preserve context.Canceled so
	// callers recognize cancellation and the existing healthy partition stays healthy.
	clk.Advance(5 * time.Minute)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = col.Collect(canceledCtx, org, client)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Collect err = %v, want errors.Is(err, context.Canceled)", err)
	}

	view := store.Read()
	if len(view.Partitions) != 1 {
		t.Fatalf("partitions = %d, want 1", len(view.Partitions))
	}
	if view.Partitions[0].Coverage != snapshot.CoverageHealthy {
		t.Errorf("partition Coverage = %q, want healthy (cancellation must not degrade partition)", view.Partitions[0].Coverage)
	}
	if view.Partitions[0].LastError != "" {
		t.Errorf("partition LastError = %q, want empty on cancellation", view.Partitions[0].LastError)
	}

	// DeadlineExceeded wrapped in *transport.Error must also remain recognizable.
	deadlineCtx, deadlineCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer deadlineCancel()

	_, err = col.Collect(deadlineCtx, org, client)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline Collect err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
	}
}

type staticInventory struct {
	snaps map[string]inventory.OrgInventory
}

func (s staticInventory) Snapshot(orgName string) (inventory.OrgInventory, bool) {
	inv, ok := s.snaps[orgName]
	return inv.Clone(), ok
}
