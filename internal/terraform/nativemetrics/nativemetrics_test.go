package nativemetrics_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func loadNativeFixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "fixture", "testdata", "metrics", "native_metrics.txt"))
	if err != nil {
		t.Fatalf("read native_metrics.txt: %v", err)
	}
	return b
}

func TestExtraInstrumentsRegisterCleanlyWithPromExporter(t *testing.T) {
	cat, err := telemetry.DefaultCatalogue().WithExtra(nativemetrics.ExtraInstruments()...)
	if err != nil {
		t.Fatalf("DefaultCatalogue().WithExtra: %v", err)
	}

	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if _, err := promexporter.NewCollector(store); err != nil {
		t.Fatalf("promexporter.NewCollector: %v", err)
	}

	// Verify every family in native_metrics.txt is allowlisted and registered.
	raw := loadNativeFixture(t)
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	for famName := range families {
		spec, ok := nativemetrics.LookupFamily(famName)
		if !ok {
			t.Fatalf("fixture family %q missing from nativemetrics allowlist", famName)
		}
		if _, ok := cat.Lookup(spec.InstrumentName); !ok {
			t.Fatalf("instrument %q for family %q missing from ExtraInstruments", spec.InstrumentName, famName)
		}
	}
	if len(nativemetrics.AllowedFamilies()) != len(families) {
		t.Fatalf("AllowedFamilies() = %d, fixture families = %d", len(nativemetrics.AllowedFamilies()), len(families))
	}
}

func TestParseExpositionHygieneDeduplicationAndStaleSamples(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 30, 0, 0, time.UTC)
	freshTS := now.Add(-90 * time.Second).UnixMilli()
	staleTS := now.Add(-10 * time.Minute).UnixMilli()

	exposition := strings.Join([]string{
		"# HELP go_goroutines Unapproved runtime metric that must be dropped.",
		"# TYPE go_goroutines gauge",
		"go_goroutines 42",
		"",
		"# HELP terraform_tfc_agents Number of agents in any status by pool.",
		"# TYPE terraform_tfc_agents gauge",
		// Duplicate series differing only in extra unknown & forbidden labels -> deduplicated, no double counting.
		`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="busy",pod="pod-a",run_id="run-secret",email="user@example.com"} 3`,
		`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="busy",pod="pod-b",cluster="eu-1"} 3`,
		// Unknown enum value clamps to "unknown".
		`terraform_tfc_agents{agent_pool_id="apool-ex-02",organization_id="org-example-01",status="hibernating"} 2`,
		// Wrong org -> dropped.
		`terraform_tfc_agents{agent_pool_id="apool-other",organization_id="org-other-99",status="idle"} 9`,
		"",
		"# HELP terraform_stacks_billable_resources Number of billable resources under management across Stacks in the organization.",
		"# TYPE terraform_stacks_billable_resources gauge",
		// Carries explicit fresh timestamp (90s old) -> preserved!
		"terraform_stacks_billable_resources{organization_id=\"org-example-01\"} 24 " + formatMillis(freshTS),
		"",
		"# HELP terraform_team_token_age_count Number of team tokens by age bucket.",
		"# TYPE terraform_team_token_age_count gauge",
		// Stale sample (10m old > 5m MaxSampleAge) -> dropped!
		"terraform_team_token_age_count{age_bucket=\"0-30d\",organization_id=\"org-example-01\"} 5 " + formatMillis(staleTS),
		// Unknown age bucket -> clamped to "unknown", explicit fresh timestamp preserved.
		"terraform_team_token_age_count{age_bucket=\"10y\",organization_id=\"org-example-01\"} 1 " + formatMillis(freshTS),
		"",
		"# HELP terraform_run_transitions_total Cumulative count of run transitions.",
		"# TYPE terraform_run_transitions_total counter",
		// Exact duplicate counter series -> deduplicated without summing (5, not 10).
		`terraform_run_transitions_total{organization_id="org-example-01",phase="planning",extra="a"} 5`,
		`terraform_run_transitions_total{organization_id="org-example-01",phase="planning",extra="b"} 5`,
		`terraform_run_transitions_total{organization_id="org-example-01",phase="custom_phase"} 2`,
	}, "\n")

	res, err := nativemetrics.ParseExposition([]byte(exposition), nativemetrics.ParseOptions{
		OrganizationID: "org-example-01",
		Now:            now,
		MaxSampleAge:   5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("ParseExposition: %v", err)
	}

	if res.Stats.UnknownFamiliesDropped != 1 {
		t.Errorf("UnknownFamiliesDropped = %d, want 1", res.Stats.UnknownFamiliesDropped)
	}
	if res.Stats.ForbiddenLabelsDropped < 2 {
		t.Errorf("ForbiddenLabelsDropped = %d, want >= 2", res.Stats.ForbiddenLabelsDropped)
	}
	if res.Stats.ExtraLabelsDropped < 4 {
		t.Errorf("ExtraLabelsDropped = %d, want >= 4", res.Stats.ExtraLabelsDropped)
	}
	if res.Stats.CrossOrgSamplesDropped != 1 {
		t.Errorf("CrossOrgSamplesDropped = %d, want 1", res.Stats.CrossOrgSamplesDropped)
	}
	if res.Stats.StaleSamplesDropped != 1 {
		t.Errorf("StaleSamplesDropped = %d, want 1", res.Stats.StaleSamplesDropped)
	}
	if res.Stats.DuplicateSeriesDropped != 2 {
		t.Errorf("DuplicateSeriesDropped = %d, want 2", res.Stats.DuplicateSeriesDropped)
	}
	if !res.Stats.HasExplicitTimestamps {
		t.Fatal("expected HasExplicitTimestamps=true")
	}
	if res.Stats.OldestSampleAge != 90*time.Second {
		t.Errorf("OldestSampleAge = %v, want 90s", res.Stats.OldestSampleAge)
	}

	// Verify exact normalized samples without double counting or stale values.
	found := make(map[string]telemetry.Observation)
	for _, s := range res.Samples {
		key := s.Observation.Instrument + "|" + attrSummary(s.Observation)
		if _, dup := found[key]; dup {
			t.Fatalf("unexpected duplicate parsed sample key %q", key)
		}
		found[key] = s.Observation
	}

	if obs, ok := found[nativemetrics.MetricNativeAgentCount+"|pool=apool-ex-01,status=busy"]; !ok || obs.Value != 3 {
		t.Fatalf("agent busy sample = (%v, %+v), want value 3", ok, obs)
	}
	if obs, ok := found[nativemetrics.MetricNativeAgentCount+"|pool=apool-ex-02,status=unknown"]; !ok || obs.Value != 2 {
		t.Fatalf("agent unknown-clamped sample = (%v, %+v), want value 2", ok, obs)
	}
	if obs, ok := found[nativemetrics.MetricNativeStacksBillableResources+"|"]; !ok || obs.Value != 24 || !obs.ObservedAt.Equal(now.Add(-90*time.Second)) {
		t.Fatalf("stacks sample = (%v, %+v), want value 24 at %v", ok, obs, now.Add(-90*time.Second))
	}
	if _, ok := found[nativemetrics.MetricNativeTeamTokenAgeCount+"|age_bucket=0-30d"]; ok {
		t.Fatal("stale 0-30d team token sample should have been dropped")
	}
	if obs, ok := found[nativemetrics.MetricNativeTeamTokenAgeCount+"|age_bucket=unknown"]; !ok || obs.Value != 1 {
		t.Fatalf("token age unknown-clamped sample = (%v, %+v), want value 1", ok, obs)
	}
	if obs, ok := found[nativemetrics.MetricNativeRunTransitions+"|phase=planning"]; !ok || obs.Value != 5 {
		t.Fatalf("run transitions planning = (%v, %+v), want 5 (no double count)", ok, obs)
	}
	if obs, ok := found[nativemetrics.MetricNativeRunTransitions+"|phase=unknown"]; !ok || obs.Value != 2 {
		t.Fatalf("run transitions unknown phase = (%v, %+v), want 2", ok, obs)
	}
}

func TestOverlapPrecedencePreferAPIAndFallback(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-native-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	client, err := transport.NewNativeMetricsClient(transport.ClientConfig{
		Origin:       ts.URL,
		Organization: "example-org",
		Principal:    "native-metrics",
		AuthScope:    transport.AuthScopeNativeMetrics,
		Token:        config.NewSecret("synthetic-native-token"),
		Clock:        clk,
		Sleep:        clk.Sleep,
	})
	if err != nil {
		t.Fatalf("NewNativeMetricsClient: %v", err)
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         client,
		OrganizationID: "org-example-01",
		Interval:       1 * time.Minute,
		MaxSampleAge:   5 * time.Minute,
		OverlapPolicy:  nativemetrics.OverlapPreferAPI,
		Catalogue:      cat,
		Writer:         store,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Publish healthy API partitions for agents, inventory, and runs.
	publishHealthyAPIPartitions(t, store, start)

	ctx := context.Background()
	res1, err := collector.CollectOnce(ctx)
	if err != nil {
		t.Fatalf("CollectOnce (API healthy): %v", err)
	}
	if res1.OverlappingFamiliesSuppressed != 4 {
		t.Fatalf("OverlappingFamiliesSuppressed = %d, want 4", res1.OverlappingFamiliesSuppressed)
	}

	view1 := store.ReadAt(start)
	// Confirm overlapping native instruments are absent while native-only ones are present.
	assertNoInstrument(t, view1, nativemetrics.MetricNativeAgentCount)
	assertNoInstrument(t, view1, nativemetrics.MetricNativeWorkspaceManagedResources)
	assertNoInstrument(t, view1, nativemetrics.MetricNativeWorkspaceCurrentRunStatusCount)
	assertNoInstrument(t, view1, nativemetrics.MetricNativeRunCompleted)

	assertHasGauge(t, view1, nativemetrics.MetricNativeStacksBillableResources, 24)
	assertHasCounter(t, view1, nativemetrics.MetricNativeRunTransitions, 5, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"})
	assertHasCounter(t, view1, nativemetrics.MetricNativeVCSIngressRequests, 3, telemetry.Attribute{Key: nativemetrics.AttrVCSProvider, Value: "github"}, telemetry.Attribute{Key: telemetry.AttrStatusClass, Value: "2xx"})

	// Mark API agents partition as denied and let runs partition expire; inventory stays healthy.
	if err := store.RecordFailure(snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: "org-example-01",
		Collector:      "agents",
		Scope:          telemetry.ScopeOrganization,
	}, snapshot.CoverageDenied, 2*time.Minute, start.Add(1*time.Minute), "403 forbidden"); err != nil {
		t.Fatalf("RecordFailure agents: %v", err)
	}
	// Advance clock by 4m (runs interval was 1m -> expired after 3m; refresh inventory at +3m30s so it stays healthy).
	clk.Advance(3*time.Minute + 30*time.Second)
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-example-01",
			Collector:      "inventory",
			Scope:          telemetry.ScopeOrganization,
		},
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-example-01", 186).WithObservedAt(clk.Now()),
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: clk.Now(),
		Interval:    5 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("Publish inventory refresh: %v", err)
	}
	clk.Advance(30 * time.Second) // now = start + 4m

	res2, err := collector.CollectOnce(ctx)
	if err != nil {
		t.Fatalf("CollectOnce (agents denied, runs stale, inventory healthy): %v", err)
	}
	// Only the 2 inventory-overlapping families should remain suppressed.
	if res2.OverlappingFamiliesSuppressed != 2 {
		t.Fatalf("OverlappingFamiliesSuppressed = %d, want 2", res2.OverlappingFamiliesSuppressed)
	}

	view2 := store.ReadAt(clk.Now())
	assertHasGaugeValueAny(t, view2, nativemetrics.MetricNativeAgentCount)
	assertNoInstrument(t, view2, nativemetrics.MetricNativeWorkspaceManagedResources)
	assertNoInstrument(t, view2, nativemetrics.MetricNativeWorkspaceCurrentRunStatusCount)
	// Runs completed fell back with delta 0 on unchanged upstream counter (baseline was tracked while suppressed, no double count!).
	assertHasCounter(t, view2, nativemetrics.MetricNativeRunCompleted, 0, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "applied"})

	// Native-only counters must NOT have double-counted across the two identical scrapes!
	assertHasCounter(t, view2, nativemetrics.MetricNativeRunTransitions, 5, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"})
	assertHasCounter(t, view2, nativemetrics.MetricNativeVCSIngressRequests, 3, telemetry.Attribute{Key: nativemetrics.AttrVCSProvider, Value: "github"}, telemetry.Attribute{Key: telemetry.AttrStatusClass, Value: "2xx"})

	// Verify zero POST / token creation calls on fixture server.
	acct := srv.Accounting().Snapshot()
	if acct.ByMethod[http.MethodPost] != 0 {
		t.Fatalf("unexpected POST calls: %d", acct.ByMethod[http.MethodPost])
	}
	if acct.ByRoute["/api/v2/organizations/{organization_name}/metrics-tokens"] != 0 {
		t.Fatalf("unexpected metrics-tokens admin calls")
	}
	if acct.ByRoute["/telemetry/hcpt/{organization_id}/metrics"] != 2 {
		t.Fatalf("native metrics route count = %d, want 2", acct.ByRoute["/telemetry/hcpt/{organization_id}/metrics"])
	}
}

func TestOverlapEmitNativeOptInAndAllStaleRejection(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	publishHealthyAPIPartitions(t, store, now)

	_, ts, err := fixture.StartTestServer(fixture.Options{ValidTokens: []string{"synthetic-native-token"}})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	client, err := transport.NewNativeMetricsClient(transport.ClientConfig{
		Origin:       ts.URL,
		Organization: "example-org",
		AuthScope:    transport.AuthScopeNativeMetrics,
		Token:        config.NewSecret("synthetic-native-token"),
	})
	if err != nil {
		t.Fatalf("NewNativeMetricsClient: %v", err)
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         client,
		OrganizationID: "org-example-01",
		OverlapPolicy:  nativemetrics.OverlapEmitNative,
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	res, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce: %v", err)
	}
	if res.OverlappingFamiliesSuppressed != 0 {
		t.Fatalf("OverlappingFamiliesSuppressed = %d, want 0 under OverlapEmitNative", res.OverlappingFamiliesSuppressed)
	}
	view := store.ReadAt(now)
	assertHasGaugeValueAny(t, view, nativemetrics.MetricNativeAgentCount)
	assertHasGaugeValueAny(t, view, nativemetrics.MetricNativeWorkspaceManagedResources)
	assertHasGaugeValueAny(t, view, nativemetrics.MetricNativeWorkspaceCurrentRunStatusCount)
	assertHasCounter(t, view, nativemetrics.MetricNativeRunCompleted, 1, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "applied"})

	// Now verify all-stale exposition yields CoverageStale via fake fetcher.
	staleFetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte("# TYPE terraform_stacks_billable_resources gauge\n" +
			"terraform_stacks_billable_resources{organization_id=\"org-example-01\"} 99 " +
			formatMillis(now.Add(-20*time.Minute).UnixMilli()) + "\n"),
	}
	staleStore, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore stale: %v", err)
	}
	staleCollector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         staleFetcher,
		OrganizationID: "org-example-01",
		MaxSampleAge:   5 * time.Minute,
		Catalogue:      cat,
		Writer:         staleStore,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector stale: %v", err)
	}
	staleRes, err := staleCollector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce stale: %v", err)
	}
	if staleRes.Coverage != snapshot.CoverageStale {
		t.Fatalf("Coverage = %q, want %q", staleRes.Coverage, snapshot.CoverageStale)
	}
	if staleRes.Stats.StaleSamplesDropped != 1 || len(staleRes.Gauges) != 0 {
		t.Fatalf("expected 1 stale dropped and 0 gauges, got dropped=%d gauges=%d", staleRes.Stats.StaleSamplesDropped, len(staleRes.Gauges))
	}
}

func TestSchedulerAndPromExporterZeroUpstreamOnConcurrentScrapes(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)

	srv, ts, err := fixture.StartTestServer(fixture.Options{
		Clock:       clk,
		ValidTokens: []string{"synthetic-api-token", "synthetic-native-token"},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	defer ts.Close()

	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
		snapshot.WithResource(telemetry.Resource{
			ServiceName:       "hcp2otel",
			ServiceVersion:    "test",
			ServiceInstanceID: "inst-native-1",
		}),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	budget, err := schedule.NewBudgetFromConfig(
		config.SchedulerConfig{
			RequestsPerSecond:         10,
			OrganizationRunsPerMinute: 20,
		},
		schedule.WithBudgetClock(clk),
		schedule.WithRequestRecorder(store),
		schedule.WithCatalogue(cat),
	)
	if err != nil {
		t.Fatalf("NewBudgetFromConfig: %v", err)
	}
	adapter := schedule.NewTransportAdapter(budget, schedule.WithOrganizationIDs(map[string]string{
		"example-org": "org-example-01",
	}))

	orgClients, err := transport.NewOrgClients(config.OrganizationConfig{
		Name:   "example-org",
		ID:     "org-example-01",
		APIURL: ts.URL,
		Token:  config.NewSecret("synthetic-api-token"),
		NativeMetrics: config.OrganizationNativeMetricsConfig{
			Enabled: true,
			APIURL:  ts.URL,
			Token:   config.NewSecret("synthetic-native-token"),
		},
	}, transport.OrgClientOptions{
		Clock:      clk,
		Sleep:      clk.Sleep,
		BudgetHook: adapter,
		Observer:   adapter,
	})
	if err != nil {
		t.Fatalf("NewOrgClients: %v", err)
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         orgClients.NativeMetrics,
		OrganizationID: "org-example-01",
		Interval:       1 * time.Minute,
		Catalogue:      cat,
		Writer:         store,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Publish healthy API partitions so PreferAPI suppresses overlapping native signals.
	publishHealthyAPIPartitions(t, store, start)

	sched, err := scheduler.New(scheduler.Config{
		Workers:       2,
		InitialJitter: scheduler.NoJitter,
		Clock:         clk,
		ClassifyError: schedule.ClassifyError,
		Budget:        budget,
	})
	if err != nil {
		t.Fatalf("scheduler.New: %v", err)
	}
	if err := sched.Register(collector.NewJob(nativemetrics.WithJobMaxJitter(scheduler.NoJitter))); err != nil {
		t.Fatalf("sched.Register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sched.Start(ctx); err != nil {
		t.Fatalf("sched.Start: %v", err)
	}
	defer sched.Stop()

	// Wait for the initial scheduled native_metrics run to complete.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := sched.Stats()
		if len(st.Jobs) == 1 && st.Jobs[0].TotalSuccesses >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := sched.Stats(); len(st.Jobs) != 1 || st.Jobs[0].TotalSuccesses != 1 {
		t.Fatalf("expected 1 native metrics scheduled run, got %+v", st.Jobs)
	}

	promSrv, err := promexporter.NewServer(config.PrometheusConfig{
		Enabled: true,
		Listen:  "127.0.0.1:0",
	}, store)
	if err != nil {
		t.Fatalf("promexporter.NewServer: %v", err)
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- promSrv.Serve()
	}()
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		_ = promSrv.Shutdown(shutCtx)
		<-serveErr
	}()

	beforeScrapes := srv.Accounting().Total()
	if beforeScrapes != 1 {
		t.Fatalf("expected 1 upstream request from scheduled poll before scrapes, got %d", beforeScrapes)
	}

	// Execute 10 concurrent local Prometheus scrapes and confirm 0 upstream calls.
	const numScrapes = 10
	var wg sync.WaitGroup
	bodies := make([]string, numScrapes)
	errs := make([]error, numScrapes)
	httpClient := &http.Client{Timeout: 3 * time.Second}

	for i := range numScrapes {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := httpClient.Get(promSrv.URL())
			if err != nil {
				errs[idx] = err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errs[idx] = http.ErrServerClosed
				return
			}
			b, err := io.ReadAll(resp.Body)
			if err != nil {
				errs[idx] = err
				return
			}
			bodies[idx] = string(b)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("scrape %d failed: %v", i, err)
		}
	}

	afterScrapes := srv.Accounting().Total()
	if afterScrapes != beforeScrapes {
		t.Fatalf("local Prometheus scrapes triggered upstream calls: before=%d after=%d", beforeScrapes, afterScrapes)
	}
	if srv.Accounting().MethodCount(http.MethodPost) != 0 {
		t.Fatalf("expected 0 POST calls, got %d", srv.Accounting().MethodCount(http.MethodPost))
	}

	// Verify scraped body exposes native-only metrics and suppresses overlapping ones.
	body := bodies[0]
	for _, want := range []string{
		"hcp_terraform_native_stacks_billable_resources{",
		"hcp_terraform_native_run_transitions_total{",
		"hcp_terraform_native_vcs_ingress_requests_total{",
		"hcp_terraform_native_team_token_age_count{",
		"hcp_terraform_native_run_concurrent{",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("Prometheus scrape output missing %q", want)
		}
	}
	for _, unwanted := range []string{
		"hcp_terraform_native_agent_count{",
		"hcp_terraform_native_workspace_managed_resources{",
		"hcp_terraform_native_run_completed_total{",
		"hcp_terraform_native_workspace_current_run_status_count{",
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("Prometheus scrape output unexpectedly contains overlapping metric %q", unwanted)
		}
	}
}

func TestCounterDeltasResetsAndWorkspaceAdmissionCap(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	wsLimit := 2
	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
	}
	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		WorkspaceLimit: &wsLimit,
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Scrape 1: 4 workspaces (limit=2 -> 2 admitted workspace series, all 4 included in org & project rollups).
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_vcs_ingress_request_total counter",
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200"} 3`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-b",vcs_provider="github",status="200"} 4`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-2",workspace="ws-c",vcs_provider="github",status="200"} 5`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-2",workspace="ws-d",vcs_provider="github",status="200"} 6`,
	}, "\n"))
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #1: %v", err)
	}

	view1 := store.ReadAt(now)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 18)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-1", "", 7)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-2", "", 11)
	if wsCount := countCounterByScope(view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace); wsCount != 2 {
		t.Fatalf("workspace counter series count = %d, want 2", wsCount)
	}

	// Scrape 2: identical values -> zero deltas, totals stay at 18 / 7 / 11 (no double counting).
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #2: %v", err)
	}
	view2 := store.ReadAt(now)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 18)

	// Scrape 3: ws-a increments from 3 to 5 (+2), ws-c resets from 5 to 2 (+2). Total becomes 18 + 4 = 22.
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_vcs_ingress_request_total counter",
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200"} 5`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-b",vcs_provider="github",status="200"} 4`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-2",workspace="ws-c",vcs_provider="github",status="200"} 2`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-2",workspace="ws-d",vcs_provider="github",status="200"} 6`,
	}, "\n"))
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #3: %v", err)
	}
	view3 := store.ReadAt(now)
	assertHasCounterScope(t, view3, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 22)
	assertHasCounterScope(t, view3, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-1", "", 9)
	assertHasCounterScope(t, view3, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-2", "", 13)
}

type stubFetcher struct {
	origin string
	org    string
	body   []byte
	err    error
}

func (s *stubFetcher) GetNativeMetrics(_ context.Context, _ string, _ ...transport.RequestOption) (*transport.NativeMetricsResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &transport.NativeMetricsResponse{Body: s.body, ContentType: "text/plain"}, nil
}
func (s *stubFetcher) Origin() string       { return s.origin }
func (s *stubFetcher) Organization() string { return s.org }
func (s *stubFetcher) Principal() string    { return "default" }

func publishHealthyAPIPartitions(t *testing.T, store *snapshot.Store, at time.Time) {
	t.Helper()
	parts := []struct {
		collector string
		interval  time.Duration
		obs       telemetry.Observation
	}{
		{
			collector: "agents",
			interval:  2 * time.Minute,
			obs:       telemetry.NewGauge(telemetry.MetricAgentCount, telemetry.ScopeOrganization, "org-example-01", 1, telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-ex-01"}, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"}).WithObservedAt(at),
		},
		{
			collector: "inventory",
			interval:  5 * time.Minute,
			obs:       telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-example-01", 186).WithObservedAt(at),
		},
		{
			collector: "runs",
			interval:  1 * time.Minute,
			obs:       telemetry.NewGauge(telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", 1, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"}).WithObservedAt(at),
		},
	}
	for _, p := range parts {
		if err := store.Publish(snapshot.PartitionUpdate{
			Key: snapshot.PartitionKey{
				Product:        "terraform",
				Host:           "app.terraform.io",
				OrganizationID: "org-example-01",
				Collector:      p.collector,
				Scope:          telemetry.ScopeOrganization,
			},
			Observations: []telemetry.Observation{p.obs},
			Coverage:     snapshot.CoverageHealthy,
			CollectedAt:  at,
			Interval:     p.interval,
			Complete:     true,
		}); err != nil {
			t.Fatalf("Publish API partition %s: %v", p.collector, err)
		}
	}
}

func assertNoInstrument(t *testing.T, view *snapshot.ReadView, instrument string) {
	t.Helper()
	for _, g := range view.Gauges {
		if g.Instrument == instrument {
			t.Fatalf("unexpected gauge %q present in ReadView", instrument)
		}
	}
	for _, c := range view.Counters {
		if c.Observation.Instrument == instrument {
			t.Fatalf("unexpected counter %q present in ReadView", instrument)
		}
	}
}

func assertHasGauge(t *testing.T, view *snapshot.ReadView, instrument string, want float64) {
	t.Helper()
	for _, g := range view.Gauges {
		if g.Instrument == instrument && g.Value == want {
			return
		}
	}
	t.Fatalf("gauge %q=%v not found in ReadView", instrument, want)
}

func assertHasGaugeValueAny(t *testing.T, view *snapshot.ReadView, instrument string) {
	t.Helper()
	for _, g := range view.Gauges {
		if g.Instrument == instrument {
			return
		}
	}
	t.Fatalf("expected gauge %q in ReadView", instrument)
}

func assertHasCounter(t *testing.T, view *snapshot.ReadView, instrument string, want float64, attrs ...telemetry.Attribute) {
	t.Helper()
	for _, c := range view.Counters {
		if c.Observation.Instrument != instrument {
			continue
		}
		if attrsMatch(c.Observation.Attributes, attrs) {
			if c.Observation.Value != want {
				t.Fatalf("counter %q %v = %v, want %v", instrument, attrs, c.Observation.Value, want)
			}
			return
		}
	}
	t.Fatalf("counter %q %v not found in ReadView", instrument, attrs)
}

func assertHasCounterScope(t *testing.T, view *snapshot.ReadView, instrument string, scope telemetry.Scope, projID, wsID string, want float64) {
	t.Helper()
	for _, c := range view.Counters {
		o := c.Observation
		if o.Instrument == instrument && o.Scope == scope && o.ProjectID == projID && o.WorkspaceID == wsID {
			if o.Value != want {
				t.Fatalf("counter %q (%s, proj=%q, ws=%q) = %v, want %v", instrument, scope, projID, wsID, o.Value, want)
			}
			return
		}
	}
	t.Fatalf("counter %q (%s, proj=%q, ws=%q) not found", instrument, scope, projID, wsID)
}

func countCounterByScope(view *snapshot.ReadView, instrument string, scope telemetry.Scope) int {
	n := 0
	for _, c := range view.Counters {
		if c.Observation.Instrument == instrument && c.Observation.Scope == scope {
			n++
		}
	}
	return n
}

func attrsMatch(got, want []telemetry.Attribute) bool {
	if len(got) != len(want) {
		return false
	}
	m := make(map[string]string, len(got))
	for _, a := range got {
		m[a.Key] = a.Value
	}
	for _, w := range want {
		if m[w.Key] != w.Value {
			return false
		}
	}
	return true
}

func attrSummary(obs telemetry.Observation) string {
	parts := make([]string, len(obs.Attributes))
	for i, a := range obs.Attributes {
		parts[i] = a.Key + "=" + a.Value
	}
	return strings.Join(parts, ",")
}

func formatMillis(ms int64) string {
	return strconv.FormatInt(ms, 10)
}

func TestFaultCoverageRetentionSourceAgeAndOTLPBuild(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	res := telemetry.Resource{
		ServiceName:       "hcp2otel",
		ServiceVersion:    "test",
		ServiceInstanceID: "inst-native-otlp",
	}
	store, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(clk.Now),
		snapshot.WithResource(res),
	)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Sample carries a 120s-old timestamp (within 5m MaxSampleAge).
	sampleTS := start.Add(-120 * time.Second).UnixMilli()
	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_stacks_billable_resources gauge",
			`terraform_stacks_billable_resources{organization_id="org-example-01"} 42 ` + formatMillis(sampleTS),
			"# TYPE terraform_run_transitions_total counter",
			`terraform_run_transitions_total{organization_id="org-example-01",phase="planning"} 7 ` + formatMillis(sampleTS),
		}, "\n") + "\n"),
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		Interval:       1 * time.Minute,
		MaxSampleAge:   5 * time.Minute,
		OverlapPolicy:  nativemetrics.OverlapSuppressOverlapping,
		Catalogue:      cat,
		Writer:         store,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	scrapeRes, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce: %v", err)
	}
	if !scrapeRes.CollectedAt.Equal(start.Add(-120 * time.Second)) {
		t.Fatalf("CollectedAt = %v, want %v", scrapeRes.CollectedAt, start.Add(-120*time.Second))
	}

	view := store.ReadAt(start)
	// The last success of native_metrics must be the source sample time, 120s ago.
	assertLastSuccessAge(t, view, nativemetrics.CollectorName, 120)

	// Verify OTLP BuildResourceMetrics accepts all native metrics cleanly.
	rm, points, err := otlp.BuildResourceMetrics(view, res, cat)
	if err != nil {
		t.Fatalf("otlp.BuildResourceMetrics: %v", err)
	}
	if points == 0 || len(rm.ScopeMetrics) == 0 {
		t.Fatalf("expected non-empty OTLP ResourceMetrics, got points=%d", points)
	}

	// Inject transient 503 -> CoverageUnavailable, prior gauge (42) retained intact.
	clk.Advance(30 * time.Second)
	fetcher.err = &transport.Error{Class: transport.ClassTransient, StatusCode: 503, Message: "service unavailable"}
	if _, err := collector.CollectOnce(context.Background()); err == nil {
		t.Fatal("expected transient error")
	}
	viewUnavail := store.ReadAt(clk.Now())
	assertHasGauge(t, viewUnavail, nativemetrics.MetricNativeStacksBillableResources, 42)
	assertCollectionStatus(t, viewUnavail, nativemetrics.CollectorName, snapshot.CoverageUnavailable)

	// Inject 403 denied -> CoverageDenied, scheduler classifies as ErrorDenied.
	fetcher.err = &transport.Error{Class: transport.ClassDenied, StatusCode: 403, Message: "forbidden"}
	_, err = collector.CollectOnce(context.Background())
	if err == nil {
		t.Fatal("expected denied error")
	}
	if cls := schedule.ClassifyError(err); cls.Kind != scheduler.ErrorDenied {
		t.Fatalf("ClassifyError = %v, want ErrorDenied", cls.Kind)
	}
	viewDenied := store.ReadAt(clk.Now())
	assertCollectionStatus(t, viewDenied, nativemetrics.CollectorName, snapshot.CoverageDenied)
}

func TestConfigValidationErrors(t *testing.T) {
	if _, err := nativemetrics.NewCollector(nativemetrics.Config{}); !errors.Is(err, nativemetrics.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil client, got %v", err)
	}
	f := &stubFetcher{origin: "https://api.cloud.hashicorp.com", org: "example-org"}
	if _, err := nativemetrics.NewCollector(nativemetrics.Config{Client: f, OrganizationID: "bad org"}); !errors.Is(err, nativemetrics.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for unsafe org ID, got %v", err)
	}
	if _, err := nativemetrics.NewCollector(nativemetrics.Config{Client: f, OrganizationID: "org-example-01", OverlapPolicy: "bogus"}); !errors.Is(err, nativemetrics.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid overlap policy, got %v", err)
	}
	if _, err := nativemetrics.NewCollector(nativemetrics.Config{Client: f, OrganizationID: "org-example-01", Catalogue: telemetry.DefaultCatalogue()}); !errors.Is(err, telemetry.ErrUnknownInstrument) {
		t.Fatalf("expected ErrUnknownInstrument when ExtraInstruments missing, got %v", err)
	}
}

func TestSameClassHTTPStatusesPreserveSourceSeriesAndSumDeltas(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_vcs_ingress_request_total counter",
			`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200"} 3`,
			// Identical raw source series with extra unknown label -> deduplicated (not summed!).
			`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200",pod="p2"} 3`,
			// Distinct raw source series in the same 2xx class -> preserved & summed!
			`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="201"} 2`,
			// Distinct raw unknown gauge statuses clamping to "unknown" -> preserved & summed!
			"# TYPE terraform_tfc_agents gauge",
			`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="starting"} 1`,
			`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="terminating"} 2`,
		}, "\n") + "\n"),
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	res1, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce #1: %v", err)
	}
	if res1.Stats.DuplicateSeriesDropped != 1 {
		t.Fatalf("DuplicateSeriesDropped = %d, want 1", res1.Stats.DuplicateSeriesDropped)
	}

	view1 := store.ReadAt(now)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 5)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-1", "", 5)
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace, "prj-1", "ws-a", 5)
	assertHasGauge(t, view1, nativemetrics.MetricNativeAgentCount, 3)

	// Scrape 2: status=200 increases 3 -> 5 (+2) and status=201 increases 2 -> 6 (+4). Total must become 5 + 6 = 11.
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_vcs_ingress_request_total counter",
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200"} 5`,
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="201"} 6`,
	}, "\n") + "\n")
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #2: %v", err)
	}

	view2 := store.ReadAt(now)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 11)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-1", "", 11)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace, "prj-1", "ws-a", 11)
}

type failingWriter struct {
	store          *snapshot.Store
	failPublishErr error
	failDeltaErr   error
}

func (w *failingWriter) Publish(u snapshot.PartitionUpdate) error {
	if w.failPublishErr != nil {
		return w.failPublishErr
	}
	return w.store.Publish(u)
}

func (w *failingWriter) RecordFailure(key snapshot.PartitionKey, cov snapshot.Coverage, interval time.Duration, at time.Time, msg string) error {
	return w.store.RecordFailure(key, cov, interval, at, msg)
}

func (w *failingWriter) RemovePartition(key snapshot.PartitionKey) bool {
	return w.store.RemovePartition(key)
}

func (w *failingWriter) AddCounter(obs telemetry.Observation) error {
	return w.store.AddCounter(obs)
}

func (w *failingWriter) RecordHistogram(obs telemetry.Observation) error {
	return w.store.RecordHistogram(obs)
}

func (w *failingWriter) RecordHistogramSample(base telemetry.Observation, sample float64) error {
	return w.store.RecordHistogramSample(base, sample)
}

func (w *failingWriter) ApplyDeltas(deltas ...telemetry.Observation) error {
	if w.failDeltaErr != nil {
		return w.failDeltaErr
	}
	return w.store.ApplyDeltas(deltas...)
}

func (w *failingWriter) RemoveCounters(orgID, instrument string) int {
	return w.store.RemoveCounters(orgID, instrument)
}

func (w *failingWriter) RetainCounters(orgID, instrument string, keep func(obs telemetry.Observation) bool) int {
	return w.store.RetainCounters(orgID, instrument, keep)
}

func TestFailedWriterDoesNotAdvanceCounterBaselines(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	fw := &failingWriter{
		store:          store,
		failPublishErr: errors.New("publish failed"),
	}
	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_run_transitions_total counter",
			`terraform_run_transitions_total{organization_id="org-example-01",phase="planning"} 5`,
		}, "\n") + "\n"),
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		Catalogue:      cat,
		Reader:         store,
		Writer:         fw,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	// Scrape 1 fails on Publish -> baseline must NOT advance.
	if _, err := collector.CollectOnce(context.Background()); err == nil {
		t.Fatal("expected Publish error on scrape 1")
	}
	if len(collector.CounterBaselinesSnapshot()) != 0 {
		t.Fatalf("expected empty baselines after Publish failure, got %v", collector.CounterBaselinesSnapshot())
	}

	// Scrape 2 fails on ApplyDeltas -> baseline must STILL NOT advance.
	fw.failPublishErr = nil
	fw.failDeltaErr = errors.New("apply deltas failed")
	if _, err := collector.CollectOnce(context.Background()); err == nil {
		t.Fatal("expected ApplyDeltas error on scrape 2")
	}
	if len(collector.CounterBaselinesSnapshot()) != 0 {
		t.Fatalf("expected empty baselines after ApplyDeltas failure, got %v", collector.CounterBaselinesSnapshot())
	}

	// Scrape 3 succeeds with identical upstream value 5 -> delta 5 must be emitted and committed.
	fw.failDeltaErr = nil
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #3: %v", err)
	}
	view3 := store.ReadAt(now)
	assertHasCounter(t, view3, nativemetrics.MetricNativeRunTransitions, 5, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"})

	// Scrape 4 advances upstream to 8 but fails ApplyDeltas -> baseline remains 5.
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_run_transitions_total counter",
		`terraform_run_transitions_total{organization_id="org-example-01",phase="planning"} 8`,
	}, "\n") + "\n")
	fw.failDeltaErr = errors.New("apply deltas failed")
	if _, err := collector.CollectOnce(context.Background()); err == nil {
		t.Fatal("expected ApplyDeltas error on scrape 4")
	}

	// Scrape 5 succeeds with upstream still 8 -> delta 3 must be emitted, reaching total 8.
	fw.failDeltaErr = nil
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #5: %v", err)
	}
	view5 := store.ReadAt(now)
	assertHasCounter(t, view5, nativemetrics.MetricNativeRunTransitions, 8, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"})
}

func TestSuppressedCounterSeriesRemovedOnAPIRecoveryAndResumesCleanly(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clk := scheduler.NewFakeClock(start)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	runsPartition := snapshot.PartitionKey{
		Product:        "terraform",
		Host:           "app.terraform.io",
		OrganizationID: "org-example-01",
		Collector:      "runs",
		Scope:          telemetry.ScopeOrganization,
	}
	// Start with API runs unavailable so native completed runs counter falls back.
	if err := store.RecordFailure(runsPartition, snapshot.CoverageUnavailable, 1*time.Minute, start, "503"); err != nil {
		t.Fatalf("RecordFailure runs: %v", err)
	}

	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_runs_completed_total counter",
			`terraform_runs_completed_total{organization_id="org-example-01",status="applied"} 4`,
		}, "\n") + "\n"),
	}
	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		OverlapPolicy:  nativemetrics.OverlapPreferAPI,
		Catalogue:      cat,
		Writer:         store,
		Clock:          clk.Now,
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #1 (runs unavailable): %v", err)
	}
	assertHasCounter(t, store.ReadAt(clk.Now()), nativemetrics.MetricNativeRunCompleted, 4, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "applied"})

	// API runs partition recovers to healthy; native completed counter advances to 7 while suppressed.
	clk.Advance(30 * time.Second)
	if err := store.Publish(snapshot.PartitionUpdate{
		Key:          runsPartition,
		Observations: []telemetry.Observation{telemetry.NewGauge(telemetry.MetricRunActive, telemetry.ScopeOrganization, "org-example-01", 0, telemetry.Attribute{Key: telemetry.AttrPhase, Value: "planning"}).WithObservedAt(clk.Now())},
		Coverage:     snapshot.CoverageHealthy,
		CollectedAt:  clk.Now(),
		Interval:     1 * time.Minute,
		Complete:     true,
	}); err != nil {
		t.Fatalf("Publish healthy runs: %v", err)
	}
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_runs_completed_total counter",
		`terraform_runs_completed_total{organization_id="org-example-01",status="applied"} 7`,
	}, "\n") + "\n")

	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #2 (runs healthy): %v", err)
	}
	// Previously emitted hcp.terraform.native.run.completed must be removed from ReadAt!
	assertNoInstrument(t, store.ReadAt(clk.Now()), nativemetrics.MetricNativeRunCompleted)

	// API runs fails again later; upstream native counter is now 9 -> only post-recovery increment (9 - 7 = 2) is emitted.
	clk.Advance(30 * time.Second)
	if err := store.RecordFailure(runsPartition, snapshot.CoverageUnavailable, 1*time.Minute, clk.Now(), "503"); err != nil {
		t.Fatalf("RecordFailure runs again: %v", err)
	}
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_runs_completed_total counter",
		`terraform_runs_completed_total{organization_id="org-example-01",status="applied"} 9`,
	}, "\n") + "\n")

	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #3 (runs unavailable again): %v", err)
	}
	assertHasCounter(t, store.ReadAt(clk.Now()), nativemetrics.MetricNativeRunCompleted, 2, telemetry.Attribute{Key: telemetry.AttrStatus, Value: "applied"})
}

func TestMixedSampleAgesDoNotExpireFreshGauges(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	// Publish healthy API agents partition so terraform_tfc_agents is suppressed.
	if err := store.Publish(snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product:        "terraform",
			Host:           "app.terraform.io",
			OrganizationID: "org-example-01",
			Collector:      "agents",
			Scope:          telemetry.ScopeOrganization,
		},
		Observations: []telemetry.Observation{
			telemetry.NewGauge(telemetry.MetricAgentCount, telemetry.ScopeOrganization, "org-example-01", 1,
				telemetry.Attribute{Key: telemetry.AttrPool, Value: "apool-ex-01"},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"}).WithObservedAt(now),
		},
		Coverage:    snapshot.CoverageHealthy,
		CollectedAt: now,
		Interval:    2 * time.Minute,
		Complete:    true,
	}); err != nil {
		t.Fatalf("Publish agents: %v", err)
	}

	freshTS := formatMillis(now.UnixMilli())
	old4mTS := formatMillis(now.Add(-4 * time.Minute).UnixMilli())

	// Case 1: fresh gauge + 4m-old suppressed overlap sample only -> CollectedAt stays fresh (now) and Coverage is Healthy.
	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_stacks_billable_resources gauge",
			`terraform_stacks_billable_resources{organization_id="org-example-01"} 24 ` + freshTS,
			"# TYPE terraform_tfc_agents gauge",
			`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="idle"} 2 ` + old4mTS,
		}, "\n") + "\n"),
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		Interval:       1 * time.Minute,
		MaxSampleAge:   5 * time.Minute,
		OverlapPolicy:  nativemetrics.OverlapPreferAPI,
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	res1, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce #1: %v", err)
	}
	if res1.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("Coverage #1 = %q, want %q", res1.Coverage, snapshot.CoverageHealthy)
	}
	if !res1.CollectedAt.Equal(now) {
		t.Fatalf("CollectedAt #1 = %v, want %v", res1.CollectedAt, now)
	}
	view1 := store.ReadAt(now)
	assertHasGauge(t, view1, nativemetrics.MetricNativeStacksBillableResources, 24)
	assertNoInstrument(t, view1, nativemetrics.MetricNativeAgentCount)

	// Case 2: add a 4m-old non-suppressed gauge (< 5m MaxSampleAge, > 3m snapshot stale window).
	// The 4m-old gauge must be omitted as expired without expiring the fresh gauge in ReadAt.
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_stacks_billable_resources gauge",
		`terraform_stacks_billable_resources{organization_id="org-example-01"} 24 ` + freshTS,
		"# TYPE terraform_team_token_age_count gauge",
		`terraform_team_token_age_count{age_bucket="0-30d",organization_id="org-example-01"} 5 ` + old4mTS,
		"# TYPE terraform_tfc_agents gauge",
		`terraform_tfc_agents{agent_pool_id="apool-ex-01",organization_id="org-example-01",status="idle"} 2 ` + old4mTS,
	}, "\n") + "\n")

	res2, err := collector.CollectOnce(context.Background())
	if err != nil {
		t.Fatalf("CollectOnce #2: %v", err)
	}
	if res2.Coverage != snapshot.CoveragePartial {
		t.Fatalf("Coverage #2 = %q, want %q", res2.Coverage, snapshot.CoveragePartial)
	}
	view2 := store.ReadAt(now)
	assertHasGauge(t, view2, nativemetrics.MetricNativeStacksBillableResources, 24)
	assertNoInstrument(t, view2, nativemetrics.MetricNativeTeamTokenAgeCount)
	assertNoInstrument(t, view2, nativemetrics.MetricNativeAgentCount)
	assertCollectionStatus(t, view2, nativemetrics.CollectorName, snapshot.CoveragePartial)
}

func TestWorkspaceCounterChurnPrunesEvictedWorkspacesAndKeepsRollups(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	cat, err := nativemetrics.DefaultCatalogueWithExtra()
	if err != nil {
		t.Fatalf("DefaultCatalogueWithExtra: %v", err)
	}
	store, err := snapshot.NewStore(snapshot.WithCatalogue(cat), snapshot.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	wsLimit := 1
	fetcher := &stubFetcher{
		origin: "https://api.cloud.hashicorp.com",
		org:    "example-org",
		body: []byte(strings.Join([]string{
			"# TYPE terraform_vcs_ingress_request_total counter",
			`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-1",workspace="ws-a",vcs_provider="github",status="200"} 3`,
		}, "\n") + "\n"),
	}

	collector, err := nativemetrics.NewCollector(nativemetrics.Config{
		Client:         fetcher,
		OrganizationID: "org-example-01",
		WorkspaceLimit: &wsLimit,
		Catalogue:      cat,
		Writer:         store,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #1: %v", err)
	}
	view1 := store.ReadAt(now)
	if n := countCounterByScope(view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace); n != 1 {
		t.Fatalf("scrape 1 workspace counters = %d, want 1", n)
	}
	assertHasCounterScope(t, view1, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace, "prj-1", "ws-a", 3)

	// Scrape 2 replaces ws-a with ws-b: only ws-b must remain at workspace scope while org and project rollups stay complete.
	fetcher.body = []byte(strings.Join([]string{
		"# TYPE terraform_vcs_ingress_request_total counter",
		`terraform_vcs_ingress_request_total{organization_id="org-example-01",project="prj-2",workspace="ws-b",vcs_provider="github",status="200"} 4`,
	}, "\n") + "\n")
	if _, err := collector.CollectOnce(context.Background()); err != nil {
		t.Fatalf("CollectOnce #2: %v", err)
	}
	view2 := store.ReadAt(now)
	if n := countCounterByScope(view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace); n != 1 {
		t.Fatalf("scrape 2 workspace counters = %d, want 1 (evicted ws-a must be pruned)", n)
	}
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeWorkspace, "prj-2", "ws-b", 4)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeOrganization, "", "", 7)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-1", "", 3)
	assertHasCounterScope(t, view2, nativemetrics.MetricNativeVCSIngressRequests, telemetry.ScopeProject, "prj-2", "", 4)
}

func assertLastSuccessAge(t *testing.T, view *snapshot.ReadView, collector string, wantSeconds float64) {
	t.Helper()
	for _, g := range view.Gauges {
		if g.Instrument == telemetry.MetricCollectionLastSuccess && attrsMatch(g.Attributes, []telemetry.Attribute{{Key: telemetry.AttrCollector, Value: collector}}) {
			if age := view.GeneratedAt.Sub(time.Unix(int64(g.Value), 0)).Seconds(); age != wantSeconds {
				t.Fatalf("last success of %s is %vs ago, want %vs", collector, age, wantSeconds)
			}
			return
		}
	}
	t.Fatalf("last success of %s not found", collector)
}

func assertCollectionStatus(t *testing.T, view *snapshot.ReadView, collector string, want snapshot.Coverage) {
	t.Helper()
	for _, p := range view.Partitions {
		if p.Key.Collector == collector {
			if p.Coverage != want {
				t.Fatalf("partition %s coverage = %q, want %q", collector, p.Coverage, want)
			}
			return
		}
	}
	t.Fatalf("partition %s not found", collector)
}
