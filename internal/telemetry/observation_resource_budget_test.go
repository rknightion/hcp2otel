package telemetry_test

import (
	"errors"
	"math"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func TestResourceIdentity(t *testing.T) {
	uuidV4Pattern := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

	r1, err := telemetry.NewResource("", "")
	if err != nil {
		t.Fatalf("NewResource default: %v", err)
	}
	r2, err := telemetry.NewResource("1.2.3", "")
	if err != nil {
		t.Fatalf("NewResource versioned: %v", err)
	}

	if r1.ServiceName != "hcp2otel" || r1.ServiceVersion != "dev" {
		t.Fatalf("unexpected default resource: %+v", r1)
	}
	if !uuidV4Pattern.MatchString(r1.ServiceInstanceID) {
		t.Fatalf("service.instance.id %q is not a valid UUID v4", r1.ServiceInstanceID)
	}
	if r1.ServiceInstanceID == r2.ServiceInstanceID {
		t.Fatal("expected distinct service.instance.id values across instances")
	}
	if r2.ServiceVersion != "1.2.3" {
		t.Fatalf("expected version 1.2.3, got %q", r2.ServiceVersion)
	}

	attrs := r2.Attributes()
	wantKeys := []string{telemetry.AttrServiceInstanceID, telemetry.AttrServiceName, telemetry.AttrServiceVersion}
	if len(attrs) != 3 {
		t.Fatalf("expected 3 resource attributes, got %d", len(attrs))
	}
	for i, k := range wantKeys {
		if attrs[i].Key != k {
			t.Fatalf("resource attr[%d].Key = %q, want %q", i, attrs[i].Key, k)
		}
	}

	promLabels, err := r2.PrometheusLabels()
	if err != nil {
		t.Fatalf("PrometheusLabels: %v", err)
	}
	if promLabels[1].Key != "service_name" || promLabels[1].Value != "hcp2otel" {
		t.Fatalf("unexpected Prometheus resource label: %+v", promLabels[1])
	}

	bad := telemetry.Resource{ServiceName: "other", ServiceVersion: "1.0.0", ServiceInstanceID: "inst-1"}
	if err := bad.Validate(); !errors.Is(err, telemetry.ErrInvalidResource) {
		t.Fatalf("expected ErrInvalidResource for wrong service.name, got %v", err)
	}
}

func TestObservationValidationAndForbiddenAttributes(t *testing.T) {
	cat := telemetry.DefaultCatalogue()

	// Forbidden keys must be rejected regardless of dot/underscore/casing format.
	forbiddenKeys := []string{
		"run_id",
		"run.id",
		"hcp.terraform.run.id",
		"RUN_ID",
		"actor_id",
		"actor.id",
		"user_id",
		"email",
		"user.email",
		"ip_address",
		"url",
		"http.url",
		"description",
		"tags",
		"workspace_tags",
		"token_id",
		"token_name",
		"secret",
		"authorization",
		"raw_payload",
		"console_log",
	}
	for _, key := range forbiddenKeys {
		obs := telemetry.NewGauge(
			telemetry.MetricResourceCount,
			telemetry.ScopeOrganization,
			"org-1",
			10,
			telemetry.Attribute{Key: key, Value: "synthetic"},
		)
		if err := cat.ValidateObservation(obs); !errors.Is(err, telemetry.ErrForbiddenAttribute) {
			t.Errorf("ValidateObservation with forbidden key %q: error = %v, want ErrForbiddenAttribute", key, err)
		}
	}

	// Scope / entity ID mismatches.
	scopeCases := []struct {
		name string
		obs  telemetry.Observation
		want error
	}{
		{
			name: "org scope missing org id",
			obs:  telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "", 5),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "org scope with workspace id",
			obs:  telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-1", 5).WithWorkspace("ws-1"),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "project scope missing project id",
			obs:  telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeProject, "org-1", 5),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "workspace scope missing workspace id",
			obs:  telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeWorkspace, "org-1", 5),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "global scope with org id",
			obs: telemetry.NewCounter(
				telemetry.MetricExportDropped,
				telemetry.ScopeGlobal,
				"org-1",
				1,
				telemetry.Attribute{Key: telemetry.AttrSignal, Value: "metrics"},
				telemetry.Attribute{Key: telemetry.AttrReason, Value: "timeout"},
			),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "histogram disallowed at project scope",
			obs: func() telemetry.Observation {
				h, _ := telemetry.NewHistogramValue(telemetry.DefaultRunDurationBuckets, 10)
				return telemetry.NewHistogram(
					telemetry.MetricRunDuration,
					telemetry.ScopeProject,
					"org-1",
					h,
					telemetry.Attribute{Key: telemetry.AttrPhase, Value: "plan"},
					telemetry.Attribute{Key: telemetry.AttrOutcome, Value: "applied"},
				).WithProject("prj-1")
			}(),
			want: telemetry.ErrInvalidScope,
		},
		{
			name: "missing required attribute",
			obs: telemetry.NewGauge(
				telemetry.MetricWorkspaceCount,
				telemetry.ScopeOrganization,
				"org-1",
				5,
				telemetry.Attribute{Key: telemetry.AttrExecutionMode, Value: "remote"},
			),
			want: telemetry.ErrMissingAttribute,
		},
		{
			name: "invalid enum value",
			obs: telemetry.NewGauge(
				telemetry.MetricTokenCount,
				telemetry.ScopeOrganization,
				"org-1",
				2,
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: "999d"},
			),
			want: telemetry.ErrInvalidDimensionValue,
		},
		{
			name: "undeclared attribute",
			obs: telemetry.NewGauge(
				telemetry.MetricResourceCount,
				telemetry.ScopeOrganization,
				"org-1",
				2,
				telemetry.Attribute{Key: "arbitrary_dimension", Value: "val"},
			),
			want: telemetry.ErrUnknownAttribute,
		},
		{
			name: "structural attribute smuggled in Attributes",
			obs: telemetry.NewGauge(
				telemetry.MetricResourceCount,
				telemetry.ScopeOrganization,
				"org-1",
				2,
				telemetry.Attribute{Key: telemetry.AttrScope, Value: "organization"},
			),
			want: telemetry.ErrUnknownAttribute,
		},
		{
			name: "URL value in bounded entity attribute",
			obs: telemetry.NewGauge(
				telemetry.MetricAgentCount,
				telemetry.ScopeOrganization,
				"org-1",
				1,
				telemetry.Attribute{Key: telemetry.AttrPool, Value: "https://evil.example/pool"},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"},
			),
			want: telemetry.ErrInvalidDimensionValue,
		},
		{
			name: "email value in bounded entity attribute",
			obs: telemetry.NewGauge(
				telemetry.MetricAgentCount,
				telemetry.ScopeOrganization,
				"org-1",
				1,
				telemetry.Attribute{Key: telemetry.AttrPool, Value: "person@example.invalid"},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"},
			),
			want: telemetry.ErrInvalidDimensionValue,
		},
		{
			name: "overlong bounded entity attribute",
			obs: telemetry.NewGauge(
				telemetry.MetricAgentCount,
				telemetry.ScopeOrganization,
				"org-1",
				1,
				telemetry.Attribute{Key: telemetry.AttrPool, Value: strings.Repeat("a", 129)},
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: "idle"},
			),
			want: telemetry.ErrInvalidDimensionValue,
		},
		{
			name: "NaN gauge value",
			obs:  telemetry.NewGauge(telemetry.MetricResourceCount, telemetry.ScopeOrganization, "org-1", math.NaN()),
			want: telemetry.ErrInvalidValue,
		},
		{
			name: "negative counter value",
			obs: telemetry.NewCounter(
				telemetry.MetricRequestCount,
				telemetry.ScopeGlobal,
				"",
				-1,
				telemetry.Attribute{Key: telemetry.AttrRouteTemplate, Value: "organizations_runs"},
				telemetry.Attribute{Key: telemetry.AttrStatusClass, Value: "2xx"},
			),
			want: telemetry.ErrInvalidValue,
		},
		{
			name: "histogram bucket sum mismatch",
			obs: telemetry.Observation{
				Instrument:     telemetry.MetricRunDuration,
				Scope:          telemetry.ScopeOrganization,
				OrganizationID: "org-1",
				Attributes: []telemetry.Attribute{
					{Key: telemetry.AttrPhase, Value: "queue"},
					{Key: telemetry.AttrOutcome, Value: "applied"},
				},
				Histogram: &telemetry.HistogramValue{
					Count:        5,
					Sum:          10,
					BucketCounts: make([]uint64, len(telemetry.DefaultRunDurationBuckets)+1),
				},
			},
			want: telemetry.ErrInvalidValue,
		},
	}

	for _, tc := range scopeCases {
		t.Run(tc.name, func(t *testing.T) {
			err := cat.ValidateObservation(tc.obs)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ValidateObservation(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestDimensionNormalizeAndHistogramCumulative(t *testing.T) {
	cat := telemetry.DefaultCatalogue()
	inst, ok := cat.Lookup(telemetry.MetricTokenCount)
	if !ok {
		t.Fatal("missing token.count")
	}
	dim := inst.Dimensions[0]
	if got := dim.Normalize("0-7d"); got != "0-7d" {
		t.Errorf("Normalize(0-7d) = %q, want 0-7d", got)
	}
	if got := dim.Normalize("unrecognized-band"); got != telemetry.ValueUnknown {
		t.Errorf("Normalize(unrecognized) = %q, want unknown", got)
	}
	if got := dim.Normalize(""); got != telemetry.ValueUnknown {
		t.Errorf("Normalize(empty) = %q, want unknown", got)
	}

	buckets := []float64{1, 10, 60}
	h, err := telemetry.NewHistogramValue(buckets, 0.5, 1.0, 15.0, 120.0)
	if err != nil {
		t.Fatalf("NewHistogramValue: %v", err)
	}
	if h.Count != 4 || h.Sum != 136.5 {
		t.Fatalf("unexpected count/sum: %+v", h)
	}
	if want := []uint64{2, 0, 1, 1}; !slices.Equal(h.BucketCounts, want) {
		t.Fatalf("BucketCounts = %v, want %v", h.BucketCounts, want)
	}
	if want := []uint64{2, 2, 3, 4}; !slices.Equal(h.CumulativeCounts(), want) {
		t.Fatalf("CumulativeCounts = %v, want %v", h.CumulativeCounts(), want)
	}
	if err := h.Observe(buckets, -1); !errors.Is(err, telemetry.ErrInvalidValue) {
		t.Fatalf("negative histogram sample error = %v, want ErrInvalidValue", err)
	}
}

func TestDisplayNamesOnlyOnInfoGauges(t *testing.T) {
	cat := telemetry.DefaultCatalogue()
	obs := telemetry.NewGauge(telemetry.MetricProjectInfo, telemetry.ScopeProject, "org-synth", 1,
		telemetry.Attribute{Key: telemetry.AttrProjectName}).WithProject("prj-synth")
	for raw, expected := range map[string]string{
		"Default Project":                             "Default Project",
		"Dé\nv\t\x00 東京":                              "Dév 東京",
		strings.Repeat("a", 127) + "é":                strings.Repeat("a", 127),
		strings.Repeat("é", 65):                       strings.Repeat("é", 64),
		"\t\x00":                                      "",
		"https://example.invalid/project":             "",
		"person" + "@example.invalid":                 "",
		"edge-192.0." + "2.1":                         "",
		"edge-2001:db8::1":                            "",
		"Bearer synthetic":                            "",
		"Bearer\tsynthetic":                           "",
		"//example.invalid/project":                   "",
		"tfe" + "v1.synthetic":                        "",
		"example.atl\x00asv1.synthetic":               "",
		strings.Repeat("a", 128) + "@example.invalid": "",
	} {
		got := telemetry.SafeName(raw)
		if got != expected {
			t.Errorf("SafeName(%q) = %q, want %q", raw, got, expected)
		}
		obs.Attributes[0].Value = raw
		err := cat.ValidateObservation(obs)
		if raw != expected && !errors.Is(err, telemetry.ErrInvalidDimensionValue) {
			t.Errorf("accepted unsanitised name %q: %v", raw, err)
		}
		if expected != "" {
			obs.Attributes[0].Value = expected
			if err := cat.ValidateObservation(obs); err != nil {
				t.Errorf("valid display name %q: %v", expected, err)
			}
		}
	}
	obs.Attributes[0].Value = "Default Project"
	obs.Instrument = telemetry.MetricResourceAllCount
	if err := cat.ValidateObservation(obs); !errors.Is(err, telemetry.ErrUnknownAttribute) {
		t.Errorf("accepted project_name on resource count: %v", err)
	}
	if err := telemetry.ValidateSafeValue("Default Project"); !errors.Is(err, telemetry.ErrInvalidDimensionValue) {
		t.Errorf("accepted spaces in a generic ID: %v", err)
	}
}

func TestSeriesBudgetCountsJointLabelsOnce(t *testing.T) {
	cat, err := telemetry.DefaultCatalogue().WithExtra(telemetry.Instrument{
		Name: "hcp.test.module.count", Description: "Synthetic module counts.",
		Kind: telemetry.KindGauge, Unit: "{workspace}", AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject},
		Dimensions: []telemetry.DimensionSpec{
			{Key: "module", Kind: telemetry.DimensionBoundedEntity, CardinalityClass: telemetry.CardinalityModulePair, Required: true},
			{Key: "module_version", Kind: telemetry.DimensionBoundedEntity, CardinalityClass: telemetry.CardinalityModulePair, Required: true},
		},
		Collector: "test", Default: telemetry.DefaultEnabled, Availability: "Synthetic.", Sensitivity: telemetry.SensitivityLow,
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := cat.EstimateSeries(telemetry.BudgetProfile{
		Organizations: 2, ProjectsPerOrg: 3, WorkspaceLimit: 7, ModulePairLimit: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	totals := make(map[string]int)
	for _, instrument := range report.Instruments {
		totals[instrument.Instrument] = instrument.TotalSeries
	}
	for name, want := range map[string]int{
		telemetry.MetricProjectInfo:   6,
		telemetry.MetricWorkspaceInfo: 14,
		"hcp.test.module.count":       48, // Six pairs including overflow, two organisations and six projects.
	} {
		if got := totals[name]; got != want {
			t.Errorf("series for %s = %d, want %d", name, got, want)
		}
	}
}

func TestSeriesBudgetAccounting(t *testing.T) {
	cat := telemetry.DefaultCatalogue()

	defProfile := telemetry.DefaultBudgetProfile()
	defReport, err := cat.EstimateSeries(defProfile)
	if err != nil {
		t.Fatalf("EstimateSeries(default): %v", err)
	}

	// Verify histogram budget explicitly accounts for all buckets +Inf + _sum + _count.
	var foundHist bool
	for _, ib := range defReport.Instruments {
		if ib.Instrument == telemetry.MetricRunDuration {
			foundHist = true
			wantPerPoint := len(telemetry.DefaultRunDurationBuckets) + 3
			if ib.SeriesPerPoint != wantPerPoint {
				t.Fatalf("run.duration SeriesPerPoint = %d, want %d", ib.SeriesPerPoint, wantPerPoint)
			}
			wantOrg := len(telemetry.DurationPhases) * len(telemetry.DurationOutcomes) * wantPerPoint
			if ib.OrgScopeSeries != wantOrg || ib.WorkspaceScopeSeries != 0 || ib.TotalSeries != wantOrg {
				t.Fatalf("run.duration budget = %+v, want org=%d ws=0", ib, wantOrg)
			}
		}
	}
	if !foundHist {
		t.Fatal("run.duration missing from default series budget report")
	}

	// With WorkspaceLimit=0, workspace-scoped series drop to 0 while org/project series remain.
	zeroWS := defProfile
	zeroWS.WorkspaceLimit = 0
	zeroReport, err := cat.EstimateSeries(zeroWS)
	if err != nil {
		t.Fatalf("EstimateSeries(zeroWS): %v", err)
	}
	for _, ib := range zeroReport.Instruments {
		if ib.WorkspaceScopeSeries != 0 {
			t.Fatalf("%s WorkspaceScopeSeries = %d, want 0", ib.Instrument, ib.WorkspaceScopeSeries)
		}
	}
	if zeroReport.TotalSeries >= defReport.TotalSeries {
		t.Fatalf("expected WorkspaceLimit=0 total (%d) < default total (%d)", zeroReport.TotalSeries, defReport.TotalSeries)
	}

	// Including opt-in collectors adds policy, token and cost instruments.
	optIn := defProfile
	optIn.IncludeOptIn = true
	optInReport, err := cat.EstimateSeries(optIn)
	if err != nil {
		t.Fatalf("EstimateSeries(optIn): %v", err)
	}
	if len(optInReport.Instruments) != len(cat.Instruments()) {
		t.Fatalf("opt-in report has %d instruments, want %d", len(optInReport.Instruments), len(cat.Instruments()))
	}
	if optInReport.TotalSeries <= defReport.TotalSeries {
		t.Fatalf("expected opt-in total (%d) > default total (%d)", optInReport.TotalSeries, defReport.TotalSeries)
	}
}

func TestSeriesBudgetCountsOmittedOptionalDimensions(t *testing.T) {
	cat, err := telemetry.NewCatalogue(
		telemetry.Instrument{
			Name:          "hcp.test.optional.enum",
			Description:   "Synthetic gauge with one optional enum dimension.",
			Kind:          telemetry.KindGauge,
			Unit:          "{item}",
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           "status",
					Description:   "Optional status.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: []string{"idle", telemetry.ValueUnknown},
					Required:      false,
				},
			},
			Collector:    "test",
			Default:      telemetry.DefaultEnabled,
			Availability: "Synthetic.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		telemetry.Instrument{
			Name:          "hcp.test.optional.entity",
			Description:   "Synthetic gauge with one optional bounded-entity dimension.",
			Kind:          telemetry.KindGauge,
			Unit:          "{item}",
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:              "pool",
					Description:      "Optional agent pool.",
					Kind:             telemetry.DimensionBoundedEntity,
					CardinalityClass: telemetry.CardinalityAgentPool,
					Required:         false,
				},
			},
			Collector:    "test",
			Default:      telemetry.DefaultEnabled,
			Availability: "Synthetic.",
			Sensitivity:  telemetry.SensitivityLow,
		},
	)
	if err != nil {
		t.Fatalf("NewCatalogue: %v", err)
	}

	// Prove all 3 states (omitted, idle, unknown) are valid observations.
	for _, obs := range []telemetry.Observation{
		telemetry.NewGauge("hcp.test.optional.enum", telemetry.ScopeOrganization, "org-1", 1),
		telemetry.NewGauge("hcp.test.optional.enum", telemetry.ScopeOrganization, "org-1", 1, telemetry.Attribute{Key: "status", Value: "idle"}),
		telemetry.NewGauge("hcp.test.optional.enum", telemetry.ScopeOrganization, "org-1", 1, telemetry.Attribute{Key: "status", Value: telemetry.ValueUnknown}),
		telemetry.NewGauge("hcp.test.optional.entity", telemetry.ScopeOrganization, "org-1", 1),
		telemetry.NewGauge("hcp.test.optional.entity", telemetry.ScopeOrganization, "org-1", 1, telemetry.Attribute{Key: "pool", Value: "apool-1"}),
	} {
		if err := cat.ValidateObservation(obs); err != nil {
			t.Fatalf("ValidateObservation(%s): %v", obs.Instrument, err)
		}
	}

	profile := telemetry.BudgetProfile{
		Organizations:    1,
		ProjectsPerOrg:   2,
		WorkspaceLimit:   10,
		AgentPoolsPerOrg: 5,
		IncludeOptIn:     true,
	}
	report, err := cat.EstimateSeries(profile)
	if err != nil {
		t.Fatalf("EstimateSeries: %v", err)
	}

	got := make(map[string]int, len(report.Instruments))
	for _, ib := range report.Instruments {
		got[ib.Instrument] = ib.OrgScopeSeries
	}
	// 2 allowed enum values + 1 omitted state = 3.
	if got["hcp.test.optional.enum"] != 3 {
		t.Fatalf("optional enum OrgScopeSeries = %d, want 3 (absent, idle, unknown)", got["hcp.test.optional.enum"])
	}
	// 5 agent pools + 1 omitted state = 6.
	if got["hcp.test.optional.entity"] != 6 {
		t.Fatalf("optional bounded-entity OrgScopeSeries = %d, want 6 (5 pools + absent)", got["hcp.test.optional.entity"])
	}
}
