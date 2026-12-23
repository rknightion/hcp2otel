package telemetry_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type goldenOTLPEntry struct {
	Name          string                      `json:"name"`
	Kind          string                      `json:"kind"`
	Unit          string                      `json:"unit"`
	AllowedScopes []string                    `json:"allowed_scopes"`
	Collector     string                      `json:"collector"`
	Default       string                      `json:"default"`
	Sensitivity   string                      `json:"sensitivity"`
	Availability  string                      `json:"availability"`
	Buckets       []float64                   `json:"buckets,omitempty"`
	Dimensions    []goldenDimension           `json:"dimensions,omitempty"`
	Sample        goldenOTLPSampleObservation `json:"sample"`
}

type goldenDimension struct {
	Key              string   `json:"key"`
	Kind             string   `json:"kind"`
	Required         bool     `json:"required"`
	AllowedValues    []string `json:"allowed_values,omitempty"`
	CardinalityClass string   `json:"cardinality_class,omitempty"`
}

type goldenOTLPSampleObservation struct {
	Scope        string                `json:"scope"`
	Attributes   []telemetry.Attribute `json:"attributes"`
	Value        *float64              `json:"value,omitempty"`
	HistogramSum *float64              `json:"histogram_sum,omitempty"`
	HistogramCnt *uint64               `json:"histogram_count,omitempty"`
	BucketCounts []uint64              `json:"bucket_counts,omitempty"`
}

type goldenPromEntry struct {
	OTLPName         string                `json:"otlp_name"`
	FamilyName       string                `json:"family_name"`
	Type             string                `json:"type"`
	SeriesNames      []string              `json:"series_names"`
	SeriesPerPoint   int                   `json:"series_per_point"`
	LabelMap         map[string]string     `json:"label_map"`
	SampleLabels     []telemetry.Attribute `json:"sample_labels"`
	CumulativeCounts []uint64              `json:"cumulative_counts,omitempty"`
}

func sampleObservationFor(t *testing.T, inst telemetry.Instrument) telemetry.Observation {
	t.Helper()
	ts := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	attrs := make([]telemetry.Attribute, 0, len(inst.Dimensions))
	for _, d := range inst.Dimensions {
		var val string
		switch d.Kind {
		case telemetry.DimensionEnum:
			val = d.AllowedValues[0]
		case telemetry.DimensionBoundedEntity:
			switch d.Key {
			case telemetry.AttrWorkspaceName:
				val = "café-dev"
			case telemetry.AttrProjectName:
				val = "Example Project"
			case "module":
				val = "example/network/aws"
			case "module_version":
				val = "1.2.3"
			default:
				val = "apool-synth001"
			}
		default:
			t.Fatalf("unexpected dimension kind %q", d.Kind)
		}
		attrs = append(attrs, telemetry.Attribute{Key: d.Key, Value: val})
	}

	// Pick the most specific allowed scope for each family so structural labels
	// are exercised in the golden output without inventing unsupported scopes.
	scope := inst.AllowedScopes[len(inst.AllowedScopes)-1]
	orgID := ""
	projID := ""
	wsID := ""
	switch scope {
	case telemetry.ScopeOrganization:
		orgID = "org-synth001"
	case telemetry.ScopeProject:
		orgID = "org-synth001"
		projID = "prj-synth001"
	case telemetry.ScopeWorkspace:
		orgID = "org-synth001"
		projID = "prj-synth001"
		wsID = "ws-synth001"
	}

	var obs telemetry.Observation
	switch inst.Kind {
	case telemetry.KindGauge:
		value := 42.0
		if strings.HasSuffix(inst.Name, ".info") {
			value = 1
		}
		obs = telemetry.NewGauge(inst.Name, scope, orgID, value, attrs...)
	case telemetry.KindCounter:
		obs = telemetry.NewCounter(inst.Name, scope, orgID, 7, attrs...)
	case telemetry.KindHistogram:
		h, err := telemetry.NewHistogramValue(inst.Buckets, 2.5, 45.0, 4000.0)
		if err != nil {
			t.Fatalf("NewHistogramValue(%s): %v", inst.Name, err)
		}
		obs = telemetry.NewHistogram(inst.Name, scope, orgID, h, attrs...)
	default:
		t.Fatalf("unexpected kind %q", inst.Kind)
	}
	if projID != "" {
		obs = obs.WithProject(projID)
	}
	if wsID != "" {
		obs = obs.WithWorkspace(wsID)
	}
	return obs.WithObservedAt(ts)
}

func TestCatalogueGoldenOTLPAndPrometheus(t *testing.T) {
	base := telemetry.DefaultCatalogue()

	// Ensure every built-in family is present.
	requiredNames := []string{
		telemetry.MetricWorkspaceCount,
		telemetry.MetricWorkspaceInfo,
		telemetry.MetricProjectInfo,
		telemetry.MetricResourceCount,
		telemetry.MetricResourceAllCount,
		telemetry.MetricWorkspaceRunFailures,
		telemetry.MetricWorkspacePolicyFails,
		telemetry.MetricWorkspacePlanAverage,
		telemetry.MetricWorkspaceApplyAverage,
		telemetry.MetricWorkspaceKPIRuns,
		telemetry.MetricWorkspaceIdleCount,
		telemetry.MetricWorkspaceSettingCount,
		telemetry.MetricWorkspaceVersionCount,
		telemetry.MetricWorkspaceWorkflow,
		telemetry.MetricRunActive,
		telemetry.MetricRunCompleted,
		telemetry.MetricRunDuration,
		telemetry.MetricRunOldestAge,
		telemetry.MetricRunCreated,
		telemetry.MetricAssessmentCount,
		telemetry.MetricAssessmentResourceCount,
		telemetry.MetricAgentCount,
		telemetry.MetricPolicyCount,
		telemetry.MetricTokenCount,
		telemetry.MetricCostDelta,
		telemetry.MetricCollectionLastSuccess,
		telemetry.MetricCollectionDuration,
		telemetry.MetricCollectionErrors,
		telemetry.MetricCollectionStatus,
		telemetry.MetricCollectionFailure,
		telemetry.MetricRequestDuration,
		telemetry.MetricLogsExported,
		telemetry.MetricDataPointsExported,
		telemetry.MetricSpansExported,
		telemetry.MetricCardinalityExcluded,
	}
	for _, name := range requiredNames {
		if _, ok := base.Lookup(name); !ok {
			t.Fatalf("default catalogue missing required instrument %q", name)
		}
	}
	if count := len(base.Instruments()); count != len(requiredNames) {
		t.Fatalf("default catalogue has %d instruments, want %d", count, len(requiredNames))
	}

	cat, err := app.BuildCatalogue()
	if err != nil {
		t.Fatal(err)
	}
	for name, family := range map[string]string{
		"hcp.terraform.module.workspace.count":     "hcp_terraform_module_workspace_count",
		"hcp.terraform.module.latest_version.info": "hcp_terraform_module_latest_version_info",
	} {
		if tr, ok := cat.Prometheus(name); !ok || tr.FamilyName != family {
			t.Fatalf("%s missing or translated to %q, want %q", name, tr.FamilyName, family)
		}
	}

	instruments := cat.Instruments()
	otlpEntries := make([]goldenOTLPEntry, 0, len(instruments))
	promEntries := make([]goldenPromEntry, 0, len(instruments))

	for _, inst := range instruments {
		obs := sampleObservationFor(t, inst)
		if err := cat.ValidateObservation(obs); err != nil {
			t.Fatalf("ValidateObservation(%s) failed: %v", inst.Name, err)
		}

		scopes := make([]string, len(inst.AllowedScopes))
		for i, sc := range inst.AllowedScopes {
			scopes[i] = sc.String()
		}
		dims := make([]goldenDimension, len(inst.Dimensions))
		for i, d := range inst.Dimensions {
			dims[i] = goldenDimension{
				Key:              d.Key,
				Kind:             string(d.Kind),
				Required:         d.Required,
				AllowedValues:    d.AllowedValues,
				CardinalityClass: string(d.CardinalityClass),
			}
		}

		sample := goldenOTLPSampleObservation{
			Scope:      obs.Scope.String(),
			Attributes: obs.AllAttributes(),
		}
		if obs.Histogram != nil {
			sum := obs.Histogram.Sum
			cnt := obs.Histogram.Count
			sample.HistogramSum = &sum
			sample.HistogramCnt = &cnt
			sample.BucketCounts = obs.Histogram.BucketCounts
		} else {
			v := obs.Value
			sample.Value = &v
		}

		otlpEntries = append(otlpEntries, goldenOTLPEntry{
			Name:          inst.Name,
			Kind:          inst.Kind.String(),
			Unit:          inst.Unit,
			AllowedScopes: scopes,
			Collector:     inst.Collector,
			Default:       string(inst.Default),
			Sensitivity:   string(inst.Sensitivity),
			Availability:  inst.Availability,
			Buckets:       inst.Buckets,
			Dimensions:    dims,
			Sample:        sample,
		})

		tr, ok := cat.Prometheus(inst.Name)
		if !ok {
			t.Fatalf("missing Prometheus translation for %q", inst.Name)
		}
		promLabels, err := obs.PrometheusLabels()
		if err != nil {
			t.Fatalf("PrometheusLabels(%s): %v", inst.Name, err)
		}
		pe := goldenPromEntry{
			OTLPName:       tr.OTLPName,
			FamilyName:     tr.FamilyName,
			Type:           tr.Type,
			SeriesNames:    tr.SeriesNames,
			SeriesPerPoint: inst.PrometheusSeriesPerPoint(),
			LabelMap:       tr.LabelMap,
			SampleLabels:   promLabels,
		}
		if obs.Histogram != nil {
			pe.CumulativeCounts = obs.Histogram.CumulativeCounts()
		}
		promEntries = append(promEntries, pe)
	}

	assertGoldenJSON(t, filepath.Join("testdata", "catalogue_otlp.golden.json"), otlpEntries)
	assertGoldenJSON(t, filepath.Join("testdata", "catalogue_prometheus.golden.json"), promEntries)
}

func assertGoldenJSON(t *testing.T, path string, got any) {
	t.Helper()
	raw, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	raw = append(raw, '\n')

	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		return
	}

	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s (run with UPDATE_GOLDEN=1 to generate): %v", path, err)
	}
	if string(raw) != string(want) {
		t.Fatalf("golden mismatch for %s:\ngot:\n%s\nwant:\n%s", path, string(raw), string(want))
	}
}

func TestCatalogueRejectsUnboundedAndInvalidFamilies(t *testing.T) {
	baseValid := telemetry.Instrument{
		Name:          "hcp.test.sample.count",
		Description:   "Synthetic test metric.",
		Kind:          telemetry.KindGauge,
		Unit:          "{item}",
		AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
		Collector:     "test",
		Default:       telemetry.DefaultOptIn,
		Availability:  "Synthetic.",
		Sensitivity:   telemetry.SensitivityLow,
	}

	cases := []struct {
		name    string
		mutate  func(telemetry.Instrument) telemetry.Instrument
		wantErr error
	}{
		{
			name: "unbounded dimension kind",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:      "custom_label",
					Kind:     telemetry.DimensionUnbounded,
					Required: true,
				}}
				return i
			},
			wantErr: telemetry.ErrUnboundedDimension,
		},
		{
			name: "enum without allowed values",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:      "status",
					Kind:     telemetry.DimensionEnum,
					Required: true,
				}}
				return i
			},
			wantErr: telemetry.ErrUnboundedDimension,
		},
		{
			name: "enum missing unknown fallback",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:           "status",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: []string{"ok", "err"},
					Required:      true,
				}}
				return i
			},
			wantErr: telemetry.ErrInvalidInstrument,
		},
		{
			name: "bounded entity without cardinality class",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:      "pool",
					Kind:     telemetry.DimensionBoundedEntity,
					Required: true,
				}}
				return i
			},
			wantErr: telemetry.ErrUnboundedDimension,
		},
		{
			name: "display name outside its info gauge",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:              "workspace.name",
					Kind:             telemetry.DimensionBoundedEntity,
					CardinalityClass: telemetry.CardinalityWorkspace,
					Required:         true,
				}}
				return i
			},
			wantErr: telemetry.ErrForbiddenAttribute,
		},
		{
			name: "forbidden run_id dimension",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:           "run_id",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: []string{"a", telemetry.ValueUnknown},
					Required:      true,
				}}
				return i
			},
			wantErr: telemetry.ErrForbiddenAttribute,
		},
		{
			name: "forbidden actor.id dimension",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:           "actor.id",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: []string{"a", telemetry.ValueUnknown},
					Required:      true,
				}}
				return i
			},
			wantErr: telemetry.ErrForbiddenAttribute,
		},
		{
			name: "histogram allowing workspace scope",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Kind = telemetry.KindHistogram
				i.Unit = "s"
				i.Buckets = []float64{1, 5, 10}
				i.AllowedScopes = []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeWorkspace}
				return i
			},
			wantErr: telemetry.ErrInvalidInstrument,
		},
		{
			name: "histogram with unsorted buckets",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Kind = telemetry.KindHistogram
				i.Unit = "s"
				i.Buckets = []float64{5, 1, 10}
				return i
			},
			wantErr: telemetry.ErrInvalidInstrument,
		},
		{
			name: "histogram without buckets",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Kind = telemetry.KindHistogram
				i.Unit = "s"
				return i
			},
			wantErr: telemetry.ErrInvalidInstrument,
		},
		{
			name: "redeclaring structural scope key",
			mutate: func(i telemetry.Instrument) telemetry.Instrument {
				i.Dimensions = []telemetry.DimensionSpec{{
					Key:           telemetry.AttrScope,
					Kind:          telemetry.DimensionEnum,
					AllowedValues: []string{"organization", telemetry.ValueUnknown},
					Required:      true,
				}}
				return i
			},
			wantErr: telemetry.ErrInvalidInstrument,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inst := tc.mutate(baseValid.Clone())
			_, err := telemetry.NewCatalogue(inst)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("NewCatalogue(%s) error = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestCatalogueExtensibleForOtherProductsWithoutWorkspace(t *testing.T) {
	vaultClusterCount := telemetry.Instrument{
		Name:          "hcp.vault.cluster.count",
		Description:   "Number of HCP Vault Dedicated clusters by tier.",
		Kind:          telemetry.KindGauge,
		Unit:          "{cluster}",
		AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject},
		Dimensions: []telemetry.DimensionSpec{
			{
				Key:           "tier",
				Description:   "Cluster tier.",
				Kind:          telemetry.DimensionEnum,
				AllowedValues: []string{"dev", "standard", "plus", telemetry.ValueUnknown},
				Required:      true,
			},
		},
		Collector:    "vault_inventory",
		Default:      telemetry.DefaultOptIn,
		Availability: "HCP Vault Dedicated.",
		Sensitivity:  telemetry.SensitivityLow,
	}

	ext, err := telemetry.DefaultCatalogue().WithExtra(vaultClusterCount)
	if err != nil {
		t.Fatalf("WithExtra(vaultClusterCount) failed: %v", err)
	}

	// Verify generic observation works with zero Terraform workspace ID.
	obs := telemetry.NewGauge(
		"hcp.vault.cluster.count",
		telemetry.ScopeOrganization,
		"org-vault-001",
		3,
		telemetry.Attribute{Key: "tier", Value: "standard"},
	)
	if err := ext.ValidateObservation(obs); err != nil {
		t.Fatalf("ValidateObservation(vault) failed: %v", err)
	}
	if obs.WorkspaceID != "" {
		t.Fatalf("expected empty WorkspaceID on generic observation, got %q", obs.WorkspaceID)
	}
	tr, ok := ext.Prometheus("hcp.vault.cluster.count")
	if !ok || tr.FamilyName != "hcp_vault_cluster_count" {
		t.Fatalf("unexpected Prometheus translation: %+v (ok=%v)", tr, ok)
	}

	// Ensure default catalogue was not mutated.
	if _, ok := telemetry.DefaultCatalogue().Lookup("hcp.vault.cluster.count"); ok {
		t.Fatal("DefaultCatalogue was mutated by WithExtra")
	}
	if !slices.Contains(tr.SeriesNames, "hcp_vault_cluster_count") {
		t.Fatalf("expected series name hcp_vault_cluster_count, got %v", tr.SeriesNames)
	}
}
