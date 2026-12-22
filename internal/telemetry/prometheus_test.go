package telemetry_test

import (
	"errors"
	"testing"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func TestTranslateMetricNameSuffixRules(t *testing.T) {
	cases := []struct {
		otlp string
		kind telemetry.InstrumentKind
		unit string
		want string
	}{
		{"hcp.terraform.workspace.count", telemetry.KindGauge, "{workspace}", "hcp_terraform_workspace_count"},
		{"hcp.terraform.run.completed", telemetry.KindCounter, "{run}", "hcp_terraform_run_completed_total"},
		{"hcp.terraform.run.duration", telemetry.KindHistogram, "s", "hcp_terraform_run_duration_seconds"},
		{"http.client.request.duration", telemetry.KindHistogram, "s", "http_client_request_duration_seconds"},
		{"otel.sdk.exporter.log.exported", telemetry.KindCounter, "{log_record}", "otel_sdk_exporter_log_exported_total"},
		{"hcp.terraform.cost.delta", telemetry.KindGauge, "{currency}", "hcp_terraform_cost_delta"},
		// Idempotent suffix rules: do not duplicate _seconds or _total.
		{"hcp.example.latency.seconds", telemetry.KindGauge, "s", "hcp_example_latency_seconds"},
		{"hcp.example.events.total", telemetry.KindCounter, "{event}", "hcp_example_events_total"},
		{"hcp.example.cpu.total", telemetry.KindCounter, "s", "hcp_example_cpu_seconds_total"},
		{"hcp.example.cpu.seconds.total", telemetry.KindCounter, "s", "hcp_example_cpu_seconds_total"},
		{"hcp.example.memory", telemetry.KindGauge, "By", "hcp_example_memory_bytes"},
	}

	for _, tc := range cases {
		got, err := telemetry.TranslateMetricName(tc.otlp, tc.kind, tc.unit)
		if err != nil {
			t.Fatalf("TranslateMetricName(%q, %s, %q) unexpected error: %v", tc.otlp, tc.kind, tc.unit, err)
		}
		if got != tc.want {
			t.Errorf("TranslateMetricName(%q, %s, %q) = %q, want %q", tc.otlp, tc.kind, tc.unit, got, tc.want)
		}
	}
}

func TestPrometheusCollisionDetection(t *testing.T) {
	mkInst := func(name string, kind telemetry.InstrumentKind, unit string, buckets []float64, dims ...telemetry.DimensionSpec) telemetry.Instrument {
		return telemetry.Instrument{
			Name:          name,
			Description:   "Synthetic collision test instrument.",
			Kind:          kind,
			Unit:          unit,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization},
			Dimensions:    dims,
			Buckets:       buckets,
			Collector:     "test",
			Default:       telemetry.DefaultOptIn,
			Availability:  "Synthetic.",
			Sensitivity:   telemetry.SensitivityLow,
		}
	}

	t.Run("default catalogue has zero collisions", func(t *testing.T) {
		if err := telemetry.CheckPrometheusCollisions(telemetry.DefaultCatalogue().Instruments()); err != nil {
			t.Fatalf("default catalogue collision check failed: %v", err)
		}
	})

	t.Run("dot vs underscore name collision", func(t *testing.T) {
		a := mkInst("hcp.test.run_active", telemetry.KindGauge, "{run}", nil)
		b := mkInst("hcp.test.run.active", telemetry.KindGauge, "{run}", nil)
		if _, err := telemetry.NewCatalogue(a, b); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision, got %v", err)
		}
	})

	t.Run("gauge total suffix collides with counter", func(t *testing.T) {
		a := mkInst("hcp.test.jobs", telemetry.KindCounter, "{job}", nil)
		b := mkInst("hcp.test.jobs.total", telemetry.KindGauge, "{job}", nil)
		if _, err := telemetry.NewCatalogue(a, b); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision, got %v", err)
		}
	})

	t.Run("gauge collides with histogram _count series", func(t *testing.T) {
		a := mkInst("hcp.test.latency", telemetry.KindHistogram, "s", []float64{1, 5})
		b := mkInst("hcp.test.latency.seconds.count", telemetry.KindGauge, "{sample}", nil)
		if _, err := telemetry.NewCatalogue(a, b); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision, got %v", err)
		}
	})

	t.Run("gauge collides with histogram base family name", func(t *testing.T) {
		a := mkInst("hcp.test.latency", telemetry.KindHistogram, "s", []float64{1, 5})
		b := mkInst("hcp.test.latency.seconds", telemetry.KindGauge, "", nil)
		if _, err := telemetry.NewCatalogue(a, b); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision, got %v", err)
		}
	})

	t.Run("label dot vs underscore collision within instrument", func(t *testing.T) {
		a := mkInst("hcp.test.labels", telemetry.KindGauge, "{item}", nil,
			telemetry.DimensionSpec{Key: "phase.kind", Kind: telemetry.DimensionEnum, AllowedValues: []string{"a", telemetry.ValueUnknown}, Required: true},
			telemetry.DimensionSpec{Key: "phase_kind", Kind: telemetry.DimensionEnum, AllowedValues: []string{"a", telemetry.ValueUnknown}, Required: true},
		)
		if _, err := telemetry.NewCatalogue(a); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision, got %v", err)
		}
	})

	t.Run("histogram rejects reserved le label", func(t *testing.T) {
		a := mkInst("hcp.test.hist", telemetry.KindHistogram, "s", []float64{1, 5},
			telemetry.DimensionSpec{Key: "le", Kind: telemetry.DimensionEnum, AllowedValues: []string{"a", telemetry.ValueUnknown}, Required: true},
		)
		if _, err := telemetry.NewCatalogue(a); !errors.Is(err, telemetry.ErrNameCollision) {
			t.Fatalf("expected ErrNameCollision for reserved le label, got %v", err)
		}
	})
}
