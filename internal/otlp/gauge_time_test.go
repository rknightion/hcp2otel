package otlp_test

import (
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// gaugeTimes returns the sample time of every gauge data point, by metric name.
func gaugeTimes(t *testing.T, rm *metricdata.ResourceMetrics) map[string][]time.Time {
	t.Helper()
	out := map[string][]time.Time{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[float64])
			if !ok {
				continue
			}
			for _, dp := range g.DataPoints {
				out[m.Name] = append(out[m.Name], dp.Time)
			}
		}
	}
	return out
}

// Re-exporting the same snapshot must advance every gauge sample time to the
// export (view generation) time, otherwise a Prometheus-compatible backend
// stores one sample per collection and instant queries go empty between them.
func TestBuildResourceMetricsGaugeTimeFollowsExport(t *testing.T) {
	res := newTestResource(t)
	st := newTestStore(t, res)
	populateSampleSnapshot(t, st)

	collected := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	for _, offset := range []time.Duration{time.Minute, 2 * time.Minute} {
		exportAt := collected.Add(offset)
		view := st.ReadAt(exportAt)
		rm, _, err := otlp.BuildResourceMetrics(view, res, telemetry.DefaultCatalogue())
		if err != nil {
			t.Fatalf("BuildResourceMetrics: %v", err)
		}
		times := gaugeTimes(t, rm)
		if len(times) == 0 {
			t.Fatal("no gauge data points exported")
		}
		for name, ts := range times {
			for _, got := range ts {
				if !got.Equal(exportAt) {
					t.Errorf("gauge %s at export %s: sample time %s, want export time", name, exportAt, got)
				}
			}
		}
	}
}
