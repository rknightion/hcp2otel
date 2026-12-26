package assessments_test

import (
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
)

// The exporter removes keys that could hold Terraform state, so a drift record
// must carry its two results under names that pass that filter.
func TestDriftTransitionResultsAreExported(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clean, err := otlp.SanitizeLogEvent(assessments.DriftEvent{
		OrganizationID: "org-ex-01", WorkspaceID: "ws-ex-01", AssessmentID: "asmtres-ex-01",
		PreviousState: assessments.ResultClean, CurrentState: assessments.ResultDrifted,
		Drifted: true, DriftKnown: true, SourceTime: at, ObservedTime: at,
	}.LogEvent(), at)
	if err != nil {
		t.Fatal(err)
	}
	if prev, cur := clean.Attributes["previous_result"], clean.Attributes["current_result"]; prev != "clean" || cur != "drifted" {
		t.Errorf("exported previous_result = %q and current_result = %q, want clean and drifted", prev, cur)
	}
}
