package app

import (
	"fmt"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/access"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

// BuildCatalogue constructs the validated telemetry catalogue starting from
// telemetry.DefaultCatalogue() and composing ExtraInstruments() from every
// wired Terraform collector, followed by any additional caller-provided
// instruments (such as detail or webhook collectors).
func BuildCatalogue(extra ...telemetry.Instrument) (*telemetry.Catalogue, error) {
	allExtra := make([]telemetry.Instrument, 0, 48+len(extra))
	allExtra = append(allExtra, assessments.ExtraInstruments()...)
	allExtra = append(allExtra, agents.ExtraInstruments()...)
	allExtra = append(allExtra, access.ExtraInstruments()...)
	allExtra = append(allExtra, nativemetrics.ExtraInstruments()...)
	allExtra = append(allExtra, stacks.ExtraInstruments()...)
	allExtra = append(allExtra, registry.ExtraInstruments()...)
	allExtra = append(allExtra, governance.ExtraInstruments()...)
	allExtra = append(allExtra, state.ExtraInstruments()...)
	allExtra = append(allExtra, webhooks.ExtraInstruments()...)
	allExtra = append(allExtra, extra...)

	cat, err := telemetry.DefaultCatalogue().WithExtra(allExtra...)
	if err != nil {
		return nil, fmt.Errorf("app: build telemetry catalogue: %w", err)
	}
	return cat, nil
}
