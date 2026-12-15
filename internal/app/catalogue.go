package app

import (
	"fmt"
	"reflect"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/access"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
	"github.com/rknightion/hcp2otel/internal/terraform/subscription"
	"github.com/rknightion/hcp2otel/internal/terraform/vcs"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

// BuildCatalogue constructs the validated telemetry catalogue starting from
// telemetry.DefaultCatalogue() and composing ExtraInstruments() from every
// wired Terraform collector, followed by any additional caller-provided
// instruments (such as future product collectors). Identical instruments
// already registered by wired collectors are skipped idempotently so existing
// Go callers passing ExtraInstruments() remain backwards compatible, while
// conflicting definitions or duplicates among extra still fail validation.
func BuildCatalogue(extra ...telemetry.Instrument) (*telemetry.Catalogue, error) {
	wiredExtra := make([]telemetry.Instrument, 0, 80)
	wiredExtra = append(wiredExtra, assessments.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, agents.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, access.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, nativemetrics.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, policy.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, cost.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, rundetail.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, stacks.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, registry.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, governance.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, state.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, subscription.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, vcs.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, webhooks.ExtraInstruments()...)
	wiredExtra = append(wiredExtra, audit.ExtraInstruments()...)

	base, err := telemetry.DefaultCatalogue().WithExtra(wiredExtra...)
	if err != nil {
		return nil, fmt.Errorf("app: build telemetry catalogue: %w", err)
	}
	if len(extra) == 0 {
		return base, nil
	}

	remaining := make([]telemetry.Instrument, 0, len(extra))
	for _, inst := range extra {
		if existing, ok := base.Lookup(inst.Name); ok && reflect.DeepEqual(existing, inst.Clone()) {
			continue
		}
		remaining = append(remaining, inst)
	}
	if len(remaining) == 0 {
		return base, nil
	}

	cat, err := base.WithExtra(remaining...)
	if err != nil {
		return nil, fmt.Errorf("app: build telemetry catalogue: %w", err)
	}
	return cat, nil
}
