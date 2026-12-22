package webhooks

import (
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// Canonical OTLP metric names exported by ExtraInstruments.
const (
	MetricWebhookDeliveryCount  = semconv.Hcp2otelWebhookDeliveryCountName
	MetricWebhookReconcileCount = semconv.Hcp2otelWebhookReconcileCountName
)

// Webhook-specific bounded dimension keys.
const (
	AttrHintKind = string(semconv.HintKindKey)
)

// Bounded outcome and reason values for MetricWebhookDeliveryCount.
const (
	OutcomeAccepted  = "accepted"
	OutcomeVerified  = "verified"
	OutcomeRejected  = "rejected"
	OutcomeReplayed  = "replayed"
	OutcomeCoalesced = "coalesced"
	OutcomeDropped   = "dropped"

	ReasonEnqueued             = "enqueued"
	ReasonVerification         = "verification"
	ReasonMissingSignature     = "missing_signature"
	ReasonInvalidSignature     = "invalid_signature"
	ReasonUnknownSource        = "unknown_source"
	ReasonMethodNotAllowed     = "method_not_allowed"
	ReasonOversized            = "oversized"
	ReasonMalformedPayload     = "malformed_payload"
	ReasonOrganizationMismatch = "organization_mismatch"
	ReasonDuplicate            = "duplicate"
	ReasonStaleOrder           = "stale_order"
	ReasonPendingCoalesced     = "pending_coalesced"
	ReasonQueueFull            = "queue_full"
	ReasonOverloaded           = "overloaded"
	ReasonReadError            = "read_error"
	ReasonUnsupportedTrigger   = "unsupported_trigger"

	ReconcileOutcomeOK      = "ok"
	ReconcileOutcomeError   = "error"
	ReconcileOutcomeSkipped = "skipped"
)

// Bounded enumeration allowlists validated by telemetry.Catalogue.
var (
	DeliveryOutcomes = []string{
		OutcomeAccepted,
		OutcomeVerified,
		OutcomeRejected,
		OutcomeReplayed,
		OutcomeCoalesced,
		OutcomeDropped,
		telemetry.ValueUnknown,
	}

	DeliveryReasons = []string{
		ReasonEnqueued,
		ReasonVerification,
		ReasonMissingSignature,
		ReasonInvalidSignature,
		ReasonUnknownSource,
		ReasonMethodNotAllowed,
		ReasonOversized,
		ReasonMalformedPayload,
		ReasonOrganizationMismatch,
		ReasonDuplicate,
		ReasonStaleOrder,
		ReasonPendingCoalesced,
		ReasonQueueFull,
		ReasonOverloaded,
		ReasonReadError,
		ReasonUnsupportedTrigger,
		telemetry.ValueUnknown,
	}

	HintKinds = []string{
		string(HintKindRun),
		string(HintKindWorkspace),
		string(HintKindAssessment),
		telemetry.ValueUnknown,
	}

	ReconcileOutcomes = []string{
		ReconcileOutcomeOK,
		ReconcileOutcomeError,
		ReconcileOutcomeSkipped,
		telemetry.ValueUnknown,
	}
)

// ExtraInstruments returns the validated webhook ingress metric instruments
// for registration with telemetry.Catalogue.WithExtra. All dimensions are
// strictly bounded enums with zero run IDs, organisation names, or error text.
func ExtraInstruments() []telemetry.Instrument {
	globalOrOrg := []telemetry.Scope{telemetry.ScopeGlobal, telemetry.ScopeOrganization}
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}

	return []telemetry.Instrument{
		{
			Name:          MetricWebhookDeliveryCount,
			Description:   semconv.Hcp2otelWebhookDeliveryCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.Hcp2otelWebhookDeliveryCountUnit,
			AllowedScopes: globalOrOrg,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrOutcome,
					Description:   "Webhook delivery handling outcome.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: DeliveryOutcomes,
					Required:      true,
				},
				{
					Key:           telemetry.AttrReason,
					Description:   "Bounded reason classifying the webhook delivery outcome.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: DeliveryReasons,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Optional isolated webhook ingress when enabled per organization.",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricWebhookReconcileCount,
			Description:   semconv.Hcp2otelWebhookReconcileCountDescription,
			Kind:          telemetry.KindCounter,
			Unit:          semconv.Hcp2otelWebhookReconcileCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrHintKind,
					Description:   "Reconciled hint kind (run, workspace, or assessment).",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: HintKinds,
					Required:      true,
				},
				{
					Key:           telemetry.AttrOutcome,
					Description:   "Asynchronous reconciliation outcome.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ReconcileOutcomes,
					Required:      true,
				},
			},
			Collector:    CollectorName,
			Default:      telemetry.DefaultOptIn,
			Availability: "Optional isolated webhook ingress when enabled per organization.",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}
}

// ExtendCatalogue returns a new validated Catalogue extending base with
// ExtraInstruments. If base is nil, telemetry.DefaultCatalogue() is used.
func ExtendCatalogue(base *telemetry.Catalogue) (*telemetry.Catalogue, error) {
	if base == nil {
		base = telemetry.DefaultCatalogue()
	}
	return base.WithExtra(ExtraInstruments()...)
}
