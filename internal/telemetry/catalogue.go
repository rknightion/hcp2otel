package telemetry

import (
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	otelsemconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// Canonical OTLP metric names in the built-in hcp2otel catalogue.
const (
	MetricWorkspaceCount          = semconv.TerraformWorkspaceCountName
	MetricWorkspaceInfo           = semconv.TerraformWorkspaceInfoName
	MetricProjectInfo             = semconv.TerraformProjectInfoName
	MetricResourceCount           = semconv.TerraformResourceCountName
	MetricResourceAllCount        = semconv.TerraformResourceAllCountName
	MetricWorkspaceRunFailures    = semconv.TerraformWorkspaceRunFailuresName
	MetricWorkspacePolicyFails    = semconv.TerraformWorkspacePolicyCheckFailuresName
	MetricWorkspacePlanAverage    = semconv.TerraformWorkspacePlanDurationAverageName
	MetricWorkspaceApplyAverage   = semconv.TerraformWorkspaceApplyDurationAverageName
	MetricWorkspaceKPIRuns        = semconv.TerraformWorkspaceKpiRunsName
	MetricWorkspaceIdleCount      = semconv.TerraformWorkspaceIdleCountName
	MetricWorkspaceSettingCount   = semconv.TerraformWorkspaceSettingCountName
	MetricWorkspaceVersionCount   = semconv.TerraformWorkspaceTerraformVersionCountName
	MetricWorkspaceWorkflow       = semconv.TerraformWorkspaceWorkflowCountName
	MetricRunActive               = semconv.TerraformRunActiveName
	MetricRunCompleted            = semconv.TerraformRunCompletedName
	MetricRunDuration             = semconv.TerraformRunDurationName
	MetricRunOldestAge            = semconv.TerraformRunActiveOldestAgeName
	MetricRunCreated              = semconv.TerraformRunCreatedName
	MetricAssessmentCount         = semconv.TerraformAssessmentCountName
	MetricAssessmentResourceCount = semconv.TerraformAssessmentResourceCountName
	MetricAgentCount              = semconv.TerraformAgentCountName
	MetricPolicyCount             = semconv.TerraformPolicyCountName
	MetricTokenCount              = semconv.TerraformTokenCountName
	MetricCostDelta               = semconv.TerraformCostDeltaName
	MetricCollectionLastSuccess   = semconv.IoM7kniExporterCollectorLastSuccessTimestampName
	MetricCollectionDuration      = semconv.IoM7kniExporterCollectorDurationName
	MetricCollectionErrors        = semconv.IoM7kniExporterCollectorErrorsName
	MetricCollectionStatus        = semconv.Hcp2otelCollectionStatusName
	MetricCollectionFailure       = semconv.Hcp2otelCollectionFailureName
	MetricRequestDuration         = semconv.HTTPClientRequestDurationName
	MetricLogsExported            = semconv.OtelSdkExporterLogExportedName
	MetricDataPointsExported      = semconv.OtelSdkExporterMetricDataPointExportedName
	MetricSpansExported           = semconv.OtelSdkExporterSpanExportedName
	MetricCardinalityExcluded     = semconv.Hcp2otelCardinalityExcludedName
)

// Bounded enumeration values for built-in dimensions. Every enum includes
// ValueUnknown ("unknown") as a safe fallback for unrecognized upstream data.
var (
	ExecutionModes = []string{"remote", "local", "agent", ValueUnknown}
	LockStates     = []string{"locked", "unlocked", ValueUnknown}

	ActiveRunPhases = []string{
		"pending",
		"queued",
		"planning",
		"cost_estimating",
		"policy_checking",
		"awaiting_confirmation",
		"applying",
		ValueUnknown,
	}

	RunOutcomes = []string{
		"applied",
		"planned_and_finished",
		"planned_and_saved",
		"errored",
		"canceled",
		"discarded",
		"policy_soft_failed",
		ValueUnknown,
	}

	RunOperations = []string{
		"plan_apply",
		"plan_only",
		"refresh_only",
		"destroy",
		"save_plan",
		ValueUnknown,
	}

	// RunSources bounds the run source dimension. Other upstream sources fold
	// into ValueUnknown.
	RunSources = []string{
		"tfe-configuration-version",
		"tfe-api",
		"tfe-ui",
		ValueUnknown,
	}

	DurationPhases = []string{"queue", "plan", "apply", "total", ValueUnknown}

	DurationOutcomes = []string{
		"applied",
		"planned_and_finished",
		"planned_and_saved",
		"errored",
		"canceled",
		"discarded",
		ValueUnknown,
	}

	AssessmentResults = []string{
		"clean",
		"drifted",
		"assessment_failed",
		"failed_checks",
		"stale",
		"never_assessed",
		"disabled",
		ValueUnknown,
	}

	AgentStatuses = []string{"idle", "busy", "exited", "errored", ValueUnknown}

	PolicyEnforcements = []string{"advisory", "soft_mandatory", "hard_mandatory", ValueUnknown}

	PolicyResults = []string{
		"passed",
		"soft_failed",
		"hard_failed",
		"overridden",
		"errored",
		"canceled",
		ValueUnknown,
	}

	// WorkspaceIdleBands partition workspaces by time since their latest change.
	WorkspaceIdleBands = []string{"0-7d", "7-30d", "30-90d", "90d+", ValueUnknown}

	// WorkspaceSettings are the boolean workspace settings reported as posture counts.
	WorkspaceSettings = []string{
		"queue_all_runs",
		"speculative_enabled",
		"global_remote_state",
		"project_remote_state",
		"allow_destroy_plan",
		"file_triggers_enabled",
		"auto_apply_run_trigger",
		"auto_destroy_scheduled",
		ValueUnknown,
	}

	// TerraformVersionMinors are the MAJOR.MINOR Terraform versions reported by the
	// version spread, plus "latest" for a workspace tracking the newest release.
	// A minor outside this list is reported as unknown; extend the list when
	// Terraform ships a minor beyond it.
	TerraformVersionMinors = terraformVersionMinors()

	// VersionConstraintKinds say whether a workspace pins an exact version or
	// sets a constraint (including "latest").
	VersionConstraintKinds = []string{"exact", "constraint", ValueUnknown}

	// WorkspaceWorkflows distinguish VCS-driven workspaces from API or CLI ones.
	WorkspaceWorkflows = []string{"vcs", "api_or_cli", ValueUnknown}

	// VCSProviders are the go-tfe VCS service providers, "other" for a provider
	// outside that list and "none" for a workspace without a VCS repository.
	VCSProviders = []string{
		"github",
		"github_enterprise",
		"github_app",
		"gitlab_hosted",
		"gitlab_community_edition",
		"gitlab_enterprise_edition",
		"bitbucket_hosted",
		"bitbucket_server",
		"bitbucket_data_center",
		"ado_services",
		"ado_server",
		"other",
		"none",
		ValueUnknown,
	}

	// SettingEnabledStates are the values of a workspace setting.
	SettingEnabledStates = []string{"true", "false", ValueUnknown}

	TokenExpiryBands = []string{"expired", "0-7d", "7-30d", "later", "none", ValueUnknown}

	KnownCurrencies = []string{
		"USD", "EUR", "GBP", "CAD", "AUD", "JPY",
		"CHF", "SEK", "NOK", "DKK", "SGD", "NZD",
		ValueUnknown,
	}

	CollectorNames = []string{
		"inventory",
		"runs",
		"assessments",
		"agents",
		"policy",
		"tokens",
		"cost",
		"audit",
		"native_metrics",
		"state",
		"stacks",
		"registry",
		"module_usage",
		"governance",
		"rundetail",
		"run_details",
		"subscription",
		"vcs",
		"webhooks",
		ValueUnknown,
	}

	// FailureClasses are the scheduler's job error classes, with "none" for a job
	// whose last run succeeded or has not yet reported.
	FailureClasses = []string{"none", "transient", "rate_limited", "denied", "canceled", "permanent", "unavailable", ValueUnknown}

	CoverageStates = []string{"healthy", "partial", "stale", "denied", "unavailable", ValueUnknown}

	RouteTemplates = []string{
		"explorer_workspaces",
		"organizations_workspaces",
		"organizations_projects",
		"organizations_runs",
		"workspace_runs",
		"run_detail",
		"assessment_result",
		"policy_checks",
		"cost_estimate",
		"agent_pools",
		"agents",
		"team_tokens",
		"audit_trail",
		"native_metrics",
		"organizations",
		"teams",
		"plans",
		"applies",
		"configuration_versions",
		"task_stages",
		"state_versions",
		"stacks",
		"registry",
		"notification_configurations",
		"run_triggers",
		"variable_sets",
		"subscriptions",
		"vcs",
		"recoverable_items",
		"workspace_transfers",
		"hyok",
		"organization_memberships",
		"run_tasks",
		"team_projects",
		ValueUnknown,
	}

	StatusClasses = []string{"2xx", "3xx", "4xx", "429", "5xx", "error", ValueUnknown}

	RequestMethods = []string{http.MethodGet, ValueUnknown}

	// ResponseStatusCodes are the registered HTTP status codes a response can end
	// with. See ResponseStatusCode for the others.
	ResponseStatusCodes = append(registeredStatusCodes(http.StatusOK), ValueUnknown)

	// RequestErrorTypes are the error.type values of a request: the status code of
	// an error response, or the failure class when there was none.
	RequestErrorTypes = append(registeredStatusCodes(http.StatusBadRequest), "transient", "malformed", "canceled", ValueUnknown)

	// RequestDurationBuckets are the boundaries the OpenTelemetry HTTP metric
	// conventions give, in seconds.
	RequestDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

	LogExporterTypes    = componentTypes(otelsemconv.OTelComponentTypeOtlpHTTPLogExporter, otelsemconv.OTelComponentTypeOtlpGRPCLogExporter)
	MetricExporterTypes = componentTypes(otelsemconv.OTelComponentTypeOtlpHTTPMetricExporter, otelsemconv.OTelComponentTypeOtlpGRPCMetricExporter)
	SpanExporterTypes   = componentTypes(otelsemconv.OTelComponentTypeOtlpHTTPSpanExporter, otelsemconv.OTelComponentTypeOtlpGRPCSpanExporter)

	// ExportErrorTypes are the error.type values of the exporter metrics. On log
	// records RetainedLogErrorTypes mean the exporter keeps them for another
	// attempt. Everything else is lost, or parked in the outbox.
	ExportErrorTypes = append(slices.Clone(RetainedLogErrorTypes), "partial_rejection", "queue_full", "invalid", "shutdown", ValueUnknown)

	// RetainedLogErrorTypes classify failed deliveries whose log records are kept.
	// "rejected" will not succeed until the receiver or the configuration
	// changes. The others may clear on their own.
	RetainedLogErrorTypes = []string{"timeout", "unavailable", "rejected"}

	EntityTypes = []string{"workspace", "project", "agent_pool", "module_version", ValueUnknown}

	// CollectionErrorTypes are the error.type values of the collection metrics: the
	// failure classes without "none", because a collection that met no error
	// carries no error.type.
	CollectionErrorTypes = slices.DeleteFunc(slices.Clone(FailureClasses), func(c string) bool { return c == "none" })

	// CollectionDurationBuckets cover a single quick read (100ms) through a scan of
	// a large organisation held back by the request budget (30m), in seconds.
	CollectionDurationBuckets = []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600, 1800}

	// DefaultRunDurationBuckets defines explicit histogram bucket boundaries in
	// seconds covering fast queues (1s) through long Terraform applies (1h).
	DefaultRunDurationBuckets = []float64{1, 5, 10, 30, 60, 120, 300, 600, 1200, 1800, 3600}
)

// Instrument defines one metric family in the catalogue.
type Instrument struct {
	Name          string
	Description   string
	Kind          InstrumentKind
	Unit          string
	AllowedScopes []Scope
	Dimensions    []DimensionSpec
	Buckets       []float64
	Collector     string
	Default       CollectorDefault
	Availability  string
	Sensitivity   Sensitivity
}

// Clone returns a deep copy of inst.
func (inst Instrument) Clone() Instrument {
	out := inst
	out.AllowedScopes = slices.Clone(inst.AllowedScopes)
	out.Buckets = slices.Clone(inst.Buckets)
	if len(inst.Dimensions) > 0 {
		out.Dimensions = make([]DimensionSpec, len(inst.Dimensions))
		for i, d := range inst.Dimensions {
			d.AllowedValues = slices.Clone(d.AllowedValues)
			out.Dimensions[i] = d
		}
	}
	return out
}

// PrometheusSeriesPerPoint returns how many Prometheus time series a single
// label combination produces (1 for gauges/counters, len(Buckets)+3 for histograms).
func (inst Instrument) PrometheusSeriesPerPoint() int {
	if inst.Kind == KindHistogram {
		// len(Buckets) finite _bucket series + 1 (+Inf) _bucket + _sum + _count.
		return len(inst.Buckets) + 3
	}
	return 1
}

// Catalogue is an immutable, validated registry of metric instruments and their
// Prometheus translations.
type Catalogue struct {
	order        []Instrument
	byName       map[string]Instrument
	dimsByName   map[string]map[string]DimensionSpec
	translations map[string]PrometheusTranslation
}

// NewCatalogue validates instruments, rejects unbounded dimensions, forbidden
// keys and Prometheus naming collisions, and returns an immutable Catalogue.
func NewCatalogue(instruments ...Instrument) (*Catalogue, error) {
	if len(instruments) == 0 {
		return nil, fmt.Errorf("%w: catalogue must contain at least one instrument", ErrInvalidInstrument)
	}
	order := make([]Instrument, 0, len(instruments))
	byName := make(map[string]Instrument, len(instruments))
	dimsByName := make(map[string]map[string]DimensionSpec, len(instruments))
	translations := make(map[string]PrometheusTranslation, len(instruments))

	for _, raw := range instruments {
		inst := raw.Clone()
		if err := validateInstrument(inst); err != nil {
			return nil, err
		}
		if _, dup := byName[inst.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate OTLP instrument name %q", ErrNameCollision, inst.Name)
		}
		tr, err := TranslateInstrument(inst)
		if err != nil {
			return nil, err
		}
		dimIndex := make(map[string]DimensionSpec, len(inst.Dimensions))
		for _, d := range inst.Dimensions {
			dimIndex[d.Key] = d
		}
		order = append(order, inst)
		byName[inst.Name] = inst
		dimsByName[inst.Name] = dimIndex
		translations[inst.Name] = tr
	}

	if err := CheckPrometheusCollisions(order); err != nil {
		return nil, err
	}

	return &Catalogue{
		order:        order,
		byName:       byName,
		dimsByName:   dimsByName,
		translations: translations,
	}, nil
}

// WithExtra returns a new validated Catalogue extending c with additional
// instruments (for example, future HCP Vault, Packer, Vagrant or Boundary metrics).
func (c *Catalogue) WithExtra(extra ...Instrument) (*Catalogue, error) {
	combined := make([]Instrument, 0, len(c.order)+len(extra))
	combined = append(combined, c.order...)
	combined = append(combined, extra...)
	return NewCatalogue(combined...)
}

// Instruments returns all instruments in canonical catalogue order.
func (c *Catalogue) Instruments() []Instrument {
	out := make([]Instrument, len(c.order))
	for i, inst := range c.order {
		out[i] = inst.Clone()
	}
	return out
}

// Lookup returns the Instrument definition for an OTLP metric name.
func (c *Catalogue) Lookup(name string) (Instrument, bool) {
	inst, ok := c.byName[name]
	if !ok {
		return Instrument{}, false
	}
	return inst.Clone(), true
}

// LookupDimensionSpec returns a detached dimension specification. It uses
// collector to prefix diagnostics for missing instruments or dimensions.
func (c *Catalogue) LookupDimensionSpec(collector, instrument, key string) (DimensionSpec, error) {
	dimensions, ok := c.dimsByName[instrument]
	if !ok {
		return DimensionSpec{}, fmt.Errorf("%s: instrument %q missing from catalogue", collector, instrument)
	}
	spec, ok := dimensions[key]
	if !ok {
		return DimensionSpec{}, fmt.Errorf("%s: dimension %q missing from instrument %q", collector, key, instrument)
	}
	spec.AllowedValues = slices.Clone(spec.AllowedValues)
	return spec, nil
}

// Prometheus returns the Prometheus translation for an OTLP metric name.
func (c *Catalogue) Prometheus(name string) (PrometheusTranslation, bool) {
	tr, ok := c.translations[name]
	if !ok {
		return PrometheusTranslation{}, false
	}
	return tr.Clone(), true
}

// ValidateObservation checks obs against the catalogue's instrument schema,
// scope rules, entity ID requirements, bounded dimension allowlists, forbidden
// attribute prohibitions and numeric value constraints.
func (c *Catalogue) ValidateObservation(obs Observation) error {
	inst, ok := c.byName[obs.Instrument]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownInstrument, obs.Instrument)
	}
	if !obs.Scope.IsValid() || !slices.Contains(inst.AllowedScopes, obs.Scope) {
		return fmt.Errorf("%w: instrument %q does not allow scope %q", ErrInvalidScope, obs.Instrument, obs.Scope)
	}

	if err := validateScopeEntities(obs); err != nil {
		return fmt.Errorf("instrument %q: %w", obs.Instrument, err)
	}
	if err := validateObservationValue(inst, obs); err != nil {
		return fmt.Errorf("instrument %q: %w", obs.Instrument, err)
	}
	if err := validateObservationAttributes(inst, c.dimsByName[obs.Instrument], obs.Attributes); err != nil {
		return fmt.Errorf("instrument %q: %w", obs.Instrument, err)
	}
	return nil
}

func validateScopeEntities(obs Observation) error {
	switch obs.Scope {
	case ScopeGlobal:
		if obs.OrganizationID != "" || obs.ProjectID != "" || obs.WorkspaceID != "" {
			return fmt.Errorf("%w: global scope must not set organization, project or workspace IDs", ErrInvalidScope)
		}
	case ScopeOrganization:
		if err := ValidateSafeValue(obs.OrganizationID); err != nil {
			return fmt.Errorf("%w: organization scope requires valid organization ID: %w", ErrInvalidScope, err)
		}
		if obs.ProjectID != "" || obs.WorkspaceID != "" {
			return fmt.Errorf("%w: organization scope must not set project or workspace IDs", ErrInvalidScope)
		}
	case ScopeProject:
		if err := ValidateSafeValue(obs.OrganizationID); err != nil {
			return fmt.Errorf("%w: project scope requires valid organization ID: %w", ErrInvalidScope, err)
		}
		if err := ValidateSafeValue(obs.ProjectID); err != nil {
			return fmt.Errorf("%w: project scope requires valid project ID: %w", ErrInvalidScope, err)
		}
		if obs.WorkspaceID != "" {
			return fmt.Errorf("%w: project scope must not set workspace ID", ErrInvalidScope)
		}
	case ScopeWorkspace:
		if err := ValidateSafeValue(obs.OrganizationID); err != nil {
			return fmt.Errorf("%w: workspace scope requires valid organization ID: %w", ErrInvalidScope, err)
		}
		if err := ValidateSafeValue(obs.WorkspaceID); err != nil {
			return fmt.Errorf("%w: workspace scope requires valid workspace ID: %w", ErrInvalidScope, err)
		}
		if obs.ProjectID != "" {
			if err := ValidateSafeValue(obs.ProjectID); err != nil {
				return fmt.Errorf("%w: workspace scope project ID invalid: %w", ErrInvalidScope, err)
			}
		}
	default:
		return fmt.Errorf("%w: unsupported scope %q", ErrInvalidScope, obs.Scope)
	}
	return nil
}

func validateObservationValue(inst Instrument, obs Observation) error {
	switch inst.Kind {
	case KindGauge:
		if obs.Histogram != nil {
			return fmt.Errorf("%w: gauge must not carry histogram data", ErrInvalidValue)
		}
		if math.IsNaN(obs.Value) || math.IsInf(obs.Value, 0) {
			return fmt.Errorf("%w: gauge value must be finite, got %v", ErrInvalidValue, obs.Value)
		}
	case KindCounter:
		if obs.Histogram != nil {
			return fmt.Errorf("%w: counter must not carry histogram data", ErrInvalidValue)
		}
		if math.IsNaN(obs.Value) || math.IsInf(obs.Value, 0) || obs.Value < 0 {
			return fmt.Errorf("%w: counter value must be finite and non-negative, got %v", ErrInvalidValue, obs.Value)
		}
	case KindHistogram:
		if obs.Histogram == nil {
			return fmt.Errorf("%w: histogram observation requires Histogram value", ErrInvalidValue)
		}
		if obs.Value != 0 {
			return fmt.Errorf("%w: histogram observation must not set scalar Value", ErrInvalidValue)
		}
		if len(obs.Histogram.BucketCounts) != len(inst.Buckets)+1 {
			return fmt.Errorf("%w: histogram bucket counts length %d, want %d", ErrInvalidValue, len(obs.Histogram.BucketCounts), len(inst.Buckets)+1)
		}
		if math.IsNaN(obs.Histogram.Sum) || math.IsInf(obs.Histogram.Sum, 0) || obs.Histogram.Sum < 0 {
			return fmt.Errorf("%w: histogram sum must be finite and non-negative, got %v", ErrInvalidValue, obs.Histogram.Sum)
		}
		var total uint64
		for _, c := range obs.Histogram.BucketCounts {
			total += c
		}
		if total != obs.Histogram.Count {
			return fmt.Errorf("%w: histogram bucket sum %d does not match count %d", ErrInvalidValue, total, obs.Histogram.Count)
		}
	}
	return nil
}

func validateObservationAttributes(inst Instrument, dimByKey map[string]DimensionSpec, attrs []Attribute) error {
	if dimByKey == nil {
		dimByKey = make(map[string]DimensionSpec, len(inst.Dimensions))
		for _, d := range inst.Dimensions {
			dimByKey[d.Key] = d
		}
	}

	seen := make(map[string]struct{}, len(attrs))
	for _, a := range attrs {
		if IsForbiddenAttributeKey(a.Key) {
			return fmt.Errorf("%w: %q", ErrForbiddenAttribute, a.Key)
		}
		if isReservedStructuralKey(a.Key) {
			return fmt.Errorf("%w: structural attribute %q must be set via typed Observation fields", ErrUnknownAttribute, a.Key)
		}
		if _, dup := seen[a.Key]; dup {
			return fmt.Errorf("%w: duplicate attribute %q", ErrInvalidDimensionValue, a.Key)
		}
		seen[a.Key] = struct{}{}

		spec, declared := dimByKey[a.Key]
		if !declared {
			return fmt.Errorf("%w: %q is not declared on instrument %q", ErrUnknownAttribute, a.Key, inst.Name)
		}
		switch spec.Kind {
		case DimensionEnum:
			if !slices.Contains(spec.AllowedValues, a.Value) {
				return fmt.Errorf("%w: attribute %q=%q not in allowed values %v", ErrInvalidDimensionValue, a.Key, a.Value, spec.AllowedValues)
			}
		case DimensionBoundedEntity:
			if isInfoName(inst.Name, a.Key) {
				if a.Value == "" || SafeName(a.Value) != a.Value {
					return fmt.Errorf("%w: unsafe name in attribute %q", ErrInvalidDimensionValue, a.Key)
				}
			} else if err := ValidateSafeValue(a.Value); err != nil {
				return fmt.Errorf("%w: attribute %q: %w", ErrInvalidDimensionValue, a.Key, err)
			}
		default:
			return fmt.Errorf("%w: attribute %q has unbounded kind %q", ErrUnboundedDimension, a.Key, spec.Kind)
		}
	}

	for _, d := range inst.Dimensions {
		if d.Required {
			if _, ok := seen[d.Key]; !ok {
				return fmt.Errorf("%w: %q", ErrMissingAttribute, d.Key)
			}
		}
	}
	return nil
}

func isInfoName(instrument, key string) bool {
	return (instrument == MetricWorkspaceInfo && key == AttrWorkspaceName) ||
		(instrument == MetricProjectInfo && key == AttrProjectName)
}

func validateInstrument(inst Instrument) error {
	if err := validateOTLPName(inst.Name); err != nil {
		return err
	}
	if strings.TrimSpace(inst.Description) == "" {
		return fmt.Errorf("%w: instrument %q missing description", ErrInvalidInstrument, inst.Name)
	}
	if !inst.Kind.IsValid() {
		return fmt.Errorf("%w: instrument %q has invalid kind %q", ErrInvalidInstrument, inst.Name, inst.Kind)
	}
	if len(inst.AllowedScopes) == 0 {
		return fmt.Errorf("%w: instrument %q must allow at least one scope", ErrInvalidInstrument, inst.Name)
	}
	seenScopes := make(map[Scope]struct{}, len(inst.AllowedScopes))
	for _, sc := range inst.AllowedScopes {
		if !sc.IsValid() {
			return fmt.Errorf("%w: instrument %q has invalid scope %q", ErrInvalidInstrument, inst.Name, sc)
		}
		if _, dup := seenScopes[sc]; dup {
			return fmt.Errorf("%w: instrument %q has duplicate scope %q", ErrInvalidInstrument, inst.Name, sc)
		}
		seenScopes[sc] = struct{}{}
	}
	if inst.Kind == KindHistogram {
		if err := validateBuckets(inst.Buckets); err != nil {
			return fmt.Errorf("instrument %q: %w", inst.Name, err)
		}
		if _, hasWS := seenScopes[ScopeWorkspace]; hasWS {
			return fmt.Errorf("%w: histogram %q must not allow workspace scope", ErrInvalidInstrument, inst.Name)
		}
	} else if len(inst.Buckets) > 0 {
		return fmt.Errorf("%w: non-histogram %q must not define buckets", ErrInvalidInstrument, inst.Name)
	}
	if strings.TrimSpace(inst.Collector) == "" {
		return fmt.Errorf("%w: instrument %q missing collector name", ErrInvalidInstrument, inst.Name)
	}
	if !inst.Default.IsValid() {
		return fmt.Errorf("%w: instrument %q has invalid default policy %q", ErrInvalidInstrument, inst.Name, inst.Default)
	}
	if strings.TrimSpace(inst.Availability) == "" {
		return fmt.Errorf("%w: instrument %q missing availability", ErrInvalidInstrument, inst.Name)
	}
	if !inst.Sensitivity.IsValid() {
		return fmt.Errorf("%w: instrument %q has invalid sensitivity %q", ErrInvalidInstrument, inst.Name, inst.Sensitivity)
	}

	seenDims := make(map[string]struct{}, len(inst.Dimensions))
	for _, dim := range inst.Dimensions {
		if err := validateDimensionSpec(inst.Name, dim); err != nil {
			return err
		}
		if _, dup := seenDims[dim.Key]; dup {
			return fmt.Errorf("%w: instrument %q has duplicate dimension %q", ErrNameCollision, inst.Name, dim.Key)
		}
		seenDims[dim.Key] = struct{}{}
	}
	return nil
}

func validateOTLPName(name string) error {
	if name == "" || !strings.Contains(name, ".") {
		return fmt.Errorf("%w: OTLP name %q must be dot-namespaced", ErrInvalidInstrument, name)
	}
	parts := strings.Split(name, ".")
	for _, p := range parts {
		if p == "" {
			return fmt.Errorf("%w: OTLP name %q contains empty segment", ErrInvalidInstrument, name)
		}
		for i := 0; i < len(p); i++ {
			c := p[i]
			valid := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'
			if !valid {
				return fmt.Errorf("%w: OTLP name %q contains invalid char %q", ErrInvalidInstrument, name, c)
			}
			if i == 0 && (c < 'a' || c > 'z') {
				return fmt.Errorf("%w: OTLP name %q segment %q must start with a lowercase letter", ErrInvalidInstrument, name, p)
			}
		}
	}
	return nil
}

func validateBuckets(buckets []float64) error {
	if len(buckets) == 0 {
		return fmt.Errorf("%w: histogram must define explicit bucket boundaries", ErrInvalidInstrument)
	}
	for i, b := range buckets {
		if math.IsNaN(b) || math.IsInf(b, 0) || b <= 0 {
			return fmt.Errorf("%w: histogram bucket %v must be finite and > 0", ErrInvalidInstrument, b)
		}
		if i > 0 && b <= buckets[i-1] {
			return fmt.Errorf("%w: histogram buckets must be strictly ascending (%v <= %v)", ErrInvalidInstrument, b, buckets[i-1])
		}
	}
	return nil
}

func validateDimensionSpec(instName string, dim DimensionSpec) error {
	if strings.TrimSpace(dim.Key) == "" {
		return fmt.Errorf("%w: instrument %q has empty dimension key", ErrInvalidInstrument, instName)
	}
	if IsForbiddenAttributeKey(dim.Key) {
		return fmt.Errorf("%w: instrument %q declares forbidden attribute %q", ErrForbiddenAttribute, instName, dim.Key)
	}
	if key := normalizeKey(dim.Key); (key == AttrWorkspaceName || key == AttrProjectName) && !isInfoName(instName, dim.Key) {
		return fmt.Errorf("%w: instrument %q cannot carry display name %q", ErrForbiddenAttribute, instName, dim.Key)
	}
	if isReservedStructuralKey(dim.Key) {
		return fmt.Errorf("%w: instrument %q must not redeclare structural key %q in Dimensions", ErrInvalidInstrument, instName, dim.Key)
	}
	switch dim.Kind {
	case DimensionEnum:
		if len(dim.AllowedValues) == 0 {
			return fmt.Errorf("%w: instrument %q enum dimension %q has no allowed values", ErrUnboundedDimension, instName, dim.Key)
		}
		seen := make(map[string]struct{}, len(dim.AllowedValues))
		hasUnknown := false
		for _, v := range dim.AllowedValues {
			if err := ValidateSafeValue(v); err != nil {
				return fmt.Errorf("%w: instrument %q dimension %q value %q: %w", ErrInvalidInstrument, instName, dim.Key, v, err)
			}
			if _, dup := seen[v]; dup {
				return fmt.Errorf("%w: instrument %q dimension %q has duplicate value %q", ErrInvalidInstrument, instName, dim.Key, v)
			}
			seen[v] = struct{}{}
			if v == ValueUnknown {
				hasUnknown = true
			}
		}
		if !hasUnknown {
			return fmt.Errorf("%w: instrument %q enum dimension %q must include %q fallback", ErrInvalidInstrument, instName, dim.Key, ValueUnknown)
		}
	case DimensionBoundedEntity:
		if !dim.CardinalityClass.IsValid() {
			return fmt.Errorf("%w: instrument %q bounded entity dimension %q must declare a valid CardinalityClass", ErrUnboundedDimension, instName, dim.Key)
		}
		if len(dim.AllowedValues) > 0 {
			return fmt.Errorf("%w: instrument %q bounded entity dimension %q must not set AllowedValues", ErrInvalidInstrument, instName, dim.Key)
		}
	default:
		return fmt.Errorf("%w: instrument %q dimension %q is unbounded (kind=%q)", ErrUnboundedDimension, instName, dim.Key, dim.Kind)
	}
	return nil
}

// ResponseStatusCode returns the metric value for an HTTP status code. A code that
// is not registered counts as the x00 code of its class, which is how RFC 9110
// section 15 tells a client to treat it. Zero, for no response, returns "".
func ResponseStatusCode(code int) string {
	switch {
	case code == 0:
		return ""
	case code < http.StatusOK || code > 599:
		return ValueUnknown
	case http.StatusText(code) == "":
		code = code / 100 * 100
	}
	return strconv.Itoa(code)
}

func registeredStatusCodes(from int) []string {
	var out []string
	for code := from; code <= 599; code++ {
		if http.StatusText(code) != "" {
			out = append(out, strconv.Itoa(code))
		}
	}
	return out
}

func componentTypes(types ...attribute.KeyValue) []string {
	out := make([]string, 0, len(types)+1)
	for _, t := range types {
		out = append(out, t.Value.AsString())
	}
	return append(out, ValueUnknown)
}

func terraformVersionMinors() []string {
	var out []string
	for minor := 11; minor <= 15; minor++ {
		out = append(out, fmt.Sprintf("0.%d", minor))
	}
	for minor := 0; minor <= 40; minor++ {
		out = append(out, fmt.Sprintf("1.%d", minor))
	}
	for minor := 0; minor <= 5; minor++ {
		out = append(out, fmt.Sprintf("2.%d", minor))
	}
	return append(out, "latest", ValueUnknown)
}

// workspaceKPI declares a default-on, workspace-scoped inventory gauge for a
// KPI the workspaces list reports. There is no organisation or project rollup:
// summing averages or per-workspace windows would be meaningless.
func workspaceKPI(name, description, unit string) Instrument {
	return Instrument{
		Name:          name,
		Description:   description,
		Kind:          KindGauge,
		Unit:          unit,
		AllowedScopes: []Scope{ScopeWorkspace},
		Collector:     "inventory",
		Default:       DefaultEnabled,
		Availability:  "All HCP Terraform editions (workspace read permission; admitted workspaces only).",
		Sensitivity:   SensitivityLow,
	}
}

// defaultCatalogue is the validated singleton built-in catalogue.
var defaultCatalogue = mustBuildDefaultCatalogue()

func mustBuildDefaultCatalogue() *Catalogue {
	cat, err := NewCatalogue(defaultInstruments()...)
	if err != nil {
		panic(fmt.Sprintf("telemetry: built-in catalogue invalid: %v", err))
	}
	return cat
}

// DefaultCatalogue returns the built-in, validated hcp2otel instrument catalogue.
func DefaultCatalogue() *Catalogue {
	return defaultCatalogue
}

func defaultInstruments() []Instrument {
	orgProjWS := []Scope{ScopeOrganization, ScopeProject, ScopeWorkspace}
	orgOnly := []Scope{ScopeOrganization}
	globalOrOrg := []Scope{ScopeGlobal, ScopeOrganization}
	globalOnly := []Scope{ScopeGlobal}

	return []Instrument{
		{
			Name:          MetricWorkspaceCount,
			Description:   semconv.TerraformWorkspaceCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrExecutionMode,
					Description:   "Workspace execution mode.",
					Kind:          DimensionEnum,
					AllowedValues: ExecutionModes,
					Required:      true,
				},
				{
					Key:           AttrLockState,
					Description:   "Workspace lock state.",
					Kind:          DimensionEnum,
					AllowedValues: LockStates,
					Required:      true,
				},
			},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission; Explorer preferred when permitted).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricWorkspaceInfo,
			Description:   semconv.TerraformWorkspaceInfoDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceInfoUnit,
			AllowedScopes: []Scope{ScopeWorkspace},
			Dimensions: []DimensionSpec{{
				Key:              AttrWorkspaceName,
				Description:      "Current workspace name.",
				Kind:             DimensionBoundedEntity,
				CardinalityClass: CardinalityWorkspace,
				Required:         true,
			}},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "Visible workspaces with a safe name when signals.names.metrics is enabled.",
			Sensitivity:  SensitivityMedium,
		},
		{
			Name:          MetricProjectInfo,
			Description:   semconv.TerraformProjectInfoDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformProjectInfoUnit,
			AllowedScopes: []Scope{ScopeProject},
			Dimensions: []DimensionSpec{{
				Key:              AttrProjectName,
				Description:      "Current project name.",
				Kind:             DimensionBoundedEntity,
				CardinalityClass: CardinalityProject,
				Required:         true,
			}},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "Visible projects with a safe name when signals.names.metrics is enabled.",
			Sensitivity:  SensitivityMedium,
		},
		{
			Name:          MetricResourceCount,
			Description:   semconv.TerraformResourceCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformResourceCountUnit,
			AllowedScopes: orgProjWS,
			Collector:     "inventory",
			Default:       DefaultEnabled,
			Availability:  "Requires Explorer access. Missing and null RUM counts are omitted.",
			Sensitivity:   SensitivityLow,
		},
		{
			Name:          MetricResourceAllCount,
			Description:   semconv.TerraformResourceAllCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformResourceAllCountUnit,
			AllowedScopes: orgProjWS,
			Collector:     "inventory",
			Default:       DefaultEnabled,
			Availability:  "Workspace read permission with signals.workspace_detail.metrics enabled. No Explorer access required.",
			Sensitivity:   SensitivityLow,
		},
		workspaceKPI(MetricWorkspaceRunFailures, semconv.TerraformWorkspaceRunFailuresDescription, semconv.TerraformWorkspaceRunFailuresUnit),
		workspaceKPI(MetricWorkspacePolicyFails, semconv.TerraformWorkspacePolicyCheckFailuresDescription, semconv.TerraformWorkspacePolicyCheckFailuresUnit),
		workspaceKPI(MetricWorkspacePlanAverage, semconv.TerraformWorkspacePlanDurationAverageDescription, semconv.TerraformWorkspacePlanDurationAverageUnit),
		workspaceKPI(MetricWorkspaceApplyAverage, semconv.TerraformWorkspaceApplyDurationAverageDescription, semconv.TerraformWorkspaceApplyDurationAverageUnit),
		workspaceKPI(MetricWorkspaceKPIRuns, semconv.TerraformWorkspaceKpiRunsDescription, semconv.TerraformWorkspaceKpiRunsUnit),
		{
			Name:          MetricWorkspaceIdleCount,
			Description:   semconv.TerraformWorkspaceIdleCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceIdleCountUnit,
			AllowedScopes: []Scope{ScopeOrganization, ScopeProject},
			Dimensions: []DimensionSpec{
				{
					Key:           AttrIdleBand,
					Description:   "Time since the workspace latest change; unknown when the upstream timestamp is missing.",
					Kind:          DimensionEnum,
					AllowedValues: WorkspaceIdleBands,
					Required:      true,
				},
			},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricWorkspaceSettingCount,
			Description:   semconv.TerraformWorkspaceSettingCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceSettingCountUnit,
			AllowedScopes: []Scope{ScopeOrganization, ScopeProject},
			Dimensions: []DimensionSpec{
				{
					Key:           AttrSetting,
					Description:   "Workspace setting name.",
					Kind:          DimensionEnum,
					AllowedValues: WorkspaceSettings,
					Required:      true,
				},
				{
					Key:           AttrEnabled,
					Description:   "Whether the setting is enabled.",
					Kind:          DimensionEnum,
					AllowedValues: SettingEnabledStates,
					Required:      true,
				},
			},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricWorkspaceVersionCount,
			Description:   semconv.TerraformWorkspaceTerraformVersionCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceTerraformVersionCountUnit,
			AllowedScopes: []Scope{ScopeOrganization, ScopeProject},
			Dimensions: []DimensionSpec{
				{
					Key:           AttrTerraformVersionMinor,
					Description:   "Terraform MAJOR.MINOR version (for a constraint, the first version in it), latest, or unknown when the setting is empty or unparseable.",
					Kind:          DimensionEnum,
					AllowedValues: TerraformVersionMinors,
					Required:      true,
				},
				{
					Key:           AttrVersionConstraint,
					Description:   "Whether the workspace pins an exact version or sets a constraint such as ~> 1.15 or latest.",
					Kind:          DimensionEnum,
					AllowedValues: VersionConstraintKinds,
					Required:      true,
				},
			},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricWorkspaceWorkflow,
			Description:   semconv.TerraformWorkspaceWorkflowCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformWorkspaceWorkflowCountUnit,
			AllowedScopes: []Scope{ScopeOrganization, ScopeProject},
			Dimensions: []DimensionSpec{
				{
					Key:           AttrWorkflow,
					Description:   "vcs when the workspace has a VCS repository, otherwise api_or_cli.",
					Kind:          DimensionEnum,
					AllowedValues: WorkspaceWorkflows,
					Required:      true,
				},
				{
					Key:           AttrVCSProvider,
					Description:   "VCS service provider, other for an unlisted provider, none without a VCS repository.",
					Kind:          DimensionEnum,
					AllowedValues: VCSProviders,
					Required:      true,
				},
			},
			Collector:    "inventory",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (workspace read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRunActive,
			Description:   semconv.TerraformRunActiveDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformRunActiveUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrPhase,
					Description:   "Current active run phase.",
					Kind:          DimensionEnum,
					AllowedValues: ActiveRunPhases,
					Required:      true,
				},
			},
			Collector:    "runs",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (run read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRunCompleted,
			Description:   semconv.TerraformRunCompletedDescription,
			Kind:          KindCounter,
			Unit:          semconv.TerraformRunCompletedUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrOutcome,
					Description:   "Terminal run outcome.",
					Kind:          DimensionEnum,
					AllowedValues: RunOutcomes,
					Required:      true,
				},
				{
					Key:           AttrOperation,
					Description:   "Run operation type.",
					Kind:          DimensionEnum,
					AllowedValues: RunOperations,
					Required:      true,
				},
			},
			Collector:    "runs",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (run read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRunDuration,
			Description:   semconv.TerraformRunDurationDescription,
			Kind:          KindHistogram,
			Unit:          semconv.TerraformRunDurationUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrPhase,
					Description:   "Measured run phase.",
					Kind:          DimensionEnum,
					AllowedValues: DurationPhases,
					Required:      true,
				},
				{
					Key:           AttrOutcome,
					Description:   "Terminal run outcome.",
					Kind:          DimensionEnum,
					AllowedValues: DurationOutcomes,
					Required:      true,
				},
			},
			Buckets:      DefaultRunDurationBuckets,
			Collector:    "runs",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (computed only from ordered source timestamps; organization scope).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRunOldestAge,
			Description:   semconv.TerraformRunActiveOldestAgeDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformRunActiveOldestAgeUnit,
			AllowedScopes: []Scope{ScopeOrganization, ScopeProject},
			Dimensions: []DimensionSpec{
				{
					Key:           AttrPhase,
					Description:   "Current active run phase.",
					Kind:          DimensionEnum,
					AllowedValues: ActiveRunPhases,
					Required:      true,
				},
			},
			Collector:    "runs",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (run read permission; organization and project scope).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRunCreated,
			Description:   semconv.TerraformRunCreatedDescription,
			Kind:          KindCounter,
			Unit:          semconv.TerraformRunCreatedUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrSource,
					Description:   "How the run was created.",
					Kind:          DimensionEnum,
					AllowedValues: RunSources,
					Required:      true,
				},
				{
					Key:           AttrOperation,
					Description:   "Run operation type.",
					Kind:          DimensionEnum,
					AllowedValues: RunOperations,
					Required:      true,
				},
			},
			Collector:    "runs",
			Default:      DefaultEnabled,
			Availability: "All HCP Terraform editions (run read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricAssessmentCount,
			Description:   semconv.TerraformAssessmentCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformAssessmentCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrResult,
					Description:   "assessment_failed means the assessment could not run successfully. failed_checks means the assessment ran and checks failed. disabled covers local execution or assessments switched off and not enforced by the organisation.",
					Kind:          DimensionEnum,
					AllowedValues: AssessmentResults,
					Required:      true,
				},
			},
			Collector:    "assessments",
			Default:      DefaultEnabled,
			Availability: "Standard or Premium with health assessments enabled (workspace read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricAssessmentResourceCount,
			Description:   semconv.TerraformAssessmentResourceCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformAssessmentResourceCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{{
				Key:           AttrDriftState,
				Description:   "Assessment resource classification. Unknown counts produce no point.",
				Kind:          DimensionEnum,
				AllowedValues: []string{"drifted", "undrifted", ValueUnknown},
				Required:      true,
			}},
			Collector:    "assessments",
			Default:      DefaultEnabled,
			Availability: "Readable health assessment results with signals.assessment_detail.metrics enabled.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricAgentCount,
			Description:   semconv.TerraformAgentCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformAgentCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:              AttrPool,
					Description:      "Agent pool identifier.",
					Kind:             DimensionBoundedEntity,
					CardinalityClass: CardinalityAgentPool,
					Required:         true,
				},
				{
					Key:           AttrStatus,
					Description:   "Reported agent status.",
					Kind:          DimensionEnum,
					AllowedValues: AgentStatuses,
					Required:      true,
				},
			},
			Collector:    "agents",
			Default:      DefaultEnabled,
			Availability: "Plan-dependent agent allowance (agent pool read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricPolicyCount,
			Description:   semconv.TerraformPolicyCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformPolicyCountUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrEnforcement,
					Description:   "Policy enforcement level.",
					Kind:          DimensionEnum,
					AllowedValues: PolicyEnforcements,
					Required:      true,
				},
				{
					Key:           AttrResult,
					Description:   "Policy evaluation result.",
					Kind:          DimensionEnum,
					AllowedValues: PolicyResults,
					Required:      true,
				},
			},
			Collector:    "policy",
			Default:      DefaultOptIn,
			Availability: "Free (limited), Standard or Premium (run read permission).",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricTokenCount,
			Description:   semconv.TerraformTokenCountDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformTokenCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrExpiryBand,
					Description:   "UTC expiry horizon band.",
					Kind:          DimensionEnum,
					AllowedValues: TokenExpiryBands,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      DefaultOptIn,
			Availability: "Organization token or explicit team token read grant.",
			Sensitivity:  SensitivityMedium,
		},
		{
			Name:          MetricCostDelta,
			Description:   semconv.TerraformCostDeltaDescription,
			Kind:          KindGauge,
			Unit:          semconv.TerraformCostDeltaUnit,
			AllowedScopes: orgProjWS,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCurrency,
					Description:   "ISO-4217 currency code.",
					Kind:          DimensionEnum,
					AllowedValues: KnownCurrencies,
					Required:      true,
				},
			},
			Collector:    "cost",
			Default:      DefaultOptIn,
			Availability: "Standard or Premium with cost estimation enabled (run read permission).",
			Sensitivity:  SensitivityMedium,
		},
		{
			Name:          MetricCollectionLastSuccess,
			Description:   semconv.IoM7kniExporterCollectorLastSuccessTimestampDescription,
			Kind:          KindGauge,
			Unit:          semconv.IoM7kniExporterCollectorLastSuccessTimestampUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCollector,
					Description:   "Collector stream name.",
					Kind:          DimensionEnum,
					AllowedValues: CollectorNames,
					Required:      true,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Emitted once the collector has succeeded. A missing series means it never has.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricCollectionDuration,
			Description:   semconv.IoM7kniExporterCollectorDurationDescription,
			Kind:          KindHistogram,
			Unit:          semconv.IoM7kniExporterCollectorDurationUnit,
			AllowedScopes: globalOrOrg,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCollector,
					Description:   "Collector stream name.",
					Kind:          DimensionEnum,
					AllowedValues: CollectorNames,
					Required:      true,
				},
				{
					Key:           AttrErrorType,
					Description:   "Failure class of a failed collection. Absent when the collection succeeded.",
					Kind:          DimensionEnum,
					AllowedValues: CollectionErrorTypes,
					Required:      false,
				},
			},
			Buckets:      CollectionDurationBuckets,
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Always emitted by hcp2otel. The scope is global until the organisation ID is known.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricCollectionErrors,
			Description:   semconv.IoM7kniExporterCollectorErrorsDescription,
			Kind:          KindCounter,
			Unit:          semconv.IoM7kniExporterCollectorErrorsUnit,
			AllowedScopes: globalOrOrg,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCollector,
					Description:   "Collector stream name.",
					Kind:          DimensionEnum,
					AllowedValues: CollectorNames,
					Required:      true,
				},
				{
					Key:           AttrErrorType,
					Description:   "Class of the error.",
					Kind:          DimensionEnum,
					AllowedValues: CollectionErrorTypes,
					Required:      true,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Always emitted by hcp2otel. The scope is global until the organisation ID is known.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricCollectionStatus,
			Description:   semconv.Hcp2otelCollectionStatusDescription,
			Kind:          KindGauge,
			Unit:          semconv.Hcp2otelCollectionStatusUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCollector,
					Description:   "Collector stream name.",
					Kind:          DimensionEnum,
					AllowedValues: CollectorNames,
					Required:      true,
				},
				{
					Key:           AttrCoverage,
					Description:   "Collector visibility and freshness state.",
					Kind:          DimensionEnum,
					AllowedValues: CoverageStates,
					Required:      true,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Always emitted by hcp2otel.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricCollectionFailure,
			Description:   semconv.Hcp2otelCollectionFailureDescription,
			Kind:          KindGauge,
			Unit:          semconv.Hcp2otelCollectionFailureUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrCollector,
					Description:   "Collector stream name.",
					Kind:          DimensionEnum,
					AllowedValues: CollectorNames,
					Required:      true,
				},
				{
					Key:           AttrFailureClass,
					Description:   "Scheduler failure class of the collector's last run.",
					Kind:          DimensionEnum,
					AllowedValues: FailureClasses,
					Required:      true,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Always emitted by hcp2otel.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricRequestDuration,
			Description:   semconv.HTTPClientRequestDurationDescription,
			Kind:          KindHistogram,
			Unit:          semconv.HTTPClientRequestDurationUnit,
			AllowedScopes: globalOrOrg,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrRouteTemplate,
					Description:   "Bounded upstream API route template (never a raw URL).",
					Kind:          DimensionEnum,
					AllowedValues: RouteTemplates,
					Required:      true,
				},
				{
					Key:           AttrRequestMethod,
					Description:   "HTTP method. Every request to HCP Terraform is a GET.",
					Kind:          DimensionEnum,
					AllowedValues: RequestMethods,
					Required:      true,
				},
				{
					Key:              AttrServerAddress,
					Description:      "Host of the HCP Terraform API, from api_url.",
					Kind:             DimensionBoundedEntity,
					CardinalityClass: CardinalityAPIHost,
					Required:         true,
				},
				{
					Key:              AttrServerPort,
					Description:      "Port of the HCP Terraform API.",
					Kind:             DimensionBoundedEntity,
					CardinalityClass: CardinalityAPIHost,
					Required:         true,
				},
				{
					Key:           AttrResponseStatus,
					Description:   "HTTP response status code. Absent when no response arrived.",
					Kind:          DimensionEnum,
					AllowedValues: ResponseStatusCodes,
					Required:      false,
				},
				{
					Key:           AttrErrorType,
					Description:   "Status code of an error response, or the failure class. Absent when the request succeeded.",
					Kind:          DimensionEnum,
					AllowedValues: RequestErrorTypes,
					Required:      false,
				},
			},
			Buckets:      RequestDurationBuckets,
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "One sample per attempt, retries included. The scope is global until the organisation ID is known.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricLogsExported,
			Description:   semconv.OtelSdkExporterLogExportedDescription,
			Kind:          KindCounter,
			Unit:          semconv.OtelSdkExporterLogExportedUnit,
			AllowedScopes: globalOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrComponentType,
					Description:   "OpenTelemetry type of the exporter.",
					Kind:          DimensionEnum,
					AllowedValues: LogExporterTypes,
					Required:      true,
				},
				{
					Key:           AttrErrorType,
					Description:   "Why the export failed. Absent when it succeeded.",
					Kind:          DimensionEnum,
					AllowedValues: ExportErrorTypes,
					Required:      false,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Emitted when OTLP logs are on. Records kept for another attempt count again when it finishes.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricDataPointsExported,
			Description:   semconv.OtelSdkExporterMetricDataPointExportedDescription,
			Kind:          KindCounter,
			Unit:          semconv.OtelSdkExporterMetricDataPointExportedUnit,
			AllowedScopes: globalOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrComponentType,
					Description:   "OpenTelemetry type of the exporter.",
					Kind:          DimensionEnum,
					AllowedValues: MetricExporterTypes,
					Required:      true,
				},
				{
					Key:           AttrErrorType,
					Description:   "Why the export failed. Absent when it succeeded.",
					Kind:          DimensionEnum,
					AllowedValues: ExportErrorTypes,
					Required:      false,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Emitted when OTLP metrics are on.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricSpansExported,
			Description:   semconv.OtelSdkExporterSpanExportedDescription,
			Kind:          KindCounter,
			Unit:          semconv.OtelSdkExporterSpanExportedUnit,
			AllowedScopes: globalOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrComponentType,
					Description:   "OpenTelemetry type of the exporter.",
					Kind:          DimensionEnum,
					AllowedValues: SpanExporterTypes,
					Required:      true,
				},
				{
					Key:           AttrErrorType,
					Description:   "Why the export failed. Absent when it succeeded.",
					Kind:          DimensionEnum,
					AllowedValues: ExportErrorTypes,
					Required:      false,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Emitted when self tracing is on.",
			Sensitivity:  SensitivityLow,
		},
		{
			Name:          MetricCardinalityExcluded,
			Description:   semconv.Hcp2otelCardinalityExcludedDescription,
			Kind:          KindGauge,
			Unit:          semconv.Hcp2otelCardinalityExcludedUnit,
			AllowedScopes: orgOnly,
			Dimensions: []DimensionSpec{
				{
					Key:           AttrEntityType,
					Description:   "Bounded entity category subject to admission.",
					Kind:          DimensionEnum,
					AllowedValues: EntityTypes,
					Required:      true,
				},
			},
			Collector:    "exporter",
			Default:      DefaultAlways,
			Availability: "Always emitted by hcp2otel.",
			Sensitivity:  SensitivityLow,
		},
	}
}
