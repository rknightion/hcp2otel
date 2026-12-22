package telemetry

import (
	"errors"
	"slices"
	"strings"

	otelsemconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
)

// Sentinel errors returned by catalogue, observation and admission validation.
var (
	ErrUnknownInstrument     = errors.New("unknown instrument")
	ErrForbiddenAttribute    = errors.New("forbidden metric attribute")
	ErrUnknownAttribute      = errors.New("undeclared metric attribute")
	ErrMissingAttribute      = errors.New("missing required metric attribute")
	ErrInvalidDimensionValue = errors.New("invalid dimension value")
	ErrInvalidScope          = errors.New("invalid observation scope")
	ErrInvalidValue          = errors.New("invalid observation value")
	ErrUnboundedDimension    = errors.New("unbounded metric dimension")
	ErrNameCollision         = errors.New("metric or label name collision")
	ErrInvalidInstrument     = errors.New("invalid instrument definition")
	ErrInvalidLimit          = errors.New("invalid cardinality limit")
	ErrInvalidResource       = errors.New("invalid resource identity")
)

// ValueUnknown is the bounded fallback value used whenever an upstream
// enumeration value is missing or unrecognized.
const ValueUnknown = "unknown"

// InstrumentKind identifies the metric aggregation semantics of an instrument.
type InstrumentKind string

const (
	KindGauge     InstrumentKind = "gauge"
	KindCounter   InstrumentKind = "counter"
	KindHistogram InstrumentKind = "histogram"
)

// IsValid reports whether k is a supported instrument kind.
func (k InstrumentKind) IsValid() bool {
	switch k {
	case KindGauge, KindCounter, KindHistogram:
		return true
	default:
		return false
	}
}

// String returns the canonical string name of the instrument kind.
func (k InstrumentKind) String() string { return string(k) }

// Scope separates rollup levels so summing requires filtering to a single scope.
type Scope string

const (
	ScopeGlobal       Scope = "global"
	ScopeOrganization Scope = "organization"
	ScopeProject      Scope = "project"
	ScopeWorkspace    Scope = "workspace"
)

// AllScopes returns all valid scope values in canonical order.
func AllScopes() []Scope {
	return []Scope{ScopeGlobal, ScopeOrganization, ScopeProject, ScopeWorkspace}
}

// IsValid reports whether s is a supported scope.
func (s Scope) IsValid() bool {
	switch s {
	case ScopeGlobal, ScopeOrganization, ScopeProject, ScopeWorkspace:
		return true
	default:
		return false
	}
}

// String returns the canonical string value of the scope.
func (s Scope) String() string { return string(s) }

// Sensitivity classifies the operational sensitivity of an instrument.
type Sensitivity string

const (
	SensitivityLow    Sensitivity = "low"
	SensitivityMedium Sensitivity = "medium"
	SensitivityHigh   Sensitivity = "high"
)

// IsValid reports whether s is a supported sensitivity classification.
func (s Sensitivity) IsValid() bool {
	switch s {
	case SensitivityLow, SensitivityMedium, SensitivityHigh:
		return true
	default:
		return false
	}
}

// CollectorDefault records whether an instrument's collector runs by default.
type CollectorDefault string

const (
	DefaultAlways  CollectorDefault = "always"
	DefaultEnabled CollectorDefault = "default"
	DefaultOptIn   CollectorDefault = "opt-in"
)

// IsValid reports whether d is a supported collector default setting.
func (d CollectorDefault) IsValid() bool {
	switch d {
	case DefaultAlways, DefaultEnabled, DefaultOptIn:
		return true
	default:
		return false
	}
}

// DimensionKind classifies how an attribute's cardinality is bounded.
type DimensionKind string

const (
	DimensionEnum          DimensionKind = "enum"
	DimensionBoundedEntity DimensionKind = "bounded_entity"
	DimensionUnbounded     DimensionKind = "unbounded"
)

// CardinalityClass binds a bounded-entity dimension to a budget profile limit.
type CardinalityClass string

const (
	CardinalityNone       CardinalityClass = ""
	CardinalityOrg        CardinalityClass = "organization"
	CardinalityProject    CardinalityClass = "project"
	CardinalityWorkspace  CardinalityClass = "workspace"
	CardinalityAgentPool  CardinalityClass = "agent_pool"
	CardinalityModulePair CardinalityClass = "module_version"
	// CardinalityAPIHost is the address or port of the HCP Terraform API. An
	// organisation has one, so it adds no series of its own.
	CardinalityAPIHost CardinalityClass = "api_host"
)

// IsValid reports whether c is a recognized bounded cardinality class.
func (c CardinalityClass) IsValid() bool {
	switch c {
	case CardinalityOrg, CardinalityProject, CardinalityWorkspace, CardinalityAgentPool, CardinalityModulePair, CardinalityAPIHost:
		return true
	default:
		return false
	}
}

// Canonical OTLP attribute keys for resource identity, scope, entity IDs and dimensions.
const (
	AttrServiceName       = string(otelsemconv.ServiceNameKey)
	AttrServiceVersion    = string(otelsemconv.ServiceVersionKey)
	AttrServiceInstanceID = string(otelsemconv.ServiceInstanceIDKey)
	AttrErrorType         = string(otelsemconv.ErrorTypeKey)
	AttrComponentType     = string(otelsemconv.OTelComponentTypeKey)
	AttrRequestMethod     = string(otelsemconv.HTTPRequestMethodKey)
	AttrResponseStatus    = string(otelsemconv.HTTPResponseStatusCodeKey)
	AttrServerAddress     = string(otelsemconv.ServerAddressKey)
	AttrServerPort        = string(otelsemconv.ServerPortKey)

	AttrScope          = string(semconv.ScopeKey)
	AttrOrganizationID = string(semconv.OrganizationIDKey)
	AttrProjectID      = string(semconv.ProjectIDKey)
	AttrWorkspaceID    = string(semconv.WorkspaceIDKey)
	AttrWorkspaceName  = string(semconv.WorkspaceNameKey)
	AttrProjectName    = string(semconv.ProjectNameKey)

	AttrExecutionMode = string(semconv.ExecutionModeKey)
	AttrLockState     = string(semconv.LockStateKey)
	AttrPhase         = string(semconv.PhaseKey)
	AttrOutcome       = string(semconv.OutcomeKey)
	AttrOperation     = string(semconv.OperationKey)
	AttrSource        = string(semconv.SourceKey)
	AttrResult        = string(semconv.ResultKey)
	AttrDriftState    = string(semconv.DriftStateKey)
	AttrPool          = string(semconv.PoolKey)
	AttrStatus        = string(semconv.StatusKey)
	AttrEnforcement   = string(semconv.EnforcementKey)
	AttrExpiryBand    = string(semconv.ExpiryBandKey)
	AttrIdleBand      = string(semconv.IdleBandKey)
	AttrSetting       = string(semconv.SettingKey)
	AttrEnabled       = string(semconv.EnabledKey)

	AttrTerraformVersionMinor = string(semconv.TerraformVersionMinorKey)
	AttrVersionConstraint     = string(semconv.VersionConstraintKey)
	AttrWorkflow              = string(semconv.WorkflowKey)
	AttrVCSProvider           = string(semconv.VcsProviderKey)
	AttrCurrency              = string(semconv.CurrencyKey)
	AttrCollector             = string(semconv.IoM7kniExporterCollectorNameKey)
	AttrRouteTemplate         = string(semconv.RouteTemplateKey)
	AttrStatusClass           = string(semconv.StatusClassKey)
	AttrReason                = string(semconv.ReasonKey)
	AttrCoverage              = string(semconv.CoverageKey)
	AttrFailureClass          = string(semconv.FailureClassKey)
	AttrEntityType            = string(semconv.EntityTypeKey)
)

// Attribute is a typed key-value label attached to a resource or observation.
type Attribute struct {
	Key   string
	Value string
}

// DimensionSpec declares an allowed extra dimension on an instrument.
type DimensionSpec struct {
	Key              string
	Description      string
	Kind             DimensionKind
	AllowedValues    []string
	CardinalityClass CardinalityClass
	Required         bool
}

// Normalize maps an upstream value onto this dimension's bounded enum set,
// returning ValueUnknown when the value is unrecognized. For bounded-entity
// dimensions it trims whitespace and returns the trimmed value.
func (d DimensionSpec) Normalize(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if d.Kind != DimensionEnum {
		return trimmed
	}
	if trimmed == "" {
		return ValueUnknown
	}
	if slices.Contains(d.AllowedValues, trimmed) {
		return trimmed
	}
	lower := strings.ToLower(trimmed)
	if slices.Contains(d.AllowedValues, lower) {
		return lower
	}
	upper := strings.ToUpper(trimmed)
	if slices.Contains(d.AllowedValues, upper) {
		return upper
	}
	return ValueUnknown
}

// isReservedStructuralKey reports whether key is managed by Observation's
// typed scope and entity ID fields rather than extra Attributes.
func isReservedStructuralKey(key string) bool {
	switch key {
	case AttrScope, AttrOrganizationID, AttrProjectID, AttrWorkspaceID:
		return true
	default:
		return false
	}
}
