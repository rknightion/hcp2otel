package access

import (
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
)

// Extra OTLP metric names exported by ExtraInstruments() beyond the built-in
// telemetry.MetricTokenCount instrument.
const (
	MetricTeamCount           = semconv.TerraformTeamCountName
	MetricMembershipCount     = semconv.TerraformMembershipCountName
	MetricGrantCount          = semconv.TerraformGrantCountName
	MetricRevokedTokenCount   = semconv.TerraformTokenRevokedCountName
	MetricTypedTokenCount     = semconv.TerraformTypedTokenCountName
	MetricTokenTTLPolicyCount = semconv.TerraformTokenTtlPolicyCountName
	MetricTokenTTLMaxSeconds  = semconv.TerraformTokenTtlMaxName

	MetricOrganizationMembershipCount = semconv.TerraformOrganizationMembershipCountName
	MetricRunTaskCount                = semconv.TerraformRunTaskCountName
	MetricProjectTeamAccessCount      = semconv.TerraformProjectTeamAccessCountName
)

// Bounded dimension keys for access collector extra instruments.
const (
	AttrVisibility  = string(semconv.VisibilityKey)
	AttrTokenAccess = string(semconv.TokenAccessKey)
	AttrMemberType  = string(semconv.MemberTypeKey)
	AttrGrantType   = string(semconv.GrantTypeKey)
	AttrTokenType   = string(semconv.TokenTypeKey)

	AttrRunTaskEnabled     = string(semconv.EnabledKey)
	AttrRunTaskGlobal      = string(semconv.GlobalKey)
	AttrRunTaskEnforcement = string(semconv.EnforcementKey)

	AttrAccess = string(semconv.AccessKey)
)

// ProjectTeamAccessProjectLimit caps how many projects one scan reads team
// access for, one request each. Projects beyond it are left out in a stable
// hash order and the scan reports partial coverage.
const ProjectTeamAccessProjectLimit = 100

// Bounded enumeration values for access collector extra instruments.
var (
	TeamVisibilities  = []string{"organization", "secret", telemetry.ValueUnknown}
	TokenAccessStates = []string{"accessible", "denied", telemetry.ValueUnknown}
	MemberTypes       = []string{"user", "service_account", telemetry.ValueUnknown}
	GrantTypes        = []string{"organization_access", "token_management", telemetry.ValueUnknown}
	TokenTypes        = []string{"organization", "team", "user", "agent", "audit", telemetry.ValueUnknown}

	// OrganizationMembershipStatuses are the organization membership states
	// reported by meta.status-counts; unknown holds any remainder of total.
	OrganizationMembershipStatuses = []string{"active", "invited", telemetry.ValueUnknown}
	// RunTaskBools are the true/false values of the run task enabled and global
	// dimensions; unknown covers an enabled attribute the API omitted.
	RunTaskBools = []string{"true", "false", telemetry.ValueUnknown}
	// RunTaskEnforcements are the global run task enforcement levels; none is
	// reported for tasks without a global configuration.
	RunTaskEnforcements = []string{"advisory", "mandatory", "none", telemetry.ValueUnknown}
	// ProjectTeamAccessLevels are the documented team access levels on a
	// project; unknown holds any other value.
	ProjectTeamAccessLevels = []string{"read", "write", "maintain", "admin", "custom", telemetry.ValueUnknown}
)

// ExtraInstruments returns the validated team, membership, grant, and revoked
// token instruments beyond telemetry.MetricTokenCount. Callers compose them via
// telemetry.DefaultCatalogue().WithExtra(access.ExtraInstruments()...).
func ExtraInstruments() []telemetry.Instrument {
	orgOnly := []telemetry.Scope{telemetry.ScopeOrganization}
	defs := []telemetry.Instrument{
		{
			Name:          MetricTeamCount,
			Description:   semconv.TerraformTeamCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformTeamCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrVisibility,
					Description:   "Team visibility scope.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TeamVisibilities,
					Required:      true,
				},
				{
					Key:           AttrTokenAccess,
					Description:   "Whether the team's authentication tokens endpoint was accessible.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TokenAccessStates,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions with team read access (scoped tokens see only visible teams).",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricMembershipCount,
			Description:   semconv.TerraformMembershipCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformMembershipCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrMemberType,
					Description:   "Membership account category when reported separately.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: MemberTypes,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions with team read access (omitted when upstream membership counts are unavailable).",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricGrantCount,
			Description:   semconv.TerraformGrantCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformGrantCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrGrantType,
					Description:   "Category of team access grant.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: GrantTypes,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "All HCP Terraform editions with team read access (omitted when grant attributes are unavailable).",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricRevokedTokenCount,
			Description:   semconv.TerraformTokenRevokedCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformTokenRevokedCountUnit,
			AllowedScopes: orgOnly,
			Collector:     "tokens",
			Default:       telemetry.DefaultOptIn,
			Availability:  "Organization token or explicit team token read grant.",
			Sensitivity:   telemetry.SensitivityMedium,
		},
		{
			Name:          MetricTypedTokenCount,
			Description:   semconv.TerraformTypedTokenCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformTypedTokenCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrTokenType,
					Description:   "Authentication token category.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TokenTypes,
					Required:      true,
				},
				{
					Key:           telemetry.AttrExpiryBand,
					Description:   "UTC expiry horizon band.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: telemetry.TokenExpiryBands,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Organization owner/admin for organization token; team/access admin and Standard+ for agent pool tokens.",
			Sensitivity:  telemetry.SensitivityMedium,
		},
		{
			Name:          MetricTokenTTLPolicyCount,
			Description:   semconv.TerraformTokenTtlPolicyCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformTokenTtlPolicyCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrTokenType,
					Description:   "Token category governed by the TTL policy.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TokenTypes,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Plus or Enterprise (organization read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricTokenTTLMaxSeconds,
			Description:   semconv.TerraformTokenTtlMaxDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformTokenTtlMaxUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrTokenType,
					Description:   "Token category governed by the TTL policy.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: TokenTypes,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Plus or Enterprise (organization read permission).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricOrganizationMembershipCount,
			Description:   semconv.TerraformOrganizationMembershipCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformOrganizationMembershipCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           telemetry.AttrStatus,
					Description:   "Organization membership status; unknown holds any remainder of the reported total.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: OrganizationMembershipStatuses,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Organization read access (omitted when the membership read is denied or hidden).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricRunTaskCount,
			Description:   semconv.TerraformRunTaskCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformRunTaskCountUnit,
			AllowedScopes: orgOnly,
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrRunTaskEnabled,
					Description:   "Whether the run task is enabled.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RunTaskBools,
					Required:      true,
				},
				{
					Key:           AttrRunTaskGlobal,
					Description:   "Whether the run task applies to all workspaces through a global configuration.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RunTaskBools,
					Required:      true,
				},
				{
					Key:           AttrRunTaskEnforcement,
					Description:   "Global configuration enforcement level; none for tasks without a global configuration.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: RunTaskEnforcements,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Standard edition and above with organization read access (omitted when the run task read is denied or hidden).",
			Sensitivity:  telemetry.SensitivityLow,
		},
		{
			Name:          MetricProjectTeamAccessCount,
			Description:   semconv.TerraformProjectTeamAccessCountDescription,
			Kind:          telemetry.KindGauge,
			Unit:          semconv.TerraformProjectTeamAccessCountUnit,
			AllowedScopes: []telemetry.Scope{telemetry.ScopeOrganization, telemetry.ScopeProject},
			Dimensions: []telemetry.DimensionSpec{
				{
					Key:           AttrAccess,
					Description:   "Team access level on the project; unknown holds any value outside the documented levels.",
					Kind:          telemetry.DimensionEnum,
					AllowedValues: ProjectTeamAccessLevels,
					Required:      true,
				},
			},
			Collector:    "tokens",
			Default:      telemetry.DefaultOptIn,
			Availability: "Opt-in collectors.project_team_access with collectors.tokens; needs team access read on each project (a denied or hidden read gives partial coverage and no series). The organization series is published only when every project was read.",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}

	out := make([]telemetry.Instrument, len(defs))
	for i, inst := range defs {
		out[i] = inst.Clone()
	}
	return out
}

// RunTaskKey is the bounded grouping of one run task posture series.
type RunTaskKey struct {
	Enabled     string
	Global      string
	Enforcement string
}

// OrgAccessSummary is an immutable, privacy-safe summary of one organization's
// access, membership, grant, and team token collection scan. It never contains
// token values, token IDs, descriptions, team names, user IDs, usernames, or
// email addresses.
type OrgAccessSummary struct {
	OrganizationName       string
	OrganizationID         string
	Host                   string
	CollectedAt            time.Time
	Coverage               snapshot.Coverage
	TeamsDenied            bool
	TokensDenied           bool
	VisibleTeams           int
	AccessibleTokenTeams   int
	InaccessibleTokenTeams int
	TeamsByVisibility      map[string]int
	KnownMemberships       int
	UnknownMembershipTeams int
	MembershipsByType      map[string]int
	GrantsByType           map[string]int
	UnknownGrantTeams      int
	ActiveTokensByBand     map[string]int
	RevokedTokens          int
	TokenTTLPoliciesDenied bool
	OrgTokenDenied         bool
	AgentTokensDenied      bool
	MembershipsDenied      bool
	RunTasksDenied         bool
	// ProjectTeamAccessDenied is true when a project team access read was denied or hidden.
	ProjectTeamAccessDenied bool
	// ProjectTeamAccessByLevel sums grants across projects; nil unless every project was read.
	ProjectTeamAccessByLevel map[string]int
	// ProjectTeamAccessByProject holds grants per read project and access level.
	ProjectTeamAccessByProject map[string]map[string]int
	// OrganizationMembershipsByStatus is nil when the membership read was denied or hidden.
	OrganizationMembershipsByStatus map[string]int
	// RunTasksByKey is nil when the run task read was denied or hidden.
	RunTasksByKey               map[RunTaskKey]int
	TokenTTLPoliciesByType      map[string]int
	TokenTTLMaxSecondsByType    map[string]float64
	OrgTokensByBand             map[string]int
	RevokedOrgTokens            int
	AgentPoolsScanned           int
	AccessibleAgentTokenPools   int
	InaccessibleAgentTokenPools int
	AgentTokensByBand           map[string]int
	RevokedAgentTokens          int
}

// Clone returns a deep copy of s so callers cannot mutate shared state.
func (s OrgAccessSummary) Clone() OrgAccessSummary {
	out := s
	if s.TeamsByVisibility != nil {
		out.TeamsByVisibility = maps.Clone(s.TeamsByVisibility)
	}
	if s.MembershipsByType != nil {
		out.MembershipsByType = maps.Clone(s.MembershipsByType)
	}
	if s.GrantsByType != nil {
		out.GrantsByType = maps.Clone(s.GrantsByType)
	}
	if s.ActiveTokensByBand != nil {
		out.ActiveTokensByBand = maps.Clone(s.ActiveTokensByBand)
	}
	if s.TokenTTLPoliciesByType != nil {
		out.TokenTTLPoliciesByType = maps.Clone(s.TokenTTLPoliciesByType)
	}
	if s.TokenTTLMaxSecondsByType != nil {
		out.TokenTTLMaxSecondsByType = maps.Clone(s.TokenTTLMaxSecondsByType)
	}
	if s.OrgTokensByBand != nil {
		out.OrgTokensByBand = maps.Clone(s.OrgTokensByBand)
	}
	if s.OrganizationMembershipsByStatus != nil {
		out.OrganizationMembershipsByStatus = maps.Clone(s.OrganizationMembershipsByStatus)
	}
	if s.RunTasksByKey != nil {
		out.RunTasksByKey = maps.Clone(s.RunTasksByKey)
	}
	if s.ProjectTeamAccessByLevel != nil {
		out.ProjectTeamAccessByLevel = maps.Clone(s.ProjectTeamAccessByLevel)
	}
	if s.ProjectTeamAccessByProject != nil {
		out.ProjectTeamAccessByProject = make(map[string]map[string]int, len(s.ProjectTeamAccessByProject))
		for id, levels := range s.ProjectTeamAccessByProject {
			out.ProjectTeamAccessByProject[id] = maps.Clone(levels)
		}
	}
	if s.AgentTokensByBand != nil {
		out.AgentTokensByBand = maps.Clone(s.AgentTokensByBand)
	}
	return out
}

// Config configures an access Collector.
type Config struct {
	// Writer receives published access/token gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Catalogue validates emitted telemetry observations. When nil, it uses
	// Writer's catalogue if Writer implements snapshot.Reader, otherwise
	// telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...).
	Catalogue *telemetry.Catalogue
	// Inventory optionally supplies cached OrganizationID lookups from the
	// inventory collector without extra upstream HTTP calls.
	Inventory inventory.Provider
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 1h).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long denied reads remain suspended (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list queries.
	// Zero lets the upstream server or fixture default apply.
	PageSize int
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
	// CollectTokenTTLPolicies enables GET /api/v2/organizations/{org}/token-ttl-policies.
	CollectTokenTTLPolicies bool
	// CollectOrganizationToken enables GET /api/v2/organizations/{org}/authentication-token.
	CollectOrganizationToken bool
	// CollectAgentTokens enables enumerating org agent pools and GET /api/v2/agent-pools/{id}/authentication-tokens.
	CollectAgentTokens bool
	// CollectProjectTeamAccess enables one GET /api/v2/team-projects?filter[project][id]= read
	// per inventory project, up to ProjectTeamAccessProjectLimit.
	CollectProjectTeamAccess bool
}

// JobOption and the WithJob functions customize the scheduler.Job returned by
// Collector.Job. They are shared by the Terraform collectors.
type JobOption = schedule.JobOption

// Job option constructors, documented in the schedule package.
var (
	WithJobInterval                  = schedule.WithJobInterval
	WithJobTimeout                   = schedule.WithJobTimeout
	WithJobMaxJitter                 = schedule.WithJobMaxJitter
	WithJobCapabilityRecheckInterval = schedule.WithJobCapabilityRecheckInterval
)
