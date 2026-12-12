package fixture

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// Direction identifies whether a classified surface is an outbound GET read or an inbound webhook delivery.
type Direction string

const (
	DirectionOutboundGET    Direction = "outbound_get"
	DirectionInboundWebhook Direction = "inbound_webhook"
)

// CloudAvailability records where an operation is documented to exist.
type CloudAvailability string

const (
	CloudHCPTerraform      CloudAvailability = "hcp_terraform"
	CloudHCPAndTFE         CloudAvailability = "hcp_and_tfe"
	CloudTFEOnly           CloudAvailability = "tfe_only"
	CloudBetaOrConditional CloudAvailability = "beta_or_conditional"
	CloudUnknownUnverified CloudAvailability = "unknown_unverified"
)

// Sensitivity classifies payload sensitivity and field-allowlist requirements.
type Sensitivity string

const (
	SensitivitySafeMetadata         Sensitivity = "safe_metadata"
	SensitivityMixedRedactSensitive Sensitivity = "mixed_redact_sensitive"
	SensitivitySensitivePayload     Sensitivity = "sensitive_payload"
	SensitivityCredentialOrSecret   Sensitivity = "credential_or_secret" //nolint:gosec // enum identifier, not a secret
)

// Privilege classifies the minimum read scope or role required by an endpoint.
type Privilege string

const (
	PrivilegePublicUnauthenticated   Privilege = "public_unauthenticated"
	PrivilegeAuthenticatedUser       Privilege = "authenticated_user"
	PrivilegeOrganizationRead        Privilege = "organization_read"
	PrivilegeProjectRead             Privilege = "project_read"
	PrivilegeWorkspaceRead           Privilege = "workspace_read"
	PrivilegeTeamOrAccessAdmin       Privilege = "team_or_access_admin"
	PrivilegeOrganizationAdminOrOwnr Privilege = "organization_admin_or_owner"
	PrivilegeAuditToken              Privilege = "audit_token"
	PrivilegeMetricsToken            Privilege = "metrics_token"
	PrivilegeSiteAdmin               Privilege = "site_admin"
	PrivilegeUnknownUnverified       Privilege = "unknown_unverified"
)

// Edition classifies the minimum documented HCP Terraform / TFE edition floor.
type Edition string

const (
	EditionFree       Edition = "free"
	EditionStandard   Edition = "standard"
	EditionPlus       Edition = "plus"
	EditionEnterprise Edition = "enterprise"
	EditionUnknown    Edition = "unknown"
)

// CostClass classifies the request-budget polling cost profile of an endpoint.
type CostClass string

const (
	CostLowOrgPage             CostClass = "low_org_page"
	CostMediumPerPoolOrProject CostClass = "medium_per_pool_or_project"
	CostHighPerWorkspace       CostClass = "high_per_workspace"
	CostOnChange               CostClass = "on_change"
	CostInboundPush            CostClass = "inbound_push"
	CostExcludedNoPoll         CostClass = "excluded_no_poll"
)

// Collector identifies the planned collector stream, deferred candidate status, or exclusion.
type Collector string

const (
	CollectorInventory         Collector = "inventory"
	CollectorRuns              Collector = "runs"
	CollectorAssessments       Collector = "assessments"
	CollectorPoolsAgents       Collector = "pools_agents"
	CollectorRunDetails        Collector = "run_details"
	CollectorAudit             Collector = "audit"
	CollectorNativeMetrics     Collector = "native_metrics"
	CollectorAccessTokens      Collector = "access_tokens"
	CollectorStacksAndState    Collector = "stacks_and_state"
	CollectorGovernance        Collector = "governance"
	CollectorSubscription      Collector = "subscription"
	CollectorVCS               Collector = "vcs"
	CollectorWebhooks          Collector = "webhooks"
	CollectorDeferredCandidate Collector = "deferred_candidate"
	CollectorExcluded          Collector = "excluded"
)

// SafeFields documents the allowlisted metadata fields and excluded sensitive fields.
type SafeFields struct {
	Sensitivity       Sensitivity `json:"sensitivity"`
	Allowlisted       []string    `json:"allowlisted"`
	ExcludedSensitive []string    `json:"excluded_sensitive"`
}

// OperationClassification captures the security, availability, cost, and collector decision for one surface.
type OperationClassification struct {
	Tag               string            `json:"tag"`
	Method            string            `json:"method"`
	Path              string            `json:"path"`
	OperationID       string            `json:"operation_id"`
	InSpec            bool              `json:"in_spec"`
	Direction         Direction         `json:"direction"`
	CloudAvailability CloudAvailability `json:"cloud_availability"`
	SafeFields        SafeFields        `json:"safe_fields"`
	Privilege         Privilege         `json:"privilege"`
	Edition           Edition           `json:"edition"`
	Cost              CostClass         `json:"cost"`
	Collector         Collector         `json:"collector"`
	ExclusionReason   string            `json:"exclusion_reason"`
	Notes             string            `json:"notes"`
}

// SurfaceClassification holds the full classification across all pinned GET operations and documented gaps.
type SurfaceClassification struct {
	OpenAPIRevision        string                    `json:"openapi_revision"`
	TotalOperations        int                       `json:"total_operations"`
	TotalSpecGETOperations int                       `json:"total_spec_get_operations"`
	TotalDocumentedGaps    int                       `json:"total_documented_gaps"`
	Operations             []OperationClassification `json:"operations"`
}

var (
	validDirections = []Direction{
		DirectionOutboundGET,
		DirectionInboundWebhook,
	}
	validClouds = []CloudAvailability{
		CloudHCPTerraform,
		CloudHCPAndTFE,
		CloudTFEOnly,
		CloudBetaOrConditional,
		CloudUnknownUnverified,
	}
	validSensitivities = []Sensitivity{
		SensitivitySafeMetadata,
		SensitivityMixedRedactSensitive,
		SensitivitySensitivePayload,
		SensitivityCredentialOrSecret,
	}
	validPrivileges = []Privilege{
		PrivilegePublicUnauthenticated,
		PrivilegeAuthenticatedUser,
		PrivilegeOrganizationRead,
		PrivilegeProjectRead,
		PrivilegeWorkspaceRead,
		PrivilegeTeamOrAccessAdmin,
		PrivilegeOrganizationAdminOrOwnr,
		PrivilegeAuditToken,
		PrivilegeMetricsToken,
		PrivilegeSiteAdmin,
		PrivilegeUnknownUnverified,
	}
	validEditions = []Edition{
		EditionFree,
		EditionStandard,
		EditionPlus,
		EditionEnterprise,
		EditionUnknown,
	}
	validCosts = []CostClass{
		CostLowOrgPage,
		CostMediumPerPoolOrProject,
		CostHighPerWorkspace,
		CostOnChange,
		CostInboundPush,
		CostExcludedNoPoll,
	}
	validCollectors = []Collector{
		CollectorInventory,
		CollectorRuns,
		CollectorAssessments,
		CollectorPoolsAgents,
		CollectorRunDetails,
		CollectorAudit,
		CollectorNativeMetrics,
		CollectorAccessTokens,
		CollectorStacksAndState,
		CollectorGovernance,
		CollectorSubscription,
		CollectorVCS,
		CollectorWebhooks,
		CollectorDeferredCandidate,
		CollectorExcluded,
	}
)

// LoadSurfaceClassification loads the embedded API surface classification JSON.
func LoadSurfaceClassification() (*SurfaceClassification, error) {
	raw, err := testdataFS.ReadFile("testdata/api_surface_classification.json")
	if err != nil {
		return nil, fmt.Errorf("read embedded surface classification: %w", err)
	}
	var sc SurfaceClassification
	if err := json.Unmarshal(raw, &sc); err != nil {
		return nil, fmt.Errorf("unmarshal surface classification: %w", err)
	}
	return &sc, nil
}

// ValidateClassification diffs sc against cat and enforces all completeness, enum, safety, and method invariants.
func ValidateClassification(cat *Catalogue, sc *SurfaceClassification) error {
	if cat == nil {
		return fmt.Errorf("catalogue is nil")
	}
	if sc == nil {
		return fmt.Errorf("surface classification is nil")
	}
	if sc.OpenAPIRevision != cat.OpenAPIRevision {
		return fmt.Errorf("openapi_revision = %q, want %q", sc.OpenAPIRevision, cat.OpenAPIRevision)
	}
	if sc.TotalSpecGETOperations != len(cat.Operations) {
		return fmt.Errorf("total_spec_get_operations = %d, want %d", sc.TotalSpecGETOperations, len(cat.Operations))
	}
	if sc.TotalDocumentedGaps != len(cat.DocumentedGaps) {
		return fmt.Errorf("total_documented_gaps = %d, want %d", sc.TotalDocumentedGaps, len(cat.DocumentedGaps))
	}
	wantTotal := len(cat.Operations) + len(cat.DocumentedGaps)
	if sc.TotalOperations != wantTotal || len(sc.Operations) != wantTotal {
		return fmt.Errorf("total_operations=%d len=%d, want %d", sc.TotalOperations, len(sc.Operations), wantTotal)
	}

	type opKey struct {
		method string
		path   string
	}
	expected := make(map[opKey]Operation, wantTotal)
	for _, op := range cat.Operations {
		if op.Method != "GET" {
			return fmt.Errorf("spec operation %s %s is not GET", op.Method, op.Path)
		}
		expected[opKey{method: op.Method, path: op.Path}] = op
	}
	for _, gap := range cat.DocumentedGaps {
		expected[opKey{method: gap.Method, path: gap.Path}] = gap
	}

	seen := make(map[opKey]bool, len(sc.Operations))
	for _, entry := range sc.Operations {
		key := opKey{method: entry.Method, path: entry.Path}
		if seen[key] {
			return fmt.Errorf("duplicate classification entry for %s %s", entry.Method, entry.Path)
		}
		seen[key] = true

		catOp, ok := expected[key]
		if !ok {
			return fmt.Errorf("unexpected uncatalogued route %s %s", entry.Method, entry.Path)
		}
		if entry.OperationID != catOp.OperationID {
			return fmt.Errorf("%s %s: operation_id = %q, want %q", entry.Method, entry.Path, entry.OperationID, catOp.OperationID)
		}
		if entry.Tag != catOp.Tag {
			return fmt.Errorf("%s %s: tag = %q, want %q", entry.Method, entry.Path, entry.Tag, catOp.Tag)
		}
		if entry.InSpec != catOp.InSpec {
			return fmt.Errorf("%s %s: in_spec = %t, want %t", entry.Method, entry.Path, entry.InSpec, catOp.InSpec)
		}

		if err := validateEntry(entry); err != nil {
			return fmt.Errorf("%s %s: %w", entry.Method, entry.Path, err)
		}
	}

	for key := range expected {
		if !seen[key] {
			return fmt.Errorf("missing classification for %s %s", key.method, key.path)
		}
	}
	return nil
}

func validateEntry(entry OperationClassification) error {
	if !slices.Contains(validDirections, entry.Direction) {
		return fmt.Errorf("invalid direction %q", entry.Direction)
	}
	if !slices.Contains(validClouds, entry.CloudAvailability) {
		return fmt.Errorf("invalid cloud_availability %q", entry.CloudAvailability)
	}
	if !slices.Contains(validSensitivities, entry.SafeFields.Sensitivity) {
		return fmt.Errorf("invalid sensitivity %q", entry.SafeFields.Sensitivity)
	}
	if !slices.Contains(validPrivileges, entry.Privilege) {
		return fmt.Errorf("invalid privilege %q", entry.Privilege)
	}
	if !slices.Contains(validEditions, entry.Edition) {
		return fmt.Errorf("invalid edition %q", entry.Edition)
	}
	if !slices.Contains(validCosts, entry.Cost) {
		return fmt.Errorf("invalid cost %q", entry.Cost)
	}
	if !slices.Contains(validCollectors, entry.Collector) {
		return fmt.Errorf("invalid collector %q", entry.Collector)
	}

	switch entry.Direction {
	case DirectionOutboundGET:
		if entry.Method != "GET" {
			return fmt.Errorf("outbound_get entry must use GET, got %q", entry.Method)
		}
	case DirectionInboundWebhook:
		if entry.Method != "POST" || entry.InSpec || entry.Path != "/webhooks/test-receiver" {
			return fmt.Errorf("inbound_webhook only permitted for documented /webhooks/test-receiver POST gap, got %s %s (in_spec=%t)", entry.Method, entry.Path, entry.InSpec)
		}
	}

	if entry.Collector == CollectorExcluded || entry.Collector == CollectorDeferredCandidate {
		if strings.TrimSpace(entry.ExclusionReason) == "" {
			return fmt.Errorf("collector %q requires non-empty exclusion_reason", entry.Collector)
		}
	} else {
		if len(entry.SafeFields.Allowlisted) == 0 {
			return fmt.Errorf("active collector %q requires non-empty allowlisted fields", entry.Collector)
		}
		if entry.SafeFields.Sensitivity == SensitivitySensitivePayload || entry.SafeFields.Sensitivity == SensitivityCredentialOrSecret {
			return fmt.Errorf("active collector %q cannot consume %q surface", entry.Collector, entry.SafeFields.Sensitivity)
		}
		if entry.CloudAvailability == CloudTFEOnly {
			return fmt.Errorf("active collector %q cannot assign tfe_only surface", entry.Collector)
		}
	}

	if entry.SafeFields.Sensitivity == SensitivitySafeMetadata && len(entry.SafeFields.ExcludedSensitive) > 0 {
		return fmt.Errorf("safe_metadata cannot have excluded_sensitive fields (%v)", entry.SafeFields.ExcludedSensitive)
	}
	for _, field := range entry.SafeFields.Allowlisted {
		if isForbiddenAllowlistedField(field) {
			return fmt.Errorf("allowlisted contains forbidden sensitive/free-text/tag field %q", field)
		}
	}
	return nil
}

func isForbiddenAllowlistedField(field string) bool {
	switch field {
	case "token", "secret", "password", "private-key", "ssh-key", "hmac-key",
		"value", "state", "json-state", "json-state-outputs", "encrypted-dek",
		"email", "ip-address", "tags", "tag-names", "description", "reason",
		"title", "message", "comment", "body", "subject", "url":
		return true
	}
	return strings.HasSuffix(field, "-description") ||
		strings.HasSuffix(field, "-desc") ||
		strings.HasSuffix(field, "-url")
}
