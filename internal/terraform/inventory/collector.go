package inventory

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "inventory"
)

var _ Provider = (*Collector)(nil)

type orgRuntimeState struct {
	resolvedOrgID       string
	explorerDeniedUntil time.Time
}

// Collector polls organization metadata, capabilities, projects, Explorer rows,
// and workspaces, publishing workspace and resource gauge rollups to a
// snapshot.Writer while maintaining immutable OrgInventory snapshots for
// downstream collectors.
type Collector struct {
	writer                    snapshot.Writer
	catalogue                 *telemetry.Catalogue
	admitter                  *telemetry.EntityAdmitter
	execModeSpec              telemetry.DimensionSpec
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	clock                     func() time.Time

	mu        sync.RWMutex
	snapshots map[string]OrgInventory
	byOrgID   map[string]string
	aliases   map[string]string
	orgState  map[string]*orgRuntimeState
}

// NewCollector constructs a validated inventory Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("inventory: snapshot writer must not be nil")
	}
	cat := cfg.Catalogue
	if cat == nil {
		cat = telemetry.DefaultCatalogue()
	}
	execModeSpec, err := lookupDimensionSpec(cat, telemetry.MetricWorkspaceCount, telemetry.AttrExecutionMode)
	if err != nil {
		return nil, err
	}

	admitter := cfg.Admitter
	if admitter == nil {
		limit := telemetry.DefaultWorkspaceLimit
		if cfg.WorkspaceLimit != nil {
			limit = *cfg.WorkspaceLimit
		}
		admitter, err = telemetry.NewEntityAdmitter(limit)
		if err != nil {
			return nil, fmt.Errorf("inventory: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultInventoryInterval
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("inventory: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:                    cfg.Writer,
		catalogue:                 cat,
		admitter:                  admitter,
		execModeSpec:              execModeSpec,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		clock:                     clk,
		snapshots:                 make(map[string]OrgInventory),
		byOrgID:                   make(map[string]string),
		aliases:                   make(map[string]string),
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("inventory: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("inventory: dimension %q missing from instrument %q", key, instrument)
}

// Snapshot returns a deep copy of the latest immutable OrgInventory for orgName.
// It matches either OrganizationConfig.EffectiveName() or OrganizationConfig.Name.
func (c *Collector) Snapshot(orgName string) (OrgInventory, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if snap, ok := c.snapshots[orgName]; ok {
		return snap.Clone(), true
	}
	if effective, ok := c.aliases[orgName]; ok {
		if snap, ok := c.snapshots[effective]; ok {
			return snap.Clone(), true
		}
	}
	return OrgInventory{}, false
}

// LookupNames returns sanitised names from the latest complete scan, including
// workspaces outside metric admission. An absent or unsafe name is empty.
func (c *Collector) LookupNames(orgID, projectID, workspaceID string) (workspaceName, projectName string) {
	c.mu.RLock()
	inv := c.snapshots[c.byOrgID[orgID]]
	c.mu.RUnlock()

	ws := inv.Workspaces[workspaceID]
	if projectID == "" {
		projectID = ws.ProjectID
	}
	return telemetry.SafeName(ws.Name), telemetry.SafeName(inv.Projects[projectID].Name)
}

// ResolvedOrganizationID returns the immutable organisation ID learned from the
// upstream organisation metadata, matched by effective name or configured name.
// It returns "" until the first successful metadata fetch.
func (c *Collector) ResolvedOrganizationID(orgName string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if st := c.orgState[orgName]; st != nil {
		return st.resolvedOrgID
	}
	if effective, ok := c.aliases[orgName]; ok {
		if st := c.orgState[effective]; st != nil {
			return st.resolvedOrgID
		}
	}
	return ""
}

// Collect performs a complete inventory scan for org using the collector's
// configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client, opts ...CollectOption) (OrgInventory, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval, opts...)
}

// CollectAt performs a complete inventory scan for org at collectedAt using the
// supplied polling interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
	opts ...CollectOption,
) (OrgInventory, error) {
	if client == nil {
		return OrgInventory{}, fmt.Errorf("inventory: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgInventory{}, fmt.Errorf("inventory: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	co := collectOptions{
		capabilityRecheckInterval: c.capabilityRecheckInterval,
		clock:                     c.clock,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&co)
		}
	}
	if co.capabilityRecheckInterval <= 0 {
		co.capabilityRecheckInterval = c.capabilityRecheckInterval
	}
	if co.clock == nil {
		co.clock = c.clock
	}

	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	orgID, capabilities, err := c.fetchOrganization(ctx, org, client)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, co, err)
		}
		return OrgInventory{}, err
	}

	// Publish the immutable ID as soon as it is known so request counters for
	// the remaining inventory requests (and other collectors) can use it.
	c.mu.Lock()
	c.ensureOrgStateLocked(effectiveName).resolvedOrgID = orgID
	if org.Name != effectiveName {
		c.aliases[org.Name] = effectiveName
	}
	c.mu.Unlock()

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	projects, projectsDenied, err := c.fetchProjects(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, co, err)
		return OrgInventory{}, err
	}
	capabilities["projects"] = !projectsDenied

	explorerRows, explorerAvailable, err := c.fetchExplorer(ctx, effectiveName, org.Name, collectedAt, co.capabilityRecheckInterval, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, co, err)
		return OrgInventory{}, err
	}
	capabilities["explorer"] = explorerAvailable

	wsRecords, err := c.fetchAndMergeWorkspaces(ctx, org.Name, client, explorerRows)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, co, err)
		return OrgInventory{}, err
	}

	wsIDs := make([]string, 0, len(wsRecords))
	for id := range wsRecords {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)

	admission, err := c.admitter.Admit(orgID, wsIDs)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, co, err)
		return OrgInventory{}, fmt.Errorf("inventory: admit workspaces for %q: %w", effectiveName, err)
	}

	inv := OrgInventory{
		OrganizationName:  org.Name,
		OrganizationID:    orgID,
		Host:              host,
		CollectedAt:       collectedAt,
		ExpiresAt:         collectedAt.Add(snapshot.DefaultStaleMultiplier * interval),
		ExplorerAvailable: explorerAvailable,
		Projects:          projects,
		Workspaces:        wsRecords,
		Admission:         admission,
		Capabilities:      capabilities,
	}
	observations, err := c.buildObservations(inv, wsIDs, org.Signals)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, co, err)
		return OrgInventory{}, err
	}

	coverage := snapshot.CoverageHealthy
	if projectsDenied {
		coverage = snapshot.CoveragePartial
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgInventory{}, fmt.Errorf("inventory: publish snapshot for %q: %w", effectiveName, err)
	}

	c.mu.Lock()
	st := c.ensureOrgStateLocked(effectiveName)
	st.resolvedOrgID = orgID
	if previous, ok := c.snapshots[effectiveName]; ok && previous.OrganizationID != orgID {
		delete(c.byOrgID, previous.OrganizationID)
	}
	c.byOrgID[orgID] = effectiveName
	c.snapshots[effectiveName] = inv
	if org.Name != effectiveName {
		c.aliases[org.Name] = effectiveName
	}
	c.mu.Unlock()

	return inv.Clone(), nil
}

// Job returns a ClassInventory scheduler.Job ready to register on scheduler.Scheduler.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := jobOptions{
		interval:                  c.interval,
		capabilityRecheckInterval: c.capabilityRecheckInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&jo)
		}
	}

	orgID := scheduler.OrganizationPartitionID(org.ID, org)
	origin := org.EffectiveAPIURL()
	if client != nil {
		origin = client.Origin()
	}

	return scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        productName,
			Host:           extractHost(origin, org.EffectiveAPIURL()),
			OrganizationID: orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     scheduler.ClassInventory,
		Interval:                  jo.interval,
		Timeout:                   jo.timeout,
		MaxJitter:                 jo.maxJitter,
		CapabilityRecheckInterval: jo.capabilityRecheckInterval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			clkFn := c.clock
			if rc.Clock != nil {
				clkFn = rc.Clock.Now
			}
			now := clkFn().UTC()
			_, err := c.CollectAt(
				ctx,
				org,
				client,
				now,
				jo.interval,
				WithCollectCapabilityRecheckInterval(jo.capabilityRecheckInterval),
				withRunTimeout(rc.StartedAt, jo.timeout, clkFn),
			)
			return err
		},
	}
}

type organizationAttributes struct {
	ExternalID                       string `json:"external-id"`
	AllowForceDeleteWorkspaces       *bool  `json:"allow-force-delete-workspaces"`
	AssessmentsEnforced              *bool  `json:"assessments-enforced"`
	CostEstimationEnabled            *bool  `json:"cost-estimation-enabled"`
	FairRunQueuingEnabled            *bool  `json:"fair-run-queuing-enabled"`
	RecoverableItemsEnabled          *bool  `json:"recoverable-items-enabled"`
	SamlEnabled                      *bool  `json:"saml-enabled"`
	SsoEnabled                       *bool  `json:"sso-enabled"`
	StacksEnabled                    *bool  `json:"stacks-enabled"`
	UserTokensEnabled                *bool  `json:"user-tokens-enabled"`
	PlanExpired                      *bool  `json:"plan-expired"`
	PlanIsEnterprise                 *bool  `json:"plan-is-enterprise"`
	PlanIsTrial                      *bool  `json:"plan-is-trial"`
	TwoFactorConformant              *bool  `json:"two-factor-conformant"`
	AggregatedCommitStatusEnabled    *bool  `json:"aggregated-commit-status-enabled"`
	SpeculativePlanManagementEnabled *bool  `json:"speculative-plan-management-enabled"`
	GlobalModuleSharing              *bool  `json:"global-module-sharing"`
	GlobalProviderSharing            *bool  `json:"global-provider-sharing"`
	ScimConfigurationPresent         *bool  `json:"scim-configuration-present"`
}

func (c *Collector) fetchOrganization(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, map[string]bool, error) {
	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", org.Name, err),
			Cause:   err,
		}
	}

	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/organizations/"+escapedOrg,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		return "", nil, fmt.Errorf("fetch organization %q: %w", org.Name, err)
	}

	var attrs organizationAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
			Cause:   err,
		}
	}

	orgID := attrs.ExternalID
	if orgID == "" {
		orgID = org.ID
	}
	if orgID == "" {
		orgID = res.Data.ID
	}
	if org.ID != "" && attrs.ExternalID != "" && org.ID != attrs.ExternalID {
		return "", nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("configured organization id %q does not match upstream external-id %q", org.ID, attrs.ExternalID),
		}
	}

	caps := make(map[string]bool)
	setCap := func(name string, v *bool) {
		if v != nil {
			caps[name] = *v
		}
	}
	setCap("allow-force-delete-workspaces", attrs.AllowForceDeleteWorkspaces)
	setCap("assessments-enforced", attrs.AssessmentsEnforced)
	setCap("cost-estimation-enabled", attrs.CostEstimationEnabled)
	setCap("fair-run-queuing-enabled", attrs.FairRunQueuingEnabled)
	setCap("recoverable-items-enabled", attrs.RecoverableItemsEnabled)
	setCap("saml-enabled", attrs.SamlEnabled)
	setCap("sso-enabled", attrs.SsoEnabled)
	setCap("stacks-enabled", attrs.StacksEnabled)
	setCap("user-tokens-enabled", attrs.UserTokensEnabled)
	setCap("plan-expired", attrs.PlanExpired)
	setCap("plan-is-enterprise", attrs.PlanIsEnterprise)
	setCap("plan-is-trial", attrs.PlanIsTrial)
	setCap("two-factor-conformant", attrs.TwoFactorConformant)
	setCap("aggregated-commit-status-enabled", attrs.AggregatedCommitStatusEnabled)
	setCap("speculative-plan-management-enabled", attrs.SpeculativePlanManagementEnabled)
	setCap("global-module-sharing", attrs.GlobalModuleSharing)
	setCap("global-provider-sharing", attrs.GlobalProviderSharing)
	setCap("scim-configuration-present", attrs.ScimConfigurationPresent)

	return orgID, caps, nil
}

type projectAttributes struct {
	Name string `json:"name"`
}

func (c *Collector) fetchProjects(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (map[string]ProjectRecord, bool, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	projects := make(map[string]ProjectRecord)

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/projects",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs projectAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode project %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				projects[item.ID] = ProjectRecord{
					ID:   item.ID,
					Name: attrs.Name,
				}
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			return map[string]ProjectRecord{}, true, nil
		}
		return nil, false, fmt.Errorf("fetch projects for %q: %w", orgName, err)
	}
	return projects, false, nil
}

type flexBool struct {
	Value *bool
}

func (f *flexBool) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		f.Value = nil
		return nil
	}
	switch string(trimmed) {
	case "true":
		v := true
		f.Value = &v
		return nil
	case "false":
		v := false
		f.Value = &v
		return nil
	}
	var n int
	if err := json.Unmarshal(trimmed, &n); err == nil {
		v := n != 0
		f.Value = &v
		return nil
	}
	var b bool
	if err := json.Unmarshal(trimmed, &b); err != nil {
		return err
	}
	f.Value = &b
	return nil
}

type explorerWorkspaceAttributes struct {
	ExternalID                   string     `json:"external-id"`
	WorkspaceTerraformVersion    string     `json:"workspace-terraform-version"`
	StateVersionTerraformVersion string     `json:"state-version-terraform-version"`
	WorkspaceUpdatedAt           *time.Time `json:"workspace-updated-at"`
	CurrentRUMCount              *int       `json:"current-rum-count"`
	CurrentRunExternalID         string     `json:"current-run-external-id"`
	CurrentRunStatus             string     `json:"current-run-status"`
	Drifted                      flexBool   `json:"drifted"`
	AllChecksSucceeded           *bool      `json:"all-checks-succeeded"`
}

func (c *Collector) fetchExplorer(
	ctx context.Context,
	effectiveName, orgName string,
	now time.Time,
	recheckInterval time.Duration,
	client *transport.Client,
) (map[string]explorerWorkspaceAttributes, bool, error) {
	if c.isExplorerSuspended(effectiveName, now) {
		return nil, false, nil
	}

	rows := make(map[string]explorerWorkspaceAttributes)
	query := transport.ExplorerQuery{
		Type:     "workspaces",
		PageSize: c.pageSize,
	}
	err := client.IterateExplorer(
		ctx,
		orgName,
		query,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs explorerWorkspaceAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode explorer workspace %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				// Explorer can return a row ID distinct from the workspace ID.
				rows[cmp.Or(attrs.ExternalID, item.ID)] = attrs
			}
			return nil
		},
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			if recheckInterval <= 0 {
				recheckInterval = c.capabilityRecheckInterval
			}
			c.suspendExplorer(effectiveName, now.Add(recheckInterval))
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("query explorer for %q: %w", orgName, err)
	}

	c.clearExplorerSuspension(effectiveName)
	return rows, true, nil
}

type workspaceAttributes struct {
	Name               string     `json:"name"`
	ExecutionMode      string     `json:"execution-mode"`
	Locked             *bool      `json:"locked"`
	TerraformVersion   string     `json:"terraform-version"`
	ResourceCount      *int       `json:"resource-count"`
	AssessmentsEnabled bool       `json:"assessments-enabled"`
	AutoApply          *bool      `json:"auto-apply"`
	UpdatedAt          *time.Time `json:"updated-at"`

	LatestChangeAt      *time.Time `json:"latest-change-at"`
	RunFailures         *float64   `json:"run-failures"`
	PolicyCheckFailures *float64   `json:"policy-check-failures"`
	KPIRunsCount        *float64   `json:"workspace-kpis-runs-count"`
	PlanDurationAverage *float64   `json:"plan-duration-average"`
	// ApplyDurationAverage is in milliseconds, like PlanDurationAverage.
	ApplyDurationAverage *float64 `json:"apply-duration-average"`

	QueueAllRuns        *bool           `json:"queue-all-runs"`
	SpeculativeEnabled  *bool           `json:"speculative-enabled"`
	GlobalRemoteState   *bool           `json:"global-remote-state"`
	ProjectRemoteState  *bool           `json:"project-remote-state"`
	AllowDestroyPlan    *bool           `json:"allow-destroy-plan"`
	FileTriggersEnabled *bool           `json:"file-triggers-enabled"`
	AutoApplyRunTrigger *bool           `json:"auto-apply-run-trigger"`
	AutoDestroyAt       json.RawMessage `json:"auto-destroy-at"`

	// VCSRepo is an object when the workspace is VCS-driven and null otherwise.
	VCSRepo json.RawMessage `json:"vcs-repo"`
}

// vcsRepo reports whether the workspace has a VCS repository and its service
// provider. Anything other than a JSON object is treated as no repository.
func vcsRepo(raw json.RawMessage) (bool, string) {
	var repo struct {
		ServiceProvider string `json:"service-provider"`
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &repo) != nil {
		return false, ""
	}
	return true, repo.ServiceProvider
}

// kpiCount converts an upstream KPI count; null and negative values are unknown.
func kpiCount(v *float64) *int {
	if v == nil || *v < 0 || *v > math.MaxInt32 {
		return nil
	}
	n := int(math.Round(*v))
	return &n
}

// kpiDuration converts an upstream millisecond KPI; null and negative values are unknown.
func kpiDuration(ms *float64) *time.Duration {
	if ms == nil || *ms < 0 || *ms > float64(math.MaxInt32)*1000 {
		return nil
	}
	d := time.Duration(*ms * float64(time.Millisecond))
	return &d
}

// workspaceSettings returns the boolean settings the list reported. A missing or
// null setting is left out so unknown is never published as disabled.
func workspaceSettings(a workspaceAttributes) map[string]bool {
	out := make(map[string]bool)
	for name, v := range map[string]*bool{
		"queue_all_runs":         a.QueueAllRuns,
		"speculative_enabled":    a.SpeculativeEnabled,
		"global_remote_state":    a.GlobalRemoteState,
		"project_remote_state":   a.ProjectRemoteState,
		"allow_destroy_plan":     a.AllowDestroyPlan,
		"file_triggers_enabled":  a.FileTriggersEnabled,
		"auto_apply_run_trigger": a.AutoApplyRunTrigger,
	} {
		if v != nil {
			out[name] = *v
		}
	}
	// auto-destroy-at is a timestamp when a destroy is scheduled and null when not.
	if raw := bytes.TrimSpace(a.AutoDestroyAt); len(raw) > 0 {
		out["auto_destroy_scheduled"] = !bytes.Equal(raw, []byte("null"))
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// idleBand classifies time since the latest change at collection time. A zero
// timestamp is unknown; a timestamp ahead of collectedAt counts as just changed.
func idleBand(latestChange, collectedAt time.Time) string {
	if latestChange.IsZero() {
		return telemetry.ValueUnknown
	}
	age := collectedAt.Sub(latestChange)
	switch {
	case age < 7*24*time.Hour:
		return "0-7d"
	case age < 30*24*time.Hour:
		return "7-30d"
	case age < 90*24*time.Hour:
		return "30-90d"
	default:
		return "90d+"
	}
}

func (c *Collector) fetchAndMergeWorkspaces(
	ctx context.Context,
	orgName string,
	client *transport.Client,
	explorerRows map[string]explorerWorkspaceAttributes,
) (map[string]WorkspaceRecord, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	records := make(map[string]WorkspaceRecord)

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/workspaces",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs workspaceAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode workspace %q attributes", item.ID),
						Cause:   decErr,
					}
				}

				row, hasExplorer := explorerRows[item.ID]
				records[item.ID] = mergeWorkspaceRecord(c.execModeSpec, item, attrs, row, hasExplorer)
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		return nil, fmt.Errorf("fetch workspaces for %q: %w", orgName, err)
	}
	return records, nil
}

func mergeWorkspaceRecord(
	execModeSpec telemetry.DimensionSpec,
	item transport.Resource,
	attrs workspaceAttributes,
	exp explorerWorkspaceAttributes,
	hasExplorer bool,
) WorkspaceRecord {
	projectID, _ := item.RelationshipID("project")
	agentPoolID, _ := item.RelationshipID("agent-pool")

	currentRunID := ""
	if hasExplorer && exp.CurrentRunExternalID != "" {
		currentRunID = exp.CurrentRunExternalID
	} else if id, ok := item.RelationshipID("current-run"); ok {
		currentRunID = id
	} else if id, ok := item.RelationshipID("latest-run"); ok {
		currentRunID = id
	}

	tfVersion := attrs.TerraformVersion
	if tfVersion == "" && hasExplorer {
		tfVersion = exp.WorkspaceTerraformVersion
		if tfVersion == "" {
			tfVersion = exp.StateVersionTerraformVersion
		}
	}

	var updatedAt time.Time
	if attrs.UpdatedAt != nil && !attrs.UpdatedAt.IsZero() {
		updatedAt = attrs.UpdatedAt.UTC()
	}
	if hasExplorer && exp.WorkspaceUpdatedAt != nil && !exp.WorkspaceUpdatedAt.IsZero() {
		expAt := exp.WorkspaceUpdatedAt.UTC()
		if updatedAt.IsZero() || expAt.After(updatedAt) {
			updatedAt = expAt
		}
	}

	var drifted *bool
	var allChecksSucceeded *bool
	var currentRunStatus string
	if hasExplorer {
		currentRunStatus = exp.CurrentRunStatus
		if exp.Drifted.Value != nil {
			v := *exp.Drifted.Value
			drifted = &v
		}
		if exp.AllChecksSucceeded != nil {
			v := *exp.AllChecksSucceeded
			allChecksSucceeded = &v
		}
	}

	var latestChange time.Time
	if attrs.LatestChangeAt != nil && !attrs.LatestChangeAt.IsZero() {
		latestChange = attrs.LatestChangeAt.UTC()
	}

	locked := false
	lockState := telemetry.ValueUnknown
	if attrs.Locked != nil {
		locked = *attrs.Locked
		if locked {
			lockState = "locked"
		} else {
			lockState = "unlocked"
		}
	}

	hasVCS, provider := vcsRepo(attrs.VCSRepo)

	return WorkspaceRecord{
		ID:                 item.ID,
		Name:               attrs.Name,
		ProjectID:          projectID,
		ExecutionMode:      execModeSpec.Normalize(attrs.ExecutionMode),
		Locked:             locked,
		LockState:          lockState,
		TerraformVersion:   tfVersion,
		ResourceCount:      exp.CurrentRUMCount,
		ResourceAllCount:   attrs.ResourceCount,
		CurrentRunID:       currentRunID,
		CurrentRunStatus:   currentRunStatus,
		AssessmentsEnabled: attrs.AssessmentsEnabled,
		AgentPoolID:        agentPoolID,
		AutoApply:          attrs.AutoApply != nil && *attrs.AutoApply,
		AutoApplyKnown:     attrs.AutoApply != nil,
		Drifted:            drifted,
		AllChecksSucceeded: allChecksSucceeded,
		UpdatedAt:          updatedAt,

		LatestChangeAt:       latestChange,
		RunFailures:          kpiCount(attrs.RunFailures),
		PolicyCheckFailures:  kpiCount(attrs.PolicyCheckFailures),
		KPIRuns:              kpiCount(attrs.KPIRunsCount),
		PlanDurationAverage:  kpiDuration(attrs.PlanDurationAverage),
		ApplyDurationAverage: kpiDuration(attrs.ApplyDurationAverage),
		Settings:             workspaceSettings(attrs),
		HasVCSRepo:           hasVCS,
		VCSProvider:          provider,
	}
}

func (c *Collector) buildObservations(
	inv OrgInventory,
	wsIDs []string,
	signals config.SignalsConfig,
) ([]telemetry.Observation, error) {
	orgID, wsRecords := inv.OrganizationID, inv.Workspaces
	admission, collectedAt := inv.Admission, inv.CollectedAt
	wsPoints := make([]telemetry.EntityPoint, 0, len(wsIDs))

	for _, id := range wsIDs {
		ws := wsRecords[id]
		wsPoints = append(wsPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      ws.ProjectID,
			EntityID:       ws.ID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrExecutionMode, Value: ws.ExecutionMode},
				{Key: telemetry.AttrLockState, Value: ws.LockState},
			},
			Value: 1,
		})
	}

	wsEmptyAttrs := [][]telemetry.Attribute{
		{
			{Key: telemetry.AttrExecutionMode, Value: telemetry.ValueUnknown},
			{Key: telemetry.AttrLockState, Value: telemetry.ValueUnknown},
		},
	}
	wsObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		telemetry.MetricWorkspaceCount,
		admission,
		wsPoints,
		collectedAt,
		wsEmptyAttrs...,
	)
	if err != nil {
		return nil, fmt.Errorf("inventory: build workspace rollups: %w", err)
	}

	var resObs []telemetry.Observation
	for _, family := range []struct {
		metric  string
		enabled bool
		count   func(WorkspaceRecord) *int
	}{
		{telemetry.MetricResourceCount, inv.ExplorerAvailable, func(ws WorkspaceRecord) *int { return ws.ResourceCount }},
		{telemetry.MetricResourceAllCount, signals.WorkspaceDetail.MetricsEnabled(), func(ws WorkspaceRecord) *int { return ws.ResourceAllCount }},
	} {
		if !family.enabled {
			continue
		}
		points := make([]telemetry.EntityPoint, 0, len(wsIDs))
		for _, id := range wsIDs {
			ws := wsRecords[id]
			if count := family.count(ws); count != nil {
				points = append(points, telemetry.EntityPoint{
					OrganizationID: orgID,
					ProjectID:      ws.ProjectID,
					EntityID:       ws.ID,
					Value:          float64(*count),
				})
			}
		}
		// Empty rollups mean zero only for a genuinely empty organisation.
		if len(points) == 0 && len(wsIDs) != 0 {
			continue
		}
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, family.metric, admission, points, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("inventory: build %s: %w", family.metric, err)
		}
		resObs = append(resObs, obs...)
	}

	kpiObs, err := c.buildKPIObservations(orgID, wsIDs, wsRecords, admission, collectedAt)
	if err != nil {
		return nil, err
	}
	postureObs, err := c.buildPostureObservations(orgID, wsIDs, wsRecords, collectedAt)
	if err != nil {
		return nil, err
	}

	excludedObs := admission.ExcludedObservation("workspace", collectedAt)
	if err := c.catalogue.ValidateObservation(excludedObs); err != nil {
		return nil, fmt.Errorf("inventory: validate excluded observation: %w", err)
	}

	out := make([]telemetry.Observation, 0, len(wsObs)+len(resObs)+len(kpiObs)+len(postureObs)+1)
	out = append(out, wsObs...)
	out = append(out, resObs...)
	out = append(out, kpiObs...)
	out = append(out, postureObs...)
	out = append(out, excludedObs)
	if signals.Names.MetricsEnabled() {
		out = append(out, infoObservations(inv)...)
	}
	return out, nil
}

func infoObservations(inv OrgInventory) []telemetry.Observation {
	out := make([]telemetry.Observation, 0, len(inv.Projects)+inv.Admission.AdmittedCount)
	for _, id := range slices.Sorted(maps.Keys(inv.Projects)) {
		if name := telemetry.SafeName(inv.Projects[id].Name); name != "" {
			out = append(out, telemetry.NewGauge(telemetry.MetricProjectInfo, telemetry.ScopeProject, inv.OrganizationID, 1,
				telemetry.Attribute{Key: telemetry.AttrProjectName, Value: name}).WithProject(id).WithObservedAt(inv.CollectedAt))
		}
	}
	for _, id := range inv.Admission.AdmittedIDs() {
		ws := inv.Workspaces[id]
		if name := telemetry.SafeName(ws.Name); name != "" {
			out = append(out, telemetry.NewGauge(telemetry.MetricWorkspaceInfo, telemetry.ScopeWorkspace, inv.OrganizationID, 1,
				telemetry.Attribute{Key: telemetry.AttrWorkspaceName, Value: name}).WithProject(ws.ProjectID).WithWorkspace(id).WithObservedAt(inv.CollectedAt))
		}
	}
	return out
}

// buildKPIObservations emits the workspace-scoped KPI gauges for admitted
// workspaces only. A null upstream value yields no point for that workspace.
func (c *Collector) buildKPIObservations(
	orgID string,
	wsIDs []string,
	wsRecords map[string]WorkspaceRecord,
	admission telemetry.AdmissionResult,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	intVal := func(v *int) (float64, bool) {
		if v == nil {
			return 0, false
		}
		return float64(*v), true
	}
	secVal := func(v *time.Duration) (float64, bool) {
		if v == nil {
			return 0, false
		}
		return v.Seconds(), true
	}
	families := []struct {
		metric string
		value  func(WorkspaceRecord) (float64, bool)
	}{
		{telemetry.MetricWorkspaceRunFailures, func(w WorkspaceRecord) (float64, bool) { return intVal(w.RunFailures) }},
		{telemetry.MetricWorkspacePolicyFails, func(w WorkspaceRecord) (float64, bool) { return intVal(w.PolicyCheckFailures) }},
		{telemetry.MetricWorkspacePlanAverage, func(w WorkspaceRecord) (float64, bool) { return secVal(w.PlanDurationAverage) }},
		{telemetry.MetricWorkspaceApplyAverage, func(w WorkspaceRecord) (float64, bool) { return secVal(w.ApplyDurationAverage) }},
		{telemetry.MetricWorkspaceKPIRuns, func(w WorkspaceRecord) (float64, bool) { return intVal(w.KPIRuns) }},
	}

	var out []telemetry.Observation
	for _, fam := range families {
		points := make([]telemetry.EntityPoint, 0, len(wsIDs))
		for _, id := range wsIDs {
			ws := wsRecords[id]
			v, ok := fam.value(ws)
			if !ok {
				continue
			}
			points = append(points, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      ws.ProjectID,
				EntityID:       ws.ID,
				Value:          v,
			})
		}
		obs, err := telemetry.BuildWorkspaceRollupsWithAdmission(c.catalogue, fam.metric, admission, points, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("inventory: build %s: %w", fam.metric, err)
		}
		out = append(out, obs...)
	}
	return out, nil
}

// buildPostureObservations emits organisation and project counts for the idle
// band and boolean settings. Every visible workspace is counted, whether or not
// it is admitted at workspace scope, because there is no workspace-scoped series.
func (c *Collector) buildPostureObservations(
	orgID string,
	wsIDs []string,
	wsRecords map[string]WorkspaceRecord,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	idle := newCountRollup(orgID)
	settings := newCountRollup(orgID)
	versions := newCountRollup(orgID)
	workflows := newCountRollup(orgID)
	for _, id := range wsIDs {
		ws := wsRecords[id]
		minor, constraint := parseTerraformVersion(ws.TerraformVersion)
		versions.add(ws.ProjectID,
			telemetry.Attribute{Key: telemetry.AttrTerraformVersionMinor, Value: minor},
			telemetry.Attribute{Key: telemetry.AttrVersionConstraint, Value: constraint},
		)
		workflow := "api_or_cli"
		if ws.HasVCSRepo {
			workflow = "vcs"
		}
		workflows.add(ws.ProjectID,
			telemetry.Attribute{Key: telemetry.AttrWorkflow, Value: workflow},
			telemetry.Attribute{Key: telemetry.AttrVCSProvider, Value: ws.VCSProviderKind()},
		)
		idle.add(ws.ProjectID, telemetry.Attribute{Key: telemetry.AttrIdleBand, Value: idleBand(ws.LatestChangeAt, collectedAt)})
		for _, name := range telemetry.WorkspaceSettings {
			enabled, ok := ws.Settings[name]
			if !ok {
				continue
			}
			settings.add(ws.ProjectID,
				telemetry.Attribute{Key: telemetry.AttrSetting, Value: name},
				telemetry.Attribute{Key: telemetry.AttrEnabled, Value: strconv.FormatBool(enabled)},
			)
		}
	}
	if len(wsIDs) == 0 {
		// A genuinely empty organisation is a known zero, as for workspace.count.
		idle.add("", telemetry.Attribute{Key: telemetry.AttrIdleBand, Value: telemetry.ValueUnknown})
		idle.zeroOnly()
	}

	var out []telemetry.Observation
	for _, r := range []struct {
		metric string
		roll   *countRollup
	}{
		{telemetry.MetricWorkspaceIdleCount, idle},
		{telemetry.MetricWorkspaceSettingCount, settings},
		{telemetry.MetricWorkspaceVersionCount, versions},
		{telemetry.MetricWorkspaceWorkflow, workflows},
	} {
		obs, err := r.roll.observations(r.metric, collectedAt)
		if err != nil {
			return nil, fmt.Errorf("inventory: build %s: %w", r.metric, err)
		}
		for _, o := range obs {
			if err := c.catalogue.ValidateObservation(o); err != nil {
				return nil, fmt.Errorf("inventory: validate %s: %w", r.metric, err)
			}
		}
		out = append(out, obs...)
	}
	return out, nil
}

func (c *Collector) listOptions(base ...transport.RequestOption) []transport.RequestOption {
	if c.pageSize > 0 {
		return append(base, transport.WithPage(1, c.pageSize))
	}
	return base
}

func (c *Collector) recordFailure(
	ctx context.Context,
	key snapshot.PartitionKey,
	interval time.Duration,
	collectedAt time.Time,
	co collectOptions,
	err error,
) {
	failureAt := collectedAt
	if co.clock != nil {
		if now := co.clock().UTC(); !now.IsZero() {
			failureAt = now
		}
	}

	isDeadline := errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)
	if !isDeadline && errors.Is(err, context.Canceled) && ctx.Err() != nil {
		if co.runTimeout > 0 && !co.startedAt.IsZero() && failureAt.Sub(co.startedAt) >= co.runTimeout {
			isDeadline = true
		} else {
			return
		}
	}

	cov := snapshot.CoverageUnavailable
	if !isDeadline && transport.IsDeniedOrHidden(err) {
		cov = snapshot.CoverageDenied
	}
	_ = c.writer.RecordFailure(key, cov, interval, failureAt, err.Error())
}

// failurePartitionKey returns the partition to record a failure under. The configured
// organisation name is never an ID: known is false until the immutable ID is
// configured or has been resolved, and then nothing is recorded.
func (c *Collector) failurePartitionKey(effectiveName, host string, org config.OrganizationConfig) (snapshot.PartitionKey, bool) {
	c.mu.RLock()
	own := ""
	if st := c.orgState[effectiveName]; st != nil {
		own = st.resolvedOrgID
	}
	c.mu.RUnlock()
	orgID, known := orgid.Resolve(org.ID, own, nil, effectiveName, org.Name)
	if !known {
		return snapshot.PartitionKey{}, false
	}
	return snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}, true
}

func (c *Collector) ensureOrgStateLocked(effectiveName string) *orgRuntimeState {
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{}
		c.orgState[effectiveName] = st
	}
	return st
}

func (c *Collector) isExplorerSuspended(effectiveName string, now time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st := c.orgState[effectiveName]
	return st != nil && !st.explorerDeniedUntil.IsZero() && now.Before(st.explorerDeniedUntil)
}

func (c *Collector) suspendExplorer(effectiveName string, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureOrgStateLocked(effectiveName).explorerDeniedUntil = until
}

func (c *Collector) clearExplorerSuspension(effectiveName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st := c.orgState[effectiveName]; st != nil {
		st.explorerDeniedUntil = time.Time{}
	}
}

func extractHost(origin, fallbackURL string) string {
	for _, raw := range []string{origin, fallbackURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return "unknown"
}
