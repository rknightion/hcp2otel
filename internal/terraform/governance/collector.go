package governance

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type orgRuntimeState struct {
	resolvedOrgID string
}

// Collector polls safe workspace governance and integration health metadata
// (execution mode, auto-apply, retention policy mode, health assessments,
// VCS connection state, run triggers, and variable set attachment counts) and
// publishes bounded gauges to snapshot.Writer.
type Collector struct {
	writer                    snapshot.Writer
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	admitter                  *telemetry.EntityAdmitter
	execModeSpec              telemetry.DimensionSpec
	expiryBandSpec            telemetry.DimensionSpec
	transferStatusSpec        telemetry.DimensionSpec
	hyokStatusSpec            telemetry.DimensionSpec
	hyokPrimarySpec           telemetry.DimensionSpec
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	includeRecoverableItems   bool
	includeWorkspaceTransfers bool
	includeHYOK               bool
	clock                     func() time.Time

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated governance Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("governance: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		var err error
		cat, err = ExtendCatalogue(telemetry.DefaultCatalogue())
		if err != nil {
			return nil, fmt.Errorf("governance: extend catalogue: %w", err)
		}
	}
	for _, inst := range ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			return nil, fmt.Errorf("governance: instrument %q missing from catalogue (register ExtraInstruments via ExtendCatalogue)", inst.Name)
		}
	}

	execModeSpec, err := lookupDimensionSpec(cat, MetricExecutionCount, telemetry.AttrExecutionMode)
	if err != nil {
		return nil, err
	}
	expiryBandSpec, err := lookupDimensionSpec(cat, MetricRecoverableItemCount, telemetry.AttrExpiryBand)
	if err != nil {
		return nil, err
	}
	transferStatusSpec, err := lookupDimensionSpec(cat, MetricWorkspaceTransferCount, telemetry.AttrStatus)
	if err != nil {
		return nil, err
	}
	hyokStatusSpec, err := lookupDimensionSpec(cat, MetricHYOKConfigurationCount, telemetry.AttrStatus)
	if err != nil {
		return nil, err
	}
	hyokPrimarySpec, err := lookupDimensionSpec(cat, MetricHYOKConfigurationCount, AttrPrimary)
	if err != nil {
		return nil, err
	}
	if _, err := lookupDimensionSpec(cat, MetricHYOKKeyVersionCount, telemetry.AttrStatus); err != nil {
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
			return nil, fmt.Errorf("governance: workspace admitter: %w", err)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("governance: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:                    cfg.Writer,
		inventory:                 cfg.Inventory,
		catalogue:                 cat,
		admitter:                  admitter,
		execModeSpec:              execModeSpec,
		expiryBandSpec:            expiryBandSpec,
		transferStatusSpec:        transferStatusSpec,
		hyokStatusSpec:            hyokStatusSpec,
		hyokPrimarySpec:           hyokPrimarySpec,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		includeRecoverableItems:   cfg.IncludeRecoverableItems,
		includeWorkspaceTransfers: cfg.IncludeWorkspaceTransfers,
		includeHYOK:               cfg.IncludeHYOK,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("governance: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("governance: dimension %q missing from instrument %q", key, instrument)
}

// Collect performs a complete governance and integration health scan for org
// using the collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgGovernance, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a complete governance and integration health scan for org
// at collectedAt using the supplied polling interval.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgGovernance, error) {
	if client == nil {
		return OrgGovernance{}, fmt.Errorf("governance: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgGovernance{}, fmt.Errorf("governance: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	orgID, invSnap, hasInv, err := c.resolveOrgID(ctx, org, client)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return OrgGovernance{}, err
	}

	c.rememberOrgID(effectiveName, orgID)

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	workspaces, err := c.fetchWorkspaceGovernance(ctx, org.Name, client, invSnap, hasInv)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	wsIDs := make([]string, 0, len(workspaces))
	for id := range workspaces {
		wsIDs = append(wsIDs, id)
	}
	slices.Sort(wsIDs)

	admission, err := c.resolveAdmission(orgID, wsIDs, invSnap, hasInv)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, fmt.Errorf("governance: admit workspaces for %q: %w", effectiveName, err)
	}

	rtPoints, rtStatus, err := c.fetchRunTriggers(ctx, orgID, wsIDs, workspaces, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	vsPoints, vsStatus, err := c.fetchVarsetAttachments(ctx, org.Name, orgID, wsIDs, workspaces, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	recRes, err := c.collectRecoverableItemsIfEnabled(ctx, org.Name, invSnap, hasInv, collectedAt, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	trRes, err := c.collectWorkspaceTransfersIfEnabled(ctx, org.Name, orgID, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	hyokRes, err := c.collectHYOKIfEnabled(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	observations, err := c.buildObservations(
		orgID,
		wsIDs,
		workspaces,
		admission,
		rtPoints,
		rtStatus,
		vsPoints,
		vsStatus,
		recRes,
		trRes,
		hyokRes,
		collectedAt,
	)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	coverage := snapshot.CoverageHealthy
	if rtStatus == SurfacePartial || rtStatus == SurfaceDenied ||
		vsStatus == SurfaceDenied ||
		isPartialSubSurface(recRes.status) ||
		isPartialSubSurface(trRes.status) ||
		isPartialSubSurface(hyokRes.status) {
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
		return OrgGovernance{}, fmt.Errorf("governance: publish snapshot for %q: %w", effectiveName, err)
	}

	out := OrgGovernance{
		OrganizationName:           org.Name,
		OrganizationID:             orgID,
		Host:                       host,
		CollectedAt:                collectedAt,
		Coverage:                   coverage,
		RunTriggersStatus:          rtStatus,
		VarsetsStatus:              vsStatus,
		NotificationDeliveryStatus: SurfaceExcluded,
		RecoverableItemsStatus:     recRes.status,
		WorkspaceTransfersStatus:   trRes.status,
		HYOKStatus:                 hyokRes.status,
		Workspaces:                 workspaces,
		Admission:                  admission,
		RecoverableItemsByBand:     recRes.byBand,
		RecoverableUnmanagedTotal:  recRes.unmanagedTotal,
		WorkspaceTransfersByStatus: trRes.byStatus,
		HYOKConfigurationsTotal:    hyokRes.configsTotal,
		HYOKKeyVersionsTotal:       hyokRes.keyVersionsTotal,
		HYOKWorkspacesSecuredTotal: hyokRes.workspacesSecuredTotal,
	}
	return out.Clone(), nil
}

// Job returns a ClassDetail scheduler.Job ready to register on scheduler.Scheduler.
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

	orgID := org.ID
	if orgID == "" {
		orgID = org.EffectiveName()
	}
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
		Class:                     scheduler.ClassDetail,
		Interval:                  jo.interval,
		Timeout:                   jo.timeout,
		MaxJitter:                 jo.maxJitter,
		CapabilityRecheckInterval: jo.capabilityRecheckInterval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			now := c.clock().UTC()
			if rc.Clock != nil {
				now = rc.Clock.Now().UTC()
			}
			_, err := c.CollectAt(ctx, org, client, now, jo.interval)
			return err
		},
	}
}

func (c *Collector) resolveOrgID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, inventory.OrgInventory, bool, error) {
	var invSnap inventory.OrgInventory
	var hasInv bool
	if c.inventory != nil {
		invSnap, hasInv = c.inventory.Snapshot(org.EffectiveName())
		if !hasInv && org.Name != org.EffectiveName() {
			invSnap, hasInv = c.inventory.Snapshot(org.Name)
		}
		if hasInv && invSnap.OrganizationID != "" {
			if org.ID != "" && org.ID != invSnap.OrganizationID {
				return "", inventory.OrgInventory{}, false, &transport.Error{
					Class:   transport.ClassMalformed,
					Message: fmt.Sprintf("configured organization id %q does not match inventory snapshot id %q", org.ID, invSnap.OrganizationID),
				}
			}
			return invSnap.OrganizationID, invSnap, true, nil
		}
	}
	if org.ID != "" {
		return org.ID, invSnap, hasInv, nil
	}

	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", inventory.OrgInventory{}, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", org.Name, err),
			Cause:   err,
		}
	}

	res, err := c.safeGetResource(
		ctx,
		client,
		"/api/v2/organizations/"+escapedOrg,
		nil,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		return "", inventory.OrgInventory{}, false, fmt.Errorf("fetch organization %q: %w", org.Name, err)
	}

	var attrs struct {
		ExternalID string `json:"external-id"`
	}
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", inventory.OrgInventory{}, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
			Cause:   err,
		}
	}

	orgID := attrs.ExternalID
	if orgID == "" {
		orgID = res.Data.ID
	}
	return orgID, invSnap, hasInv, nil
}

func (c *Collector) resolveAdmission(
	orgID string,
	wsIDs []string,
	inv inventory.OrgInventory,
	hasInv bool,
) (telemetry.AdmissionResult, error) {
	if hasInv && inv.OrganizationID == orgID && inv.Admission.Validate() == nil &&
		inv.Admission.Limit == c.admitter.Limit() && inv.Admission.TotalCount == len(wsIDs) {
		allMatch := true
		for _, id := range wsIDs {
			if _, ok := inv.Workspaces[id]; !ok {
				allMatch = false
				break
			}
		}
		if allMatch {
			return inv.Admission, nil
		}
	}
	return c.admitter.Admit(orgID, wsIDs)
}

type optionalNullableString struct {
	Present bool
	Null    bool
	Value   string
}

func (o *optionalNullableString) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Null = true
		o.Value = ""
		return nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return err
	}
	o.Null = false
	o.Value = s
	return nil
}

type optionalRawJSON struct {
	Present bool
	Null    bool
	Raw     json.RawMessage
}

func (o *optionalRawJSON) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Null = true
		o.Raw = nil
		return nil
	}
	o.Null = false
	o.Raw = slices.Clone(trimmed)
	return nil
}

type optionalVCSRepo struct {
	Present      bool
	Null         bool
	HasRepoRef   bool
	HasAuthRef   bool
	Status       string
	Connected    *bool
	Disconnected *bool
}

func (o *optionalVCSRepo) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Null = true
		return nil
	}
	var raw struct {
		Identifier              string `json:"identifier"`
		DisplayIdentifier       string `json:"display-identifier"`
		OAuthTokenID            string `json:"oauth-token-id"`
		GitHubAppInstallationID string `json:"github-app-installation-id"`
		Status                  string `json:"status"`
		Connected               *bool  `json:"connected"`
		Disconnected            *bool  `json:"disconnected"`
	}
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	o.Null = false
	// Reduce identifier and credential references immediately to booleans so
	// repository identifiers and token IDs are never retained or emitted.
	o.HasRepoRef = strings.TrimSpace(raw.Identifier) != "" || strings.TrimSpace(raw.DisplayIdentifier) != ""
	o.HasAuthRef = strings.TrimSpace(raw.OAuthTokenID) != "" || strings.TrimSpace(raw.GitHubAppInstallationID) != ""
	o.Status = raw.Status
	o.Connected = raw.Connected
	o.Disconnected = raw.Disconnected
	return nil
}

type workspaceGovernanceAttrs struct {
	ExecutionMode                 string                 `json:"execution-mode"`
	AutoApply                     *bool                  `json:"auto-apply"`
	AssessmentsEnabled            *bool                  `json:"assessments-enabled"`
	VCSRepo                       optionalVCSRepo        `json:"vcs-repo"`
	VCSRepoIdentifier             optionalNullableString `json:"vcs-repo-identifier"`
	ParentDataRetentionPolicyInfo optionalRawJSON        `json:"parent-data-retention-policy-info"`
}

func (c *Collector) fetchWorkspaceGovernance(
	ctx context.Context,
	orgName string,
	client *transport.Client,
	inv inventory.OrgInventory,
	hasInv bool,
) (map[string]WorkspaceGovernance, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	out := make(map[string]WorkspaceGovernance)
	// An organisation that enforces health assessments assesses every
	// compatible (non-local) workspace regardless of the workspace flag.
	enforced := hasInv && inv.Capabilities["assessments-enforced"]

	err = c.safeIterate(
		ctx,
		client,
		"/api/v2/organizations/"+escapedOrg+"/workspaces",
		nil,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs workspaceGovernanceAttrs
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode workspace %q governance attributes", item.ID),
						Cause:   decErr,
					}
				}
				projectID, _ := item.RelationshipID("project")
				if projectID == "" && hasInv {
					if invWS, ok := inv.Workspaces[item.ID]; ok {
						projectID = invWS.ProjectID
					}
				}

				execMode := c.execModeSpec.Normalize(attrs.ExecutionMode)
				assessmentsSetting := boolSettingString(attrs.AssessmentsEnabled)
				if enforced && execMode != "local" {
					assessmentsSetting = "enabled"
				}

				out[item.ID] = WorkspaceGovernance{
					ID:                 item.ID,
					ProjectID:          projectID,
					ExecutionMode:      execMode,
					AutoApply:          boolSettingString(attrs.AutoApply),
					AssessmentsSetting: assessmentsSetting,
					RetentionMode:      classifyRetentionMode(item, attrs.ParentDataRetentionPolicyInfo),
					VCSState:           classifyVCSState(attrs.VCSRepo, attrs.VCSRepoIdentifier),
				}
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		return nil, fmt.Errorf("fetch workspaces for %q: %w", orgName, err)
	}
	return out, nil
}

func boolSettingString(b *bool) string {
	if b == nil {
		return telemetry.ValueUnknown
	}
	if *b {
		return "enabled"
	}
	return "disabled"
}

type parentPolicyState int

const (
	parentPolicyNone parentPolicyState = iota
	parentPolicyInherited
	parentPolicyUnknown
)

func classifyRetentionMode(item transport.Resource, parentInfo optionalRawJSON) string {
	if rel, hasRel := item.Relationships["data-retention-policy"]; hasRel {
		if id, ok := rel.Single(); ok {
			switch id.Type {
			case "data-retention-policy-delete-olders":
				return "delete_older"
			case "data-retention-policy-dont-deletes":
				return "dont_delete"
			default:
				return telemetry.ValueUnknown
			}
		}
		if !parentInfo.Present {
			return "none"
		}
		switch classifyParentRetention(parentInfo) {
		case parentPolicyInherited:
			return "inherited"
		case parentPolicyNone:
			return "none"
		default:
			return telemetry.ValueUnknown
		}
	}

	if parentInfo.Present {
		switch classifyParentRetention(parentInfo) {
		case parentPolicyInherited:
			return "inherited"
		case parentPolicyNone:
			return "none"
		default:
			return telemetry.ValueUnknown
		}
	}
	return telemetry.ValueUnknown
}

func classifyParentRetention(raw optionalRawJSON) parentPolicyState {
	if !raw.Present || raw.Null || len(raw.Raw) == 0 {
		return parentPolicyNone
	}
	// Documented HCP Terraform / TFE schema encodes parent-data-retention-policy-info
	// as a descriptive string (never stored or emitted).
	var desc string
	if err := json.Unmarshal(raw.Raw, &desc); err == nil {
		if strings.TrimSpace(desc) == "" {
			return parentPolicyNone
		}
		return parentPolicyInherited
	}
	// Gracefully accept structured object payloads as well.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw.Raw, &fields); err == nil {
		if len(fields) == 0 {
			return parentPolicyNone
		}
		return parentPolicyInherited
	}
	return parentPolicyUnknown
}

func classifyVCSState(vcsRepo optionalVCSRepo, vcsID optionalNullableString) string {
	hasExternalID := vcsID.Present && !vcsID.Null && strings.TrimSpace(vcsID.Value) != ""

	if vcsRepo.Present {
		if vcsRepo.Null {
			if hasExternalID {
				return "disconnected"
			}
			return "unconfigured"
		}
		if vcsRepo.Disconnected != nil && *vcsRepo.Disconnected {
			return "disconnected"
		}
		if vcsRepo.Connected != nil && !*vcsRepo.Connected {
			return "disconnected"
		}
		switch strings.ToLower(strings.TrimSpace(vcsRepo.Status)) {
		case "disconnected", "error", "errored", "revoked", "invalid", "broken":
			return "disconnected"
		}
		if !vcsRepo.HasRepoRef && !hasExternalID {
			return "disconnected"
		}
		if !vcsRepo.HasAuthRef {
			return "disconnected"
		}
		return "connected"
	}

	if vcsID.Present {
		if vcsID.Null || strings.TrimSpace(vcsID.Value) == "" {
			return "unconfigured"
		}
		// Repository identifier exists without vcs-repo connection metadata.
		return "disconnected"
	}
	return telemetry.ValueUnknown
}

func (c *Collector) fetchRunTriggers(
	ctx context.Context,
	orgID string,
	wsIDs []string,
	workspaces map[string]WorkspaceGovernance,
	client *transport.Client,
) ([]telemetry.EntityPoint, SurfaceStatus, error) {
	if len(wsIDs) == 0 {
		return nil, SurfaceAvailable, nil
	}

	points := make([]telemetry.EntityPoint, 0, len(wsIDs)*2)
	var totalPairs int
	var deniedPairs int

	directions := []string{"inbound", "outbound"}
	for _, wsID := range wsIDs {
		escapedWS, err := transport.EscapePathSegment(wsID)
		if err != nil {
			return nil, "", &transport.Error{
				Class:   transport.ClassMalformed,
				Message: fmt.Sprintf("invalid workspace ID %q: %v", wsID, err),
				Cause:   err,
			}
		}
		ws := workspaces[wsID]

		for _, dir := range directions {
			totalPairs++
			q := url.Values{}
			q.Set("filter[run-trigger][type]", dir)
			opts := c.listOptions(transport.WithNotFoundAsHidden(), transport.WithQuery(q))

			var count int
			err := c.safeIterate(
				ctx,
				client,
				"/api/v2/workspaces/"+escapedWS+"/run-triggers",
				q,
				func(page *transport.JSONAPIPage) error {
					count += len(page.Data)
					return nil
				},
				opts...,
			)
			if err != nil {
				if transport.IsDeniedOrHidden(err) {
					deniedPairs++
					continue
				}
				return nil, "", fmt.Errorf("fetch %s run-triggers for workspace %q: %w", dir, wsID, err)
			}

			val := count
			if dir == "inbound" {
				ws.InboundRunTriggerCount = &val
			} else {
				ws.OutboundRunTriggerCount = &val
			}
			workspaces[wsID] = ws

			points = append(points, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      ws.ProjectID,
				EntityID:       wsID,
				Attributes: []telemetry.Attribute{
					{Key: AttrDirection, Value: dir},
				},
				Value: float64(count),
			})
		}
	}

	switch deniedPairs {
	case 0:
		return points, SurfaceAvailable, nil
	case totalPairs:
		return nil, SurfaceDenied, nil
	default:
		return points, SurfacePartial, nil
	}
}

type varsetAttributes struct {
	Global bool `json:"global"`
}

func (c *Collector) fetchVarsetAttachments(
	ctx context.Context,
	orgName, orgID string,
	wsIDs []string,
	workspaces map[string]WorkspaceGovernance,
	client *transport.Client,
) ([]telemetry.EntityPoint, SurfaceStatus, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	wsByProject := make(map[string][]string)
	for _, wsID := range wsIDs {
		if projID := workspaces[wsID].ProjectID; projID != "" {
			wsByProject[projID] = append(wsByProject[projID], wsID)
		}
	}

	seenGlobal := make(map[string]struct{})
	seenProject := make(map[string]map[string]struct{})
	seenWorkspace := make(map[string]map[string]struct{})

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	err = c.safeIterate(
		ctx,
		client,
		"/api/v2/organizations/"+escapedOrg+"/varsets",
		nil,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs varsetAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode varset %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				if attrs.Global {
					seenGlobal[item.ID] = struct{}{}
					continue
				}
				for _, projID := range item.RelationshipIDs("projects") {
					for _, wsID := range wsByProject[projID] {
						set := seenProject[wsID]
						if set == nil {
							set = make(map[string]struct{})
							seenProject[wsID] = set
						}
						set[item.ID] = struct{}{}
					}
				}
				for _, wsID := range item.RelationshipIDs("workspaces") {
					if _, exists := workspaces[wsID]; !exists {
						continue
					}
					set := seenWorkspace[wsID]
					if set == nil {
						set = make(map[string]struct{})
						seenWorkspace[wsID] = set
					}
					set[item.ID] = struct{}{}
				}
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			return nil, SurfaceDenied, nil
		}
		return nil, "", fmt.Errorf("fetch varsets for %q: %w", orgName, err)
	}

	globalCount := len(seenGlobal)
	points := make([]telemetry.EntityPoint, 0, len(wsIDs)*3)
	for _, wsID := range wsIDs {
		ws := workspaces[wsID]
		g := globalCount
		p := len(seenProject[wsID])
		w := len(seenWorkspace[wsID])

		ws.GlobalVarsetCount = &g
		ws.ProjectVarsetCount = &p
		ws.WorkspaceVarsetCount = &w
		workspaces[wsID] = ws

		counts := varsetCounts{global: g, project: p, workspace: w}
		for _, pair := range []struct {
			scope string
			val   int
		}{
			{"global", counts.global},
			{"project", counts.project},
			{"workspace", counts.workspace},
		} {
			points = append(points, telemetry.EntityPoint{
				OrganizationID: orgID,
				ProjectID:      ws.ProjectID,
				EntityID:       wsID,
				Attributes: []telemetry.Attribute{
					{Key: AttrAttachmentScope, Value: pair.scope},
				},
				Value: float64(pair.val),
			})
		}
	}

	return points, SurfaceAvailable, nil
}

type optionalNullableTime struct {
	Present bool
	Null    bool
	Invalid bool
	Time    time.Time
}

func (o *optionalNullableTime) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Null = true
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		o.Invalid = true
		return nil
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		o.Invalid = true
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339, raw)
	}
	if err != nil {
		o.Invalid = true
		return nil
	}
	o.Time = parsed.UTC()
	return nil
}

// Strict allowlisted attribute structs: recoverable-name, workspace-prefix,
// workspace-suffix, pause-reason, kek-id, kms-options, HYOK name, encrypted
// DEKs, and error text are omitted so they are never decoded or retained.
type recoverableItemAttributes struct {
	ExpiresAt            optionalNullableTime `json:"expires-at"`
	PermanentlyDeletedAt optionalNullableTime `json:"permanently-deleted-at"`
	UnmanagedResources   *int                 `json:"unmanaged-resources"`
}

type recoverableResult struct {
	status         SurfaceStatus
	byBand         map[string]int
	unmanagedTotal *int
}

func (c *Collector) collectRecoverableItemsIfEnabled(
	ctx context.Context,
	orgName string,
	inv inventory.OrgInventory,
	hasInv bool,
	collectedAt time.Time,
	client *transport.Client,
) (recoverableResult, error) {
	if !c.includeRecoverableItems {
		return recoverableResult{status: SurfaceDisabled}, nil
	}
	if hasInv {
		if enabled, ok := inv.Capabilities["recoverable-items-enabled"]; ok && !enabled {
			return recoverableResult{status: SurfaceUnavailable}, nil
		}
	}

	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return recoverableResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	byBand := make(map[string]int, len(RecoverableExpiryBands))
	for _, band := range RecoverableExpiryBands {
		byBand[band] = 0
	}
	unmanagedSum := 0
	seen := make(map[string]struct{})

	err = c.safeIterate(
		ctx,
		client,
		"/api/v2/organizations/"+escapedOrg+"/recoverable-items",
		nil,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs recoverableItemAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode recoverable item %q attributes", item.ID),
					}
				}

				band := c.classifyRecoverableExpiryBand(attrs, collectedAt)
				byBand[band]++
				if attrs.UnmanagedResources != nil && *attrs.UnmanagedResources > 0 {
					unmanagedSum += *attrs.UnmanagedResources
				}
			}
			return nil
		},
		c.listOptions()...,
	)
	if err != nil {
		if status, ok := classifySubSurfaceAccessError(err); ok {
			return recoverableResult{status: status}, nil
		}
		return recoverableResult{}, redactTransportError(fmt.Sprintf("fetch recoverable-items for %q", orgName), err)
	}

	return recoverableResult{
		status:         SurfaceAvailable,
		byBand:         byBand,
		unmanagedTotal: &unmanagedSum,
	}, nil
}

func (c *Collector) classifyRecoverableExpiryBand(attrs recoverableItemAttributes, now time.Time) string {
	nowUTC := now.UTC()
	if attrs.PermanentlyDeletedAt.Present && !attrs.PermanentlyDeletedAt.Null && !attrs.PermanentlyDeletedAt.Invalid {
		if !attrs.PermanentlyDeletedAt.Time.After(nowUTC) {
			return c.expiryBandSpec.Normalize("expired")
		}
	}
	if !attrs.ExpiresAt.Present || attrs.ExpiresAt.Invalid {
		return telemetry.ValueUnknown
	}
	if attrs.ExpiresAt.Null {
		return c.expiryBandSpec.Normalize("none")
	}
	expUTC := attrs.ExpiresAt.Time.UTC()
	if !expUTC.After(nowUTC) {
		return c.expiryBandSpec.Normalize("expired")
	}
	if !expUTC.After(nowUTC.Add(7 * 24 * time.Hour)) {
		return c.expiryBandSpec.Normalize("0-7d")
	}
	if !expUTC.After(nowUTC.Add(30 * 24 * time.Hour)) {
		return c.expiryBandSpec.Normalize("7-30d")
	}
	return c.expiryBandSpec.Normalize("later")
}

type workspaceTransferAttributes struct {
	Status                    string `json:"status"`
	SourceOrganizationID      string `json:"source-organization-id"`
	DestinationOrganizationID string `json:"destination-organization-id"`
}

type transferResult struct {
	status   SurfaceStatus
	byStatus map[string]int
}

func (c *Collector) collectWorkspaceTransfersIfEnabled(
	ctx context.Context,
	orgName string,
	orgID string,
	client *transport.Client,
) (transferResult, error) {
	if !c.includeWorkspaceTransfers {
		return transferResult{status: SurfaceDisabled}, nil
	}

	byStatus := make(map[string]int, len(WorkspaceTransferStatuses))
	for _, st := range WorkspaceTransferStatuses {
		byStatus[st] = 0
	}
	seen := make(map[string]struct{})

	err := c.safeIterate(
		ctx,
		client,
		"/api/v2/workspace-transfers",
		nil,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs workspaceTransferAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode workspace transfer %q attributes", item.ID),
					}
				}
				if !transferMatchesOrganization(item, attrs, orgName, orgID) {
					continue
				}
				status := c.normalizeTransferStatus(attrs.Status)
				byStatus[status]++
			}
			return nil
		},
		c.listOptions()...,
	)
	if err != nil {
		if status, ok := classifySubSurfaceAccessError(err); ok {
			return transferResult{status: status}, nil
		}
		return transferResult{}, redactTransportError(fmt.Sprintf("fetch workspace-transfers for %q", orgName), err)
	}

	return transferResult{
		status:   SurfaceAvailable,
		byStatus: byStatus,
	}, nil
}

func transferMatchesOrganization(item transport.Resource, attrs workspaceTransferAttributes, orgName, orgID string) bool {
	matches := func(candidate string) bool {
		if candidate == "" {
			return false
		}
		return (orgID != "" && candidate == orgID) || (orgName != "" && candidate == orgName)
	}
	if matches(attrs.SourceOrganizationID) || matches(attrs.DestinationOrganizationID) {
		return true
	}
	for _, relName := range []string{"source-organization", "destination-organization", "organization"} {
		if relID, ok := item.RelationshipID(relName); ok && matches(relID) {
			return true
		}
	}
	return false
}

func (c *Collector) normalizeTransferStatus(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "pending":
		norm = "queued"
	case "running", "transferring", "copying", "resuming":
		norm = "in_progress"
	case "succeeded", "finished":
		norm = "completed"
	case "errored":
		norm = "failed"
	case "cancelled":
		norm = "canceled"
	}
	return c.transferStatusSpec.Normalize(norm)
}

type hyokConfigurationAttributes struct {
	Status  string `json:"status"`
	Primary *bool  `json:"primary"`
}

type hyokKeyVersionAttributes struct {
	Status            string `json:"status"`
	WorkspacesSecured *int   `json:"workspaces-secured"`
}

type hyokConfigKey struct {
	status  string
	primary string
}

type hyokResult struct {
	status                 SurfaceStatus
	configCounts           map[hyokConfigKey]int
	configsTotal           *int
	keyVersionsReadable    bool
	keyVersionCounts       map[string]int
	keyVersionsTotal       *int
	workspacesSecuredTotal *int
}

func (c *Collector) collectHYOKIfEnabled(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (hyokResult, error) {
	if !c.includeHYOK {
		return hyokResult{status: SurfaceDisabled}, nil
	}

	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return hyokResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	configCounts := make(map[hyokConfigKey]int)
	var configIDs []string
	seenConfigs := make(map[string]struct{})

	err = c.safeIterate(
		ctx,
		client,
		"/api/v2/organizations/"+escapedOrg+"/hyok-configurations",
		nil,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seenConfigs[item.ID]; dup {
					continue
				}
				seenConfigs[item.ID] = struct{}{}

				var attrs hyokConfigurationAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode HYOK configuration %q attributes", item.ID),
					}
				}
				key := hyokConfigKey{
					status:  c.normalizeHYOKStatus(attrs.Status),
					primary: c.normalizeHYOKPrimary(attrs.Primary),
				}
				configCounts[key]++
				configIDs = append(configIDs, item.ID)
			}
			return nil
		},
		c.listOptions()...,
	)
	if err != nil {
		if status, ok := classifySubSurfaceAccessError(err); ok {
			return hyokResult{status: status}, nil
		}
		return hyokResult{}, redactTransportError(fmt.Sprintf("fetch hyok-configurations for %q", orgName), err)
	}

	cfgTotal := len(configIDs)
	keyVersionCounts := make(map[string]int, len(HYOKStatuses))
	for _, st := range HYOKStatuses {
		keyVersionCounts[st] = 0
	}
	seenKeys := make(map[string]struct{})
	keyVersionsReadable := true
	keyVersionsTotal := 0
	workspacesSecured := 0

	for _, cfgID := range configIDs {
		escapedID, escErr := transport.EscapePathSegment(cfgID)
		if escErr != nil {
			return hyokResult{}, &transport.Error{
				Class:   transport.ClassMalformed,
				Message: fmt.Sprintf("invalid HYOK configuration ID %q", cfgID),
			}
		}

		kvErr := c.safeIterate(
			ctx,
			client,
			"/api/v2/hyok-configurations/"+escapedID+"/hyok-customer-key-versions",
			nil,
			func(page *transport.JSONAPIPage) error {
				for _, item := range page.Data {
					if _, dup := seenKeys[item.ID]; dup {
						continue
					}
					seenKeys[item.ID] = struct{}{}

					var attrs hyokKeyVersionAttributes
					if decErr := item.DecodeAttributes(&attrs); decErr != nil {
						return &transport.Error{
							Class:   transport.ClassMalformed,
							Message: fmt.Sprintf("decode HYOK customer key version %q attributes", item.ID),
						}
					}
					status := c.normalizeHYOKStatus(attrs.Status)
					keyVersionCounts[status]++
					keyVersionsTotal++
					if attrs.WorkspacesSecured != nil && *attrs.WorkspacesSecured > 0 {
						workspacesSecured += *attrs.WorkspacesSecured
					}
				}
				return nil
			},
			c.listOptions()...,
		)
		if kvErr != nil {
			if _, ok := classifySubSurfaceAccessError(kvErr); ok {
				keyVersionsReadable = false
				continue
			}
			return hyokResult{}, redactTransportError(fmt.Sprintf("fetch hyok-customer-key-versions for %q", cfgID), kvErr)
		}
	}

	if !keyVersionsReadable {
		return hyokResult{
			status:              SurfacePartial,
			configCounts:        configCounts,
			configsTotal:        &cfgTotal,
			keyVersionsReadable: false,
		}, nil
	}

	return hyokResult{
		status:                 SurfaceAvailable,
		configCounts:           configCounts,
		configsTotal:           &cfgTotal,
		keyVersionsReadable:    true,
		keyVersionCounts:       keyVersionCounts,
		keyVersionsTotal:       &keyVersionsTotal,
		workspacesSecuredTotal: &workspacesSecured,
	}, nil
}

func (c *Collector) normalizeHYOKStatus(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "active":
		norm = "available"
	case "pending_revocation":
		norm = "revoking"
	case "failed":
		norm = "test_failed"
	}
	return c.hyokStatusSpec.Normalize(norm)
}

func (c *Collector) normalizeHYOKPrimary(primary *bool) string {
	if primary == nil {
		return telemetry.ValueUnknown
	}
	if *primary {
		return c.hyokPrimarySpec.Normalize("true")
	}
	return c.hyokPrimarySpec.Normalize("false")
}

func classifySubSurfaceAccessError(err error) (SurfaceStatus, bool) {
	if transport.IsDeniedOrHidden(err) {
		return SurfaceDenied, true
	}
	if transport.IsAbsent(err) {
		return SurfaceUnavailable, true
	}
	return "", false
}

func isPartialSubSurface(st SurfaceStatus) bool {
	return st == SurfacePartial || st == SurfaceDenied || st == SurfaceUnavailable
}

func redactTransportError(op string, err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	var te *transport.Error
	if !errors.As(err, &te) {
		return fmt.Errorf("%s: unexpected error", op)
	}
	return &transport.Error{
		Class:          te.Class,
		AuthScope:      te.AuthScope,
		RouteTemplate:  te.RouteTemplate,
		PathTemplate:   te.PathTemplate,
		StatusCode:     te.StatusCode,
		RetryAfter:     te.RetryAfter,
		RateLimitReset: te.RateLimitReset,
		MayBeHidden:    te.MayBeHidden,
		Attempts:       te.Attempts,
		Message:        op,
	}
}

func (c *Collector) buildObservations(
	orgID string,
	wsIDs []string,
	workspaces map[string]WorkspaceGovernance,
	admission telemetry.AdmissionResult,
	rtPoints []telemetry.EntityPoint,
	rtStatus SurfaceStatus,
	vsPoints []telemetry.EntityPoint,
	vsStatus SurfaceStatus,
	recRes recoverableResult,
	trRes transferResult,
	hyokRes hyokResult,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	execPoints := make([]telemetry.EntityPoint, 0, len(wsIDs))
	retPoints := make([]telemetry.EntityPoint, 0, len(wsIDs))
	asmtPoints := make([]telemetry.EntityPoint, 0, len(wsIDs))
	vcsPoints := make([]telemetry.EntityPoint, 0, len(wsIDs))

	for _, id := range wsIDs {
		ws := workspaces[id]
		execPoints = append(execPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      ws.ProjectID,
			EntityID:       ws.ID,
			Attributes: []telemetry.Attribute{
				{Key: telemetry.AttrExecutionMode, Value: ws.ExecutionMode},
				{Key: AttrAutoApply, Value: ws.AutoApply},
			},
			Value: 1,
		})
		retPoints = append(retPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      ws.ProjectID,
			EntityID:       ws.ID,
			Attributes: []telemetry.Attribute{
				{Key: AttrRetentionMode, Value: ws.RetentionMode},
			},
			Value: 1,
		})
		asmtPoints = append(asmtPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      ws.ProjectID,
			EntityID:       ws.ID,
			Attributes: []telemetry.Attribute{
				{Key: AttrSetting, Value: ws.AssessmentsSetting},
			},
			Value: 1,
		})
		vcsPoints = append(vcsPoints, telemetry.EntityPoint{
			OrganizationID: orgID,
			ProjectID:      ws.ProjectID,
			EntityID:       ws.ID,
			Attributes: []telemetry.Attribute{
				{Key: AttrVCSState, Value: ws.VCSState},
			},
			Value: 1,
		})
	}

	execObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		MetricExecutionCount,
		admission,
		execPoints,
		collectedAt,
		[]telemetry.Attribute{
			{Key: telemetry.AttrExecutionMode, Value: telemetry.ValueUnknown},
			{Key: AttrAutoApply, Value: telemetry.ValueUnknown},
		},
	)
	if err != nil {
		return nil, fmt.Errorf("governance: build execution rollups: %w", err)
	}

	retObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		MetricRetentionCount,
		admission,
		retPoints,
		collectedAt,
		[]telemetry.Attribute{{Key: AttrRetentionMode, Value: telemetry.ValueUnknown}},
	)
	if err != nil {
		return nil, fmt.Errorf("governance: build retention rollups: %w", err)
	}

	asmtObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		MetricAssessmentsCount,
		admission,
		asmtPoints,
		collectedAt,
		[]telemetry.Attribute{{Key: AttrSetting, Value: telemetry.ValueUnknown}},
	)
	if err != nil {
		return nil, fmt.Errorf("governance: build assessments rollups: %w", err)
	}

	vcsObs, err := telemetry.BuildWorkspaceRollupsWithAdmission(
		c.catalogue,
		MetricVCSCount,
		admission,
		vcsPoints,
		collectedAt,
		[]telemetry.Attribute{{Key: AttrVCSState, Value: telemetry.ValueUnknown}},
	)
	if err != nil {
		return nil, fmt.Errorf("governance: build vcs rollups: %w", err)
	}

	var rtObs []telemetry.Observation
	if len(rtPoints) > 0 || (len(wsIDs) == 0 && rtStatus == SurfaceAvailable) {
		rtObs, err = telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			MetricRunTriggerCount,
			admission,
			rtPoints,
			collectedAt,
			[]telemetry.Attribute{{Key: AttrDirection, Value: "inbound"}},
			[]telemetry.Attribute{{Key: AttrDirection, Value: "outbound"}},
		)
		if err != nil {
			return nil, fmt.Errorf("governance: build run-trigger rollups: %w", err)
		}
	}

	var vsObs []telemetry.Observation
	if len(vsPoints) > 0 || (len(wsIDs) == 0 && vsStatus == SurfaceAvailable) {
		vsObs, err = telemetry.BuildWorkspaceRollupsWithAdmission(
			c.catalogue,
			MetricVarsetAttachmentCount,
			admission,
			vsPoints,
			collectedAt,
			[]telemetry.Attribute{{Key: AttrAttachmentScope, Value: "global"}},
			[]telemetry.Attribute{{Key: AttrAttachmentScope, Value: "project"}},
			[]telemetry.Attribute{{Key: AttrAttachmentScope, Value: "workspace"}},
		)
		if err != nil {
			return nil, fmt.Errorf("governance: build varset attachment rollups: %w", err)
		}
	}

	notifObs := telemetry.NewGauge(
		MetricNotificationDeliveryCount,
		telemetry.ScopeOrganization,
		orgID,
		1,
		telemetry.Attribute{Key: AttrDeliveryStatus, Value: string(SurfaceExcluded)},
	).WithObservedAt(collectedAt)
	if err := c.catalogue.ValidateObservation(notifObs); err != nil {
		return nil, fmt.Errorf("governance: validate notification delivery observation: %w", err)
	}

	excludedObs := admission.ExcludedObservation("workspace", collectedAt)
	if err := c.catalogue.ValidateObservation(excludedObs); err != nil {
		return nil, fmt.Errorf("governance: validate excluded observation: %w", err)
	}

	totalLen := len(execObs) + len(retObs) + len(asmtObs) + len(vcsObs) + len(rtObs) + len(vsObs) + 2
	out := make([]telemetry.Observation, 0, totalLen)
	out = append(out, execObs...)
	out = append(out, retObs...)
	out = append(out, asmtObs...)
	out = append(out, vcsObs...)
	out = append(out, rtObs...)
	out = append(out, vsObs...)
	out = append(out, notifObs, excludedObs)

	appendOrgGauge := func(instrument string, val float64, attrs ...telemetry.Attribute) error {
		obs := telemetry.NewGauge(
			instrument,
			telemetry.ScopeOrganization,
			orgID,
			val,
			attrs...,
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return fmt.Errorf("governance: validate %s observation: %w", instrument, err)
		}
		out = append(out, obs)
		return nil
	}

	if recRes.status == SurfaceAvailable {
		for _, band := range RecoverableExpiryBands {
			if err := appendOrgGauge(
				MetricRecoverableItemCount,
				float64(recRes.byBand[band]),
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: band},
			); err != nil {
				return nil, err
			}
		}
		if recRes.unmanagedTotal != nil {
			if err := appendOrgGauge(MetricRecoverableUnmanagedResourceCount, float64(*recRes.unmanagedTotal)); err != nil {
				return nil, err
			}
		}
	}

	if trRes.status == SurfaceAvailable {
		for _, st := range WorkspaceTransferStatuses {
			if err := appendOrgGauge(
				MetricWorkspaceTransferCount,
				float64(trRes.byStatus[st]),
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: st},
			); err != nil {
				return nil, err
			}
		}
	}

	if hyokRes.status == SurfaceAvailable || hyokRes.status == SurfacePartial {
		if hyokRes.configsTotal != nil && *hyokRes.configsTotal == 0 {
			if err := appendOrgGauge(
				MetricHYOKConfigurationCount,
				0,
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrPrimary, Value: telemetry.ValueUnknown},
			); err != nil {
				return nil, err
			}
		} else {
			cfgKeys := make([]hyokConfigKey, 0, len(hyokRes.configCounts))
			for k := range hyokRes.configCounts {
				cfgKeys = append(cfgKeys, k)
			}
			slices.SortFunc(cfgKeys, func(a, b hyokConfigKey) int {
				if c := cmp.Compare(a.status, b.status); c != 0 {
					return c
				}
				return cmp.Compare(a.primary, b.primary)
			})
			for _, k := range cfgKeys {
				if err := appendOrgGauge(
					MetricHYOKConfigurationCount,
					float64(hyokRes.configCounts[k]),
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: k.status},
					telemetry.Attribute{Key: AttrPrimary, Value: k.primary},
				); err != nil {
					return nil, err
				}
			}
		}

		if hyokRes.keyVersionsReadable {
			for _, st := range HYOKStatuses {
				if err := appendOrgGauge(
					MetricHYOKKeyVersionCount,
					float64(hyokRes.keyVersionCounts[st]),
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: st},
				); err != nil {
					return nil, err
				}
			}
			if hyokRes.workspacesSecuredTotal != nil {
				if err := appendOrgGauge(
					MetricHYOKWorkspacesSecuredCount,
					float64(*hyokRes.workspacesSecuredTotal),
				); err != nil {
					return nil, err
				}
			}
		}
	}

	return out, nil
}

func (c *Collector) safeGetResource(
	ctx context.Context,
	client *transport.Client,
	rawPath string,
	query url.Values,
	opts ...transport.RequestOption,
) (*transport.JSONAPIResource, error) {
	if err := ValidateSafeEndpoint(rawPath, query); err != nil {
		return nil, &transport.Error{
			Class:     transport.ClassMalformed,
			AuthScope: transport.AuthScopeAPI,
			Message:   err.Error(),
			Cause:     err,
		}
	}
	return client.GetJSONAPIResource(ctx, rawPath, opts...)
}

func (c *Collector) safeIterate(
	ctx context.Context,
	client *transport.Client,
	rawPath string,
	query url.Values,
	fn func(*transport.JSONAPIPage) error,
	opts ...transport.RequestOption,
) error {
	if err := ValidateSafeEndpoint(rawPath, query); err != nil {
		return &transport.Error{
			Class:     transport.ClassMalformed,
			AuthScope: transport.AuthScopeAPI,
			Message:   err.Error(),
			Cause:     err,
		}
	}
	return client.IterateJSONAPI(ctx, rawPath, fn, opts...)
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
	err error,
) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return
	}
	cov := snapshot.CoverageUnavailable
	if transport.IsDeniedOrHidden(err) {
		cov = snapshot.CoverageDenied
	}
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, err.Error())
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
	orgID, known := orgid.Resolve(org.ID, own, c.inventory, effectiveName, org.Name)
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

func (c *Collector) rememberOrgID(effectiveName, orgID string) {
	if orgID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{}
		c.orgState[effectiveName] = st
	}
	st.resolvedOrgID = orgID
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
