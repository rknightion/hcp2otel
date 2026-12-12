package governance

import (
	"bytes"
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
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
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
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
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
		fallbackKey := c.failurePartitionKey(effectiveName, host, org)
		c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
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

	observations, err := c.buildObservations(orgID, wsIDs, workspaces, admission, rtPoints, rtStatus, vsPoints, vsStatus, collectedAt)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return OrgGovernance{}, err
	}

	coverage := snapshot.CoverageHealthy
	if rtStatus == SurfacePartial || rtStatus == SurfaceDenied || vsStatus == SurfaceDenied {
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

	if org.ID == "" && effectiveName != orgID {
		c.writer.RemovePartition(snapshot.PartitionKey{
			Product:        productName,
			Host:           host,
			OrganizationID: effectiveName,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		})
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
		Workspaces:                 workspaces,
		Admission:                  admission,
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

				out[item.ID] = WorkspaceGovernance{
					ID:                 item.ID,
					ProjectID:          projectID,
					ExecutionMode:      c.execModeSpec.Normalize(attrs.ExecutionMode),
					AutoApply:          boolSettingString(attrs.AutoApply),
					AssessmentsSetting: boolSettingString(attrs.AssessmentsEnabled),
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

func (c *Collector) buildObservations(
	orgID string,
	wsIDs []string,
	workspaces map[string]WorkspaceGovernance,
	admission telemetry.AdmissionResult,
	rtPoints []telemetry.EntityPoint,
	rtStatus SurfaceStatus,
	vsPoints []telemetry.EntityPoint,
	vsStatus SurfaceStatus,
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

func (c *Collector) failurePartitionKey(effectiveName, host string, org config.OrganizationConfig) snapshot.PartitionKey {
	orgID := org.ID
	if orgID == "" {
		c.mu.RLock()
		if st := c.orgState[effectiveName]; st != nil && st.resolvedOrgID != "" {
			orgID = st.resolvedOrgID
		}
		c.mu.RUnlock()
	}
	if orgID == "" {
		orgID = effectiveName
	}
	return snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}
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
