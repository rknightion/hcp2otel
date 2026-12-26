package stacks

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "stacks"
)

type orgRuntimeState struct {
	resolvedOrgID string
	terminalSteps terminalStepCache
}

type terminalStepCache struct {
	partition snapshot.PartitionKey
	client    *transport.Client
	counts    map[string]terminalStepCount // immutable after publication, keyed by run ID
}

type terminalStepCount struct {
	status     string
	activityAt time.Time
	failed     int
}

// Collector polls HCP Terraform Stacks, configurations, deployment groups,
// deployment runs, and deployment steps, publishing bounded-cardinality stack
// health and resource gauges to a snapshot.Writer while strictly excluding
// diagnostics text, output values, plan details, and state content.
type Collector struct {
	writer                    snapshot.Writer
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	statusSpec                telemetry.DimensionSpec
	outcomeSpec               telemetry.DimensionSpec
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	includeDeployments        bool
	clock                     func() time.Time

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
	// published holds partitions that have retained good gauges from a
	// successful scan; their expiry must keep following the scan interval.
	published map[snapshot.PartitionKey]struct{}
}

// NewCollector constructs a validated Stacks Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("stacks: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		cat = defaultStacksCatalogue
	}
	for _, inst := range ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			return nil, fmt.Errorf("stacks: instrument %q missing from catalogue (register ExtraInstruments via WithExtra)", inst.Name)
		}
	}

	statusSpec, err := cat.LookupDimensionSpec("stacks", MetricStackDeploymentCount, telemetry.AttrStatus)
	if err != nil {
		return nil, err
	}
	if _, err := cat.LookupDimensionSpec("stacks", MetricStackDeploymentRunCount, telemetry.AttrStatus); err != nil {
		return nil, err
	}
	outcomeSpec, err := cat.LookupDimensionSpec("stacks", MetricStackDeploymentCount, telemetry.AttrOutcome)
	if err != nil {
		return nil, err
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
		return nil, fmt.Errorf("stacks: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:                    cfg.Writer,
		inventory:                 cfg.Inventory,
		catalogue:                 cat,
		statusSpec:                statusSpec,
		outcomeSpec:               outcomeSpec,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		includeDeployments:        cfg.IncludeDeployments,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
		published:                 make(map[snapshot.PartitionKey]struct{}),
	}, nil
}

// Collect performs a complete Stacks scan for org using the collector's
// configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgStacksSummary, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a complete Stacks scan for org at collectedAt using the
// supplied polling interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgStacksSummary, error) {
	return c.collectAt(ctx, org, client, collectedAt, interval, c.capabilityRecheckInterval)
}

// collectAt is CollectAt with the capability recheck interval used to size the
// staleness window of a stable "not available" answer.
func (c *Collector) collectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
	recheck time.Duration,
) (OrgStacksSummary, error) {
	if client == nil {
		return OrgStacksSummary{}, fmt.Errorf("stacks: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgStacksSummary{}, fmt.Errorf("stacks: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	host := schedule.Host(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	orgID, stacksEnabled, err := c.resolveOrganization(ctx, org, client)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, recheck, collectedAt, err)
		}
		return OrgStacksSummary{}, err
	}

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	if stacksEnabled != nil && !*stacksEnabled {
		unavailErr := &transport.Error{
			Class:     transport.ClassAbsent,
			AuthScope: transport.AuthScopeAPI,
			Message:   fmt.Sprintf("stacks not enabled for organization %q", effectiveName),
		}
		c.recordFailure(ctx, partKey, interval, recheck, collectedAt, unavailErr)
		return OrgStacksSummary{}, unavailErr
	}

	stacksList, err := c.fetchStacks(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, recheck, collectedAt, err)
		return OrgStacksSummary{}, err
	}

	c.mu.RLock()
	var previousSteps map[string]terminalStepCount
	if st := c.orgState[effectiveName]; st != nil && st.terminalSteps.partition == partKey && st.terminalSteps.client == client {
		previousSteps = st.terminalSteps.counts
	}
	c.mu.RUnlock()

	agg, err := c.collectDeploymentHealth(ctx, client, stacksList, previousSteps)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, recheck, collectedAt, err)
		return OrgStacksSummary{}, err
	}

	coverage := snapshot.CoverageHealthy
	if agg.partial {
		coverage = snapshot.CoveragePartial
	}

	observations, err := c.buildObservations(orgID, stacksList, agg, collectedAt)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, recheck, collectedAt, err)
		return OrgStacksSummary{}, err
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgStacksSummary{}, fmt.Errorf("stacks: publish snapshot for %q: %w", effectiveName, err)
	}
	c.mu.Lock()
	c.published[partKey] = struct{}{}
	st := c.ensureOrgStateLocked(effectiveName)
	st.resolvedOrgID = orgID
	// Replace rather than merge so runs no longer visible do not stay cached.
	st.terminalSteps = terminalStepCache{partition: partKey, client: client, counts: agg.terminalSteps}
	c.mu.Unlock()

	var availRes *int
	if len(stacksList) == 0 {
		z := 0
		availRes = &z
	} else if agg.hasOrgResources {
		v := agg.orgResourceSum
		availRes = &v
	}

	var directDepCount *int
	var directRunCount *int
	var pendingAppCount *int
	if c.includeDeployments {
		if agg.orgDirectDeploymentsComplete {
			v := agg.directDeploymentCount
			directDepCount = &v
		}
		if agg.orgDirectDeploymentRunsComplete {
			r := agg.totalDirectRuns
			directRunCount = &r
			p := agg.pendingApprovalCount
			pendingAppCount = &p
		}
	}

	return OrgStacksSummary{
		OrganizationName:         org.Name,
		OrganizationID:           orgID,
		Host:                     host,
		CollectedAt:              collectedAt,
		StackCount:               len(stacksList),
		DeploymentCount:          agg.totalDeployments,
		FailedStepCount:          agg.failedSteps,
		LatestDeploymentAt:       agg.latestDeployAt,
		AvailableResourceTotal:   availRes,
		DirectDeploymentCount:    directDepCount,
		DirectDeploymentRunCount: directRunCount,
		PendingApprovalCount:     pendingAppCount,
		Coverage:                 coverage,
	}, nil
}

// Job returns a ClassDetail scheduler.Job ready to register on scheduler.Scheduler.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := schedule.JobOptions{
		Class:                     scheduler.ClassDetail,
		Interval:                  c.interval,
		CapabilityRecheckInterval: c.capabilityRecheckInterval,
	}.With(opts...)

	orgID := org.ID
	if orgID == "" && c.inventory != nil {
		if snap, ok := c.inventory.Snapshot(org.EffectiveName()); ok && snap.OrganizationID != "" {
			orgID = snap.OrganizationID
		}
	}
	job := schedule.OrganizationJob(collectorName, org, client, orgID, jo)
	job.Run = schedule.RunAt(c.clock, func(ctx context.Context, now time.Time) error {
		_, err := c.collectAt(ctx, org, client, now, jo.Interval, jo.CapabilityRecheckInterval)
		if transport.IsAbsent(err) {
			// A plain 404 on the whole-feature stacks list (or stacks not
			// enabled) is a stable capability answer: re-check on the
			// capability interval instead of retrying every scan.
			return scheduler.AsUnavailable(err)
		}
		return err
	})
	return job
}

type organizationAttributes struct {
	ExternalID    string `json:"external-id"`
	StacksEnabled *bool  `json:"stacks-enabled"`
}

func (c *Collector) resolveOrganization(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, *bool, error) {
	if c.inventory != nil {
		if snap, ok := c.inventory.Snapshot(org.EffectiveName()); ok && snap.OrganizationID != "" {
			if org.ID != "" && org.ID != snap.OrganizationID {
				return "", nil, &transport.Error{
					Class:   transport.ClassMalformed,
					Message: fmt.Sprintf("configured organization id %q does not match inventory organization id %q", org.ID, snap.OrganizationID),
				}
			}
			var stacksEnabled *bool
			if enabled, hasCap := snap.Capabilities["stacks-enabled"]; hasCap {
				v := enabled
				stacksEnabled = &v
			}
			return snap.OrganizationID, stacksEnabled, nil
		}
	}

	if org.ID != "" && c.inventory == nil {
		return org.ID, nil, nil
	}

	return c.fetchOrganization(ctx, org, client)
}

func (c *Collector) fetchOrganization(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, *bool, error) {
	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q", org.Name),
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
	if decErr := res.Data.DecodeAttributes(&attrs); decErr != nil {
		return "", nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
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

	return orgID, attrs.StacksEnabled, nil
}

type optionalNullableInt struct {
	Present bool
	Value   *int
}

func (o *optionalNullableInt) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Value = nil
		return nil
	}
	var v int
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	o.Value = &v
	return nil
}

// Strict allowlisted JSON:API attribute structs: free-text descriptions, VCS
// payloads, diagnostics text, output values, plan details, and state content
// are omitted from all structs so they are never parsed or stored.
type stackAttributes struct {
	ResourceCount optionalNullableInt `json:"resource-count"`
	CreatedAt     *time.Time          `json:"created-at"`
	UpdatedAt     *time.Time          `json:"updated-at"`
}

type stackConfigurationAttributes struct {
	SequenceNumber int        `json:"sequence-number"`
	Status         string     `json:"status"`
	CreatedAt      *time.Time `json:"created-at"`
	UpdatedAt      *time.Time `json:"updated-at"`
}

type stackDeploymentGroupAttributes struct {
	Status       string     `json:"status"`
	CreatedAt    *time.Time `json:"created-at"`
	UpdatedAt    *time.Time `json:"updated-at"`
	PreDeploying *time.Time `json:"pre-deploying-at"`
	DeployingAt  *time.Time `json:"deploying-at"`
	SucceededAt  *time.Time `json:"succeeded-at"`
	FailedAt     *time.Time `json:"failed-at"`
	AbandonedAt  *time.Time `json:"abandoned-at"`
}

type stackDeploymentRunAttributes struct {
	Status                        string     `json:"status"`
	CreatedAt                     *time.Time `json:"created-at"`
	UpdatedAt                     *time.Time `json:"updated-at"`
	PendingCapacityAt             *time.Time `json:"pending-capacity-at"`
	PreDeployingAt                *time.Time `json:"pre-deploying-at"`
	PreDeployingPendingOperatorAt *time.Time `json:"pre-deploying-pending-operator-at"`
	AcquiringLockAt               *time.Time `json:"acquiring-lock-at"`
	DeployingAt                   *time.Time `json:"deploying-at"`
	DeployingPendingOperatorAt    *time.Time `json:"deploying-pending-operator-at"`
	SucceededAt                   *time.Time `json:"succeeded-at"`
	FailedAt                      *time.Time `json:"failed-at"`
	CanceledAt                    *time.Time `json:"canceled-at"`
	AbandonedAt                   *time.Time `json:"abandoned-at"`
}

type stackDeploymentAttributes struct {
	// Only decode the deployment identifier name needed to construct the
	// stack-deployment-runs path; branch and group-name are strictly excluded.
	Name string `json:"name"`
}

type stackDeploymentStepAttributes struct {
	Status      string     `json:"status"`
	CreatedAt   *time.Time `json:"created-at"`
	UpdatedAt   *time.Time `json:"updated-at"`
	CompletedAt *time.Time `json:"completed-at"`
	FailedAt    *time.Time `json:"failed-at"`
	AbandonedAt *time.Time `json:"abandoned-at"`
}

type stackRecord struct {
	ID            string
	ProjectID     string
	ResourceCount *int
}

func (c *Collector) fetchStacks(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) ([]stackRecord, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q", orgName),
		}
	}

	seen := make(map[string]struct{})
	var stacksList []stackRecord

	// Do not pass WithNotFoundAsHidden here so a plain 404 (unsupported
	// edition) stays ClassAbsent -> CoverageUnavailable while 403 or a
	// permission-hinted 404 becomes CoverageDenied.
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/stacks",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack %q attributes", item.ID),
					}
				}
				projectID, _ := item.RelationshipID("project")
				var resCount *int
				if attrs.ResourceCount.Present && attrs.ResourceCount.Value != nil {
					v := *attrs.ResourceCount.Value
					resCount = &v
				}
				stacksList = append(stacksList, stackRecord{
					ID:            item.ID,
					ProjectID:     projectID,
					ResourceCount: resCount,
				})
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		return nil, fmt.Errorf("fetch stacks for %q: %w", orgName, err)
	}
	return stacksList, nil
}

type deployKey struct {
	status  string
	outcome string
}

type projDeployKey struct {
	projectID string
	status    string
	outcome   string
}

type projStatusKey struct {
	projectID string
	status    string
}

type deploymentAggregation struct {
	partial                          bool
	orgDeploymentsComplete           bool
	orgStepsComplete                 bool
	projDeploymentsComplete          map[string]bool
	projStepsComplete                map[string]bool
	projCounts                       map[string]int
	orgResourceSum                   int
	hasOrgResources                  bool
	projResourceSum                  map[string]int
	projHasResources                 map[string]bool
	deployCounts                     map[deployKey]int
	projDeployCounts                 map[projDeployKey]int
	totalDeployments                 int
	failedSteps                      int
	projFailedSteps                  map[string]int
	latestDeployAt                   time.Time
	projLatestDeployAt               map[string]time.Time
	orgDirectDeploymentsComplete     bool
	orgDirectDeploymentRunsComplete  bool
	projDirectDeploymentsComplete    map[string]bool
	projDirectDeploymentRunsComplete map[string]bool
	directDeploymentCount            int
	projDirectDeploymentCounts       map[string]int
	directRunCounts                  map[string]int
	projDirectRunCounts              map[projStatusKey]int
	totalDirectRuns                  int
	projTotalDirectRuns              map[string]int
	pendingApprovalCount             int
	projPendingApprovalCounts        map[string]int
	terminalSteps                    map[string]terminalStepCount
}

func (c *Collector) collectDeploymentHealth(
	ctx context.Context,
	client *transport.Client,
	stacksList []stackRecord,
	previousSteps map[string]terminalStepCount,
) (*deploymentAggregation, error) {
	agg := &deploymentAggregation{
		orgDeploymentsComplete:           true,
		orgStepsComplete:                 true,
		projDeploymentsComplete:          make(map[string]bool),
		projStepsComplete:                make(map[string]bool),
		projCounts:                       make(map[string]int),
		projResourceSum:                  make(map[string]int),
		projHasResources:                 make(map[string]bool),
		deployCounts:                     make(map[deployKey]int),
		projDeployCounts:                 make(map[projDeployKey]int),
		projFailedSteps:                  make(map[string]int),
		projLatestDeployAt:               make(map[string]time.Time),
		orgDirectDeploymentsComplete:     c.includeDeployments,
		orgDirectDeploymentRunsComplete:  c.includeDeployments,
		projDirectDeploymentsComplete:    make(map[string]bool),
		projDirectDeploymentRunsComplete: make(map[string]bool),
		projDirectDeploymentCounts:       make(map[string]int),
		directRunCounts:                  make(map[string]int),
		projDirectRunCounts:              make(map[projStatusKey]int),
		projTotalDirectRuns:              make(map[string]int),
		projPendingApprovalCounts:        make(map[string]int),
		terminalSteps:                    make(map[string]terminalStepCount),
	}

	markDeploymentUnreadable := func(projectID string) {
		agg.partial = true
		agg.orgDeploymentsComplete = false
		agg.orgStepsComplete = false
		if projectID != "" {
			agg.projDeploymentsComplete[projectID] = false
			agg.projStepsComplete[projectID] = false
		}
	}

	markStepsUnreadable := func(projectID string) {
		agg.partial = true
		agg.orgStepsComplete = false
		if projectID != "" {
			agg.projStepsComplete[projectID] = false
		}
	}

	markDirectDeploymentsUnreadable := func(projectID string) {
		agg.partial = true
		agg.orgDirectDeploymentsComplete = false
		agg.orgDirectDeploymentRunsComplete = false
		if projectID != "" {
			agg.projDirectDeploymentsComplete[projectID] = false
			agg.projDirectDeploymentRunsComplete[projectID] = false
		}
	}

	markDirectDeploymentRunsUnreadable := func(projectID string) {
		agg.partial = true
		agg.orgDirectDeploymentRunsComplete = false
		if projectID != "" {
			agg.projDirectDeploymentRunsComplete[projectID] = false
		}
	}

	seenConfigs := make(map[string]struct{})
	seenGroups := make(map[string]struct{})
	seenRuns := make(map[string]struct{})
	seenDirectDeployments := make(map[string]struct{})
	seenDirectRuns := make(map[string]struct{})

	for _, st := range stacksList {
		if st.ProjectID != "" {
			agg.projCounts[st.ProjectID]++
			if _, exists := agg.projDeploymentsComplete[st.ProjectID]; !exists {
				agg.projDeploymentsComplete[st.ProjectID] = true
				agg.projStepsComplete[st.ProjectID] = true
				if c.includeDeployments {
					agg.projDirectDeploymentsComplete[st.ProjectID] = true
					agg.projDirectDeploymentRunsComplete[st.ProjectID] = true
				}
			}
		}
		if st.ResourceCount != nil {
			agg.hasOrgResources = true
			agg.orgResourceSum += *st.ResourceCount
			if st.ProjectID != "" {
				agg.projHasResources[st.ProjectID] = true
				agg.projResourceSum[st.ProjectID] += *st.ResourceCount
			}
		}

		if c.includeDeployments {
			if err := c.collectDirectDeploymentsForStack(
				ctx,
				client,
				st,
				agg,
				seenDirectDeployments,
				seenDirectRuns,
				markDirectDeploymentsUnreadable,
				markDirectDeploymentRunsUnreadable,
			); err != nil {
				return nil, err
			}
		}

		cfgIDs, readable, err := c.fetchStackConfigurationIDs(ctx, client, st.ID, seenConfigs)
		if err != nil {
			return nil, err
		}
		if !readable {
			markDeploymentUnreadable(st.ProjectID)
			continue
		}

		for _, cfgID := range cfgIDs {
			groupIDs, grpReadable, err := c.fetchDeploymentGroupIDs(ctx, client, cfgID, seenGroups)
			if err != nil {
				return nil, err
			}
			if !grpReadable {
				markDeploymentUnreadable(st.ProjectID)
				continue
			}

			for _, grpID := range groupIDs {
				runs, runsReadable, err := c.fetchDeploymentRuns(ctx, client, grpID, seenRuns)
				if err != nil {
					return nil, err
				}
				if !runsReadable {
					markDeploymentUnreadable(st.ProjectID)
					continue
				}

				for _, run := range runs {
					agg.totalDeployments++
					dk := deployKey{status: run.status, outcome: run.outcome}
					agg.deployCounts[dk]++
					if !run.activityAt.IsZero() && (agg.latestDeployAt.IsZero() || run.activityAt.After(agg.latestDeployAt)) {
						agg.latestDeployAt = run.activityAt
					}
					if st.ProjectID != "" {
						pdk := projDeployKey{projectID: st.ProjectID, status: run.status, outcome: run.outcome}
						agg.projDeployCounts[pdk]++
						if !run.activityAt.IsZero() {
							prev := agg.projLatestDeployAt[st.ProjectID]
							if prev.IsZero() || run.activityAt.After(prev) {
								agg.projLatestDeployAt[st.ProjectID] = run.activityAt
							}
						}
					}

					steps, cached := previousSteps[run.id]
					if !run.terminal || !cached || steps.status != run.status || !steps.activityAt.Equal(run.activityAt) {
						failed, stepsReadable, err := c.fetchFailedStepCount(ctx, client, run.id)
						if err != nil {
							return nil, err
						}
						if !stepsReadable {
							markStepsUnreadable(st.ProjectID)
							continue
						}
						steps = terminalStepCount{status: run.status, activityAt: run.activityAt, failed: failed}
					}
					if run.terminal {
						agg.terminalSteps[run.id] = steps
					}
					agg.failedSteps += steps.failed
					if st.ProjectID != "" {
						agg.projFailedSteps[st.ProjectID] += steps.failed
					}
				}
			}
		}
	}

	return agg, nil
}

func (c *Collector) fetchStackConfigurationIDs(
	ctx context.Context,
	client *transport.Client,
	stackID string,
	seen map[string]struct{},
) ([]string, bool, error) {
	escapedID, err := transport.EscapePathSegment(stackID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack ID %q", stackID),
		}
	}

	var ids []string
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stacks/"+escapedID+"/stack-configurations",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackConfigurationAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack configuration %q attributes", item.ID),
					}
				}
				ids = append(ids, item.ID)
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("fetch stack configurations for %q: %w", stackID, err)
	}
	return ids, true, nil
}

func (c *Collector) fetchDeploymentGroupIDs(
	ctx context.Context,
	client *transport.Client,
	cfgID string,
	seen map[string]struct{},
) ([]string, bool, error) {
	escapedID, err := transport.EscapePathSegment(cfgID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack configuration ID %q", cfgID),
		}
	}

	var ids []string
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stack-configurations/"+escapedID+"/stack-deployment-groups",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackDeploymentGroupAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack deployment group %q attributes", item.ID),
					}
				}
				ids = append(ids, item.ID)
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("fetch stack deployment groups for %q: %w", cfgID, err)
	}
	return ids, true, nil
}

type deploymentRunSummary struct {
	id         string
	status     string
	outcome    string
	activityAt time.Time
	terminal   bool
}

func (c *Collector) fetchDeploymentRuns(
	ctx context.Context,
	client *transport.Client,
	groupID string,
	seen map[string]struct{},
) ([]deploymentRunSummary, bool, error) {
	escapedID, err := transport.EscapePathSegment(groupID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack deployment group ID %q", groupID),
		}
	}

	var runs []deploymentRunSummary
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stack-deployment-groups/"+escapedID+"/stack-deployment-runs",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackDeploymentRunAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack deployment run %q attributes", item.ID),
					}
				}
				status := c.normalizeDeploymentStatus(attrs.Status)
				outcome := c.normalizeDeploymentOutcome(status)
				runs = append(runs, deploymentRunSummary{
					id:         item.ID,
					status:     status,
					outcome:    outcome,
					activityAt: latestDeploymentRunTimestamp(attrs),
					terminal:   isTerminalDeploymentRun(attrs.Status),
				})
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("fetch stack deployment runs for %q: %w", groupID, err)
	}
	return runs, true, nil
}

func (c *Collector) fetchFailedStepCount(
	ctx context.Context,
	client *transport.Client,
	runID string,
) (int, bool, error) {
	escapedID, err := transport.EscapePathSegment(runID)
	if err != nil {
		return 0, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack deployment run ID %q", runID),
		}
	}

	// A step belongs to one run; deduplicate its paginated list independently
	// so a cached run can contribute just its count.
	seen := make(map[string]struct{})
	failed := 0
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stack-deployment-runs/"+escapedID+"/stack-deployment-steps",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackDeploymentStepAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack deployment step %q attributes", item.ID),
					}
				}
				if isFailedStepStatus(attrs.Status) {
					failed++
				}
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("fetch stack deployment steps for %q: %w", runID, err)
	}
	return failed, true, nil
}

func (c *Collector) collectDirectDeploymentsForStack(
	ctx context.Context,
	client *transport.Client,
	st stackRecord,
	agg *deploymentAggregation,
	seenDeployments map[string]struct{},
	seenRuns map[string]struct{},
	markDeploymentsUnreadable func(string),
	markRunsUnreadable func(string),
) error {
	deploymentParams, readable, err := c.fetchStackDeployments(ctx, client, st.ID, seenDeployments)
	if err != nil {
		return err
	}
	if !readable {
		markDeploymentsUnreadable(st.ProjectID)
		return nil
	}

	agg.directDeploymentCount += len(deploymentParams)
	if st.ProjectID != "" {
		agg.projDirectDeploymentCounts[st.ProjectID] += len(deploymentParams)
	}

	for _, depParam := range deploymentParams {
		runs, runsReadable, err := c.fetchDirectDeploymentRuns(ctx, client, st.ID, depParam, seenRuns)
		if err != nil {
			return err
		}
		if !runsReadable {
			markRunsUnreadable(st.ProjectID)
			continue
		}
		for _, run := range runs {
			agg.totalDirectRuns++
			agg.directRunCounts[run.status]++
			pending := isPendingApprovalStatus(run.status)
			if pending {
				agg.pendingApprovalCount++
			}
			if st.ProjectID != "" {
				agg.projTotalDirectRuns[st.ProjectID]++
				agg.projDirectRunCounts[projStatusKey{projectID: st.ProjectID, status: run.status}]++
				if pending {
					agg.projPendingApprovalCounts[st.ProjectID]++
				}
			}
		}
	}
	return nil
}

func (c *Collector) fetchStackDeployments(
	ctx context.Context,
	client *transport.Client,
	stackID string,
	seen map[string]struct{},
) ([]string, bool, error) {
	escapedStackID, err := transport.EscapePathSegment(stackID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack ID %q", stackID),
		}
	}

	var deployments []string
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stacks/"+escapedStackID+"/stack-deployments",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackDeploymentAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack deployment %q attributes", item.ID),
					}
				}
				depParam := strings.TrimSpace(attrs.Name)
				if depParam == "" {
					depParam = item.ID
				}
				deployments = append(deployments, depParam)
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return nil, false, nil
		}
		return nil, false, redactTransportError(fmt.Sprintf("fetch stack deployments for %q", stackID), err)
	}
	return deployments, true, nil
}

func (c *Collector) fetchDirectDeploymentRuns(
	ctx context.Context,
	client *transport.Client,
	stackID string,
	deployment string,
	seen map[string]struct{},
) ([]deploymentRunSummary, bool, error) {
	escapedStackID, err := transport.EscapePathSegment(stackID)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack ID %q", stackID),
		}
	}
	escapedDeployment, err := transport.EscapePathSegment(deployment)
	if err != nil {
		// Never include deployment name in error text.
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid stack deployment identifier on stack %q", stackID),
		}
	}

	var runs []deploymentRunSummary
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/stacks/"+escapedStackID+"/stack-deployments/"+escapedDeployment+"/stack-deployment-runs",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs stackDeploymentRunAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode stack deployment run %q attributes", item.ID),
					}
				}
				status := c.normalizeDeploymentStatus(attrs.Status)
				outcome := c.normalizeDeploymentOutcome(status)
				runs = append(runs, deploymentRunSummary{
					id:         item.ID,
					status:     status,
					outcome:    outcome,
					activityAt: latestDeploymentRunTimestamp(attrs),
				})
			}
			return nil
		},
		transport.FirstPageOptions(c.pageSize)...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			return nil, false, nil
		}
		// Never include deployment name or upstream error text in returned errors.
		return nil, false, redactTransportError(fmt.Sprintf("fetch stack deployment runs for stack %q", stackID), err)
	}
	return runs, true, nil
}

func (c *Collector) buildObservations(
	orgID string,
	stacksList []stackRecord,
	agg *deploymentAggregation,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	var obs []telemetry.Observation
	appendValidated := func(o telemetry.Observation) error {
		o = o.WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(o); err != nil {
			return err
		}
		obs = append(obs, o)
		return nil
	}

	// 1. Stack counts (org + project rollups).
	if err := appendValidated(telemetry.NewGauge(
		MetricStackCount,
		telemetry.ScopeOrganization,
		orgID,
		float64(len(stacksList)),
	)); err != nil {
		return nil, fmt.Errorf("stacks: build stack count: %w", err)
	}
	for _, projID := range sortedMapKeys(agg.projCounts) {
		if err := appendValidated(telemetry.NewGauge(
			MetricStackCount,
			telemetry.ScopeProject,
			orgID,
			float64(agg.projCounts[projID]),
		).WithProject(projID)); err != nil {
			return nil, fmt.Errorf("stacks: build project stack count: %w", err)
		}
	}

	// 2. Available stack resource totals (explicit 0 only for supported empty org;
	// omit null/unknown totals).
	if len(stacksList) == 0 {
		if err := appendValidated(telemetry.NewGauge(
			MetricStackResourceCount,
			telemetry.ScopeOrganization,
			orgID,
			0,
		)); err != nil {
			return nil, fmt.Errorf("stacks: build empty resource count: %w", err)
		}
	} else {
		if agg.hasOrgResources {
			if err := appendValidated(telemetry.NewGauge(
				MetricStackResourceCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(agg.orgResourceSum),
			)); err != nil {
				return nil, fmt.Errorf("stacks: build org resource count: %w", err)
			}
		}
		for _, projID := range sortedMapKeys(agg.projHasResources) {
			if !agg.projHasResources[projID] {
				continue
			}
			if err := appendValidated(telemetry.NewGauge(
				MetricStackResourceCount,
				telemetry.ScopeProject,
				orgID,
				float64(agg.projResourceSum[projID]),
			).WithProject(projID)); err != nil {
				return nil, fmt.Errorf("stacks: build project resource count: %w", err)
			}
		}
	}

	// 3. Deployment counts and latest deployment age (emitted per scope only
	// when all deployment sub-resources in that scope were readable).
	if agg.orgDeploymentsComplete {
		if agg.totalDeployments == 0 {
			if err := appendValidated(telemetry.NewGauge(
				MetricStackDeploymentCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: telemetry.AttrOutcome, Value: telemetry.ValueUnknown},
			)); err != nil {
				return nil, fmt.Errorf("stacks: build empty deployment count: %w", err)
			}
		} else {
			dKeys := make([]deployKey, 0, len(agg.deployCounts))
			for k := range agg.deployCounts {
				dKeys = append(dKeys, k)
			}
			slices.SortFunc(dKeys, func(a, b deployKey) int {
				if c := cmp.Compare(a.status, b.status); c != 0 {
					return c
				}
				return cmp.Compare(a.outcome, b.outcome)
			})
			for _, k := range dKeys {
				if err := appendValidated(telemetry.NewGauge(
					MetricStackDeploymentCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(agg.deployCounts[k]),
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: k.status},
					telemetry.Attribute{Key: telemetry.AttrOutcome, Value: k.outcome},
				)); err != nil {
					return nil, fmt.Errorf("stacks: build org deployment count: %w", err)
				}
			}
		}

		if !agg.latestDeployAt.IsZero() {
			age := max(0.0, collectedAt.Sub(agg.latestDeployAt).Seconds())
			if err := appendValidated(telemetry.NewGauge(
				MetricStackDeploymentLatestAge,
				telemetry.ScopeOrganization,
				orgID,
				age,
			)); err != nil {
				return nil, fmt.Errorf("stacks: build org latest deployment age: %w", err)
			}
		}
	}

	pdKeys := make([]projDeployKey, 0, len(agg.projDeployCounts))
	for k := range agg.projDeployCounts {
		if !agg.projDeploymentsComplete[k.projectID] {
			continue
		}
		pdKeys = append(pdKeys, k)
	}
	slices.SortFunc(pdKeys, func(a, b projDeployKey) int {
		if c := cmp.Compare(a.projectID, b.projectID); c != 0 {
			return c
		}
		if c := cmp.Compare(a.status, b.status); c != 0 {
			return c
		}
		return cmp.Compare(a.outcome, b.outcome)
	})
	for _, k := range pdKeys {
		if err := appendValidated(telemetry.NewGauge(
			MetricStackDeploymentCount,
			telemetry.ScopeProject,
			orgID,
			float64(agg.projDeployCounts[k]),
			telemetry.Attribute{Key: telemetry.AttrStatus, Value: k.status},
			telemetry.Attribute{Key: telemetry.AttrOutcome, Value: k.outcome},
		).WithProject(k.projectID)); err != nil {
			return nil, fmt.Errorf("stacks: build project deployment count: %w", err)
		}
	}

	for _, projID := range sortedMapKeys(agg.projLatestDeployAt) {
		if !agg.projDeploymentsComplete[projID] {
			continue
		}
		ts := agg.projLatestDeployAt[projID]
		if ts.IsZero() {
			continue
		}
		age := max(0.0, collectedAt.Sub(ts).Seconds())
		if err := appendValidated(telemetry.NewGauge(
			MetricStackDeploymentLatestAge,
			telemetry.ScopeProject,
			orgID,
			age,
		).WithProject(projID)); err != nil {
			return nil, fmt.Errorf("stacks: build project latest deployment age: %w", err)
		}
	}

	// 4. Failed deployment step counts (emitted per scope only when all
	// deployment sub-resources and step lists in that scope were readable).
	if agg.orgStepsComplete {
		if err := appendValidated(telemetry.NewGauge(
			MetricStackFailedStepCount,
			telemetry.ScopeOrganization,
			orgID,
			float64(agg.failedSteps),
		)); err != nil {
			return nil, fmt.Errorf("stacks: build org failed step count: %w", err)
		}
	}
	for _, projID := range sortedMapKeys(agg.projStepsComplete) {
		if !agg.projStepsComplete[projID] {
			continue
		}
		if err := appendValidated(telemetry.NewGauge(
			MetricStackFailedStepCount,
			telemetry.ScopeProject,
			orgID,
			float64(agg.projFailedSteps[projID]),
		).WithProject(projID)); err != nil {
			return nil, fmt.Errorf("stacks: build project failed step count: %w", err)
		}
	}

	// 5. Opt-in direct stack deployments, deployment runs by status, and pending approvals.
	if c.includeDeployments {
		if agg.orgDirectDeploymentsComplete {
			if err := appendValidated(telemetry.NewGauge(
				MetricStackDeploymentsCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(agg.directDeploymentCount),
			)); err != nil {
				return nil, fmt.Errorf("stacks: build org deployments count: %w", err)
			}
		}
		for _, projID := range sortedMapKeys(agg.projDirectDeploymentsComplete) {
			if !agg.projDirectDeploymentsComplete[projID] {
				continue
			}
			if err := appendValidated(telemetry.NewGauge(
				MetricStackDeploymentsCount,
				telemetry.ScopeProject,
				orgID,
				float64(agg.projDirectDeploymentCounts[projID]),
			).WithProject(projID)); err != nil {
				return nil, fmt.Errorf("stacks: build project deployments count: %w", err)
			}
		}

		if agg.orgDirectDeploymentRunsComplete {
			if agg.totalDirectRuns == 0 {
				if err := appendValidated(telemetry.NewGauge(
					MetricStackDeploymentRunCount,
					telemetry.ScopeOrganization,
					orgID,
					0,
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown},
				)); err != nil {
					return nil, fmt.Errorf("stacks: build empty org deployment run count: %w", err)
				}
			} else {
				for _, status := range sortedMapKeys(agg.directRunCounts) {
					if err := appendValidated(telemetry.NewGauge(
						MetricStackDeploymentRunCount,
						telemetry.ScopeOrganization,
						orgID,
						float64(agg.directRunCounts[status]),
						telemetry.Attribute{Key: telemetry.AttrStatus, Value: status},
					)); err != nil {
						return nil, fmt.Errorf("stacks: build org deployment run count: %w", err)
					}
				}
			}

			if err := appendValidated(telemetry.NewGauge(
				MetricStackPendingApprovalCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(agg.pendingApprovalCount),
			)); err != nil {
				return nil, fmt.Errorf("stacks: build org pending approval count: %w", err)
			}
		}

		projRunKeys := make([]projStatusKey, 0, len(agg.projDirectRunCounts))
		for k := range agg.projDirectRunCounts {
			if !agg.projDirectDeploymentRunsComplete[k.projectID] {
				continue
			}
			projRunKeys = append(projRunKeys, k)
		}
		slices.SortFunc(projRunKeys, func(a, b projStatusKey) int {
			if c := cmp.Compare(a.projectID, b.projectID); c != 0 {
				return c
			}
			return cmp.Compare(a.status, b.status)
		})
		for _, k := range projRunKeys {
			if err := appendValidated(telemetry.NewGauge(
				MetricStackDeploymentRunCount,
				telemetry.ScopeProject,
				orgID,
				float64(agg.projDirectRunCounts[k]),
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: k.status},
			).WithProject(k.projectID)); err != nil {
				return nil, fmt.Errorf("stacks: build project deployment run count: %w", err)
			}
		}

		for _, projID := range sortedMapKeys(agg.projDirectDeploymentRunsComplete) {
			if !agg.projDirectDeploymentRunsComplete[projID] {
				continue
			}
			if agg.projTotalDirectRuns[projID] == 0 {
				if err := appendValidated(telemetry.NewGauge(
					MetricStackDeploymentRunCount,
					telemetry.ScopeProject,
					orgID,
					0,
					telemetry.Attribute{Key: telemetry.AttrStatus, Value: telemetry.ValueUnknown},
				).WithProject(projID)); err != nil {
					return nil, fmt.Errorf("stacks: build empty project deployment run count: %w", err)
				}
			}
			if err := appendValidated(telemetry.NewGauge(
				MetricStackPendingApprovalCount,
				telemetry.ScopeProject,
				orgID,
				float64(agg.projPendingApprovalCounts[projID]),
			).WithProject(projID)); err != nil {
				return nil, fmt.Errorf("stacks: build project pending approval count: %w", err)
			}
		}
	}

	return obs, nil
}

func (c *Collector) normalizeDeploymentStatus(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "cancelled":
		norm = "canceled"
	case "completed", "applied":
		norm = "succeeded"
	case "errored":
		norm = "failed"
	case "pending_approval", "awaiting_approval", "awaiting_operator":
		norm = "pending_operator"
	}
	return c.statusSpec.Normalize(norm)
}

func (c *Collector) normalizeDeploymentOutcome(normalizedStatus string) string {
	switch normalizedStatus {
	case "succeeded":
		return c.outcomeSpec.Normalize("succeeded")
	case "failed":
		return c.outcomeSpec.Normalize("failed")
	case "canceled":
		return c.outcomeSpec.Normalize("canceled")
	case "abandoned":
		return c.outcomeSpec.Normalize("abandoned")
	case "pending",
		"pending_operator",
		"pre_deploying",
		"pre_deploying_pending_operator",
		"acquiring_lock",
		"pending_capacity",
		"deploying",
		"deploying_pending_operator":
		return c.outcomeSpec.Normalize("in_progress")
	default:
		return telemetry.ValueUnknown
	}
}

func isTerminalDeploymentRun(status string) bool {
	// Use API run states, not aliases used for metric labels. Reruns are
	// discovered in the group's run list; only a finished run's steps are cached.
	switch status {
	case "succeeded", "failed", "canceled", "abandoned":
		return true
	default:
		return false
	}
}

func isPendingApprovalStatus(normalizedStatus string) bool {
	switch normalizedStatus {
	case "pending_operator", "pre_deploying_pending_operator", "deploying_pending_operator":
		return true
	default:
		return false
	}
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

func isFailedStepStatus(raw string) bool {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	return norm == "failed" || norm == "errored"
}

func latestDeploymentRunTimestamp(attrs stackDeploymentRunAttributes) time.Time {
	candidates := []*time.Time{
		attrs.SucceededAt,
		attrs.FailedAt,
		attrs.CanceledAt,
		attrs.AbandonedAt,
		attrs.DeployingPendingOperatorAt,
		attrs.DeployingAt,
		attrs.AcquiringLockAt,
		attrs.PreDeployingPendingOperatorAt,
		attrs.PreDeployingAt,
		attrs.PendingCapacityAt,
		attrs.UpdatedAt,
		attrs.CreatedAt,
	}
	var latest time.Time
	for _, ptr := range candidates {
		if ptr == nil || ptr.IsZero() {
			continue
		}
		t := ptr.UTC()
		if latest.IsZero() || t.After(latest) {
			latest = t
		}
	}
	return latest
}

func (c *Collector) recordFailure(
	ctx context.Context,
	key snapshot.PartitionKey,
	interval time.Duration,
	recheck time.Duration,
	collectedAt time.Time,
	err error,
) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return
	}
	cov := snapshot.CoverageUnavailable
	if transport.IsDeniedOrHidden(err) {
		cov = snapshot.CoverageDenied
	} else if transport.IsAbsent(err) {
		// The job is suspended until the next capability recheck, so with no
		// retained gauges the unavailable answer stays valid for that long
		// instead of ageing into stale. After a good scan the scan interval
		// keeps governing expiry, so old gauges still go after three intervals.
		c.mu.RLock()
		_, retained := c.published[key]
		c.mu.RUnlock()
		if !retained {
			interval = max(interval, recheck)
		}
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

func (c *Collector) ensureOrgStateLocked(effectiveName string) *orgRuntimeState {
	st := c.orgState[effectiveName]
	if st == nil {
		st = &orgRuntimeState{}
		c.orgState[effectiveName] = st
	}
	return st
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
