package subscription

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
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

// SurfaceStatus describes the runtime availability of a subscription or
// feature-set sub-surface.
type SurfaceStatus string

const (
	SurfaceAvailable   SurfaceStatus = "available"
	SurfaceDenied      SurfaceStatus = "denied"
	SurfaceUnavailable SurfaceStatus = "unavailable"
)

// Config configures a subscription Collector.
type Config struct {
	// Writer receives published subscription gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Inventory optionally supplies cached organization IDs for cross-checking
	// and fallback when organization metadata is temporarily inaccessible.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations. When nil, a default
	// catalogue extended with ExtraInstruments() is used.
	Catalogue *telemetry.Catalogue
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval = 1h).
	Interval time.Duration
	// CapabilityRecheckInterval controls denied-read suspension on the scheduled
	// Job (defaults to scheduler.DefaultCapabilityRecheckInterval = 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated feature-sets queries.
	PageSize int
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
}

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
}

// WithJobInterval overrides the polling interval for the subscription job.
func WithJobInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.interval = d
		}
	}
}

// WithJobTimeout configures a per-run timeout on the scheduled job.
func WithJobTimeout(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.timeout = d
		}
	}
}

// WithJobMaxJitter overrides initial startup jitter on the scheduled job
// (pass scheduler.NoJitter to start immediately).
func WithJobMaxJitter(d time.Duration) JobOption {
	return func(o *jobOptions) {
		o.maxJitter = d
	}
}

// WithJobCapabilityRecheckInterval overrides the denied-read suspension interval.
func WithJobCapabilityRecheckInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.capabilityRecheckInterval = d
		}
	}
}

// OrgSubscriptionSummary is the immutable, privacy-safe summary returned by
// Collect and CollectAt. It contains only allowlisted non-billing ceilings,
// feature entitlement booleans, and lifecycle/expiry state.
type OrgSubscriptionSummary struct {
	OrganizationName       string
	OrganizationID         string
	Host                   string
	CollectedAt            time.Time
	Coverage               snapshot.Coverage
	FeatureSetsStatus      SurfaceStatus
	SubscriptionStatus     SurfaceStatus
	HasCurrentFeatureSet   bool
	HasSubscription        bool
	SubscriptionState      string
	SubscriptionActive     *bool
	SubscriptionEndAt      *time.Time
	ExpiryRemainingSeconds *float64
	Ceilings               map[string]float64
	Features               map[string]bool
}

// Clone returns an independent deep copy of s.
func (s OrgSubscriptionSummary) Clone() OrgSubscriptionSummary {
	out := s
	if s.SubscriptionActive != nil {
		v := *s.SubscriptionActive
		out.SubscriptionActive = &v
	}
	if s.SubscriptionEndAt != nil {
		v := *s.SubscriptionEndAt
		out.SubscriptionEndAt = &v
	}
	if s.ExpiryRemainingSeconds != nil {
		v := *s.ExpiryRemainingSeconds
		out.ExpiryRemainingSeconds = &v
	}
	if s.Ceilings != nil {
		out.Ceilings = maps.Clone(s.Ceilings)
	}
	if s.Features != nil {
		out.Features = maps.Clone(s.Features)
	}
	return out
}

type orgRuntimeState struct {
	resolvedOrgID string
}

// Collector polls organization subscription ceilings and feature-set
// entitlements using read-only GET requests and publishes bounded
// organization-scoped gauges to snapshot.Writer.
type Collector struct {
	writer                    snapshot.Writer
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	clock                     func() time.Time

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated subscription Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("subscription: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		cat = defaultSubscriptionCatalogue
	}
	for _, inst := range ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			return nil, fmt.Errorf("subscription: instrument %q missing from catalogue (register ExtraInstruments via ExtendCatalogue)", inst.Name)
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
		return nil, fmt.Errorf("subscription: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	return &Collector{
		writer:                    cfg.Writer,
		inventory:                 cfg.Inventory,
		catalogue:                 cat,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

// Collect performs a subscription and feature-set scan for org using the
// collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgSubscriptionSummary, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a subscription and feature-set scan for org at collectedAt
// using the supplied polling interval.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgSubscriptionSummary, error) {
	if client == nil {
		return OrgSubscriptionSummary{}, fmt.Errorf("subscription: transport client must not be nil")
	}
	if strings.TrimSpace(org.Name) == "" {
		return OrgSubscriptionSummary{}, fmt.Errorf("subscription: organization name must not be empty")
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

	orgMeta, err := c.fetchOrganizationMeta(ctx, org, client)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, safeErr)
		}
		return OrgSubscriptionSummary{}, safeErr
	}

	orgID := orgMeta.orgID
	c.rememberOrgID(effectiveName, orgID)

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      CollectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	fsRes, err := c.fetchFeatureSets(ctx, org.Name, client)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return OrgSubscriptionSummary{}, safeErr
	}

	subRes, err := c.fetchSubscription(ctx, orgMeta, client, collectedAt)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return OrgSubscriptionSummary{}, safeErr
	}

	// When both surfaces are denied (or feature-sets is denied and no subscription
	// relationship exists), record a partition failure so coverage becomes denied
	// without fabricating healthy/empty observations.
	if fsRes.status == SurfaceDenied && (subRes.status == SurfaceDenied || !subRes.hasSubscription) {
		deniedErr := sanitizeUpstreamError(fsRes.err)
		if deniedErr == nil {
			deniedErr = &transport.Error{
				Class:     transport.ClassDenied,
				AuthScope: transport.AuthScopeAPI,
				Message:   "upstream access denied",
			}
		}
		c.recordFailure(ctx, partKey, interval, collectedAt, deniedErr)
		return OrgSubscriptionSummary{}, deniedErr
	}

	ceilings := make(map[string]float64)
	maps.Copy(ceilings, fsRes.ceilings)
	maps.Copy(ceilings, subRes.ceilings)

	features := maps.Clone(fsRes.features)

	coverage := snapshot.CoverageHealthy
	if fsRes.status == SurfaceDenied || subRes.status == SurfaceDenied {
		coverage = snapshot.CoveragePartial
	}

	observations, err := c.buildObservations(orgID, ceilings, features, subRes, collectedAt)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return OrgSubscriptionSummary{}, safeErr
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgSubscriptionSummary{}, fmt.Errorf("subscription: publish snapshot for %q: %w", effectiveName, err)
	}

	out := OrgSubscriptionSummary{
		OrganizationName:       org.Name,
		OrganizationID:         orgID,
		Host:                   host,
		CollectedAt:            collectedAt,
		Coverage:               coverage,
		FeatureSetsStatus:      fsRes.status,
		SubscriptionStatus:     subRes.status,
		HasCurrentFeatureSet:   fsRes.hasCurrent,
		HasSubscription:        subRes.hasSubscription,
		SubscriptionState:      subRes.state,
		SubscriptionActive:     subRes.isActive,
		SubscriptionEndAt:      subRes.endAt,
		ExpiryRemainingSeconds: subRes.remainingSeconds,
		Ceilings:               ceilings,
		Features:               features,
	}
	return out.Clone(), nil
}

// Job returns a ClassStandard scheduler.Job ready to register on scheduler.Scheduler.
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
			Collector:      CollectorName,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     scheduler.ClassStandard,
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

type organizationMeta struct {
	orgID          string
	subscriptionID string
	orgReadDenied  bool
	orgReadErr     error
}

type organizationAttrs struct {
	ExternalID string `json:"external-id"`
}

func (c *Collector) fetchOrganizationMeta(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (organizationMeta, error) {
	var cachedOrgID string
	if c.inventory != nil {
		invSnap, ok := c.inventory.Snapshot(org.EffectiveName())
		if !ok && org.Name != org.EffectiveName() {
			invSnap, ok = c.inventory.Snapshot(org.Name)
		}
		if ok && invSnap.OrganizationID != "" {
			if org.ID != "" && org.ID != invSnap.OrganizationID {
				return organizationMeta{}, &transport.Error{
					Class:   transport.ClassMalformed,
					Message: "configured organization id does not match inventory snapshot id",
				}
			}
			cachedOrgID = invSnap.OrganizationID
		}
	}
	if cachedOrgID == "" && org.ID != "" {
		cachedOrgID = org.ID
	}

	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return organizationMeta{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/organizations/"+escapedOrg,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) && cachedOrgID != "" {
			return organizationMeta{
				orgID:         cachedOrgID,
				orgReadDenied: true,
				orgReadErr:    err,
			}, nil
		}
		return organizationMeta{}, err
	}

	var attrs organizationAttrs
	if decErr := res.Data.DecodeAttributes(&attrs); decErr != nil {
		return organizationMeta{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "decode organization attributes",
		}
	}

	resolvedID := attrs.ExternalID
	if resolvedID == "" {
		resolvedID = res.Data.ID
	}
	if resolvedID == "" {
		return organizationMeta{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "organization response missing immutable id",
		}
	}
	if org.ID != "" && org.ID != resolvedID {
		return organizationMeta{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "configured organization id does not match upstream organization id",
		}
	}
	if cachedOrgID != "" && cachedOrgID != resolvedID {
		return organizationMeta{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "inventory organization id does not match upstream organization id",
		}
	}

	subID, _ := res.Data.RelationshipID("subscription")
	return organizationMeta{
		orgID:          resolvedID,
		subscriptionID: subID,
	}, nil
}

// featureSetAttrs strictly allowlists non-billing ceiling and entitlement
// fields from /api/v2/organizations/{organization_name}/feature-sets.
type featureSetAttrs struct {
	DefaultAgentsCeiling  *float64 `json:"default-agents-ceiling"`
	DefaultRunsCeiling    *float64 `json:"default-runs-ceiling"`
	PolicyLimit           *float64 `json:"policy-limit"`
	PolicySetLimit        *float64 `json:"policy-set-limit"`
	RunTaskLimit          *float64 `json:"run-task-limit"`
	UserLimit             *float64 `json:"user-limit"`
	IsCurrent             *bool    `json:"is-current"`
	IsFreeTier            *bool    `json:"is-free-tier"`
	IsManagedResourcePlan *bool    `json:"is-managed-resource-plan"`
	Assessments           *bool    `json:"assessments"`
	AuditLogging          *bool    `json:"audit-logging"`
	CostEstimation        *bool    `json:"cost-estimation"`
	HYOK                  *bool    `json:"hyok"`
	PolicyEnforcement     *bool    `json:"policy-enforcement"`
	RecoverableItems      *bool    `json:"recoverable-items"`
	RunTasks              *bool    `json:"run-tasks"`
	Sentinel              *bool    `json:"sentinel"`
	SSO                   *bool    `json:"sso"`
	Stacks                *bool    `json:"stacks"`
	Teams                 *bool    `json:"teams"`
}

type featureSetsResult struct {
	status     SurfaceStatus
	hasCurrent bool
	ceilings   map[string]float64
	features   map[string]bool
	err        error
}

func (c *Collector) fetchFeatureSets(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (featureSetsResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return featureSetsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	var current *featureSetAttrs
	var fallback *featureSetAttrs
	var totalItems int

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/feature-sets",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				totalItems++
				var attrs featureSetAttrs
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: "decode feature-set attributes",
					}
				}
				if attrs.IsCurrent != nil && *attrs.IsCurrent {
					if current == nil {
						cp := attrs
						current = &cp
					}
				} else if totalItems == 1 && attrs.IsCurrent == nil {
					cp := attrs
					fallback = &cp
				}
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			return featureSetsResult{
				status: SurfaceDenied,
				err:    err,
			}, nil
		}
		return featureSetsResult{}, err
	}

	selected := current
	if selected == nil && totalItems == 1 && fallback != nil {
		selected = fallback
	}
	if selected == nil {
		return featureSetsResult{
			status:     SurfaceAvailable,
			hasCurrent: false,
		}, nil
	}

	ceilings := make(map[string]float64)
	addFiniteCeiling(ceilings, CeilingDefaultAgents, selected.DefaultAgentsCeiling)
	addFiniteCeiling(ceilings, CeilingDefaultRuns, selected.DefaultRunsCeiling)
	addFiniteCeiling(ceilings, CeilingPolicy, selected.PolicyLimit)
	addFiniteCeiling(ceilings, CeilingPolicySet, selected.PolicySetLimit)
	addFiniteCeiling(ceilings, CeilingRunTask, selected.RunTaskLimit)
	addFiniteCeiling(ceilings, CeilingUser, selected.UserLimit)

	features := make(map[string]bool)
	addBoolFlag(features, FeatureAssessments, selected.Assessments)
	addBoolFlag(features, FeatureAuditLogging, selected.AuditLogging)
	addBoolFlag(features, FeatureCostEstimation, selected.CostEstimation)
	addBoolFlag(features, FeatureHYOK, selected.HYOK)
	addBoolFlag(features, FeaturePolicyEnforcement, selected.PolicyEnforcement)
	addBoolFlag(features, FeatureRecoverableItems, selected.RecoverableItems)
	addBoolFlag(features, FeatureRunTasks, selected.RunTasks)
	addBoolFlag(features, FeatureSentinel, selected.Sentinel)
	addBoolFlag(features, FeatureSSO, selected.SSO)
	addBoolFlag(features, FeatureStacks, selected.Stacks)
	addBoolFlag(features, FeatureTeams, selected.Teams)
	addBoolFlag(features, FeatureFreeTier, selected.IsFreeTier)
	addBoolFlag(features, FeatureManagedResourcePlan, selected.IsManagedResourcePlan)

	return featureSetsResult{
		status:     SurfaceAvailable,
		hasCurrent: true,
		ceilings:   ceilings,
		features:   features,
	}, nil
}

// subscriptionAttrs strictly allowlists safe non-billing ceiling and lifecycle
// fields from /api/v2/subscriptions/{id}.
type subscriptionAttrs struct {
	AgentsCeiling                 *float64 `json:"agents-ceiling"`
	RunsCeiling                   *float64 `json:"runs-ceiling"`
	ContractManagedResourcesLimit *float64 `json:"contract-managed-resources-limit"`
	RUMAlertThreshold             *float64 `json:"rum-alert-threshold"`
	ContractApplyLimit            *float64 `json:"contract-apply-limit"`
	ContractUserLimit             *float64 `json:"contract-user-limit"`
	IsActive                      *bool    `json:"is-active"`
	EndAt                         *string  `json:"end-at"`
}

type subscriptionResult struct {
	status           SurfaceStatus
	hasSubscription  bool
	state            string
	isActive         *bool
	endAt            *time.Time
	remainingSeconds *float64
	ceilings         map[string]float64
}

func (c *Collector) fetchSubscription(
	ctx context.Context,
	orgMeta organizationMeta,
	client *transport.Client,
	collectedAt time.Time,
) (subscriptionResult, error) {
	if orgMeta.orgReadDenied {
		return subscriptionResult{
			status: SurfaceDenied,
			state:  StatusDenied,
		}, nil
	}
	if strings.TrimSpace(orgMeta.subscriptionID) == "" {
		return subscriptionResult{
			status:          SurfaceUnavailable,
			hasSubscription: false,
			state:           StatusUnavailable,
		}, nil
	}

	escapedSubID, err := transport.EscapePathSegment(orgMeta.subscriptionID)
	if err != nil {
		return subscriptionResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid subscription relationship id",
		}
	}

	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/subscriptions/"+escapedSubID,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			return subscriptionResult{
				status:          SurfaceDenied,
				hasSubscription: true,
				state:           StatusDenied,
			}, nil
		}
		return subscriptionResult{}, err
	}

	var attrs subscriptionAttrs
	if decErr := res.Data.DecodeAttributes(&attrs); decErr != nil {
		return subscriptionResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "decode subscription attributes",
		}
	}

	ceilings := make(map[string]float64)
	addFiniteCeiling(ceilings, CeilingAgents, attrs.AgentsCeiling)
	addFiniteCeiling(ceilings, CeilingRuns, attrs.RunsCeiling)
	addFiniteCeiling(ceilings, CeilingContractManagedResources, attrs.ContractManagedResourcesLimit)
	addFiniteCeiling(ceilings, CeilingRUMAlertThreshold, attrs.RUMAlertThreshold)
	addFiniteCeiling(ceilings, CeilingContractApply, attrs.ContractApplyLimit)
	addFiniteCeiling(ceilings, CeilingContractUser, attrs.ContractUserLimit)

	var parsedEndAt *time.Time
	var remainingSecs *float64
	if attrs.EndAt != nil {
		trimmed := strings.TrimSpace(*attrs.EndAt)
		if trimmed != "" {
			ts, parseErr := time.Parse(time.RFC3339Nano, trimmed)
			if parseErr != nil {
				return subscriptionResult{}, &transport.Error{
					Class:   transport.ClassMalformed,
					Message: "decode subscription end-at timestamp",
				}
			}
			utcTS := ts.UTC()
			parsedEndAt = &utcTS
			rem := max(utcTS.Sub(collectedAt).Seconds(), 0)
			remainingSecs = &rem
		}
	}

	state := classifySubscriptionState(attrs.IsActive, parsedEndAt, collectedAt)
	var activeCopy *bool
	if attrs.IsActive != nil {
		v := *attrs.IsActive
		activeCopy = &v
	}

	return subscriptionResult{
		status:           SurfaceAvailable,
		hasSubscription:  true,
		state:            state,
		isActive:         activeCopy,
		endAt:            parsedEndAt,
		remainingSeconds: remainingSecs,
		ceilings:         ceilings,
	}, nil
}

func classifySubscriptionState(isActive *bool, endAt *time.Time, collectedAt time.Time) string {
	if endAt != nil && !endAt.After(collectedAt) {
		return StatusExpired
	}
	if isActive != nil {
		if *isActive {
			return StatusActive
		}
		return StatusInactive
	}
	return telemetry.ValueUnknown
}

func addFiniteCeiling(dst map[string]float64, key string, val *float64) {
	if val == nil || math.IsNaN(*val) || math.IsInf(*val, 0) {
		return
	}
	dst[key] = *val
}

func addBoolFlag(dst map[string]bool, key string, val *bool) {
	if val == nil {
		return
	}
	dst[key] = *val
}

func (c *Collector) buildObservations(
	orgID string,
	ceilings map[string]float64,
	features map[string]bool,
	subRes subscriptionResult,
	collectedAt time.Time,
) ([]telemetry.Observation, error) {
	obs := make([]telemetry.Observation, 0, len(ceilings)+len(features)+3)

	ceilingKeys := make([]string, 0, len(ceilings))
	for k := range ceilings {
		ceilingKeys = append(ceilingKeys, k)
	}
	slices.Sort(ceilingKeys)
	for _, k := range ceilingKeys {
		o := telemetry.NewGauge(
			MetricSubscriptionCeiling,
			telemetry.ScopeOrganization,
			orgID,
			ceilings[k],
			telemetry.Attribute{Key: AttrCeiling, Value: k},
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(o); err != nil {
			return nil, fmt.Errorf("subscription: validate ceiling observation %q: %w", k, err)
		}
		obs = append(obs, o)
	}

	featureKeys := make([]string, 0, len(features))
	for k := range features {
		featureKeys = append(featureKeys, k)
	}
	slices.Sort(featureKeys)
	for _, k := range featureKeys {
		val := 0.0
		if features[k] {
			val = 1.0
		}
		o := telemetry.NewGauge(
			MetricSubscriptionFeature,
			telemetry.ScopeOrganization,
			orgID,
			val,
			telemetry.Attribute{Key: AttrFeature, Value: k},
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(o); err != nil {
			return nil, fmt.Errorf("subscription: validate feature observation %q: %w", k, err)
		}
		obs = append(obs, o)
	}

	statusObs := telemetry.NewGauge(
		MetricSubscriptionStatus,
		telemetry.ScopeOrganization,
		orgID,
		1,
		telemetry.Attribute{Key: telemetry.AttrStatus, Value: subRes.state},
	).WithObservedAt(collectedAt)
	if err := c.catalogue.ValidateObservation(statusObs); err != nil {
		return nil, fmt.Errorf("subscription: validate status observation: %w", err)
	}
	obs = append(obs, statusObs)

	if subRes.remainingSeconds != nil {
		remObs := telemetry.NewGauge(
			MetricSubscriptionExpiryRemaining,
			telemetry.ScopeOrganization,
			orgID,
			*subRes.remainingSeconds,
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(remObs); err != nil {
			return nil, fmt.Errorf("subscription: validate expiry remaining observation: %w", err)
		}
		obs = append(obs, remObs)
	}

	if subRes.endAt != nil {
		tsObs := telemetry.NewGauge(
			MetricSubscriptionExpiryTimestamp,
			telemetry.ScopeOrganization,
			orgID,
			float64(subRes.endAt.Unix()),
		).WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(tsObs); err != nil {
			return nil, fmt.Errorf("subscription: validate expiry timestamp observation: %w", err)
		}
		obs = append(obs, tsObs)
	}

	return obs, nil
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
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, safeErrorMessage(err))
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
		Collector:      CollectorName,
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

// sanitizeUpstreamError strips unvetted upstream error body details, billing
// fields, PII, and secret values while preserving *transport.Error class info
// and safe context cancellation/deadline sentinels.
func sanitizeUpstreamError(err error) error {
	if err == nil {
		return nil
	}
	var safeCause error
	switch {
	case errors.Is(err, context.Canceled):
		safeCause = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		safeCause = context.DeadlineExceeded
	}
	var te *transport.Error
	if errors.As(err, &te) {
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
			Message:        safeClassSummary(te.Class, te.StatusCode),
			Cause:          safeCause,
		}
	}
	if safeCause != nil {
		return safeCause
	}
	if cls := transport.ErrorClassOf(err); cls != "" {
		return fmt.Errorf("subscription collection failed (%s)", cls)
	}
	return errors.New("subscription collection failed")
}

func safeClassSummary(class transport.ErrorClass, statusCode int) string {
	switch class {
	case transport.ClassDenied:
		return "upstream access denied"
	case transport.ClassHidden:
		return "upstream resource hidden or inaccessible"
	case transport.ClassAbsent:
		return "upstream resource not found"
	case transport.ClassRateLimited:
		return "upstream rate limit exceeded"
	case transport.ClassTransient:
		if statusCode >= 500 {
			return fmt.Sprintf("upstream server error (status %d)", statusCode)
		}
		return "upstream transient transport error"
	case transport.ClassMalformed:
		return "upstream malformed response"
	case transport.ClassCanceled:
		return "request canceled"
	default:
		return "upstream transport error"
	}
}

func safeErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	return sanitizeUpstreamError(err).Error()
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
