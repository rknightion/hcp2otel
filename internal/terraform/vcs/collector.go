package vcs

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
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

const (
	productName = "terraform"

	// DefaultInterval is the default polling interval for VCS health scans.
	DefaultInterval = 15 * time.Minute

	// DefaultMaxPages caps pagination depth per endpoint per tick to keep request
	// cost low (~1 page/org per surface) and prevent runaway pagination.
	DefaultMaxPages = 10
)

// ErrUnsafeEndpoint is returned before any HTTP call when a path falls outside
// the VCS collector's read-only safe-metadata allowlist.
var ErrUnsafeEndpoint = errors.New("vcs: unsafe or excluded endpoint rejected")

// SurfaceStatus describes the availability of a VCS collector sub-surface.
type SurfaceStatus string

const (
	SurfaceAvailable   SurfaceStatus = "available"
	SurfaceDenied      SurfaceStatus = "denied"
	SurfaceUnavailable SurfaceStatus = "unavailable"
)

// VCSEventBucket aggregates VCS events by bounded level and suggested action.
type VCSEventBucket struct {
	Level           string
	SuggestedAction string
}

// OAuthClientBucket aggregates OAuth clients by bounded provider and org scope.
type OAuthClientBucket struct {
	ServiceProvider    string
	OrganizationScoped string
}

// GitHubAppBucket aggregates GitHub App installations by type and health status.
type GitHubAppBucket struct {
	InstallationType string
	HealthStatus     string
}

// Snapshot summarizes the immutable VCS integration health scan returned by
// Collect / CollectAt using strictly bounded counts without secrets, URLs,
// names, or free-text messages.
type Snapshot struct {
	OrganizationName        string
	OrganizationID          string
	Host                    string
	CollectedAt             time.Time
	Coverage                snapshot.Coverage
	VCSEventsStatus         SurfaceStatus
	OAuthClientsStatus      SurfaceStatus
	GitHubAppsStatus        SurfaceStatus
	VCSEventCounts          map[VCSEventBucket]int
	OAuthClientCounts       map[OAuthClientBucket]int
	OAuthAffectedWorkspaces map[OAuthClientBucket]int
	GitHubAppCounts         map[GitHubAppBucket]int
}

// Clone returns an independent deep copy of s.
func (s Snapshot) Clone() Snapshot {
	out := s
	out.VCSEventCounts = maps.Clone(s.VCSEventCounts)
	out.OAuthClientCounts = maps.Clone(s.OAuthClientCounts)
	out.OAuthAffectedWorkspaces = maps.Clone(s.OAuthAffectedWorkspaces)
	out.GitHubAppCounts = maps.Clone(s.GitHubAppCounts)
	return out
}

// Config configures a VCS health Collector.
type Config struct {
	// Writer receives published VCS gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Inventory optionally supplies cached organization IDs without an extra GET.
	Inventory inventory.Provider
	// Catalogue validates emitted observations. When nil,
	// ExtendCatalogue(telemetry.DefaultCatalogue()) is used.
	Catalogue *telemetry.Catalogue
	// Interval is the target polling interval recorded on snapshot partitions
	// (defaults to DefaultInterval, 15m).
	Interval time.Duration
	// CapabilityRecheckInterval controls denied-read suspension on Job()
	// (defaults to scheduler.DefaultCapabilityRecheckInterval).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated list queries.
	PageSize int
	// MaxPages optionally caps pages walked per endpoint per tick (0 uses DefaultMaxPages).
	MaxPages int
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

// WithJobInterval overrides the polling interval for the VCS job.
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

type orgRuntimeState struct {
	resolvedOrgID string
}

// Collector polls organization VCS events, OAuth clients, and GitHub App
// installations, publishing strictly bounded organization-scoped gauges to a
// snapshot.Writer.
type Collector struct {
	writer                    snapshot.Writer
	inventory                 inventory.Provider
	catalogue                 *telemetry.Catalogue
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	maxPages                  int
	clock                     func() time.Time

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated VCS health Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("vcs: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		var err error
		cat, err = ExtendCatalogue(telemetry.DefaultCatalogue())
		if err != nil {
			return nil, fmt.Errorf("vcs: extend catalogue: %w", err)
		}
	}
	for _, inst := range ExtraInstruments() {
		if _, ok := cat.Lookup(inst.Name); !ok {
			return nil, fmt.Errorf("vcs: instrument %q missing from catalogue (register vcs.ExtraInstruments)", inst.Name)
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
		return nil, fmt.Errorf("vcs: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	if cfg.MaxPages < 0 {
		return nil, fmt.Errorf("vcs: max pages must be non-negative, got %d", cfg.MaxPages)
	}
	maxPages := cfg.MaxPages
	if maxPages == 0 {
		maxPages = DefaultMaxPages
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
		maxPages:                  maxPages,
		clock:                     clk,
		orgState:                  make(map[string]*orgRuntimeState),
	}, nil
}

// Collect performs a complete VCS health scan for org using the collector's
// configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (Snapshot, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a VCS health scan for org at collectedAt using the
// supplied polling interval.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (Snapshot, error) {
	if client == nil {
		return Snapshot{}, fmt.Errorf("vcs: transport client must not be nil")
	}
	if org.Name == "" {
		return Snapshot{}, fmt.Errorf("vcs: organization name must not be empty")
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

	orgID, err := c.resolveOrgID(ctx, org, client)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return Snapshot{}, err
	}
	c.rememberOrgID(effectiveName, orgID)

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      CollectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	eventsResult, err := c.fetchVCSEvents(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	oauthResult, err := c.fetchOAuthClients(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	ghResult, err := c.fetchGitHubAppInstallations(ctx, org.Name, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	if eventsResult.status != SurfaceAvailable &&
		oauthResult.status != SurfaceAvailable &&
		ghResult.status != SurfaceAvailable {
		cov := snapshot.CoverageUnavailable
		var chosenErr error
		for _, r := range []struct {
			status SurfaceStatus
			err    error
		}{
			{eventsResult.status, eventsResult.err},
			{oauthResult.status, oauthResult.err},
			{ghResult.status, ghResult.err},
		} {
			if r.status == SurfaceDenied {
				cov = snapshot.CoverageDenied
				chosenErr = r.err
				break
			}
			if chosenErr == nil && r.err != nil {
				chosenErr = r.err
			}
		}
		if chosenErr == nil {
			chosenErr = &transport.Error{
				Class:   transport.ClassDenied,
				Message: "all VCS surfaces denied or unavailable",
			}
		}
		_ = c.writer.RecordFailure(partKey, cov, interval, collectedAt, chosenErr.Error())
		return Snapshot{}, chosenErr
	}

	coverage := snapshot.CoverageHealthy
	if eventsResult.status != SurfaceAvailable ||
		oauthResult.status != SurfaceAvailable ||
		ghResult.status != SurfaceAvailable {
		coverage = snapshot.CoveragePartial
	}

	observations, err := c.buildObservations(orgID, collectedAt, eventsResult, oauthResult, ghResult)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return Snapshot{}, fmt.Errorf("vcs: publish snapshot for %q: %w", effectiveName, err)
	}

	snap := Snapshot{
		OrganizationName:        org.Name,
		OrganizationID:          orgID,
		Host:                    host,
		CollectedAt:             collectedAt,
		Coverage:                coverage,
		VCSEventsStatus:         eventsResult.status,
		OAuthClientsStatus:      oauthResult.status,
		GitHubAppsStatus:        ghResult.status,
		VCSEventCounts:          eventsResult.counts,
		OAuthClientCounts:       oauthResult.clientCounts,
		OAuthAffectedWorkspaces: oauthResult.affectedWorkspaces,
		GitHubAppCounts:         ghResult.counts,
	}
	return snap.Clone(), nil
}

// Job returns a ClassStandard scheduler.Job (default 15m interval) ready to
// register on scheduler.Scheduler.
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

func (c *Collector) resolveOrgID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, error) {
	if c.inventory != nil {
		invSnap, hasInv := c.inventory.Snapshot(org.EffectiveName())
		if !hasInv && org.Name != org.EffectiveName() {
			invSnap, hasInv = c.inventory.Snapshot(org.Name)
		}
		if hasInv && invSnap.OrganizationID != "" {
			if org.ID != "" && org.ID != invSnap.OrganizationID {
				return "", &transport.Error{
					Class:   transport.ClassMalformed,
					Message: fmt.Sprintf("configured organization id %q does not match inventory snapshot id %q", org.ID, invSnap.OrganizationID),
				}
			}
			return invSnap.OrganizationID, nil
		}
	}
	if org.ID != "" {
		return org.ID, nil
	}

	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	rawPath := "/api/v2/organizations/" + escapedOrg
	if err := validateVCSEndpoint(rawPath); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: err.Error(),
			Cause:   err,
		}
	}

	res, err := client.GetJSONAPIResource(ctx, rawPath, transport.WithNotFoundAsHidden())
	if err != nil {
		return "", fmt.Errorf("fetch organization %q: %w", org.Name, err)
	}

	var attrs struct {
		ExternalID string `json:"external-id"`
	}
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "decode organization attributes",
		}
	}

	orgID := strings.TrimSpace(attrs.ExternalID)
	if orgID == "" {
		orgID = strings.TrimSpace(res.Data.ID)
	}
	if orgID == "" {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "organization response missing immutable id",
		}
	}
	return orgID, nil
}

type optionalSuggestedAction struct {
	Present  bool
	Category string
}

// UnmarshalJSON classifies suggested-action strictly into a bounded category
// and immediately discards the raw string so free text or URLs are never kept.
func (o *optionalSuggestedAction) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Category = "none"
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		o.Category = telemetry.ValueUnknown
		return nil
	}
	o.Category = classifySuggestedAction(raw)
	return nil
}

type vcsEventAttrs struct {
	Level                string                  `json:"level"`
	SuggestedAction      optionalSuggestedAction `json:"suggested-action"`
	SuggestedActionSnake optionalSuggestedAction `json:"suggested_action"`
}

func resolveSuggestedAction(hyphen, snake optionalSuggestedAction) string {
	switch {
	case hyphen.Present && snake.Present:
		if hyphen.Category != "" && hyphen.Category != "none" {
			return hyphen.Category
		}
		if snake.Category != "" {
			return snake.Category
		}
		return hyphen.Category
	case hyphen.Present:
		if hyphen.Category != "" {
			return hyphen.Category
		}
	case snake.Present:
		if snake.Category != "" {
			return snake.Category
		}
	}
	return "none"
}

type vcsEventsResult struct {
	status SurfaceStatus
	counts map[VCSEventBucket]int
	err    error
}

func (c *Collector) fetchVCSEvents(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (vcsEventsResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return vcsEventsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	rawPath := "/api/v2/organizations/" + escapedOrg + "/vcs-events"
	if err := validateVCSEndpoint(rawPath); err != nil {
		return vcsEventsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: err.Error(),
			Cause:   err,
		}
	}

	counts := make(map[VCSEventBucket]int)
	seen := make(map[string]struct{})
	err = client.IterateJSONAPI(ctx, rawPath, func(page *transport.JSONAPIPage) error {
		for _, item := range page.Data {
			if item.ID != "" {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}
			}
			var attrs vcsEventAttrs
			if decErr := item.DecodeAttributes(&attrs); decErr != nil {
				return &transport.Error{
					Class:   transport.ClassMalformed,
					Message: "decode vcs-event attributes",
				}
			}
			bucket := VCSEventBucket{
				Level:           normalizeEventLevel(attrs.Level),
				SuggestedAction: resolveSuggestedAction(attrs.SuggestedAction, attrs.SuggestedActionSnake),
			}
			counts[bucket]++
		}
		return nil
	}, c.listOptions()...)

	if err != nil {
		status, fatal := classifySurfaceError(err)
		if fatal != nil {
			return vcsEventsResult{}, fatal
		}
		return vcsEventsResult{status: status, err: err}, nil
	}

	return vcsEventsResult{
		status: SurfaceAvailable,
		counts: counts,
	}, nil
}

type oauthClientAttrs struct {
	ServiceProvider         string `json:"service-provider"`
	OrganizationScoped      *bool  `json:"organization-scoped"`
	AffectedWorkspacesCount *int   `json:"affected-workspaces-count"`
}

type oauthClientsResult struct {
	status             SurfaceStatus
	clientCounts       map[OAuthClientBucket]int
	affectedWorkspaces map[OAuthClientBucket]int
	hasAffectedCount   map[OAuthClientBucket]bool
	err                error
}

func (c *Collector) fetchOAuthClients(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (oauthClientsResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return oauthClientsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	rawPath := "/api/v2/organizations/" + escapedOrg + "/oauth-clients"
	if err := validateVCSEndpoint(rawPath); err != nil {
		return oauthClientsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: err.Error(),
			Cause:   err,
		}
	}

	clientCounts := make(map[OAuthClientBucket]int)
	affected := make(map[OAuthClientBucket]int)
	hasAffected := make(map[OAuthClientBucket]bool)
	missingAffected := make(map[OAuthClientBucket]bool)
	seen := make(map[string]struct{})

	opts := append([]transport.RequestOption{
		transport.WithQuery(url.Values{"show_affected_workspaces": {"true"}}),
	}, c.listOptions()...)

	err = client.IterateJSONAPI(ctx, rawPath, func(page *transport.JSONAPIPage) error {
		for _, item := range page.Data {
			if item.ID != "" {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}
			}
			var attrs oauthClientAttrs
			if decErr := item.DecodeAttributes(&attrs); decErr != nil {
				return &transport.Error{
					Class:   transport.ClassMalformed,
					Message: "decode oauth-client attributes",
				}
			}
			bucket := OAuthClientBucket{
				ServiceProvider:    normalizeServiceProvider(attrs.ServiceProvider),
				OrganizationScoped: boolPtrString(attrs.OrganizationScoped),
			}
			clientCounts[bucket]++
			if attrs.AffectedWorkspacesCount != nil && *attrs.AffectedWorkspacesCount >= 0 {
				if !missingAffected[bucket] {
					affected[bucket] += *attrs.AffectedWorkspacesCount
					hasAffected[bucket] = true
				}
			} else {
				missingAffected[bucket] = true
				delete(affected, bucket)
				delete(hasAffected, bucket)
			}
		}
		return nil
	}, opts...)

	if err != nil {
		status, fatal := classifySurfaceError(err)
		if fatal != nil {
			return oauthClientsResult{}, fatal
		}
		return oauthClientsResult{status: status, err: err}, nil
	}

	return oauthClientsResult{
		status:             SurfaceAvailable,
		clientCounts:       clientCounts,
		affectedWorkspaces: affected,
		hasAffectedCount:   hasAffected,
	}, nil
}

type githubAppAttrs struct {
	InstallationType string `json:"installation-type"`
	Disconnected     *bool  `json:"disconnected"`
	Suspended        *bool  `json:"suspended"`
}

type githubAppsResult struct {
	status    SurfaceStatus
	counts    map[GitHubAppBucket]int
	seenTypes map[string]struct{}
	err       error
}

func (c *Collector) fetchGitHubAppInstallations(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (githubAppsResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return githubAppsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
			Cause:   err,
		}
	}

	rawPath := "/api/v2/organizations/" + escapedOrg + "/github-app-installations"
	if err := validateVCSEndpoint(rawPath); err != nil {
		return githubAppsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: err.Error(),
			Cause:   err,
		}
	}

	counts := make(map[GitHubAppBucket]int)
	seenTypes := make(map[string]struct{})
	seen := make(map[string]struct{})

	err = client.IterateJSONAPI(ctx, rawPath, func(page *transport.JSONAPIPage) error {
		for _, item := range page.Data {
			if item.ID != "" {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}
			}
			var attrs githubAppAttrs
			if decErr := item.DecodeAttributes(&attrs); decErr != nil {
				return &transport.Error{
					Class:   transport.ClassMalformed,
					Message: "decode github-app-installation attributes",
				}
			}
			instType := normalizeInstallationType(attrs.InstallationType)
			status := classifyGitHubAppHealth(attrs.Disconnected, attrs.Suspended)
			seenTypes[instType] = struct{}{}
			counts[GitHubAppBucket{
				InstallationType: instType,
				HealthStatus:     status,
			}]++
		}
		return nil
	}, c.listOptions()...)

	if err != nil {
		status, fatal := classifySurfaceError(err)
		if fatal != nil {
			return githubAppsResult{}, fatal
		}
		return githubAppsResult{status: status, err: err}, nil
	}

	return githubAppsResult{
		status:    SurfaceAvailable,
		counts:    counts,
		seenTypes: seenTypes,
	}, nil
}

func (c *Collector) buildObservations(
	orgID string,
	collectedAt time.Time,
	events vcsEventsResult,
	oauth oauthClientsResult,
	gh githubAppsResult,
) ([]telemetry.Observation, error) {
	var out []telemetry.Observation
	appendValidated := func(obs telemetry.Observation) error {
		obs = obs.WithObservedAt(collectedAt)
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return err
		}
		out = append(out, obs)
		return nil
	}

	if events.status == SurfaceAvailable {
		if len(events.counts) == 0 {
			if err := appendValidated(telemetry.NewGauge(
				MetricVCSEventCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrEventLevel, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrSuggestedAction, Value: "none"},
			)); err != nil {
				return nil, fmt.Errorf("vcs: validate empty vcs events observation: %w", err)
			}
		} else {
			keys := make([]VCSEventBucket, 0, len(events.counts))
			for k := range events.counts {
				keys = append(keys, k)
			}
			slices.SortFunc(keys, func(a, b VCSEventBucket) int {
				if c := cmp.Compare(a.Level, b.Level); c != 0 {
					return c
				}
				return cmp.Compare(a.SuggestedAction, b.SuggestedAction)
			})
			for _, k := range keys {
				if err := appendValidated(telemetry.NewGauge(
					MetricVCSEventCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(events.counts[k]),
					telemetry.Attribute{Key: AttrEventLevel, Value: k.Level},
					telemetry.Attribute{Key: AttrSuggestedAction, Value: k.SuggestedAction},
				)); err != nil {
					return nil, fmt.Errorf("vcs: validate vcs event observation: %w", err)
				}
			}
		}
	}

	if oauth.status == SurfaceAvailable {
		if len(oauth.clientCounts) == 0 {
			for _, metric := range []string{MetricOAuthClientCount, MetricOAuthClientAffectedWorkspaces} {
				if err := appendValidated(telemetry.NewGauge(
					metric,
					telemetry.ScopeOrganization,
					orgID,
					0,
					telemetry.Attribute{Key: AttrServiceProvider, Value: telemetry.ValueUnknown},
					telemetry.Attribute{Key: AttrOrganizationScoped, Value: telemetry.ValueUnknown},
				)); err != nil {
					return nil, fmt.Errorf("vcs: validate empty oauth observation: %w", err)
				}
			}
		} else {
			keys := make([]OAuthClientBucket, 0, len(oauth.clientCounts))
			for k := range oauth.clientCounts {
				keys = append(keys, k)
			}
			slices.SortFunc(keys, func(a, b OAuthClientBucket) int {
				if c := cmp.Compare(a.ServiceProvider, b.ServiceProvider); c != 0 {
					return c
				}
				return cmp.Compare(a.OrganizationScoped, b.OrganizationScoped)
			})
			for _, k := range keys {
				if err := appendValidated(telemetry.NewGauge(
					MetricOAuthClientCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(oauth.clientCounts[k]),
					telemetry.Attribute{Key: AttrServiceProvider, Value: k.ServiceProvider},
					telemetry.Attribute{Key: AttrOrganizationScoped, Value: k.OrganizationScoped},
				)); err != nil {
					return nil, fmt.Errorf("vcs: validate oauth client observation: %w", err)
				}
				if oauth.hasAffectedCount[k] {
					if err := appendValidated(telemetry.NewGauge(
						MetricOAuthClientAffectedWorkspaces,
						telemetry.ScopeOrganization,
						orgID,
						float64(oauth.affectedWorkspaces[k]),
						telemetry.Attribute{Key: AttrServiceProvider, Value: k.ServiceProvider},
						telemetry.Attribute{Key: AttrOrganizationScoped, Value: k.OrganizationScoped},
					)); err != nil {
						return nil, fmt.Errorf("vcs: validate oauth affected workspaces observation: %w", err)
					}
				}
			}
		}
	}

	if gh.status == SurfaceAvailable {
		types := make([]string, 0, max(len(gh.seenTypes), 1))
		if len(gh.seenTypes) == 0 {
			types = append(types, telemetry.ValueUnknown)
		} else {
			for t := range gh.seenTypes {
				types = append(types, t)
			}
			slices.Sort(types)
		}
		coreStatuses := []string{"connected", "disconnected", "suspended"}
		for _, instType := range types {
			for _, status := range coreStatuses {
				val := gh.counts[GitHubAppBucket{InstallationType: instType, HealthStatus: status}]
				if err := appendValidated(telemetry.NewGauge(
					MetricGitHubAppInstallationCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(val),
					telemetry.Attribute{Key: AttrInstallationType, Value: instType},
					telemetry.Attribute{Key: AttrHealthStatus, Value: status},
				)); err != nil {
					return nil, fmt.Errorf("vcs: validate github app observation: %w", err)
				}
			}
			unkKey := GitHubAppBucket{InstallationType: instType, HealthStatus: telemetry.ValueUnknown}
			if val := gh.counts[unkKey]; val > 0 {
				if err := appendValidated(telemetry.NewGauge(
					MetricGitHubAppInstallationCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(val),
					telemetry.Attribute{Key: AttrInstallationType, Value: instType},
					telemetry.Attribute{Key: AttrHealthStatus, Value: telemetry.ValueUnknown},
				)); err != nil {
					return nil, fmt.Errorf("vcs: validate github app unknown observation: %w", err)
				}
			}
		}
	}

	return out, nil
}

func classifySurfaceError(err error) (SurfaceStatus, error) {
	var te *transport.Error
	if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
		return "", err
	}
	if transport.IsDenied(err) {
		return SurfaceDenied, nil
	}
	if transport.IsAbsent(err) || transport.IsHidden(err) {
		return SurfaceUnavailable, nil
	}
	return "", err
}

func normalizeEventLevel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "info":
		return "info"
	case "warning", "warn":
		return "warning"
	case "error", "err":
		return "error"
	default:
		return telemetry.ValueUnknown
	}
}

func classifySuggestedAction(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "none"
	}
	norm := strings.NewReplacer("-", "_", " ", "_").Replace(strings.ToLower(trimmed))
	switch {
	case norm == "none":
		return "none"
	case norm == "reauthorize" || norm == "reauthenticate" || norm == "re_auth" ||
		strings.Contains(norm, "reauthoriz") || strings.Contains(norm, "reauthenticat"):
		return "reauthorize"
	case norm == "reconnect" || norm == "reinstall" || strings.Contains(norm, "reconnect"):
		return "reconnect"
	case norm == "check_permissions" || norm == "permissions" || norm == "permission" ||
		strings.Contains(norm, "permission"):
		return "check_permissions"
	default:
		return "action_required"
	}
}

func normalizeServiceProvider(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	if norm == "bitbucket_datacenter" {
		norm = "bitbucket_data_center"
	}
	if norm != "" && norm != telemetry.ValueUnknown && slices.Contains(ServiceProviders, norm) {
		return norm
	}
	return telemetry.ValueUnknown
}

func boolPtrString(b *bool) string {
	if b == nil {
		return telemetry.ValueUnknown
	}
	if *b {
		return "true"
	}
	return "false"
}

func normalizeInstallationType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "organization", "org":
		return "organization"
	case "user":
		return "user"
	default:
		return telemetry.ValueUnknown
	}
}

func classifyGitHubAppHealth(disconnected, suspended *bool) string {
	if disconnected != nil && *disconnected {
		return "disconnected"
	}
	if suspended != nil && *suspended {
		return "suspended"
	}
	if disconnected != nil && !*disconnected && suspended != nil && !*suspended {
		return "connected"
	}
	return telemetry.ValueUnknown
}

var allowedVCSRoutes = [][]string{
	{"api", "v2", "organizations", "{organization_name}"},
	{"api", "v2", "organizations", "{organization_name}", "vcs-events"},
	{"api", "v2", "organizations", "{organization_name}", "oauth-clients"},
	{"api", "v2", "organizations", "{organization_name}", "github-app-installations"},
}

func validateVCSEndpoint(rawPath string) error {
	if rawPath == "" || !strings.HasPrefix(rawPath, "/") {
		return fmt.Errorf("%w: path must start with '/'", ErrUnsafeEndpoint)
	}
	if strings.ContainsAny(rawPath, "?#\\") || strings.Contains(rawPath, "//") {
		return fmt.Errorf("%w: malformed path", ErrUnsafeEndpoint)
	}
	for i := range len(rawPath) {
		if rawPath[i] < 0x20 || rawPath[i] == 0x7f {
			return fmt.Errorf("%w: control character in path", ErrUnsafeEndpoint)
		}
	}
	rawSegs := strings.Split(strings.Trim(rawPath, "/"), "/")
	segs := make([]string, len(rawSegs))
	for i, seg := range rawSegs {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: traversal segment in path", ErrUnsafeEndpoint)
		}
		unescaped, err := url.PathUnescape(seg)
		if err != nil || unescaped == "" || unescaped == "." || unescaped == ".." || strings.ContainsAny(unescaped, "/\\?#") {
			return fmt.Errorf("%w: invalid segment in path", ErrUnsafeEndpoint)
		}
		segs[i] = unescaped
	}
	for _, pattern := range allowedVCSRoutes {
		if len(pattern) != len(segs) {
			continue
		}
		matched := true
		for i := range pattern {
			if strings.HasPrefix(pattern[i], "{") && strings.HasSuffix(pattern[i], "}") {
				continue
			}
			if pattern[i] != segs[i] {
				matched = false
				break
			}
		}
		if matched {
			return nil
		}
	}
	return fmt.Errorf("%w: path %q outside VCS safe-metadata allowlist", ErrUnsafeEndpoint, rawPath)
}

func (c *Collector) listOptions() []transport.RequestOption {
	opts := []transport.RequestOption{transport.WithMaxPages(c.maxPages)}
	if c.pageSize > 0 {
		opts = append(opts, transport.WithPage(1, c.pageSize))
	}
	return opts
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
