package registry

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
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
	collectorName = "registry"

	// DefaultInventoryMaxAge bounds how long an inventory snapshot remains valid
	// for derived Terraform version adoption metrics before expiring (3 * 5m = 15m).
	DefaultInventoryMaxAge = time.Duration(snapshot.DefaultStaleMultiplier) * config.DefaultInventoryInterval
)

type orgRuntimeState struct {
	resolvedOrgID                string
	registryModulesDeniedUntil   time.Time
	registryProvidersDeniedUntil time.Time
	explorerModulesDeniedUntil   time.Time
	explorerProvidersDeniedUntil time.Time
}

type capabilityKind uint8

const (
	capRegistryModules capabilityKind = iota
	capRegistryProviders
	capExplorerModules
	capExplorerProviders
)

// Collector polls private registry module/provider lists and Explorer
// module/provider usage, combining them with inventory Terraform versions to
// publish strictly bounded adoption and outdated-dependency gauges.
type Collector struct {
	writer                    snapshot.Writer
	catalogue                 *telemetry.Catalogue
	inventory                 inventory.Provider
	onModuleSnapshot          func(config.OrganizationConfig, time.Time, []otlp.LogEvent)
	inventoryMaxAge           time.Duration
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	clock                     func() time.Time

	latestTerraform        *SemVer
	latestModuleVersions   map[string]SemVer
	latestProviderVersions map[string]SemVer

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState

	// publishMu orders each publication against PublishPending, so an inventory
	// that lands during a scan is never missed. It guards pending.
	publishMu sync.Mutex
	// pending holds, per organisation, the last scan that had no fresh inventory.
	pending map[string]func(context.Context) (Snapshot, error)
}

// NewCollector constructs a validated registry and dependency adoption Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("registry: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		var err error
		cat, err = telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
		if err != nil {
			return nil, fmt.Errorf("registry: build default extended catalogue: %w", err)
		}
	}
	for _, metric := range []string{
		MetricVersionCount,
		MetricRegistryCount,
		MetricDependencyCount,
		MetricDependencyOutdatedCount,
		MetricModuleWorkspaceCount,
		MetricModuleLatestVersionInfo,
		MetricModuleAdoptionCount,
	} {
		if _, ok := cat.Lookup(metric); !ok {
			return nil, fmt.Errorf("registry: instrument %q missing from catalogue (register registry.ExtraInstruments)", metric)
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	invMaxAge := cfg.InventoryMaxAge
	if invMaxAge <= 0 {
		invMaxAge = DefaultInventoryMaxAge
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("registry: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	var latestTF *SemVer
	if strings.TrimSpace(cfg.LatestTerraformVersion) != "" {
		parsed, err := ParseSemVer(cfg.LatestTerraformVersion)
		if err != nil || parsed.IsPrerelease() {
			return nil, fmt.Errorf("registry: latest terraform version %q must be a stable SemVer", cfg.LatestTerraformVersion)
		}
		latestTF = &parsed
	}

	latestMods, err := parseLatestVersionMap("module", cfg.LatestModuleVersions, normalizeModuleKey)
	if err != nil {
		return nil, err
	}
	latestProvs, err := parseLatestVersionMap("provider", cfg.LatestProviderVersions, normalizeProviderKey)
	if err != nil {
		return nil, err
	}

	return &Collector{
		writer:                    cfg.Writer,
		catalogue:                 cat,
		inventory:                 cfg.Inventory,
		onModuleSnapshot:          cfg.OnModuleSnapshot,
		inventoryMaxAge:           invMaxAge,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		clock:                     clk,
		latestTerraform:           latestTF,
		latestModuleVersions:      latestMods,
		latestProviderVersions:    latestProvs,
		orgState:                  make(map[string]*orgRuntimeState),
		pending:                   make(map[string]func(context.Context) (Snapshot, error)),
	}, nil
}

func parseLatestVersionMap(kind string, raw map[string]string, normalize func(string) string) (map[string]SemVer, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]SemVer, len(raw))
	for k, v := range raw {
		parsed, err := ParseSemVer(v)
		if err != nil || parsed.IsPrerelease() {
			return nil, fmt.Errorf("registry: latest %s version %q must be a stable SemVer", kind, v)
		}
		nk := normalize(k)
		if nk != "" {
			out[nk] = parsed
		}
	}
	return out, nil
}

// Collect performs a complete registry and dependency adoption scan for org
// using the collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (Snapshot, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a registry and dependency adoption scan for org at
// collectedAt using the supplied polling interval for snapshot freshness tracking.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (Snapshot, error) {
	if client == nil {
		return Snapshot{}, fmt.Errorf("registry: transport client must not be nil")
	}
	if org.Name == "" {
		return Snapshot{}, fmt.Errorf("registry: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	effectiveName := org.EffectiveName()
	host := schedule.Host(client.Origin(), org.EffectiveAPIURL())

	inv, hasInv := c.inventorySnapshot(org)

	orgID, err := c.resolveOrganizationID(ctx, org, client, inv, hasInv)
	if err != nil {
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, err)
		}
		return Snapshot{}, err
	}
	if hasInv && inv.Host != "" {
		host = inv.Host
	}

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	regMods, regModsDenied, regModsErr, err := c.fetchRegistryModules(ctx, effectiveName, org.Name, collectedAt, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	regProvs, regProvsDenied, regProvsErr, err := c.fetchRegistryProviders(ctx, effectiveName, org.Name, collectedAt, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	expModRows, expModsDenied, expModsErr, err := c.fetchExplorerDependencies(ctx, capExplorerModules, "modules", effectiveName, org.Name, collectedAt, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	expProvRows, expProvsDenied, expProvsErr, err := c.fetchExplorerDependencies(ctx, capExplorerProviders, "providers", effectiveName, org.Name, collectedAt, client)
	if err != nil {
		c.recordFailure(ctx, partKey, interval, collectedAt, err)
		return Snapshot{}, err
	}

	// publish reads the inventory afresh, so it can run again, without any
	// further API request, once a late inventory arrives.
	publish := func(ctx context.Context) (Snapshot, error) {
		inv, hasInv := c.inventorySnapshot(org)

		httpSucceeded := 0
		for _, denied := range []bool{regModsDenied, regProvsDenied, expModsDenied, expProvsDenied} {
			if !denied {
				httpSucceeded++
			}
		}

		// If every upstream registry/Explorer surface was denied (or suspended) and we
		// have no fresh inventory snapshot to contribute Terraform versions, record CoverageDenied
		// and return the underlying denied error so the scheduler suspends the job.
		invFresh := isInventoryFresh(inv, hasInv, collectedAt, c.inventoryMaxAge)
		if httpSucceeded == 0 && !invFresh {
			deniedErr := firstNonNilError(regModsErr, regProvsErr, expModsErr, expProvsErr)
			if deniedErr == nil {
				deniedErr = &transport.Error{
					Class:   transport.ClassDenied,
					Message: "registry and explorer access suspended",
				}
			}
			c.recordFailure(ctx, partKey, interval, collectedAt, deniedErr)
			return Snapshot{}, deniedErr
		}

		tfCounts := map[string]int{}
		if invFresh {
			tfCounts = c.classifyTerraformVersions(inv.Workspaces)
		}

		regModCounts, modLatestBySource := summarizeRegistryModules(regMods)
		regProvCounts, provLatestBySource := summarizeRegistryProviders(regProvs)

		modAdoption := map[DependencyBucket]int{}
		if !expModsDenied {
			modAdoption = classifyExplorerDependencies(
				KindModule,
				host,
				expModRows,
				modLatestBySource,
				c.latestModuleVersions,
			)
		}

		provAdoption := map[DependencyBucket]int{}
		if !expProvsDenied {
			provAdoption = classifyExplorerDependencies(
				KindProvider,
				host,
				expProvRows,
				provLatestBySource,
				c.latestProviderVersions,
			)
		}

		outdatedCounts := buildOutdatedCounts(invFresh, tfCounts, !expModsDenied, modAdoption, !expProvsDenied, provAdoption)

		observations, err := c.buildObservations(
			orgID,
			collectedAt,
			invFresh,
			tfCounts,
			!regModsDenied,
			regModCounts,
			!regProvsDenied,
			regProvCounts,
			!expModsDenied,
			modAdoption,
			!expProvsDenied,
			provAdoption,
			outdatedCounts,
		)
		if err != nil {
			c.recordFailure(ctx, partKey, interval, collectedAt, err)
			return Snapshot{}, err
		}

		coverage := snapshot.CoverageHealthy
		if regModsDenied || regProvsDenied || expModsDenied || expProvsDenied || (c.inventory != nil && !invFresh) {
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
			return Snapshot{}, fmt.Errorf("registry: publish snapshot for %q: %w", effectiveName, err)
		}

		return Snapshot{
			OrganizationName:        org.Name,
			OrganizationID:          orgID,
			Host:                    host,
			CollectedAt:             collectedAt,
			Coverage:                coverage,
			TerraformVersions:       maps.Clone(tfCounts),
			RegistryModules:         maps.Clone(regModCounts),
			RegistryProviders:       maps.Clone(regProvCounts),
			ModuleAdoption:          maps.Clone(modAdoption),
			ProviderAdoption:        maps.Clone(provAdoption),
			OutdatedCounts:          maps.Clone(outdatedCounts),
			InventoryAvailable:      invFresh,
			InventoryStale:          hasInv && !invFresh,
			RegistryModulesDenied:   regModsDenied,
			RegistryProvidersDenied: regProvsDenied,
			ExplorerModulesDenied:   expModsDenied,
			ExplorerProvidersDenied: expProvsDenied,
		}, nil
	}

	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	snap, err := publish(ctx)
	// Only a scan that fetched everything replaces the pending one, so a failed
	// scan loses nothing. Judge by what was published: the inventory may have
	// landed since.
	if c.inventory != nil && !snap.InventoryAvailable {
		c.pending[effectiveName] = publish
	} else {
		delete(c.pending, effectiveName)
	}
	return snap, err
}

// PublishPending publishes the last scan for effectiveName again if it had no
// fresh inventory. It calls no API and does nothing when no scan is waiting.
func (c *Collector) PublishPending(ctx context.Context, effectiveName string) error {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	publish := c.pending[effectiveName]
	if publish == nil {
		return nil
	}
	delete(c.pending, effectiveName)
	_, err := publish(ctx)
	return err
}

func (c *Collector) inventorySnapshot(org config.OrganizationConfig) (inventory.OrgInventory, bool) {
	if c.inventory == nil {
		return inventory.OrgInventory{}, false
	}
	effectiveName := org.EffectiveName()
	inv, ok := c.inventory.Snapshot(effectiveName)
	if !ok && org.Name != effectiveName {
		inv, ok = c.inventory.Snapshot(org.Name)
	}
	return inv, ok
}

// Job returns a ClassDetail scheduler.Job ready to register on scheduler.Scheduler.
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := schedule.JobOptions{
		Class:                     scheduler.ClassDetail,
		Interval:                  c.interval,
		CapabilityRecheckInterval: c.capabilityRecheckInterval,
	}.With(opts...)

	job := schedule.OrganizationJob(collectorName, org, client, org.ID, jo)
	job.Run = schedule.RunAt(c.clock, func(ctx context.Context, now time.Time) error {
		_, err := c.CollectAt(ctx, org, client, now, jo.Interval)
		return err
	})
	return job
}

type organizationAttributes struct {
	ExternalID string `json:"external-id"`
}

func (c *Collector) resolveOrganizationID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	inv inventory.OrgInventory,
	hasInv bool,
) (string, error) {
	if hasInv && inv.OrganizationID != "" {
		c.setResolvedOrgID(org.EffectiveName(), inv.OrganizationID)
		return inv.OrganizationID, nil
	}
	if org.ID != "" {
		c.setResolvedOrgID(org.EffectiveName(), org.ID)
		return org.ID, nil
	}
	if cached := c.getResolvedOrgID(org.EffectiveName()); cached != "" {
		return cached, nil
	}

	escapedOrg, err := transport.EscapePathSegment(org.Name)
	if err != nil {
		return "", &transport.Error{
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
		return "", fmt.Errorf("fetch organization %q: %w", org.Name, err)
	}

	var attrs organizationAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", org.Name),
			Cause:   err,
		}
	}

	orgID := attrs.ExternalID
	if orgID == "" {
		orgID = res.Data.ID
	}
	c.setResolvedOrgID(org.EffectiveName(), orgID)
	return orgID, nil
}

type versionStatus struct {
	Version string `json:"version"`
	Status  string `json:"status"`
}

type registryModuleAttributes struct {
	Name            string          `json:"name"`
	Namespace       string          `json:"namespace"`
	Provider        string          `json:"provider"`
	RegistryName    string          `json:"registry-name"`
	Status          string          `json:"status"`
	VersionStatuses []versionStatus `json:"version-statuses"`
}

type registryProviderAttributes struct {
	Name            string          `json:"name"`
	Namespace       string          `json:"namespace"`
	RegistryName    string          `json:"registry-name"`
	Status          string          `json:"status"`
	VersionStatuses []versionStatus `json:"version-statuses"`
}

type registryPackage struct {
	SourceType   string
	Coordinate   string
	LatestStable *SemVer
}

func (c *Collector) fetchRegistryModules(
	ctx context.Context,
	effectiveName, orgName string,
	now time.Time,
	client *transport.Client,
) (map[string]registryPackage, bool, error, error) {
	if c.isCapSuspended(effectiveName, capRegistryModules, now) {
		return nil, true, nil, nil
	}

	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, false, nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	pkgs := make(map[string]registryPackage)

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/registry-modules",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs registryModuleAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode registry module %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				srcType := normalizeSourceType(attrs.RegistryName)
				coord := moduleCoord(attrs.Namespace, attrs.Name, attrs.Provider)
				dedupKey := srcType + "|" + coord
				if coord == "" {
					dedupKey = srcType + "|id:" + item.ID
				}
				latest := latestOKStableVersion(attrs.VersionStatuses)
				mergeRegistryPackage(pkgs, dedupKey, registryPackage{
					SourceType:   srcType,
					Coordinate:   coord,
					LatestStable: latest,
				})
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			c.suspendCap(effectiveName, capRegistryModules, now.Add(c.capabilityRecheckInterval))
			return nil, true, err, nil
		}
		return nil, false, nil, fmt.Errorf("fetch registry modules for %q: %w", orgName, err)
	}

	c.clearCapSuspension(effectiveName, capRegistryModules)
	return pkgs, false, nil, nil
}

func (c *Collector) fetchRegistryProviders(
	ctx context.Context,
	effectiveName, orgName string,
	now time.Time,
	client *transport.Client,
) (map[string]registryPackage, bool, error, error) {
	if c.isCapSuspended(effectiveName, capRegistryProviders, now) {
		return nil, true, nil, nil
	}

	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, false, nil, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", orgName, err),
			Cause:   err,
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	pkgs := make(map[string]registryPackage)

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/registry-providers",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs registryProviderAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode registry provider %q attributes", item.ID),
						Cause:   decErr,
					}
				}
				srcType := normalizeSourceType(attrs.RegistryName)
				coord := providerCoord(attrs.Namespace, attrs.Name)
				dedupKey := srcType + "|" + coord
				if coord == "" {
					dedupKey = srcType + "|id:" + item.ID
				}
				latest := latestOKStableVersion(attrs.VersionStatuses)
				mergeRegistryPackage(pkgs, dedupKey, registryPackage{
					SourceType:   srcType,
					Coordinate:   coord,
					LatestStable: latest,
				})
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			c.suspendCap(effectiveName, capRegistryProviders, now.Add(c.capabilityRecheckInterval))
			return nil, true, err, nil
		}
		return nil, false, nil, fmt.Errorf("fetch registry providers for %q: %w", orgName, err)
	}

	c.clearCapSuspension(effectiveName, capRegistryProviders)
	return pkgs, false, nil, nil
}

func mergeRegistryPackage(pkgs map[string]registryPackage, key string, next registryPackage) {
	existing, exists := pkgs[key]
	if !exists {
		pkgs[key] = next
		return
	}
	if next.LatestStable != nil && (existing.LatestStable == nil || CompareSemVer(*next.LatestStable, *existing.LatestStable) > 0) {
		existing.LatestStable = next.LatestStable
		pkgs[key] = existing
	}
}

func latestOKStableVersion(statuses []versionStatus) *SemVer {
	var rawOK []string
	for _, vs := range statuses {
		st := strings.TrimSpace(vs.Status)
		if st != "" && !strings.EqualFold(st, "ok") {
			continue
		}
		rawOK = append(rawOK, vs.Version)
	}
	best, ok := LatestStable(rawOK)
	if !ok {
		return nil
	}
	return &best
}

type explorerDependencyAttributes struct {
	Name            string `json:"name"`
	ModuleName      string `json:"module-name"`
	ModuleNameUS    string `json:"module_name"`
	ProviderName    string `json:"provider-name"`
	ProviderNameUS  string `json:"provider_name"`
	Source          string `json:"source"`
	ModuleSource    string `json:"module-source"`
	ModuleSourceUS  string `json:"module_source"`
	ProviderSrc     string `json:"provider-source"`
	ProviderSrcUS   string `json:"provider_source"`
	Version         string `json:"version"`
	ModuleVer       string `json:"module-version"`
	ModuleVerUS     string `json:"module_version"`
	ProviderVer     string `json:"provider-version"`
	ProviderVerUS   string `json:"provider_version"`
	RegistryType    string `json:"registry-type"`
	RegistryTypeUS  string `json:"registry_type"`
	RegistryName    string `json:"registry-name"`
	RegistryNameUS  string `json:"registry_name"`
	WorkspaceCnt    *int   `json:"workspace-count"`
	WorkspaceCntUS  *int   `json:"workspace_count"`
	Workspaces      string `json:"workspaces"`
	ModuleNamespace string `json:"module-namespace"`
	ModuleNSUS      string `json:"module_namespace"`
	ModuleProvider  string `json:"module-provider"`
	ModuleProvUS    string `json:"module_provider"`
	Namespace       string `json:"namespace"`
	Provider        string `json:"provider"`
}

func (a explorerDependencyAttributes) effectiveName() string {
	return firstNonEmpty(a.Name, a.ModuleName, a.ModuleNameUS, a.ProviderName, a.ProviderNameUS)
}

func (a explorerDependencyAttributes) effectiveSource() string {
	return firstNonEmpty(a.Source, a.ModuleSource, a.ModuleSourceUS, a.ProviderSrc, a.ProviderSrcUS)
}

func (a explorerDependencyAttributes) effectiveVersion() string {
	return firstNonEmpty(a.Version, a.ModuleVer, a.ModuleVerUS, a.ProviderVer, a.ProviderVerUS)
}

func (a explorerDependencyAttributes) effectiveRegistryType() string {
	return firstNonEmpty(a.RegistryType, a.RegistryTypeUS, a.RegistryName, a.RegistryNameUS)
}

func (a explorerDependencyAttributes) effectiveNamespace() string {
	return firstNonEmpty(a.Namespace, a.ModuleNamespace, a.ModuleNSUS)
}

func (a explorerDependencyAttributes) effectiveProvider() string {
	return firstNonEmpty(a.Provider, a.ModuleProvider, a.ModuleProvUS)
}

func (a explorerDependencyAttributes) effectiveWorkspaceCount() *int {
	if a.WorkspaceCnt != nil {
		return a.WorkspaceCnt
	}
	return a.WorkspaceCntUS
}

type explorerDependencyRow struct {
	ID             string
	Name           string
	Namespace      string
	Provider       string
	Source         string
	Version        string
	RegistryType   string
	Workspaces     []string
	WorkspaceIDs   []string
	WorkspaceCount *int
}

func (c *Collector) fetchExplorerDependencies(
	ctx context.Context,
	capKind capabilityKind,
	queryType string,
	effectiveName, orgName string,
	now time.Time,
	client *transport.Client,
) ([]explorerDependencyRow, bool, error, error) {
	if c.isCapSuspended(effectiveName, capKind, now) {
		return nil, true, nil, nil
	}

	var rows []explorerDependencyRow
	query := transport.ExplorerQuery{
		Type:     queryType,
		PageSize: c.pageSize,
	}

	err := client.IterateExplorer(
		ctx,
		orgName,
		query,
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				var attrs explorerDependencyAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: fmt.Sprintf("decode explorer %s row %q attributes", queryType, item.ID),
						Cause:   decErr,
					}
				}
				rows = append(rows, explorerDependencyRow{
					ID:             item.ID,
					Name:           strings.TrimSpace(attrs.effectiveName()),
					Namespace:      strings.TrimSpace(attrs.effectiveNamespace()),
					Provider:       strings.TrimSpace(attrs.effectiveProvider()),
					Source:         strings.TrimSpace(attrs.effectiveSource()),
					Version:        strings.TrimSpace(attrs.effectiveVersion()),
					RegistryType:   strings.TrimSpace(attrs.effectiveRegistryType()),
					Workspaces:     workspaceNames(attrs.Workspaces),
					WorkspaceIDs:   item.RelationshipIDs("workspaces"),
					WorkspaceCount: attrs.effectiveWorkspaceCount(),
				})
			}
			return nil
		},
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) || transport.IsAbsent(err) {
			c.suspendCap(effectiveName, capKind, now.Add(c.capabilityRecheckInterval))
			return nil, true, err, nil
		}
		return nil, false, nil, fmt.Errorf("query explorer %s for %q: %w", queryType, orgName, err)
	}

	c.clearCapSuspension(effectiveName, capKind)
	return rows, false, nil, nil
}

func workspaceNames(csv string) []string {
	var refs []string
	if strings.TrimSpace(csv) != "" {
		for part := range strings.SplitSeq(csv, ",") {
			if t := strings.TrimSpace(part); t != "" {
				refs = append(refs, t)
			}
		}
	}
	return refs
}

func (c *Collector) classifyTerraformVersions(workspaces map[string]inventory.WorkspaceRecord) map[string]int {
	counts := make(map[string]int)
	if len(workspaces) == 0 {
		return counts
	}

	latestTF := c.latestTerraform
	if latestTF == nil {
		raw := make([]string, 0, len(workspaces))
		for _, ws := range workspaces {
			raw = append(raw, ws.TerraformVersion)
		}
		if best, ok := LatestStable(raw); ok {
			latestTF = &best
		}
	}

	for _, ws := range workspaces {
		status := ClassifyVersion(ws.TerraformVersion, latestTF)
		counts[status]++
	}
	return counts
}

func isInventoryFresh(inv inventory.OrgInventory, hasInv bool, collectedAt time.Time, maxAge time.Duration) bool {
	if !hasInv || inv.CollectedAt.IsZero() {
		return false
	}
	return collectedAt.Sub(inv.CollectedAt.UTC()) <= maxAge
}

func summarizeRegistryModules(pkgs map[string]registryPackage) (map[string]int, map[string]SemVer) {
	counts := make(map[string]int)
	bySource := make(map[string]SemVer)
	for _, pkg := range pkgs {
		counts[pkg.SourceType]++
		if pkg.Coordinate == "" || pkg.LatestStable == nil {
			continue
		}
		sk := pkg.SourceType + "|" + pkg.Coordinate
		if prev, ok := bySource[sk]; !ok || CompareSemVer(*pkg.LatestStable, prev) > 0 {
			bySource[sk] = *pkg.LatestStable
		}
	}
	return counts, bySource
}

func summarizeRegistryProviders(pkgs map[string]registryPackage) (map[string]int, map[string]SemVer) {
	return summarizeRegistryModules(pkgs)
}

type dedupAdoptionEntry struct {
	sourceType         string
	versionStatus      string
	explicitWorkspaces map[string]struct{}
	maxOpaqueCount     int
	hasExplicitCount   bool
}

func classifyExplorerDependencies(
	kind string,
	apiHost string,
	rows []explorerDependencyRow,
	latestBySource map[string]SemVer,
	configuredLatest map[string]SemVer,
) map[DependencyBucket]int {
	entries := make(map[string]*dedupAdoptionEntry)

	for _, row := range rows {
		srcType, coord, hostPrefix := classifyDependencySource(kind, apiHost, row, latestBySource)
		latest := resolveLatestVersion(srcType, apiHost, hostPrefix, coord, latestBySource, configuredLatest)
		canonicalHost := canonicalRegistryHost(srcType, apiHost, hostPrefix)

		status := ClassifyVersion(row.Version, latest)
		depIdentity := hashDependencyIdentity(kind, srcType, canonicalHost, coord, row.Source, row.Name, row.ID, row.Version)

		entry, exists := entries[depIdentity]
		if !exists {
			entry = &dedupAdoptionEntry{
				sourceType:         srcType,
				versionStatus:      status,
				explicitWorkspaces: make(map[string]struct{}),
			}
			entries[depIdentity] = entry
		}

		if len(row.Workspaces)+len(row.WorkspaceIDs) > 0 {
			for _, refs := range [][]string{row.Workspaces, row.WorkspaceIDs} {
				for _, ws := range refs {
					if ref := strings.TrimSpace(ws); ref != "" {
						entry.explicitWorkspaces[ref] = struct{}{}
					}
				}
			}
		} else if row.WorkspaceCount != nil {
			entry.hasExplicitCount = true
			if *row.WorkspaceCount > entry.maxOpaqueCount {
				entry.maxOpaqueCount = *row.WorkspaceCount
			}
		} else {
			entry.hasExplicitCount = true
			if entry.maxOpaqueCount < 1 {
				entry.maxOpaqueCount = 1
			}
		}
	}

	out := make(map[DependencyBucket]int)
	for _, entry := range entries {
		var count int
		switch {
		case len(entry.explicitWorkspaces) > 0 && !entry.hasExplicitCount:
			count = len(entry.explicitWorkspaces)
		case len(entry.explicitWorkspaces) > 0 && entry.hasExplicitCount:
			count = max(len(entry.explicitWorkspaces), entry.maxOpaqueCount)
		case entry.hasExplicitCount:
			count = entry.maxOpaqueCount
		default:
			count = 1
		}
		if count <= 0 {
			continue
		}
		bucket := DependencyBucket{
			SourceType:    entry.sourceType,
			VersionStatus: entry.versionStatus,
		}
		out[bucket] += count
	}
	return out
}

func resolveLatestVersion(
	srcType string,
	apiHost string,
	hostPrefix string,
	coord string,
	latestBySource map[string]SemVer,
	configuredLatest map[string]SemVer,
) *SemVer {
	if coord == "" {
		return nil
	}
	normHost := strings.ToLower(strings.TrimSpace(hostPrefix))
	switch srcType {
	case SourcePublic:
		effHost := normHost
		if effHost == "" {
			effHost = "registry.terraform.io"
		}
		if v, ok := configuredLatest["host|"+effHost+"/"+coord]; ok {
			return &v
		}
		if normHost == "" || isPublicRegistryHost(normHost) {
			if v, ok := latestBySource[SourcePublic+"|"+coord]; ok {
				return &v
			}
		}
		if normHost == "" || effHost == "registry.terraform.io" {
			if v, ok := configuredLatest["public|"+coord]; ok {
				return &v
			}
		}
		return nil
	case SourcePrivate:
		if normHost != "" {
			if v, ok := configuredLatest["host|"+normHost+"/"+coord]; ok {
				return &v
			}
			if isOrgRegistryHost(normHost, apiHost) {
				if v, ok := latestBySource[SourcePrivate+"|"+coord]; ok {
					return &v
				}
			}
			return nil
		}
		if v, ok := configuredLatest["host|"+effectiveOrgRegistryHost(apiHost)+"/"+coord]; ok {
			return &v
		}
		if v, ok := latestBySource[SourcePrivate+"|"+coord]; ok {
			return &v
		}
		return nil
	default:
		return nil
	}
}

func canonicalRegistryHost(srcType, apiHost, hostPrefix string) string {
	if h := strings.ToLower(strings.TrimSpace(hostPrefix)); h != "" {
		return h
	}
	switch srcType {
	case SourcePublic:
		return "registry.terraform.io"
	case SourcePrivate:
		return effectiveOrgRegistryHost(apiHost)
	default:
		return ""
	}
}

func hashDependencyIdentity(kind, srcType, canonicalHost, coord, rawSource, name, rowID, version string) string {
	h := sha256.New()
	writePart := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	writePart(kind)
	writePart(srcType)
	writePart("host:" + canonicalHost)
	if coord != "" {
		writePart("coord:" + coord)
	} else if rawSource != "" {
		writePart("src:" + normalizeNonRegistrySource(rawSource))
	} else if name != "" {
		writePart("name:" + strings.TrimSpace(name))
	} else {
		writePart("id:" + rowID)
	}
	verKey := strings.TrimSpace(version)
	if parsed, err := ParseSemVer(verKey); err == nil {
		verKey = parsed.String()
	}
	writePart(verKey)
	return hex.EncodeToString(h.Sum(nil))
}

func normalizeNonRegistrySource(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}

	prefix := ""
	rest := s
	if idx := strings.Index(s, "::"); idx > 0 {
		cand := s[:idx]
		if isGoGetterPrefix(cand) {
			prefix = strings.ToLower(cand) + "::"
			rest = s[idx+2:]
		}
	}

	if strings.Contains(rest, "://") {
		if u, err := url.Parse(rest); err == nil && u.Scheme != "" {
			u.Scheme = strings.ToLower(u.Scheme)
			u.Host = strings.ToLower(u.Host)
			return prefix + u.String()
		}
		return prefix + rest
	}

	if strings.HasPrefix(rest, "./") || strings.HasPrefix(rest, "../") || strings.HasPrefix(rest, "/") {
		return prefix + rest
	}

	// SCP-like VCS URL without scheme, e.g. git@EXAMPLE.COM:Org/Repo.git//modules/Foo.
	if colonIdx := strings.IndexByte(rest, ':'); colonIdx > 0 {
		slashIdx := strings.IndexByte(rest, '/')
		if slashIdx < 0 || colonIdx < slashIdx {
			authority := rest[:colonIdx]
			if atIdx := strings.LastIndexByte(authority, '@'); atIdx >= 0 {
				user := authority[:atIdx+1]
				host := strings.ToLower(authority[atIdx+1:])
				return prefix + user + host + rest[colonIdx:]
			}
			return prefix + strings.ToLower(authority) + rest[colonIdx:]
		}
	}

	// Host-prefixed VCS shorthand without scheme, e.g. GitHub.com/Org/Repo//modules/Foo.
	if slashIdx := strings.IndexByte(rest, '/'); slashIdx > 0 {
		firstSeg := rest[:slashIdx]
		if strings.Contains(firstSeg, ".") {
			return prefix + strings.ToLower(firstSeg) + rest[slashIdx:]
		}
	}

	return prefix + rest
}

func isGoGetterPrefix(s string) bool {
	for i := range len(s) {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '-' && c != '+' && c != '.' {
			return false
		}
	}
	return len(s) > 0
}

func classifyDependencySource(
	kind string,
	apiHost string,
	row explorerDependencyRow,
	latestBySource map[string]SemVer,
) (sourceType string, coord string, hostPrefix string) {
	explicitType := normalizeSourceType(row.RegistryType)

	if kind == KindModule {
		coord, hostPrefix = parseModuleSourceCoordinate(row.Source)
		if coord == "" && row.Namespace != "" && row.Name != "" && row.Provider != "" {
			coord = moduleCoord(row.Namespace, row.Name, row.Provider)
		}
	} else {
		coord, hostPrefix = parseProviderSourceCoordinate(row.Source)
		if coord == "" && row.Namespace != "" && row.Name != "" {
			coord = providerCoord(row.Namespace, row.Name)
		}
	}

	if explicitType != SourceUnknown {
		return explicitType, coord, hostPrefix
	}

	if hostPrefix != "" {
		if isPublicRegistryHost(hostPrefix) {
			return SourcePublic, coord, hostPrefix
		}
		if isPrivateRegistryHost(hostPrefix, apiHost) {
			return SourcePrivate, coord, hostPrefix
		}
	}

	if coord != "" {
		// Unprefixed 3-part module ("namespace/name/provider") or 2-part provider
		// ("namespace/name") in source without URL/VCS syntax resolves to the public
		// Terraform registry and must never be conflated with a private module of
		// the same coordinates.
		if hostPrefix == "" && row.Source != "" && !looksLikeNonRegistrySource(row.Source) {
			return SourcePublic, coord, ""
		}
		if _, ok := latestBySource[SourcePublic+"|"+coord]; ok {
			return SourcePublic, coord, hostPrefix
		}
		if _, ok := latestBySource[SourcePrivate+"|"+coord]; ok {
			return SourcePrivate, coord, hostPrefix
		}
	}

	return SourceUnknown, coord, hostPrefix
}

func parseModuleSourceCoordinate(raw string) (coord string, hostPrefix string) {
	s := strings.TrimSpace(raw)
	if s == "" || looksLikeNonRegistrySource(s) {
		return "", ""
	}
	if subIdx := strings.Index(s, "//"); subIdx >= 0 {
		s = s[:subIdx]
	}
	parts := strings.Split(s, "/")
	switch len(parts) {
	case 3:
		if strings.Contains(parts[0], ".") {
			return "", ""
		}
		return moduleCoord(parts[0], parts[1], parts[2]), ""
	case 4:
		if !strings.Contains(parts[0], ".") {
			return "", ""
		}
		return moduleCoord(parts[1], parts[2], parts[3]), strings.ToLower(parts[0])
	default:
		return "", ""
	}
}

func parseProviderSourceCoordinate(raw string) (coord string, hostPrefix string) {
	s := strings.TrimSpace(raw)
	if s == "" || looksLikeNonRegistrySource(s) {
		return "", ""
	}
	parts := strings.Split(s, "/")
	switch len(parts) {
	case 2:
		if strings.Contains(parts[0], ".") {
			return "", ""
		}
		return providerCoord(parts[0], parts[1]), ""
	case 3:
		if !strings.Contains(parts[0], ".") {
			return "", ""
		}
		return providerCoord(parts[1], parts[2]), strings.ToLower(parts[0])
	default:
		// Handle Explorer provider-string form "registry.terraform.io/providers/ns/name/ver".
		if len(parts) >= 4 && strings.Contains(parts[0], ".") && strings.EqualFold(parts[1], "providers") {
			return providerCoord(parts[2], parts[3]), strings.ToLower(parts[0])
		}
		return "", ""
	}
}

func looksLikeNonRegistrySource(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	lower := strings.ToLower(s)
	if strings.Contains(lower, "://") ||
		strings.HasPrefix(lower, "git::") ||
		strings.HasPrefix(lower, "hg::") ||
		strings.HasPrefix(lower, "s3::") ||
		strings.HasPrefix(lower, "gcs::") ||
		strings.HasPrefix(lower, "./") ||
		strings.HasPrefix(lower, "../") ||
		strings.HasPrefix(lower, "/") ||
		strings.HasPrefix(lower, "github.com/") ||
		strings.HasPrefix(lower, "gitlab.com/") ||
		strings.HasPrefix(lower, "bitbucket.org/") {
		return true
	}
	return false
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if idx := strings.IndexByte(h, ':'); idx >= 0 && !strings.HasPrefix(h, "[") {
		h = h[:idx]
	}
	if strings.HasPrefix(h, "[") {
		if end := strings.IndexByte(h, ']'); end >= 0 {
			h = h[1:end]
		}
	}
	return h == "127.0.0.1" || h == "localhost" || h == "::1"
}

func effectiveOrgRegistryHost(apiHost string) string {
	ah := strings.ToLower(strings.TrimSpace(apiHost))
	if ah == "" || isLoopbackHost(ah) {
		return "app.terraform.io"
	}
	return ah
}

func isOrgRegistryHost(hostPrefix, apiHost string) bool {
	h := strings.ToLower(strings.TrimSpace(hostPrefix))
	if h == "" || isPublicRegistryHost(h) {
		return false
	}
	ah := strings.ToLower(strings.TrimSpace(apiHost))
	if h == ah {
		return true
	}
	if ah != "" && strings.Split(ah, ":")[0] == strings.Split(h, ":")[0] {
		return true
	}
	if h == "app.terraform.io" && (ah == "" || ah == "app.terraform.io" || isLoopbackHost(ah)) {
		return true
	}
	return false
}

func isPublicRegistryHost(host string) bool {
	switch strings.ToLower(strings.TrimSpace(host)) {
	case "registry.terraform.io", "registry.opentofu.org":
		return true
	default:
		return false
	}
}

func isPrivateRegistryHost(host, apiHost string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" || isPublicRegistryHost(h) {
		return false
	}
	if h == "app.terraform.io" {
		return true
	}
	ah := strings.ToLower(strings.TrimSpace(apiHost))
	if ah != "" {
		if h == ah || strings.Split(ah, ":")[0] == strings.Split(h, ":")[0] {
			return true
		}
	}
	return true
}

func normalizeSourceType(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case SourcePrivate:
		return SourcePrivate
	case SourcePublic:
		return SourcePublic
	default:
		return SourceUnknown
	}
}

func moduleCoord(ns, name, provider string) string {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	provider = strings.ToLower(strings.TrimSpace(provider))
	if ns == "" || name == "" || provider == "" {
		return ""
	}
	return ns + "/" + name + "/" + provider
}

func providerCoord(ns, name string) string {
	ns = strings.ToLower(strings.TrimSpace(ns))
	name = strings.ToLower(strings.TrimSpace(name))
	if ns == "" || name == "" {
		return ""
	}
	return ns + "/" + name
}

func normalizeModuleKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if subIdx := strings.Index(s, "//"); subIdx >= 0 {
		s = s[:subIdx]
	}
	parts := strings.Split(s, "/")
	if len(parts) == 4 && strings.Contains(parts[0], ".") {
		host := strings.ToLower(parts[0])
		coord := moduleCoord(parts[1], parts[2], parts[3])
		if coord == "" {
			return ""
		}
		return "host|" + host + "/" + coord
	}
	if len(parts) == 3 {
		coord := moduleCoord(parts[0], parts[1], parts[2])
		if coord == "" {
			return ""
		}
		return "public|" + coord
	}
	return strings.ToLower(s)
}

func normalizeProviderKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	parts := strings.Split(s, "/")
	if len(parts) == 3 && strings.Contains(parts[0], ".") {
		host := strings.ToLower(parts[0])
		coord := providerCoord(parts[1], parts[2])
		if coord == "" {
			return ""
		}
		return "host|" + host + "/" + coord
	}
	if len(parts) == 2 {
		coord := providerCoord(parts[0], parts[1])
		if coord == "" {
			return ""
		}
		return "public|" + coord
	}
	return strings.ToLower(s)
}

func buildOutdatedCounts(
	hasInv bool,
	tfCounts map[string]int,
	hasMods bool,
	modAdoption map[DependencyBucket]int,
	hasProvs bool,
	provAdoption map[DependencyBucket]int,
) map[OutdatedBucket]int {
	out := make(map[OutdatedBucket]int)

	if hasInv {
		totalTF := 0
		for _, n := range tfCounts {
			totalTF += n
		}
		if totalTF > 0 || tfCounts[StatusOutdated] > 0 {
			out[OutdatedBucket{Kind: KindTerraform, SourceType: SourcePublic}] = tfCounts[StatusOutdated]
		} else {
			out[OutdatedBucket{Kind: KindTerraform, SourceType: SourcePublic}] = 0
		}
	}

	addKind := func(kind string, enabled bool, adoption map[DependencyBucket]int) {
		if !enabled {
			return
		}
		if len(adoption) == 0 {
			out[OutdatedBucket{Kind: kind, SourceType: SourceUnknown}] = 0
			return
		}
		seenSource := make(map[string]struct{})
		for b := range adoption {
			seenSource[b.SourceType] = struct{}{}
		}
		for srcType := range seenSource {
			out[OutdatedBucket{Kind: kind, SourceType: srcType}] = adoption[DependencyBucket{
				SourceType:    srcType,
				VersionStatus: StatusOutdated,
			}]
		}
	}

	addKind(KindModule, hasMods, modAdoption)
	addKind(KindProvider, hasProvs, provAdoption)
	return out
}

func (c *Collector) buildObservations(
	orgID string,
	collectedAt time.Time,
	hasInv bool,
	tfCounts map[string]int,
	hasRegMods bool,
	regModCounts map[string]int,
	hasRegProvs bool,
	regProvCounts map[string]int,
	hasExpMods bool,
	modAdoption map[DependencyBucket]int,
	hasExpProvs bool,
	provAdoption map[DependencyBucket]int,
	outdatedCounts map[OutdatedBucket]int,
) ([]telemetry.Observation, error) {
	var obsList []telemetry.Observation

	if hasInv {
		if len(tfCounts) == 0 {
			obsList = append(obsList, telemetry.NewGauge(
				MetricVersionCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrVersionStatus, Value: StatusUnknown},
			).WithObservedAt(collectedAt))
			obsList = append(obsList, telemetry.NewGauge(
				MetricDependencyCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrDependencyKind, Value: KindTerraform},
				telemetry.Attribute{Key: AttrSourceType, Value: SourcePublic},
				telemetry.Attribute{Key: AttrVersionStatus, Value: StatusUnknown},
			).WithObservedAt(collectedAt))
		} else {
			for _, status := range sortedMapKeys(tfCounts) {
				obsList = append(obsList, telemetry.NewGauge(
					MetricVersionCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(tfCounts[status]),
					telemetry.Attribute{Key: AttrVersionStatus, Value: status},
				).WithObservedAt(collectedAt))

				obsList = append(obsList, telemetry.NewGauge(
					MetricDependencyCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(tfCounts[status]),
					telemetry.Attribute{Key: AttrDependencyKind, Value: KindTerraform},
					telemetry.Attribute{Key: AttrSourceType, Value: SourcePublic},
					telemetry.Attribute{Key: AttrVersionStatus, Value: status},
				).WithObservedAt(collectedAt))
			}
		}
	}

	appendRegistryCounts := func(kind string, enabled bool, counts map[string]int) {
		if !enabled {
			return
		}
		if len(counts) == 0 {
			obsList = append(obsList, telemetry.NewGauge(
				MetricRegistryCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrDependencyKind, Value: kind},
				telemetry.Attribute{Key: AttrSourceType, Value: SourceUnknown},
			).WithObservedAt(collectedAt))
			return
		}
		for _, srcType := range sortedMapKeys(counts) {
			obsList = append(obsList, telemetry.NewGauge(
				MetricRegistryCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(counts[srcType]),
				telemetry.Attribute{Key: AttrDependencyKind, Value: kind},
				telemetry.Attribute{Key: AttrSourceType, Value: srcType},
			).WithObservedAt(collectedAt))
		}
	}
	appendRegistryCounts(KindModule, hasRegMods, regModCounts)
	appendRegistryCounts(KindProvider, hasRegProvs, regProvCounts)

	appendAdoptionCounts := func(kind string, enabled bool, adoption map[DependencyBucket]int) {
		if !enabled {
			return
		}
		if len(adoption) == 0 {
			obsList = append(obsList, telemetry.NewGauge(
				MetricDependencyCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrDependencyKind, Value: kind},
				telemetry.Attribute{Key: AttrSourceType, Value: SourceUnknown},
				telemetry.Attribute{Key: AttrVersionStatus, Value: StatusUnknown},
			).WithObservedAt(collectedAt))
			return
		}
		buckets := make([]DependencyBucket, 0, len(adoption))
		for b := range adoption {
			buckets = append(buckets, b)
		}
		slices.SortFunc(buckets, func(a, b DependencyBucket) int {
			if c := cmp.Compare(a.SourceType, b.SourceType); c != 0 {
				return c
			}
			return cmp.Compare(a.VersionStatus, b.VersionStatus)
		})
		for _, b := range buckets {
			obsList = append(obsList, telemetry.NewGauge(
				MetricDependencyCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(adoption[b]),
				telemetry.Attribute{Key: AttrDependencyKind, Value: kind},
				telemetry.Attribute{Key: AttrSourceType, Value: b.SourceType},
				telemetry.Attribute{Key: AttrVersionStatus, Value: b.VersionStatus},
			).WithObservedAt(collectedAt))
		}
	}
	appendAdoptionCounts(KindModule, hasExpMods, modAdoption)
	appendAdoptionCounts(KindProvider, hasExpProvs, provAdoption)

	outBuckets := make([]OutdatedBucket, 0, len(outdatedCounts))
	for b := range outdatedCounts {
		outBuckets = append(outBuckets, b)
	}
	slices.SortFunc(outBuckets, func(a, b OutdatedBucket) int {
		if c := cmp.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return cmp.Compare(a.SourceType, b.SourceType)
	})
	for _, b := range outBuckets {
		obsList = append(obsList, telemetry.NewGauge(
			MetricDependencyOutdatedCount,
			telemetry.ScopeOrganization,
			orgID,
			float64(outdatedCounts[b]),
			telemetry.Attribute{Key: AttrDependencyKind, Value: b.Kind},
			telemetry.Attribute{Key: AttrSourceType, Value: b.SourceType},
		).WithObservedAt(collectedAt))
	}

	for i, obs := range obsList {
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return nil, fmt.Errorf("registry: validate observation[%d]: %w", i, err)
		}
	}
	return obsList, nil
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
	own := c.getResolvedOrgID(effectiveName)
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

func (c *Collector) getResolvedOrgID(effectiveName string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if st := c.orgState[effectiveName]; st != nil {
		return st.resolvedOrgID
	}
	return ""
}

func (c *Collector) setResolvedOrgID(effectiveName, orgID string) {
	if orgID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ensureOrgStateLocked(effectiveName).resolvedOrgID = orgID
}

func (c *Collector) isCapSuspended(effectiveName string, kind capabilityKind, now time.Time) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st := c.orgState[effectiveName]
	if st == nil {
		return false
	}
	until := capDeadline(st, kind)
	return !until.IsZero() && now.Before(until)
}

func (c *Collector) suspendCap(effectiveName string, kind capabilityKind, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureOrgStateLocked(effectiveName)
	setCapDeadline(st, kind, until)
}

func (c *Collector) clearCapSuspension(effectiveName string, kind capabilityKind) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st := c.orgState[effectiveName]; st != nil {
		setCapDeadline(st, kind, time.Time{})
	}
}

func capDeadline(st *orgRuntimeState, kind capabilityKind) time.Time {
	switch kind {
	case capRegistryModules:
		return st.registryModulesDeniedUntil
	case capRegistryProviders:
		return st.registryProvidersDeniedUntil
	case capExplorerModules:
		return st.explorerModulesDeniedUntil
	case capExplorerProviders:
		return st.explorerProvidersDeniedUntil
	default:
		return time.Time{}
	}
}

func setCapDeadline(st *orgRuntimeState, kind capabilityKind, until time.Time) {
	switch kind {
	case capRegistryModules:
		st.registryModulesDeniedUntil = until
	case capRegistryProviders:
		st.registryProvidersDeniedUntil = until
	case capExplorerModules:
		st.explorerModulesDeniedUntil = until
	case capExplorerProviders:
		st.explorerProvidersDeniedUntil = until
	}
}

func sortedMapKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func firstNonNilError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
