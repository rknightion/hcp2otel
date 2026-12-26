package registry

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/telemetry/semconv"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// ModuleCollectorName identifies the independently scheduled module usage scan.
const ModuleCollectorName = "module_usage"

// ModuleJob reads only Explorer modules and the registry module list. Its
// coverage is independent of the opt-in provider and adoption gauges.
func (c *Collector) ModuleJob(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	job := c.Job(org, client, opts...)
	job.Partition.Collector = ModuleCollectorName
	interval := job.Interval
	job.Run = schedule.RunAt(c.clock, func(ctx context.Context, now time.Time) error {
		return c.collectModules(ctx, org, client, now, interval)
	})
	return job
}

func (c *Collector) collectModules(ctx context.Context, org config.OrganizationConfig, client *transport.Client, at time.Time, interval time.Duration) error {
	if client == nil || org.Name == "" {
		return fmt.Errorf("module usage: client and organisation name are required")
	}
	name := org.EffectiveName()
	var inv inventory.OrgInventory
	var found bool
	if c.inventory != nil && org.Collectors.InventoryEnabled() {
		inv, found = c.inventory.Snapshot(name)
		if !found && org.Name != name {
			inv, found = c.inventory.Snapshot(org.Name)
		}
		// On startup, retry the join as soon as inventory has run rather than
		// publishing an entire first interval without project or workspace IDs.
		if !found {
			return scheduler.AsTransient(fmt.Errorf("module usage: waiting for inventory"))
		}
	}
	orgID, err := c.resolveOrganizationID(ctx, org, client, inv, found)
	if err != nil {
		return err
	}
	host := schedule.Host(client.Origin(), org.EffectiveAPIURL())
	update := snapshot.PartitionUpdate{
		Key: snapshot.PartitionKey{
			Product: productName, Host: host, OrganizationID: orgID,
			Collector: ModuleCollectorName, Scope: telemetry.ScopeOrganization,
		},
		CollectedAt: at, Interval: interval, Complete: true, Coverage: snapshot.CoverageHealthy,
	}
	rows, denied, denyErr, err := c.fetchExplorerDependencies(ctx, capExplorerModules, "modules", name, org.Name, at, client)
	if err != nil {
		c.recordFailure(ctx, update.Key, interval, at, err)
		return err
	}
	if denied {
		// Immediately remove any previous generation on loss of permission.
		update.Coverage = snapshot.CoverageDenied
		if err := c.writer.Publish(update); err != nil {
			return err
		}
		if denyErr == nil {
			denyErr = &transport.Error{Class: transport.ClassDenied, Message: "Explorer modules access suspended"}
		}
		return denyErr
	}
	packages, registryDenied, _, err := c.fetchRegistryModules(ctx, name, org.Name, at, client)
	if err != nil {
		c.recordFailure(ctx, update.Key, interval, at, err)
		return err
	}
	_, latest := summarizeRegistryModules(packages)
	if !isInventoryFresh(inv, found, at, c.inventoryMaxAge) {
		inv.Workspaces = nil
	}

	signals := org.Signals.ModuleUsage
	usage, partial := c.joinModuleUsage(signals, host, rows, latest, inv.Workspaces)
	if partial || registryDenied {
		update.Coverage = snapshot.CoveragePartial
	}
	if signals.MetricsEnabled() {
		update.Observations = usage.observations(orgID, signals.PairLimit())
	}
	if err := c.writer.Publish(update); err != nil {
		return fmt.Errorf("publish module usage: %w", err)
	}
	if c.onModuleSnapshot != nil && signals.LogsEnabled() {
		c.onModuleSnapshot(org, at, usage.logs(orgID, at))
	}
	return nil
}

type modulePair struct{ module, version string }

type usageKey struct {
	modulePair
	source, status string
}

type adoption struct {
	// Workspace IDs map to project IDs regardless of workspace metric admission.
	workspaces map[string]string
	// Unresolved names count only at organisation scope and never leave this scan.
	unmatched  map[string]struct{}
	reported   int
	latest     string
	incomplete bool
}

func (a *adoption) count() int {
	return max(len(a.workspaces)+len(a.unmatched), a.reported)
}

type moduleUsage map[usageKey]*adoption

var registryCoordinate = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*/[a-z0-9][a-z0-9_-]*/[a-z0-9][a-z0-9_-]*$`)

// Keep only a validated coordinate, never the registry host, URL, VCS path,
// subdirectory, arbitrary version string or query parameters.
func (c *Collector) moduleIdentity(host string, row explorerDependencyRow, latest map[string]SemVer) (usageKey, string) {
	src, coord, prefix := classifyDependencySource(KindModule, host, row, latest)
	if looksLikeNonRegistrySource(row.Source) || strings.ContainsAny(row.Source, "@?#") ||
		!registryCoordinate.MatchString(coord) || telemetry.SafeName(coord) != coord {
		coord, src = SourceNonRegistry, SourceNonRegistry
	}
	key := usageKey{modulePair{coord, telemetry.ValueUnknown}, src, StatusUnknown}
	// A publicly curated package is not an authoritative latest release.
	if src == SourcePublic {
		latest = nil
	}
	ref := resolveLatestVersion(src, host, prefix, coord, latest, c.latestModuleVersions)
	var stable string
	if ref != nil {
		stable = ref.String()
		if telemetry.SafeName(stable) != stable {
			stable, ref = "", nil
		}
	}
	if v, err := ParseSemVer(row.Version); err == nil && telemetry.SafeName(row.Version) == row.Version {
		key.version = v.String()
		if ref != nil || v.IsPrerelease() {
			key.status = ClassifyVersion(key.version, ref)
		}
	}
	if src != SourcePrivate {
		stable = ""
	}
	return key, stable
}

func (c *Collector) joinModuleUsage(signals config.ModuleUsageConfig, host string, rows []explorerDependencyRow, latest map[string]SemVer, workspaces map[string]inventory.WorkspaceRecord) (moduleUsage, bool) {
	byName := make(map[string]string, len(workspaces))
	for id, ws := range workspaces {
		if ws.Name != "" {
			byName[ws.Name] = id
		}
	}
	out := make(moduleUsage)
	partial := false
	for _, row := range rows {
		key, stable := c.moduleIdentity(host, row, latest)
		if !signals.Matches(key.module) {
			continue
		}
		group := out[key]
		if group == nil {
			group = &adoption{workspaces: map[string]string{}, unmatched: map[string]struct{}{}, latest: stable}
			out[key] = group
		} else if group.latest != stable {
			group.incomplete = true
		}
		add := func(id, raw string) {
			ws, ok := workspaces[id]
			if !ok {
				group.unmatched[raw] = struct{}{}
				partial = true
				return
			}
			group.workspaces[id] = ws.ProjectID
			if ws.ProjectID == "" {
				partial = true
			}
		}
		for _, ref := range row.Workspaces {
			add(byName[ref], ref)
		}
		for _, id := range row.WorkspaceIDs {
			add(id, id)
		}
		// A missing or truncated workspace list can still have an aggregate
		// count. Never fabricate matching workspace IDs or project totals.
		refs := max(len(row.Workspaces), len(row.WorkspaceIDs))
		if row.WorkspaceCount == nil && refs == 0 {
			partial = true
			group.incomplete = true
		} else if row.WorkspaceCount != nil && *row.WorkspaceCount > refs {
			group.reported = max(group.reported, *row.WorkspaceCount)
			partial = true
		}
	}
	for key, group := range out {
		if group.count() == 0 && !group.incomplete {
			delete(out, key)
		}
	}
	return out, partial
}

func (u moduleUsage) observations(orgID string, limit int) []telemetry.Observation {
	popularity := map[modulePair]int{}
	for key, group := range u {
		if n := group.count(); n > 0 {
			popularity[key.modulePair] += n
		}
	}
	pairs := slices.SortedFunc(maps.Keys(popularity), func(a, b modulePair) int {
		return cmp.Or(cmp.Compare(popularity[b], popularity[a]), cmp.Compare(a.module, b.module), cmp.Compare(a.version, b.version))
	})
	kept := min(max(0, limit), len(pairs))
	omitted := len(pairs) - kept
	for _, pair := range pairs[kept:] {
		delete(popularity, pair)
	}
	points := []telemetry.Observation{telemetry.NewGauge(telemetry.MetricCardinalityExcluded, telemetry.ScopeOrganization, orgID, float64(omitted),
		telemetry.Attribute{Key: telemetry.AttrEntityType, Value: "module_version"})}
	type bucket struct {
		usageKey
		project string
	}
	counts := make(map[bucket]int)
	latest := make(map[modulePair]struct{})
	for key, group := range u {
		if group.count() == 0 {
			continue
		}
		if _, keep := popularity[key.modulePair]; !keep {
			key = usageKey{modulePair{"other", "other"}, SourceUnknown, StatusUnknown}
		} else if group.latest != "" {
			latest[modulePair{key.module, group.latest}] = struct{}{}
		}
		counts[bucket{key, ""}] += group.count()
		for _, project := range group.workspaces {
			if project != "" {
				counts[bucket{key, project}]++
			}
		}
	}
	for b, count := range counts {
		scope := telemetry.ScopeOrganization
		if b.project != "" {
			scope = telemetry.ScopeProject
		}
		points = append(points, telemetry.NewGauge(MetricModuleWorkspaceCount, scope, orgID, float64(count),
			telemetry.Attribute{Key: AttrModule, Value: b.module},
			telemetry.Attribute{Key: AttrModuleVersion, Value: b.version},
			telemetry.Attribute{Key: AttrSourceType, Value: b.source},
			telemetry.Attribute{Key: AttrVersionStatus, Value: b.status}).WithProject(b.project))
	}
	for pair := range latest {
		points = append(points, telemetry.NewGauge(MetricModuleLatestVersionInfo, telemetry.ScopeOrganization, orgID, 1,
			telemetry.Attribute{Key: AttrModule, Value: pair.module},
			telemetry.Attribute{Key: AttrModuleVersion, Value: pair.version}))
	}
	return append(points, u.adoptionObservations(orgID, latest)...)
}

// Use the cap only to select modules. Counting the retained versions alone
// would inflate adoption when an older version drops into the other bucket.
func (u moduleUsage) adoptionObservations(orgID string, admitted map[modulePair]struct{}) []telemetry.Observation {
	type workspace struct {
		project string
		other   bool
	}
	type moduleUsers struct {
		latest string
		users  map[string]workspace
	}
	byModule := make(map[string]moduleUsers, len(admitted))
	for pair := range admitted {
		byModule[pair.module] = moduleUsers{latest: pair.version, users: make(map[string]workspace)}
	}
	for key, group := range u {
		module, ok := byModule[key.module]
		if !ok || key.source != SourcePrivate {
			continue
		}
		// Omit the whole coordinate if the denominator or latest version is
		// uncertain, even when the incomplete pair itself was not admitted.
		if group.incomplete || group.latest != module.latest || key.version == telemetry.ValueUnknown ||
			len(group.unmatched) != 0 || group.reported != 0 {
			delete(byModule, key.module)
			continue
		}
		for id, project := range group.workspaces {
			if project == "" {
				delete(byModule, key.module)
				break
			}
			module.users[id] = workspace{project: project, other: module.users[id].other || key.version != group.latest}
		}
	}

	var points []telemetry.Observation
	for module, entry := range byModule {
		type counts struct{ latest, other int }
		byProject := map[string]counts{}
		for _, user := range entry.users {
			for _, project := range []string{"", user.project} {
				n := byProject[project]
				if user.other {
					n.other++
				} else {
					n.latest++
				}
				byProject[project] = n
			}
		}
		for project, n := range byProject {
			scope := telemetry.ScopeOrganization
			if project != "" {
				scope = telemetry.ScopeProject
			}
			for label, count := range map[string]int{"latest": n.latest, "other": n.other} {
				points = append(points, telemetry.NewGauge(MetricModuleAdoptionCount, scope, orgID, float64(count),
					telemetry.Attribute{Key: AttrModule, Value: module},
					telemetry.Attribute{Key: AttrAdoption, Value: label}).WithProject(project))
			}
		}
	}
	return points
}

func (u moduleUsage) logs(orgID string, at time.Time) []otlp.LogEvent {
	var events []otlp.LogEvent
	for key, group := range u {
		for id, project := range group.workspaces {
			events = append(events, otlp.LogEvent{
				EventName: semconv.TerraformModuleUsageEvent, ObservedTime: at,
				Action: "module_usage", Body: "Module usage",
				OrganizationID: orgID, WorkspaceID: id, ProjectID: project,
				Attributes: map[string]string{
					AttrModule: key.module, AttrModuleVersion: key.version,
					AttrSourceType: key.source, AttrVersionStatus: key.status,
				},
			})
		}
	}
	return events
}
