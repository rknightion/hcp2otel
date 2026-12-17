package registry

import (
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

// Config configures a registry and dependency adoption Collector.
type Config struct {
	// Writer receives published registry, version, and dependency gauge partitions.
	Writer snapshot.Writer
	// Catalogue validates emitted telemetry observations. When nil,
	// telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...) is used.
	Catalogue *telemetry.Catalogue
	// Inventory supplies workspace Terraform versions without making upstream HTTP calls.
	Inventory inventory.Provider
	// OnModuleSnapshot receives the complete set of joined module usage records
	// after publication, including an empty set when a scan finds no usage.
	// The receiver assigns snapshot event IDs and handles refresh and delivery.
	OnModuleSnapshot func(org config.OrganizationConfig, at time.Time, records []otlp.LogEvent)
	// InventoryMaxAge bounds how old an inventory snapshot may be before its
	// Terraform versions are treated as stale and omitted (defaults to 15m).
	InventoryMaxAge time.Duration
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 30m).
	Interval time.Duration
	// CapabilityRecheckInterval controls how long denied Explorer or Registry
	// endpoints stay suspended after a 401/403/404 (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// PageSize optionally sets page[size] (1..100) on paginated Explorer and Registry queries.
	// Zero lets the upstream server default apply.
	PageSize int
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time

	// LatestTerraformVersion optionally pins the reference stable Terraform SemVer
	// for workspace adoption checks. When empty, the highest stable SemVer observed
	// across the organization's workspaces is used.
	LatestTerraformVersion string
	// LatestModuleVersions optionally maps canonical module coordinates
	// (for example "namespace/name/provider" or "host/namespace/name/provider")
	// to a known latest stable SemVer when registry metadata omits it.
	LatestModuleVersions map[string]string
	// LatestProviderVersions optionally maps canonical provider coordinates
	// (for example "hashicorp/aws") to a known latest stable SemVer when
	// registry metadata omits it.
	LatestProviderVersions map[string]string
}

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
}

// WithJobInterval overrides the polling interval for the registry job.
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

// Snapshot summarizes a completed registry and dependency adoption scan for an
// organization using only bounded counts and status classifications (never raw
// source URLs or module paths).
type Snapshot struct {
	OrganizationName        string
	OrganizationID          string
	Host                    string
	CollectedAt             time.Time
	Coverage                snapshot.Coverage
	TerraformVersions       map[string]int
	RegistryModules         map[string]int
	RegistryProviders       map[string]int
	ModuleAdoption          map[DependencyBucket]int
	ProviderAdoption        map[DependencyBucket]int
	OutdatedCounts          map[OutdatedBucket]int
	InventoryAvailable      bool
	InventoryStale          bool
	RegistryModulesDenied   bool
	RegistryProvidersDenied bool
	ExplorerModulesDenied   bool
	ExplorerProvidersDenied bool
}

// DependencyBucket identifies an aggregated dependency adoption bucket by
// source classification and SemVer status.
type DependencyBucket struct {
	SourceType    string
	VersionStatus string
}

// OutdatedBucket identifies an outdated dependency count bucket by kind and
// source classification.
type OutdatedBucket struct {
	Kind       string
	SourceType string
}
