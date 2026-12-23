package app

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/promexporter"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/access"
	"github.com/rknightion/hcp2otel/internal/terraform/agents"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/cost"
	"github.com/rknightion/hcp2otel/internal/terraform/governance"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/nativemetrics"
	"github.com/rknightion/hcp2otel/internal/terraform/policy"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
	"github.com/rknightion/hcp2otel/internal/terraform/rundetail"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/schedule"
	"github.com/rknightion/hcp2otel/internal/terraform/stacks"
	"github.com/rknightion/hcp2otel/internal/terraform/state"
	"github.com/rknightion/hcp2otel/internal/terraform/subscription"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
	"github.com/rknightion/hcp2otel/internal/terraform/vcs"
)

const (
	defaultAdminReadHeaderTimeout = 5 * time.Second
	defaultAdminReadTimeout       = 10 * time.Second
	defaultAdminWriteTimeout      = 30 * time.Second
	defaultAdminIdleTimeout       = 60 * time.Second

	snapshotStateEntityID = "cumulative_v1"
)

var (
	// ErrAlreadyStarted indicates Service.Start was called more than once.
	ErrAlreadyStarted = errors.New("app: service already started")
	// ErrStopped indicates Service.Start was called after Shutdown.
	ErrStopped = errors.New("app: service stopped")

	snapshotStateStreamKey = checkpoint.StreamKey{
		Product:      "hcp2otel",
		Source:       "service",
		Organization: "_global",
		Stream:       "snapshot_state",
	}
)

// Service composes all runtime components of hcp2otel: checkpoint persistence,
// snapshot storage, rolling request budget, bounded collector scheduler,
// Terraform collectors, OTLP exporter pipeline, Prometheus pull listener, and
// private admin health/readiness/status HTTP listener.
type Service struct {
	cfg       config.Config
	version   string
	resource  telemetry.Resource
	features  promexporter.FeatureGates
	clock     scheduler.Clock
	logger    *slog.Logger
	catalogue *telemetry.Catalogue

	checkpoints   *checkpoint.Store
	snapshotStore *snapshot.Store
	budget        *scheduler.Budget
	scheduler     *scheduler.Scheduler
	otlpPipeline  *otlp.Pipeline
	details       *detailLogs
	promServer    *promexporter.Server

	adminListener net.Listener
	adminServer   *http.Server

	orgClients      map[string]*transport.OrgClients
	invCollector    *inventory.Collector
	runsCollector   *runs.Collector
	assessCollector *assessments.Collector
	auditDeliverers []auditDeliverer
	webhookHooks    []WebhookHook

	otlpMetricsInterval time.Duration
	outboxDrainInterval time.Duration
	stateSaveInterval   time.Duration
	shutdownTimeout     time.Duration

	mu           sync.Mutex
	started      bool
	stopping     bool
	stopped      bool
	startedAt    time.Time
	startedHooks []WebhookHook
	loopCancel   context.CancelFunc
	loopsWG      sync.WaitGroup
	serversWG    sync.WaitGroup
	fatalErrCh   chan error
	shutdownOnce sync.Once
	shutdownErr  error

	drainMu sync.Mutex
	saveMu  *sync.Mutex
}

// New validates cfg, opens the single-writer checkpoint store, restores
// persisted cumulative snapshot state, constructs enabled exporters and
// collectors, registers scheduler jobs, and binds active HTTP listeners
// without starting background workers until Start or Run is called.
func New(cfg config.Config, opts ...Option) (*Service, error) {
	so := serviceOptions{
		version:         defaultVersion,
		clock:           scheduler.SystemClock{},
		logger:          slog.Default(),
		shutdownTimeout: DefaultShutdownTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&so)
		}
	}

	normCfg, err := normalizeConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("app: invalid configuration: %w", err)
	}

	cat, err := BuildCatalogue(so.extraInstruments...)
	if err != nil {
		return nil, err
	}

	instanceID := strings.TrimSpace(so.instanceID)
	if instanceID == "" {
		instanceID, err = generateInstanceID()
		if err != nil {
			return nil, fmt.Errorf("app: generate instance id: %w", err)
		}
	}
	res, err := telemetry.NewResource(so.version, instanceID)
	if err != nil {
		return nil, fmt.Errorf("app: build resource: %w", err)
	}

	features := promexporter.FeaturesForConfig(normCfg)

	var cleanups []func()
	cleanupOnErr := true
	defer func() {
		if !cleanupOnErr {
			return
		}
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()

	checkpoints, err := checkpoint.Open(normCfg.Checkpoint.Directory, &checkpoint.Options{
		Clock:               so.clock.Now,
		MaxOutboxBytes:      normCfg.Checkpoint.MaxOutboxBytes,
		MaxTotalOutboxBytes: normCfg.Checkpoint.MaxOutboxBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("app: open checkpoint store %q: %w", normCfg.Checkpoint.Directory, err)
	}
	cleanups = append(cleanups, func() { _ = checkpoints.Close() })

	snapStore, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(so.clock.Now),
		snapshot.WithResource(res),
	)
	if err != nil {
		return nil, fmt.Errorf("app: create snapshot store: %w", err)
	}

	if err := restoreSnapshotState(checkpoints, snapStore, normCfg.Terraform.Organizations, so.logger); err != nil {
		return nil, fmt.Errorf("app: restore persisted snapshot state: %w", err)
	}

	var otlpPipeline *otlp.Pipeline
	if features.OTLPMetricsEnabled || features.OTLPLogsEnabled || features.OTLPTracesEnabled {
		pipeOpts := make([]otlp.Option, 0, 3+len(so.otlpOpts))
		pipeOpts = append(pipeOpts,
			otlp.WithCatalogue(cat),
			otlp.WithCounterWriter(snapStore),
			otlp.WithClock(so.clock.Now),
		)
		pipeOpts = append(pipeOpts, so.otlpOpts...)
		otlpPipeline, err = otlp.NewPipeline(context.Background(), normCfg.OTLP, res, pipeOpts...)
		if err != nil {
			return nil, fmt.Errorf("app: create otlp pipeline: %w", err)
		}
		cleanups = append(cleanups, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = otlpPipeline.Shutdown(ctx)
		})
	}

	var extraOverrides []scheduler.BudgetOverride
	hasAudit := false
	hasNative := false
	for _, org := range normCfg.Terraform.Organizations {
		if promexporter.AuditInputEnabled(normCfg, org) {
			hasAudit = true
		}
		if org.NativeMetrics.Enabled {
			hasNative = true
		}
	}
	if hasAudit {
		extraOverrides = append(extraOverrides, audit.DefaultBudgetOverride())
	}
	if hasNative {
		extraOverrides = append(extraOverrides, scheduler.BudgetOverride{
			Name:     nativemetrics.CollectorName,
			Source:   schedule.SourceNativeMetrics,
			Scope:    scheduler.BucketScopeOrganization,
			Limit:    scheduler.RateLimit{Limit: 10, Window: time.Second},
			Isolated: true,
		})
	}

	budgetOpts := []schedule.BudgetOption{
		schedule.WithBudgetClock(so.clock),
		schedule.WithRequestRecorder(snapStore),
		schedule.WithCatalogue(cat),
	}
	if len(extraOverrides) > 0 {
		budgetOpts = append(budgetOpts, schedule.WithExtraOverrides(extraOverrides...))
	}
	budget, err := schedule.NewBudgetFromConfig(normCfg.Scheduler, budgetOpts...)
	if err != nil {
		return nil, fmt.Errorf("app: create request budget: %w", err)
	}

	orgIDByName := make(map[string]string, len(normCfg.Terraform.Organizations))
	nameOnlyOrgs := make(map[string]bool)
	for _, org := range normCfg.Terraform.Organizations {
		if org.ID != "" {
			orgIDByName[org.EffectiveName()] = org.ID
		} else {
			nameOnlyOrgs[org.EffectiveName()] = true
		}
	}
	// The inventory collector learns the immutable ID of organisations
	// configured without one; it is created after the adapter, so look it up late.
	var invForOrgIDs *inventory.Collector
	resolveOrgID := func(name string) string {
		if invForOrgIDs == nil {
			return ""
		}
		return invForOrgIDs.ResolvedOrganizationID(name)
	}
	transportAdapter := schedule.NewTransportAdapter(budget,
		schedule.WithOrganizationIDs(orgIDByName),
		schedule.WithOrganizationIDResolver(resolveOrgID))

	clientOpts := transport.OrgClientOptions{
		Version:       so.version,
		Clock:         so.clock,
		BudgetHook:    transportAdapter,
		Observer:      transportAdapter,
		ReadErrorHook: schedule.CountReadError,
	}
	if so.transportRetry != nil {
		clientOpts.Retry = *so.transportRetry
	}

	orgClients := make(map[string]*transport.OrgClients, len(normCfg.Terraform.Organizations))
	for _, org := range normCfg.Terraform.Organizations {
		oc, clientErr := buildOrgClients(org, clientOpts, otlpPipeline)
		if clientErr != nil {
			return nil, fmt.Errorf("app: build transport clients for %q: %w", org.EffectiveName(), clientErr)
		}
		orgClients[org.EffectiveName()] = oc
	}

	schedCfg := scheduler.Config{
		Workers:       normCfg.Scheduler.Workers,
		Clock:         so.clock,
		ClassifyError: schedule.ClassifyError,
		Budget:        budget,
		OnJobResult: func(r scheduler.JobResult) {
			snapStore.RecordFailureClass(r.Partition, string(r.Kind))
			orgID := r.Partition.OrganizationID
			if nameOnlyOrgs[orgID] {
				orgID = resolveOrgID(orgID)
			}
			errorCounts := make(map[string]int, len(r.Errors))
			for kind, n := range r.Errors {
				errorCounts[string(kind)] = n
			}
			if err := snapStore.RecordCollection(orgID, r.Partition.Collector, string(r.Kind), r.Duration, errorCounts); err != nil {
				so.logger.Warn("collection metrics not recorded", "collector", r.Partition.Collector, "error", err)
			}
		},
	}
	snapStore.SetOrganizationIDResolver(resolveOrgID)
	if so.hasInitialJitter {
		schedCfg.InitialJitter = so.initialJitter
	}
	sched, err := scheduler.New(schedCfg)
	if err != nil {
		return nil, fmt.Errorf("app: create scheduler: %w", err)
	}

	wsLimit := normCfg.Cardinality.Limit()
	invCollector, err := inventory.NewCollector(inventory.Config{
		Writer:         snapStore,
		Catalogue:      cat,
		WorkspaceLimit: &wsLimit,
		Interval:       normCfg.Scheduler.InventoryInterval.Std(),
		Clock:          so.clock.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("app: create inventory collector: %w", err)
	}
	invForOrgIDs = invCollector
	// Every collector that reads the inventory trusts it for as long as its own
	// metrics last.
	inventoryMaxAge := snapshot.DefaultStaleMultiplier * normCfg.Scheduler.InventoryInterval.Std()

	saveMu := &sync.Mutex{}

	emitTransitionLogs := features.OTLPLogsEnabled
	runsOverlap := normCfg.Scheduler.RunsOverlapDuration()
	runsCollector, err := runs.NewCollector(runs.Config{
		Writer:             snapStore,
		Checkpoints:        checkpoints,
		Inventory:          invCollector,
		Catalogue:          cat,
		WorkspaceLimit:     &wsLimit,
		Interval:           normCfg.Scheduler.RunsInterval.Std(),
		InitialLookback:    normCfg.Scheduler.RunsInitialLookback.Std(),
		Overlap:            &runsOverlap,
		EmitTransitionLogs: &emitTransitionLogs,
		Observers:          so.runObservers,
		CommitMetricDeltas: func(streamKey checkpoint.StreamKey, seqs []uint64, deltas []telemetry.Observation) error {
			return commitRunMetricDeltas(saveMu, cat, snapStore, checkpoints, so.clock.Now, streamKey, seqs, deltas)
		},
		Clock: so.clock.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("app: create runs collector: %w", err)
	}

	var assessLogSink otlp.LogSink
	var details *detailLogs
	if otlpPipeline != nil && otlpPipeline.LogsEnabled() {
		details = newDetailLogs(otlpPipeline, invCollector, normCfg.Terraform.Organizations)
		assessLogSink = details
	}
	assessCollector, err := assessments.NewCollector(assessments.Config{
		Writer:         snapStore,
		Inventory:      invCollector,
		Catalogue:      cat,
		WorkspaceLimit: &wsLimit,
		LogSink:        assessLogSink,
		Interval:       normCfg.Scheduler.AssessmentsInterval.Std(),
		Clock:          so.clock.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("app: create assessments collector: %w", err)
	}

	if details != nil {
		details.health = assessCollector
	}

	agentsCollector, err := agents.NewCollector(agents.Config{
		Writer:    snapStore,
		Catalogue: cat,
		Inventory: invCollector,
		QueuedWork: agents.RunsQueuedWork{
			Runs:            runsCollector,
			Inventory:       invCollector,
			InventoryMaxAge: inventoryMaxAge,
			Clock:           so.clock.Now,
		},
		InventoryMaxAge: inventoryMaxAge,
		Interval:        normCfg.Scheduler.AgentsInterval.Std(),
		Clock:           so.clock.Now,
	})
	if err != nil {
		return nil, fmt.Errorf("app: create agents collector: %w", err)
	}

	policyOrgs := make(map[string]bool)
	rundetailOrgs := make(map[string]bool)
	moduleEnabled := func(org config.OrganizationConfig) bool {
		return org.Signals.ModuleUsage.MetricsEnabled() || (features.OTLPLogsEnabled && org.Signals.ModuleUsage.LogsEnabled())
	}
	anyRegistry := so.optionalCollectors.Registry
	anyState := so.optionalCollectors.State
	anySubscriptions := so.optionalCollectors.Subscriptions
	anyVCS := so.optionalCollectors.VCS
	for _, org := range normCfg.Terraform.Organizations {
		orgKey := org.EffectiveName()
		if org.Collectors.Policies {
			policyOrgs[orgKey] = true
		}
		if org.Collectors.RunDetails {
			rundetailOrgs[orgKey] = true
		}
		if org.Collectors.Registry || moduleEnabled(org) {
			anyRegistry = true
		}
		if org.Collectors.State {
			anyState = true
		}
		if org.Collectors.Subscriptions {
			anySubscriptions = true
		}
		if org.Collectors.VCS {
			anyVCS = true
		}
	}

	var policyCollector *policy.Collector
	policyPartitions := make(map[string]snapshot.PartitionKey, len(policyOrgs))
	if len(policyOrgs) > 0 {
		emitPolicyLogs := emitTransitionLogs
		policyCollector, err = policy.NewCollector(policy.Config{
			Writer:                    snapStore,
			Checkpoints:               checkpoints,
			Inventory:                 invCollector,
			Catalogue:                 cat,
			WorkspaceLimit:            &wsLimit,
			Interval:                  normCfg.Scheduler.PoliciesInterval.Std(),
			EmitDecisionLogs:          &emitPolicyLogs,
			CollectPolicySetOutcomes:  true,
			CollectTaskResultOutcomes: true,
			OnHint: func(org config.OrganizationConfig) {
				if pk, ok := policyPartitions[org.EffectiveName()]; ok {
					sched.Trigger(pk)
				}
			},
			Clock: so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create policy collector: %w", err)
		}
		runsCollector.RegisterObserver(orgScopedObserver(policyOrgs, policyCollector))
	}

	var rundetailCollector *rundetail.Collector
	rundetailPartitions := make(map[string]snapshot.PartitionKey, len(rundetailOrgs))
	if len(rundetailOrgs) > 0 {
		rundetailCollector, err = rundetail.NewCollector(rundetail.Config{
			Writer:         snapStore,
			Checkpoints:    checkpoints,
			Inventory:      invCollector,
			Catalogue:      cat,
			WorkspaceLimit: &wsLimit,
			EmitOutboxLogs: emitTransitionLogs,
			Interval:       normCfg.Scheduler.RunDetailsInterval.Std(),
			OnQueueActivity: func(org config.OrganizationConfig, _ snapshot.PartitionKey) {
				if pk, ok := rundetailPartitions[org.EffectiveName()]; ok {
					sched.Trigger(pk)
				}
			},
			Clock: so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create rundetail collector: %w", err)
		}
		runsCollector.RegisterObserver(orgScopedObserver(rundetailOrgs, rundetailCollector))
	}

	var registryCollector *registry.Collector
	if anyRegistry {
		var onModules func(config.OrganizationConfig, time.Time, []otlp.LogEvent)
		if details != nil {
			onModules = details.moduleSnapshot
		}
		registryCollector, err = registry.NewCollector(registry.Config{
			OnModuleSnapshot: onModules,
			Writer:           snapStore,
			Inventory:        invCollector,
			InventoryMaxAge:  inventoryMaxAge,
			Catalogue:        cat,
			Interval:         resolveOptionalInterval(so.optionalCollectors.RegistryInterval, normCfg.Scheduler.RegistryInterval.Std()),
			Clock:            so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create registry collector: %w", err)
		}
	}

	var stateCollector *state.Collector
	if anyState {
		stateCollector, err = state.NewCollector(state.Config{
			Writer:          snapStore,
			Inventory:       invCollector,
			InventoryMaxAge: inventoryMaxAge,
			Catalogue:       cat,
			Interval:        resolveOptionalInterval(so.optionalCollectors.StateInterval, normCfg.Scheduler.StateInterval.Std()),
			Clock:           so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create state collector: %w", err)
		}
	}

	var subscriptionCollector *subscription.Collector
	if anySubscriptions {
		subscriptionCollector, err = subscription.NewCollector(subscription.Config{
			Writer:    snapStore,
			Inventory: invCollector,
			Catalogue: cat,
			Interval:  resolveOptionalInterval(so.optionalCollectors.SubscriptionsInterval, normCfg.Scheduler.SubscriptionsInterval.Std()),
			Clock:     so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create subscription collector: %w", err)
		}
	}

	var vcsCollector *vcs.Collector
	if anyVCS {
		vcsCollector, err = vcs.NewCollector(vcs.Config{
			Writer:    snapStore,
			Inventory: invCollector,
			Catalogue: cat,
			Interval:  resolveOptionalInterval(so.optionalCollectors.VCSInterval, normCfg.Scheduler.VCSInterval.Std()),
			Clock:     so.clock.Now,
		})
		if err != nil {
			return nil, fmt.Errorf("app: create vcs collector: %w", err)
		}
	}

	var auditDeliverers []auditDeliverer
	for i, org := range normCfg.Terraform.Organizations {
		orgKey := org.EffectiveName()
		oc := orgClients[orgKey]
		// Job IDs use a key fixed for the life of the process, never the
		// configured name, so learning the ID later never re-keys a job.
		jobKey := scheduler.OrganizationJobKey(org, i+1)
		register := func(job scheduler.Job) error {
			return sched.Register(withOrganizationJobKey(job, jobKey))
		}

		if org.Collectors.InventoryEnabled() {
			job := details.observe(invCollector.Job(org, oc.API), org)
			if registryCollector != nil {
				job = publishPendingRegistry(job, registryCollector, orgKey, so.logger)
			}
			if err := register(job); err != nil {
				return nil, fmt.Errorf("app: register inventory job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.RunsEnabled() {
			if err := register(runsCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register runs job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.AssessmentsEnabled() {
			if err := register(details.observe(assessCollector.Job(org, oc.API), org)); err != nil {
				return nil, fmt.Errorf("app: register assessments job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.AgentsEnabled() {
			if err := register(agentsCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register agents job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.Policies && policyCollector != nil {
			job := policyCollector.Job(org, oc.API)
			policyPartitions[orgKey] = job.Partition
			if err := register(job); err != nil {
				return nil, fmt.Errorf("app: register policy job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.CostEstimates {
			costCollector, costErr := cost.NewCollector(cost.Config{
				Writer:                 snapStore,
				Checkpoints:            checkpoints,
				Inventory:              invCollector,
				InventoryMaxAge:        inventoryMaxAge,
				Catalogue:              cat,
				WorkspaceLimit:         &wsLimit,
				Interval:               normCfg.Scheduler.CostEstimatesInterval.Std(),
				FinancialDetailEnabled: org.Collectors.CostFinancialDetail,
				Clock:                  so.clock.Now,
			})
			if costErr != nil {
				return nil, fmt.Errorf("app: create cost collector for %q: %w", orgKey, costErr)
			}
			job := costCollector.Job(org, oc.API)
			if err := register(job); err != nil {
				return nil, fmt.Errorf("app: register cost job for %q: %w", orgKey, err)
			}
			jobPart := job.Partition
			runsCollector.RegisterObserver(runs.ChangeObserverFunc(func(ctx context.Context, changedOrg config.OrganizationConfig, changes []runs.ChangedRun) {
				if changedOrg.EffectiveName() != orgKey {
					return
				}
				costCollector.OnRunsChanged(ctx, changedOrg, changes)
				sched.Trigger(jobPart)
			}))
		}
		if org.Collectors.RunDetails && rundetailCollector != nil {
			job := rundetailCollector.Job(org, oc.API)
			rundetailPartitions[orgKey] = job.Partition
			if err := register(job); err != nil {
				return nil, fmt.Errorf("app: register rundetail job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.Tokens {
			accessCollector, accErr := access.NewCollector(access.Config{
				Writer:                   snapStore,
				Catalogue:                cat,
				Inventory:                invCollector,
				Interval:                 normCfg.Scheduler.TokensInterval.Std(),
				Clock:                    so.clock.Now,
				CollectTokenTTLPolicies:  org.Collectors.TokenTTLPolicies,
				CollectOrganizationToken: org.Collectors.OrganizationToken,
				CollectAgentTokens:       org.Collectors.AgentTokens,
				CollectProjectTeamAccess: org.Collectors.ProjectTeamAccess,
			})
			if accErr != nil {
				return nil, fmt.Errorf("app: create access collector for %q: %w", orgKey, accErr)
			}
			if err := register(accessCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register tokens job for %q: %w", orgKey, err)
			}
		}
		if promexporter.AuditInputEnabled(normCfg, org) {
			if org.ID != "" {
				acfg := audit.FromOrganizationConfig(org, org.ID, oc.Audit, checkpoints, details, snapStore)
				acfg.Clock = so.clock.Now
				ac, acErr := audit.NewCollector(acfg)
				if acErr != nil {
					return nil, fmt.Errorf("app: create audit collector for %q: %w", orgKey, acErr)
				}
				auditDeliverers = append(auditDeliverers, eagerAuditDeliverer{collector: ac})
				if err := register(ac.Job()); err != nil {
					return nil, fmt.Errorf("app: register audit job for %q: %w", orgKey, err)
				}
			} else {
				// Defer constructing audit.Collector until the immutable organization
				// ID is resolved from inventory or /api/v2/organizations/{name}.
				lazy := newLazyAuditRunner(org, jobKey, oc.API, oc.Audit, invCollector, checkpoints, details, snapStore, so.clock.Now)
				auditDeliverers = append(auditDeliverers, lazy)
				if err := register(lazy.Job()); err != nil {
					return nil, fmt.Errorf("app: register lazy audit job for %q: %w", orgKey, err)
				}
			}
		}
		if org.NativeMetrics.Enabled {
			nmc, nmErr := nativemetrics.NewCollector(nativemetrics.Config{
				Client:           oc.NativeMetrics,
				OrganizationID:   org.ID,
				OrganizationName: orgKey,
				Principal:        org.EffectivePrincipal(),
				Interval:         org.NativeMetrics.Interval.Std(),
				WorkspaceLimit:   &wsLimit,
				Catalogue:        cat,
				Reader:           snapStore,
				Writer:           snapStore,
				Clock:            so.clock.Now,
			})
			if nmErr != nil {
				return nil, fmt.Errorf("app: create native metrics collector for %q: %w", orgKey, nmErr)
			}
			if err := register(nmc.NewJob()); err != nil {
				return nil, fmt.Errorf("app: register native metrics job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.Stacks || so.optionalCollectors.Stacks {
			stacksCollector, stErr := stacks.NewCollector(stacks.Config{
				Writer:             snapStore,
				Inventory:          invCollector,
				Catalogue:          cat,
				Interval:           resolveOptionalInterval(so.optionalCollectors.StacksInterval, normCfg.Scheduler.StacksInterval.Std()),
				IncludeDeployments: org.Collectors.StackDeployments,
				Clock:              so.clock.Now,
			})
			if stErr != nil {
				return nil, fmt.Errorf("app: create stacks collector for %q: %w", orgKey, stErr)
			}
			if err := register(stacksCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register stacks job for %q: %w", orgKey, err)
			}
		}
		if moduleEnabled(org) {
			if err := register(registryCollector.ModuleJob(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register module usage job for %q: %w", orgKey, err)
			}
		}
		if (org.Collectors.Registry || so.optionalCollectors.Registry) && registryCollector != nil {
			if err := register(registryCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register registry job for %q: %w", orgKey, err)
			}
		}
		if org.Collectors.Governance || so.optionalCollectors.Governance {
			governanceCollector, govErr := governance.NewCollector(governance.Config{
				Writer:                    snapStore,
				Inventory:                 invCollector,
				Catalogue:                 cat,
				WorkspaceLimit:            &wsLimit,
				Interval:                  resolveOptionalInterval(so.optionalCollectors.GovernanceInterval, normCfg.Scheduler.GovernanceInterval.Std()),
				IncludeRecoverableItems:   org.Collectors.RecoverableItems,
				IncludeWorkspaceTransfers: org.Collectors.WorkspaceTransfers,
				IncludeHYOK:               org.Collectors.HYOK,
				Clock:                     so.clock.Now,
			})
			if govErr != nil {
				return nil, fmt.Errorf("app: create governance collector for %q: %w", orgKey, govErr)
			}
			if err := register(governanceCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register governance job for %q: %w", orgKey, err)
			}
		}
		if (org.Collectors.State || so.optionalCollectors.State) && stateCollector != nil {
			if err := register(stateCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register state job for %q: %w", orgKey, err)
			}
		}
		if (org.Collectors.Subscriptions || so.optionalCollectors.Subscriptions) && subscriptionCollector != nil {
			if err := register(subscriptionCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register subscription job for %q: %w", orgKey, err)
			}
		}
		if (org.Collectors.VCS || so.optionalCollectors.VCS) && vcsCollector != nil {
			if err := register(vcsCollector.Job(org, oc.API)); err != nil {
				return nil, fmt.Errorf("app: register vcs job for %q: %w", orgKey, err)
			}
		}
	}

	var promServer *promexporter.Server
	if normCfg.Prometheus.Enabled {
		promCfg := normCfg.Prometheus
		if so.promListenOverride != "" {
			promCfg.Listen = so.promListenOverride
		}
		promServer, err = promexporter.NewServer(promCfg, snapStore, promexporter.WithServerResource(res))
		if err != nil {
			return nil, fmt.Errorf("app: create prometheus server: %w", err)
		}
		cleanups = append(cleanups, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = promServer.Shutdown(ctx)
		})
	}

	adminListen := normCfg.Admin.Listen
	if so.adminListenOverride != "" {
		adminListen = so.adminListenOverride
	}
	adminLn, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", adminListen)
	if err != nil {
		return nil, fmt.Errorf("app: listen admin on %q: %w", adminListen, err)
	}
	cleanups = append(cleanups, func() { _ = adminLn.Close() })

	metricsInterval, outboxInterval, stateInterval := resolveLoopIntervals(normCfg, so)

	svc := &Service{
		cfg:                 normCfg,
		version:             so.version,
		resource:            res,
		features:            features,
		clock:               so.clock,
		logger:              so.logger,
		catalogue:           cat,
		checkpoints:         checkpoints,
		snapshotStore:       snapStore,
		budget:              budget,
		scheduler:           sched,
		otlpPipeline:        otlpPipeline,
		details:             details,
		promServer:          promServer,
		adminListener:       adminLn,
		orgClients:          orgClients,
		invCollector:        invCollector,
		runsCollector:       runsCollector,
		assessCollector:     assessCollector,
		auditDeliverers:     auditDeliverers,
		webhookHooks:        resolveWebhookHooks(normCfg, so.webhookHooks),
		otlpMetricsInterval: metricsInterval,
		outboxDrainInterval: outboxInterval,
		stateSaveInterval:   stateInterval,
		shutdownTimeout:     so.shutdownTimeout,
		fatalErrCh:          make(chan error, 4),
		saveMu:              saveMu,
	}

	adminHandler := so.adminHandler
	if adminHandler == nil {
		adminHandler = svc.defaultAdminHandler()
	}
	svc.adminServer = &http.Server{
		Addr:              adminLn.Addr().String(),
		Handler:           adminHandler,
		ReadHeaderTimeout: defaultAdminReadHeaderTimeout,
		ReadTimeout:       defaultAdminReadTimeout,
		WriteTimeout:      defaultAdminWriteTimeout,
		IdleTimeout:       defaultAdminIdleTimeout,
	}

	// Register pluggable extra collectors with access to all shared dependencies.
	deps := svc.dependencies()
	for i, fn := range so.extraCollectors {
		jobs, extraErr := fn(deps)
		if extraErr != nil {
			return nil, fmt.Errorf("app: extra collector[%d]: %w", i, extraErr)
		}
		for _, job := range jobs {
			if err := sched.Register(job); err != nil {
				return nil, fmt.Errorf("app: register extra collector[%d] job %q: %w", i, job.ID, err)
			}
		}
	}

	cleanupOnErr = false
	return svc, nil
}

// publishPendingRegistry lets a registry scan that ran before the inventory, as
// after a restart, add its inventory metrics without waiting for its next poll.
func publishPendingRegistry(job scheduler.Job, reg *registry.Collector, orgKey string, logger *slog.Logger) scheduler.Job {
	run := job.Run
	job.Run = func(ctx context.Context, rc scheduler.RunContext) error {
		if err := run(ctx, rc); err != nil {
			return err
		}
		// The inventory itself succeeded, so this failure is only logged.
		if err := reg.PublishPending(ctx, orgKey); err != nil {
			logger.WarnContext(ctx, "publish registry metrics after inventory", "organization", orgKey, "error", err)
		}
		return nil
	}
	return job
}

func (s *Service) dependencies() CollectorDependencies {
	return CollectorDependencies{
		Config:      s.cfg,
		Catalogue:   s.catalogue,
		Snapshot:    s.snapshotStore,
		Checkpoints: s.checkpoints,
		Inventory:   s.invCollector,
		Runs:        s.runsCollector,
		Assessments: s.assessCollector,
		OTLP:        s.otlpPipeline,
		Scheduler:   s.scheduler,
		Budget:      s.budget,
		OrgClients:  maps.Clone(s.orgClients),
		Clock:       s.clock,
	}
}

// Start launches the admin HTTP server, optional Prometheus HTTP server,
// webhook hooks, collector scheduler, OTLP export loops, durable outbox
// drainer, and periodic snapshot state persistence. Call Shutdown to stop
// cleanly.
func (s *Service) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return ErrAlreadyStarted
	}
	if s.stopping || s.stopped {
		s.mu.Unlock()
		return ErrStopped
	}
	loopCtx, loopCancel := context.WithCancel(ctx)
	s.loopCancel = loopCancel
	s.started = true
	s.startedAt = s.clock.Now().UTC()
	s.mu.Unlock()

	// Start admin HTTP server.
	s.serversWG.Add(1)
	go func() {
		defer s.serversWG.Done()
		if err := s.adminServer.Serve(s.adminListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.reportFatal(fmt.Errorf("admin server: %w", err))
		}
	}()

	// Start optional Prometheus HTTP server.
	if s.promServer != nil {
		s.serversWG.Add(1)
		go func() {
			defer s.serversWG.Done()
			if err := s.promServer.Serve(); err != nil {
				s.reportFatal(fmt.Errorf("prometheus server: %w", err))
			}
		}()
	}

	// Start webhook ingress hooks before scheduler ticks begin.
	deps := s.dependencies()
	for i, hook := range s.webhookHooks {
		if err := hook.Start(loopCtx, deps); err != nil {
			_ = s.Shutdown(context.Background())
			return fmt.Errorf("app: start webhook hook[%d]: %w", i, err)
		}
		s.mu.Lock()
		s.startedHooks = append(s.startedHooks, hook)
		s.mu.Unlock()
	}

	// Start collector scheduler.
	if err := s.scheduler.Start(loopCtx); err != nil {
		_ = s.Shutdown(context.Background())
		return fmt.Errorf("app: start scheduler: %w", err)
	}

	// Start OTLP periodic metrics push loop when enabled.
	if s.otlpPipeline != nil && s.otlpPipeline.MetricsEnabled() {
		s.loopsWG.Add(1)
		go func() {
			defer s.loopsWG.Done()
			_ = s.otlpPipeline.StartMetricsLoop(loopCtx, s.snapshotStore, s.otlpMetricsInterval)
		}()
	}

	// Start durable log outbox drainer when OTLP logs are enabled.
	if s.otlpPipeline != nil && s.otlpPipeline.LogsEnabled() {
		s.loopsWG.Add(1)
		go func() {
			defer s.loopsWG.Done()
			s.runOutboxLoop(loopCtx)
		}()
	}

	// Start periodic cumulative state persistence loop.
	s.loopsWG.Add(1)
	go func() {
		defer s.loopsWG.Done()
		s.runStatePersistLoop(loopCtx)
	}()

	return nil
}

// Run starts the service, blocks until ctx is canceled or a fatal listener
// error occurs, and then performs a bounded graceful Shutdown.
func (s *Service) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.Start(ctx); err != nil {
		return err
	}

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-s.fatalErrCh:
		runErr = err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
	defer cancel()
	shutdownErr := s.Shutdown(shutdownCtx)
	return errors.Join(runErr, shutdownErr)
}

// Shutdown stops webhook admission, shuts down the scheduler and waits for
// in-flight collector ticks, performs a final OTLP log outbox drain and
// snapshot metrics flush, persists cumulative snapshot state to
// checkpoint.Store, stops HTTP listeners, and closes checkpoint.Store within
// ctx's deadline. Shutdown is idempotent.
func (s *Service) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.shutdownTimeout)
		defer cancel()
	}

	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		wasStarted := s.started
		s.stopping = true
		loopCancel := s.loopCancel
		hooks := slices.Clone(s.startedHooks)
		s.mu.Unlock()

		var errs []error

		// 1. Stop webhook ingress hooks first so no new hints arrive during drain.
		for i := len(hooks) - 1; i >= 0; i-- {
			if err := hooks[i].Shutdown(ctx); err != nil {
				errs = append(errs, fmt.Errorf("app: shutdown webhook hook[%d]: %w", i, err))
			}
		}

		// 2. Stop scheduler admission and wait for in-flight ticks to complete.
		if err := s.scheduler.Shutdown(ctx); err != nil {
			errs = append(errs, fmt.Errorf("app: shutdown scheduler: %w", err))
		}

		// 3. Stop background loops and wait for exit.
		if loopCancel != nil {
			loopCancel()
		}
		if wasStarted {
			s.loopsWG.Wait()
		}

		// 4. Final durable log outbox drain + final OTLP snapshot export before
		// closing the OTLP pipeline.
		if wasStarted && s.otlpPipeline != nil {
			if s.otlpPipeline.LogsEnabled() {
				if _, err := s.DrainOutbox(ctx); err != nil && !errors.Is(err, context.Canceled) {
					s.logger.Warn("final outbox drain incomplete during shutdown", "error", otlp.SanitizeErrorMessage(err.Error()))
				}
			}
			if s.otlpPipeline.MetricsEnabled() {
				view := s.snapshotStore.Read()
				if err := s.otlpPipeline.ExportSnapshot(ctx, view); err != nil && !errors.Is(err, context.Canceled) {
					s.logger.Warn("final otlp metrics flush incomplete during shutdown", "error", otlp.SanitizeErrorMessage(err.Error()))
				}
			}
		}

		// 5. Shut down OTLP pipeline (flushes queued items and closes transports).
		if s.otlpPipeline != nil {
			if err := s.otlpPipeline.Shutdown(ctx); err != nil {
				errs = append(errs, fmt.Errorf("app: shutdown otlp pipeline: %w", err))
			}
		}

		// 6. Persist final cumulative snapshot state into checkpoint.Store while
		// all writers are quiesced and before closing the database.
		if err := s.PersistState(); err != nil && !errors.Is(err, checkpoint.ErrClosed) {
			errs = append(errs, fmt.Errorf("app: persist snapshot state: %w", err))
		}

		// 7. Shut down Prometheus HTTP server.
		if s.promServer != nil {
			if err := s.promServer.Shutdown(ctx); err != nil {
				errs = append(errs, fmt.Errorf("app: shutdown prometheus server: %w", err))
			}
		}

		// 8. Shut down Admin HTTP server (closing the bound listener if never served).
		if !wasStarted {
			if err := s.adminListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, fmt.Errorf("app: close admin listener: %w", err))
			}
		}
		if err := s.adminServer.Shutdown(ctx); err != nil {
			_ = s.adminServer.Close()
			errs = append(errs, fmt.Errorf("app: shutdown admin server: %w", err))
		}

		if wasStarted {
			s.serversWG.Wait()
		}

		// 9. Close transactional checkpoint store and release exclusive lock.
		if err := s.checkpoints.Close(); err != nil {
			errs = append(errs, fmt.Errorf("app: close checkpoint store: %w", err))
		}

		s.mu.Lock()
		s.stopped = true
		s.mu.Unlock()

		s.shutdownErr = errors.Join(errs...)
	})

	return s.shutdownErr
}

// PersistState atomically saves the snapshot store's cumulative counters and
// histograms into checkpoint.Store so restarts preserve totals without
// double-counting.
func (s *Service) PersistState() error {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()

	state := s.snapshotStore.ExportState()
	raw, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode cumulative snapshot state: %w", err)
	}
	now := s.clock.Now().UTC()
	_, err = s.checkpoints.CommitPage(snapshotStateStreamKey, checkpoint.PageCommit{
		ActiveUpserts: []checkpoint.ActiveEntity{
			{
				ID:       snapshotStateEntityID,
				LastSeen: now,
				Metadata: raw,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("commit cumulative snapshot state: %w", err)
	}
	return nil
}

// commitRunMetricDeltas coordinates applying pending completed-run metric
// deltas to the snapshot store, persisting the updated cumulative state, and
// acknowledging the corresponding OutboxKindRunMetricDelta records inside a
// single atomic bbolt transaction.
//
// Because the updated cumulative state is computed in a scratch store seeded
// with snapStore.StartedAt() and committed to checkpoint.Store alongside the
// outbox acknowledgement BEFORE mutating snapStore, a crash or failure before
// commit leaves snapStore untouched and the outbox records pending for replay,
// while an abrupt crash immediately after commit already has the updated
// cumulative counters and histograms durably persisted alongside the ack.
func commitRunMetricDeltas(
	saveMu *sync.Mutex,
	cat *telemetry.Catalogue,
	snapStore *snapshot.Store,
	checkpoints *checkpoint.Store,
	clock func() time.Time,
	streamKey checkpoint.StreamKey,
	seqs []uint64,
	deltas []telemetry.Observation,
) error {
	saveMu.Lock()
	defer saveMu.Unlock()

	scratch, err := snapshot.NewStore(
		snapshot.WithCatalogue(cat),
		snapshot.WithClock(func() time.Time { return snapStore.StartedAt() }),
	)
	if err != nil {
		return fmt.Errorf("create scratch snapshot store: %w", err)
	}
	if err := scratch.RestoreState(snapStore.ExportState()); err != nil {
		return fmt.Errorf("clone cumulative snapshot state: %w", err)
	}
	if len(deltas) > 0 {
		if err := scratch.ApplyDeltas(deltas...); err != nil {
			return fmt.Errorf("apply metric deltas: %w", err)
		}
	}

	raw, err := json.Marshal(scratch.ExportState())
	if err != nil {
		return fmt.Errorf("encode cumulative snapshot state: %w", err)
	}

	now := clock().UTC()
	if _, err := checkpoints.AckOutboxAndUpsertActive(
		streamKey,
		seqs,
		snapshotStateStreamKey,
		checkpoint.ActiveEntity{
			ID:       snapshotStateEntityID,
			LastSeen: now,
			Metadata: raw,
		},
	); err != nil {
		return fmt.Errorf("atomic ack and persist snapshot state: %w", err)
	}

	if len(deltas) > 0 {
		if err := snapStore.ApplyDeltas(deltas...); err != nil {
			return fmt.Errorf("apply committed metric deltas: %w", err)
		}
	}
	return nil
}

func (s *Service) runOutboxLoop(ctx context.Context) {
	ticker := time.NewTicker(s.outboxDrainInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.DrainOutbox(ctx); err != nil && ctx.Err() == nil {
				s.logger.Warn("outbox drain pass failed", "error", otlp.SanitizeErrorMessage(err.Error()))
			}
		}
	}
}

func (s *Service) runStatePersistLoop(ctx context.Context) {
	ticker := time.NewTicker(s.stateSaveInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.PersistState(); err != nil && ctx.Err() == nil {
				s.logger.Warn("periodic snapshot state persistence failed", "error", otlp.SanitizeErrorMessage(err.Error()))
			}
		}
	}
}

func (s *Service) reportFatal(err error) {
	select {
	case s.fatalErrCh <- err:
	default:
	}
}

// AdminAddr returns the bound network address of the private admin listener.
func (s *Service) AdminAddr() net.Addr {
	return s.adminListener.Addr()
}

// AdminURL returns the base HTTP URL for the bound admin listener.
func (s *Service) AdminURL() string {
	return "http://" + s.adminListener.Addr().String()
}

// PrometheusAddr returns the bound network address of the Prometheus listener,
// or nil when Prometheus pull export is disabled.
func (s *Service) PrometheusAddr() net.Addr {
	if s.promServer == nil {
		return nil
	}
	return s.promServer.Addr()
}

// PrometheusURL returns the full HTTP scrape URL when Prometheus is enabled,
// or an empty string when Prometheus is disabled.
func (s *Service) PrometheusURL() string {
	if s.promServer == nil {
		return ""
	}
	return s.promServer.URL()
}

// Listeners returns the bound addresses of all active HTTP listeners.
func (s *Service) Listeners() ListenerAddresses {
	out := ListenerAddresses{
		Admin: s.adminListener.Addr().String(),
	}
	if s.promServer != nil {
		out.Prometheus = s.promServer.Addr().String()
	}
	return out
}

// SnapshotReader returns the read-only snapshot reader shared by OTLP export,
// Prometheus scrapes, and admin status endpoints.
func (s *Service) SnapshotReader() snapshot.Reader {
	return s.snapshotStore
}

// SnapshotStore returns the underlying snapshot.Store.
func (s *Service) SnapshotStore() *snapshot.Store {
	return s.snapshotStore
}

// CheckpointStore returns the service's single-writer checkpoint store.
func (s *Service) CheckpointStore() *checkpoint.Store {
	return s.checkpoints
}

// Scheduler returns the service's bounded collector scheduler.
func (s *Service) Scheduler() *scheduler.Scheduler {
	return s.scheduler
}

// RunsCollector returns the service's Terraform runs collector.
func (s *Service) RunsCollector() *runs.Collector {
	return s.runsCollector
}

// AssessmentsCollector returns the service's Terraform assessments collector.
func (s *Service) AssessmentsCollector() *assessments.Collector {
	return s.assessCollector
}

// InventoryCollector returns the service's Terraform inventory collector.
func (s *Service) InventoryCollector() *inventory.Collector {
	return s.invCollector
}

// OrgClients returns a shallow copy of the per-organisation transport client
// bundles keyed by OrganizationConfig.EffectiveName().
func (s *Service) OrgClients() map[string]*transport.OrgClients {
	return maps.Clone(s.orgClients)
}

// OTLPPipeline returns the active OTLP pipeline, or nil when OTLP is disabled.
func (s *Service) OTLPPipeline() *otlp.Pipeline {
	return s.otlpPipeline
}

// Catalogue returns the validated telemetry catalogue composed for the service.
func (s *Service) Catalogue() *telemetry.Catalogue {
	return s.catalogue
}

// ExportMode returns the active metric export mode (otlp, prometheus, or dual).
func (s *Service) ExportMode() promexporter.ExportMode {
	return s.features.Mode
}

// Status returns a point-in-time, redacted operational status snapshot without
// performing any upstream HCP API calls.
func (s *Service) Status() ServiceStatus {
	s.mu.Lock()
	started := s.started
	stopping := s.stopping
	stopped := s.stopped
	startedAt := s.startedAt
	s.mu.Unlock()

	schedStats := s.scheduler.Stats()
	view := s.snapshotStore.Read()

	ready := true
	readyReason := ""
	switch {
	case !started:
		ready = false
		readyReason = "service not started"
	case stopping || stopped:
		ready = false
		readyReason = "service shutting down"
	case !schedStats.Running:
		ready = false
		readyReason = "scheduler not running"
	}

	var outboxBytes int64
	var streamCount int
	if storeStats, err := s.checkpoints.Stats(); err != nil {
		if ready {
			ready = false
			readyReason = "checkpoint store unavailable"
		}
	} else {
		outboxBytes = storeStats.TotalOutboxBytes
		streamCount = storeStats.StreamCount
	}

	degraded := false
	partitions := make([]PartitionSummary, 0, len(view.Partitions))
	for _, p := range view.Partitions {
		if p.Coverage != snapshot.CoverageHealthy {
			degraded = true
		}
		partitions = append(partitions, PartitionSummary{
			Product:          p.Key.Product,
			Host:             p.Key.Host,
			OrganizationID:   p.Key.OrganizationID,
			Collector:        p.Key.Collector,
			Scope:            p.Key.Scope,
			Coverage:         p.Coverage,
			ReportedCoverage: p.ReportedCoverage,
			HasSuccess:       p.HasSuccess,
			LastSuccessAt:    p.LastSuccessAt,
			LastAttemptAt:    p.LastAttemptAt,
			AgeSeconds:       p.Age.Seconds(),
			Expired:          p.Expired,
			Generation:       p.Generation,
			ObservationCount: p.ObservationCount,
		})
	}

	orgs := make([]string, 0, len(s.cfg.Terraform.Organizations))
	for _, org := range s.cfg.Terraform.Organizations {
		orgs = append(orgs, org.EffectiveName())
	}
	slices.SortFunc(orgs, cmp.Compare)

	return ServiceStatus{
		Version:           s.version,
		InstanceID:        s.resource.ServiceInstanceID,
		ExportMode:        s.features.Mode,
		Ready:             ready,
		ReadyReason:       readyReason,
		Degraded:          degraded,
		StartedAt:         startedAt,
		Listeners:         s.Listeners(),
		Organizations:     orgs,
		Partitions:        partitions,
		Scheduler:         schedStats,
		CheckpointOutbox:  outboxBytes,
		CheckpointStreams: streamCount,
	}
}

// staleOrganizationLabels returns the configured organisation names and
// aliases that older builds published as hcp_organization_id. Any configured
// immutable ID is removed from the set, so a deployment whose ID equals its
// name keeps its counters.
func staleOrganizationLabels(orgs []config.OrganizationConfig) map[string]struct{} {
	stale := make(map[string]struct{}, 2*len(orgs))
	for _, org := range orgs {
		stale[org.Name] = struct{}{}
		stale[org.EffectiveName()] = struct{}{}
	}
	for _, org := range orgs {
		delete(stale, org.ID)
	}
	delete(stale, "")
	return stale
}

func restoreSnapshotState(checkpoints *checkpoint.Store, snapStore *snapshot.Store, orgs []config.OrganizationConfig, logger *slog.Logger) error {
	entities, err := checkpoints.ActiveEntities(snapshotStateStreamKey)
	if err != nil {
		return err
	}
	for _, ent := range entities {
		if ent.ID != snapshotStateEntityID {
			continue
		}
		if len(ent.Metadata) == 0 {
			return nil
		}
		var state snapshot.CumulativeState
		if err := json.Unmarshal(ent.Metadata, &state); err != nil {
			return fmt.Errorf("decode persisted cumulative state: %w", err)
		}
		dropped, err := snapStore.RestoreStateExcluding(state, staleOrganizationLabels(orgs))
		if err != nil {
			return fmt.Errorf("apply persisted cumulative state: %w", err)
		}
		if dropped > 0 && logger != nil {
			logger.Warn("dropped persisted series labelled with an organisation name instead of its ID", "series", dropped)
		}
		return nil
	}
	return nil
}

func normalizeConfig(cfg config.Config) (config.Config, error) {
	cfg.ApplyDefaults()
	populateProgrammaticOTLP(&cfg)
	if err := cfg.Validate(); err != nil {
		return config.Config{}, err
	}
	return cfg, nil
}

// populateProgrammaticOTLP fills OTLP.Resolved when a Config was constructed
// directly in Go code instead of via config.Load/LoadBytes, while preserving
// any signals already resolved by config.Load.
func populateProgrammaticOTLP(cfg *config.Config) {
	if !cfg.OTLP.IsEnabled() {
		return
	}
	resolve := func(dst *config.ResolvedOTLPSignal, enabled bool, sig config.OTLPSignalConfig) {
		if dst.Endpoint != "" || !enabled {
			return
		}
		endpoint := sig.Endpoint
		signalSpecific := sig.Endpoint != ""
		if endpoint == "" {
			endpoint = cfg.OTLP.Endpoint
		}
		if endpoint == "" {
			return
		}
		headers := make(map[string]config.Secret)
		for k, v := range cfg.OTLP.Headers {
			headers[k] = v
		}
		for k, v := range sig.Headers {
			headers[k] = v
		}
		insecure := false
		if sig.TLS.Insecure != nil {
			insecure = *sig.TLS.Insecure
		} else if cfg.OTLP.TLS.Insecure != nil {
			insecure = *cfg.OTLP.TLS.Insecure
		}
		ca := sig.TLS.CAFile
		if ca == "" {
			ca = cfg.OTLP.TLS.CAFile
		}
		cert := sig.TLS.CertFile
		if cert == "" {
			cert = cfg.OTLP.TLS.CertFile
		}
		key := sig.TLS.KeyFile
		if key == "" {
			key = cfg.OTLP.TLS.KeyFile
		}
		*dst = config.ResolvedOTLPSignal{
			Enabled:                true,
			Endpoint:               endpoint,
			EndpointSignalSpecific: signalSpecific,
			Protocol:               cfg.OTLP.Protocol,
			Headers:                headers,
			Timeout:                cfg.OTLP.Timeout.Std(),
			Compression:            cfg.OTLP.Compression,
			Insecure:               insecure,
			CAFile:                 ca,
			CertFile:               cert,
			KeyFile:                key,
		}
	}

	resolve(&cfg.OTLP.Resolved.Metrics, cfg.OTLP.MetricsEnabled(), cfg.OTLP.Metrics)
	resolve(&cfg.OTLP.Resolved.Logs, cfg.OTLP.LogsEnabled(), cfg.OTLP.Logs)
	resolve(&cfg.OTLP.Resolved.Traces, cfg.OTLP.TracesEnabled(), cfg.OTLP.Traces)
}

func buildOrgClients(org config.OrganizationConfig, opts transport.OrgClientOptions, pipe *otlp.Pipeline) (*transport.OrgClients, error) {
	if pipe == nil || !pipe.TracesEnabled() {
		return transport.NewOrgClients(org, opts)
	}

	orgName := org.EffectiveName()
	principal := org.EffectivePrincipal()
	tracedBase := func() http.RoundTripper {
		return pipe.HTTPTransport(cloneDefaultHTTPTransport())
	}

	apiClient, err := transport.NewClient(transport.ClientConfig{
		Origin:           org.EffectiveAPIURL(),
		Organization:     orgName,
		Principal:        principal,
		AuthScope:        transport.AuthScopeAPI,
		Token:            org.Token,
		UserAgent:        opts.UserAgent,
		Version:          opts.Version,
		RequestTimeout:   opts.RequestTimeout,
		MaxResponseBytes: opts.MaxResponseBytes,
		MaxPages:         opts.MaxPages,
		Retry:            opts.Retry,
		Clock:            opts.Clock,
		Sleep:            opts.Sleep,
		BudgetHook:       opts.BudgetHook,
		Observer:         opts.Observer,
		ReadErrorHook:    opts.ReadErrorHook,
		BaseTransport:    tracedBase(),
	})
	if err != nil {
		return nil, fmt.Errorf("organization %q api client: %w", orgName, err)
	}

	bundle := &transport.OrgClients{
		Organization: orgName,
		Principal:    principal,
		API:          apiClient,
	}

	if org.Audit.Enabled {
		auditOrigin := org.Audit.APIURL
		if auditOrigin == "" {
			auditOrigin = org.EffectiveAPIURL()
		}
		auditClient, err := transport.NewAuditClient(transport.ClientConfig{
			Origin:           auditOrigin,
			Organization:     orgName,
			Principal:        principal,
			AuthScope:        transport.AuthScopeAudit,
			Token:            org.Audit.Token,
			UserAgent:        opts.UserAgent,
			Version:          opts.Version,
			RequestTimeout:   opts.RequestTimeout,
			MaxResponseBytes: opts.MaxResponseBytes,
			MaxPages:         opts.MaxPages,
			Retry:            opts.Retry,
			Clock:            opts.Clock,
			Sleep:            opts.Sleep,
			BudgetHook:       opts.BudgetHook,
			Observer:         opts.Observer,
			ReadErrorHook:    opts.ReadErrorHook,
			BaseTransport:    tracedBase(),
		})
		if err != nil {
			return nil, fmt.Errorf("organization %q audit client: %w", orgName, err)
		}
		bundle.Audit = auditClient
	}

	if org.NativeMetrics.Enabled {
		nmOrigin := org.NativeMetrics.APIURL
		if nmOrigin == "" {
			nmOrigin = config.DefaultNativeMetricsAPIURL
		}
		nmClient, err := transport.NewNativeMetricsClient(transport.ClientConfig{
			Origin:           nmOrigin,
			Organization:     orgName,
			Principal:        principal,
			AuthScope:        transport.AuthScopeNativeMetrics,
			Token:            org.NativeMetrics.Token,
			UserAgent:        opts.UserAgent,
			Version:          opts.Version,
			RequestTimeout:   opts.RequestTimeout,
			MaxResponseBytes: opts.MaxResponseBytes,
			MaxPages:         opts.MaxPages,
			Retry:            opts.Retry,
			Clock:            opts.Clock,
			Sleep:            opts.Sleep,
			BudgetHook:       opts.BudgetHook,
			Observer:         opts.Observer,
			ReadErrorHook:    opts.ReadErrorHook,
			BaseTransport:    tracedBase(),
		})
		if err != nil {
			return nil, fmt.Errorf("organization %q native metrics client: %w", orgName, err)
		}
		bundle.NativeMetrics = nmClient
	}

	return bundle, nil
}

func cloneDefaultHTTPTransport() http.RoundTripper {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		return dt.Clone()
	}
	return http.DefaultTransport
}

func resolveLoopIntervals(cfg config.Config, so serviceOptions) (metricsInt, outboxInt, stateInt time.Duration) {
	base := min(cfg.Scheduler.InventoryInterval.Std(), cfg.Scheduler.RunsInterval.Std())
	if base <= 0 {
		base = time.Second
	}

	metricsInt = so.otlpMetricsInterval
	if metricsInt <= 0 {
		metricsInt = clampDuration(base, defaultMinOTLPMetricsPeriod, defaultMaxOTLPMetricsPeriod)
	}

	outboxInt = so.outboxDrainInterval
	if outboxInt <= 0 {
		outboxInt = clampDuration(base, defaultMinOutboxDrainPeriod, defaultMaxOutboxDrainPeriod)
	}

	stateInt = so.stateSaveInterval
	if stateInt <= 0 {
		stateInt = clampDuration(base*2, defaultMinStateSavePeriod, defaultMaxStateSavePeriod)
	}
	return metricsInt, outboxInt, stateInt
}

func clampDuration(d, low, high time.Duration) time.Duration {
	if d < low {
		return low
	}
	if d > high {
		return high
	}
	return d
}

func resolveOptionalInterval(override, cfgDefault time.Duration) time.Duration {
	if override > 0 {
		return override
	}
	return cfgDefault
}

func orgScopedObserver(allowed map[string]bool, inner runs.ChangeObserver) runs.ChangeObserver {
	return runs.ChangeObserverFunc(func(ctx context.Context, org config.OrganizationConfig, changes []runs.ChangedRun) {
		if !allowed[org.EffectiveName()] {
			return
		}
		inner.OnRunsChanged(ctx, org, changes)
	})
}

func generateInstanceID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "hcp2otel-" + hex.EncodeToString(b[:]), nil
}

// withOrganizationJobKey names an organisation's partition job by orgKey (see
// scheduler.OrganizationJobKey) instead of its partition's OrganizationID, which
// falls back to the configured name until the immutable ID is known. A job that
// already carries an explicit ID keeps it.
func withOrganizationJobKey(job scheduler.Job, orgKey string) scheduler.Job {
	if job.ID == "" && job.Partition != (snapshot.PartitionKey{}) {
		job.ID = scheduler.OrganizationJobID(job.Partition, orgKey)
	}
	return job
}
