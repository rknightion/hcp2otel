package app

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/audit"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

type auditDeliverer interface {
	Deliver(ctx context.Context) (audit.DeliverResult, error)
	ActiveStreamKey() (checkpoint.StreamKey, bool)
}

type eagerAuditDeliverer struct {
	collector *audit.Collector
}

func (e eagerAuditDeliverer) Deliver(ctx context.Context) (audit.DeliverResult, error) {
	return e.collector.Deliver(ctx)
}

func (e eagerAuditDeliverer) ActiveStreamKey() (checkpoint.StreamKey, bool) {
	return e.collector.StreamKey(), true
}

// lazyAuditRunner defers constructing an organisation's audit.Collector until
// its immutable HCP organization ID has been resolved (from cached inventory
// or GET /api/v2/organizations/{name}), preventing name/alias substitution on
// audit events, coverage partitions, and checkpoint streams.
type lazyAuditRunner struct {
	org         config.OrganizationConfig
	jobKey      string
	apiClient   *transport.Client
	auditClient *transport.AuditClient
	inventory   inventory.Provider
	checkpoints *checkpoint.Store
	logs        otlp.LogSink
	snapshot    snapshot.Writer
	clock       func() time.Time

	mu        sync.Mutex
	collector *audit.Collector
}

func newLazyAuditRunner(
	org config.OrganizationConfig,
	jobKey string,
	apiClient *transport.Client,
	auditClient *transport.AuditClient,
	inv inventory.Provider,
	checkpoints *checkpoint.Store,
	logs otlp.LogSink,
	snap snapshot.Writer,
	clock func() time.Time,
) *lazyAuditRunner {
	if clock == nil {
		clock = time.Now
	}
	return &lazyAuditRunner{
		org:         org,
		jobKey:      jobKey,
		apiClient:   apiClient,
		auditClient: auditClient,
		inventory:   inv,
		checkpoints: checkpoints,
		logs:        logs,
		snapshot:    snap,
		clock:       clock,
	}
}

func (r *lazyAuditRunner) Job() scheduler.Job {
	host := extractOriginHost(r.auditClient.Origin(), r.org.Audit.APIURL)
	interval := r.org.Audit.Interval.Std()
	if interval <= 0 {
		interval = config.DefaultAuditInterval
	}
	return scheduler.Job{
		ID: scheduler.OrganizationJobID(snapshot.PartitionKey{
			Product:   audit.ProductName,
			Host:      host,
			Collector: audit.CollectorName,
			Scope:     telemetry.ScopeOrganization,
		}, r.jobKey),
		Organization: r.org.EffectiveName(),
		Principal:    r.org.EffectivePrincipal(),
		Class:        scheduler.ClassEvent,
		Interval:     interval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			ac, err := r.ensureCollector(ctx)
			if err != nil {
				return err
			}
			return ac.Job().Run(ctx, rc)
		},
	}
}

// Until the organisation resolves, only the collector is known for result metrics.
func (r *lazyAuditRunner) partitionKey() snapshot.PartitionKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.collector == nil {
		return snapshot.PartitionKey{Product: audit.ProductName, Collector: audit.CollectorName, Scope: telemetry.ScopeGlobal}
	}
	return r.collector.PartitionKey()
}

func (r *lazyAuditRunner) Deliver(ctx context.Context) (audit.DeliverResult, error) {
	r.mu.Lock()
	ac := r.collector
	r.mu.Unlock()
	if ac == nil {
		return audit.DeliverResult{}, nil
	}
	return ac.Deliver(ctx)
}

func (r *lazyAuditRunner) ActiveStreamKey() (checkpoint.StreamKey, bool) {
	r.mu.Lock()
	ac := r.collector
	r.mu.Unlock()
	if ac == nil {
		return checkpoint.StreamKey{}, false
	}
	return ac.StreamKey(), true
}

func (r *lazyAuditRunner) ensureCollector(ctx context.Context) (*audit.Collector, error) {
	r.mu.Lock()
	if r.collector != nil {
		ac := r.collector
		r.mu.Unlock()
		return ac, nil
	}
	r.mu.Unlock()

	orgID, err := r.resolveOrgID(ctx)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.collector != nil {
		return r.collector, nil
	}

	acfg := audit.FromOrganizationConfig(r.org, orgID, r.auditClient, r.checkpoints, r.logs, r.snapshot)
	acfg.Clock = r.clock
	ac, err := audit.NewCollector(acfg)
	if err != nil {
		return nil, fmt.Errorf("app: create audit collector for %q (%s): %w", r.org.EffectiveName(), orgID, err)
	}
	r.collector = ac
	return ac, nil
}

func (r *lazyAuditRunner) resolveOrgID(ctx context.Context) (string, error) {
	if r.inventory != nil {
		if snap, ok := r.inventory.Snapshot(r.org.EffectiveName()); ok && snap.OrganizationID != "" {
			return snap.OrganizationID, nil
		}
		if r.org.Name != "" && r.org.Name != r.org.EffectiveName() {
			if snap, ok := r.inventory.Snapshot(r.org.Name); ok && snap.OrganizationID != "" {
				return snap.OrganizationID, nil
			}
		}
	}

	if r.apiClient == nil {
		return "", fmt.Errorf("app: cannot resolve organization id for %q: nil API client", r.org.EffectiveName())
	}
	escapedOrg, err := transport.EscapePathSegment(r.org.Name)
	if err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("invalid organization name %q: %v", r.org.Name, err),
			Cause:   err,
		}
	}

	res, err := r.apiClient.GetJSONAPIResource(ctx, "/api/v2/organizations/"+escapedOrg)
	if err != nil {
		return "", err
	}
	var attrs struct {
		ExternalID string `json:"external-id"`
	}
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("decode organization %q attributes", r.org.Name),
			Cause:   err,
		}
	}

	orgID := strings.TrimSpace(attrs.ExternalID)
	if orgID == "" {
		orgID = strings.TrimSpace(res.Data.ID)
	}
	if orgID == "" {
		return "", &transport.Error{
			Class:   transport.ClassMalformed,
			Message: fmt.Sprintf("organization %q metadata response missing identifier", r.org.Name),
		}
	}
	return orgID, nil
}

func extractOriginHost(origins ...string) string {
	for _, raw := range origins {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return "unknown"
}
