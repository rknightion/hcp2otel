package app

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/runs"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
	"github.com/rknightion/hcp2otel/internal/terraform/webhooks"
)

// WebhookIngressHook integrates the isolated Terraform webhook ingress server
// with Service lifecycle management via the WebhookHook interface.
type WebhookIngressHook struct {
	opts []webhooks.ServerOption

	mu  sync.RWMutex
	srv *webhooks.Server
}

// NewWebhookHook constructs a WebhookIngressHook customized with opts (such as
// webhooks.WithListen or webhooks.WithTLSConfig).
func NewWebhookHook(opts ...webhooks.ServerOption) *WebhookIngressHook {
	return &WebhookIngressHook{
		opts: slices.Clone(opts),
	}
}

// WithWebhookIngress registers a customized WebhookIngressHook on a Service,
// superseding automatic default webhook hook registration.
func WithWebhookIngress(opts ...webhooks.ServerOption) Option {
	return WithWebhookHooks(NewWebhookHook(opts...))
}

// Start binds and starts the isolated webhook ingress server when at least one
// configured organisation enables webhooks. When no organisation enables
// webhooks, Start is a safe no-op and binds no port.
func (h *WebhookIngressHook) Start(ctx context.Context, deps CollectorDependencies) error {
	sources := webhookSourcesFromConfig(deps.Config)
	if len(sources) == 0 {
		return nil
	}

	reconciler := newServiceWebhookReconciler(deps)
	baseCfg := webhooks.ServerConfig{
		Listen:        deps.Config.Webhook.Listen,
		Sources:       sources,
		Writer:        deps.Snapshot,
		Catalogue:     deps.Catalogue,
		OrgIDResolver: makeOrgIDResolver(deps.Inventory),
	}
	if deps.Clock != nil {
		baseCfg.Clock = deps.Clock.Now
	}

	srv, err := webhooks.NewServer(baseCfg, reconciler, h.opts...)
	if err != nil {
		return fmt.Errorf("create webhook ingress server: %w", err)
	}
	if err := srv.Start(ctx); err != nil {
		_ = srv.Shutdown(context.Background())
		return fmt.Errorf("start webhook ingress server: %w", err)
	}

	h.mu.Lock()
	h.srv = srv
	h.mu.Unlock()
	return nil
}

// Shutdown stops webhook HTTP ingress and drains the asynchronous hint queue.
func (h *WebhookIngressHook) Shutdown(ctx context.Context) error {
	h.mu.RLock()
	srv := h.srv
	h.mu.RUnlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

// Server returns the running webhook ingress server, or nil when disabled or
// not yet started.
func (h *WebhookIngressHook) Server() *webhooks.Server {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.srv
}

// Addr returns the bound listener address of the isolated webhook server, or
// nil when webhooks are disabled or not yet started.
func (h *WebhookIngressHook) Addr() net.Addr {
	if srv := h.Server(); srv != nil {
		return srv.Addr()
	}
	return nil
}

// URL returns the base URL of the isolated webhook server, or an empty string
// when webhooks are disabled or not yet started.
func (h *WebhookIngressHook) URL() string {
	if srv := h.Server(); srv != nil {
		return srv.URL()
	}
	return ""
}

// resolveWebhookHooks clones caller-provided hooks and automatically attaches a
// default WebhookIngressHook whenever cfg enables webhooks for at least one
// organisation and the caller did not already provide a *WebhookIngressHook.
func resolveWebhookHooks(cfg config.Config, provided []WebhookHook) []WebhookHook {
	hooks := slices.Clone(provided)
	if !cfg.AnyWebhookEnabled() {
		return hooks
	}
	for _, h := range hooks {
		if _, ok := h.(*WebhookIngressHook); ok {
			return hooks
		}
	}
	return append(hooks, NewWebhookHook())
}

func webhookSourcesFromConfig(cfg config.Config) []webhooks.SourceConfig {
	var sources []webhooks.SourceConfig
	for _, org := range cfg.Terraform.Organizations {
		if !org.Webhook.Enabled {
			continue
		}
		sources = append(sources, webhooks.SourceConfig{
			SourceID:         org.EffectiveName(),
			Organization:     org.EffectiveName(),
			OrganizationName: org.Name,
			OrganizationID:   org.ID,
			Path:             org.Webhook.Path,
			Secret:           org.Webhook.Secret,
		})
	}
	return sources
}

func makeOrgIDResolver(inv inventory.Provider) func(string) string {
	if inv == nil {
		return nil
	}
	return func(org string) string {
		if snap, ok := inv.Snapshot(org); ok && snap.OrganizationID != "" {
			return snap.OrganizationID
		}
		// The inventory collector knows the ID before its first snapshot.
		id, _ := orgid.Resolve("", "", inv, org)
		return id
	}
}

type serviceWebhookReconciler struct {
	orgs        map[string]config.OrganizationConfig
	clients     map[string]*transport.OrgClients
	runs        *runs.Collector
	assessments *assessments.Collector
	sched       *scheduler.Scheduler
}

func newServiceWebhookReconciler(deps CollectorDependencies) *serviceWebhookReconciler {
	orgs := make(map[string]config.OrganizationConfig, len(deps.Config.Terraform.Organizations))
	for _, org := range deps.Config.Terraform.Organizations {
		orgs[org.EffectiveName()] = org
	}
	return &serviceWebhookReconciler{
		orgs:        orgs,
		clients:     deps.OrgClients,
		runs:        deps.Runs,
		assessments: deps.Assessments,
		sched:       deps.Scheduler,
	}
}

func (r *serviceWebhookReconciler) ReconcileHint(ctx context.Context, hint webhooks.Hint) error {
	org, ok := r.orgs[hint.Organization]
	if !ok {
		return webhooks.ErrReconcileSkipped
	}
	oc := r.clients[hint.Organization]

	switch hint.Kind {
	case webhooks.HintKindRun:
		if !org.Collectors.RunsEnabled() || r.runs == nil || oc == nil || oc.API == nil {
			return webhooks.ErrReconcileSkipped
		}
		_, err := r.runs.ReconcileRun(ctx, org, oc.API, hint.RunID)
		return err

	case webhooks.HintKindWorkspace:
		if !org.Collectors.RunsEnabled() || r.runs == nil || oc == nil || oc.API == nil {
			return webhooks.ErrReconcileSkipped
		}
		_, err := r.runs.ReconcileWorkspace(ctx, org, oc.API, hint.WorkspaceID)
		return err

	case webhooks.HintKindAssessment:
		if !org.Collectors.AssessmentsEnabled() || r.sched == nil {
			return webhooks.ErrReconcileSkipped
		}
		if r.assessments != nil && hint.WorkspaceID != "" && hint.AssessmentID != "" {
			r.assessments.HintAssessment(org.EffectiveName(), hint.WorkspaceID, hint.AssessmentID)
		}
		origin := org.EffectiveAPIURL()
		if oc != nil && oc.API != nil {
			origin = oc.API.Origin()
		}
		orgID := org.ID
		if orgID == "" {
			orgID = org.EffectiveName()
		}
		partKey := snapshot.PartitionKey{
			Product:        "terraform",
			Host:           extractWebhookHost(origin, org.EffectiveAPIURL()),
			OrganizationID: orgID,
			Collector:      "assessments",
			Scope:          telemetry.ScopeOrganization,
		}
		if !r.sched.Trigger(partKey) {
			return webhooks.ErrReconcileSkipped
		}
		return nil

	default:
		return webhooks.ErrReconcileSkipped
	}
}

func extractWebhookHost(origin, fallback string) string {
	for _, raw := range []string{origin, fallback} {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err == nil && u.Host != "" {
			return strings.ToLower(u.Host)
		}
	}
	return telemetry.ValueUnknown
}
