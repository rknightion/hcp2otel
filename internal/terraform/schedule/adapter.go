package schedule

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	// RouteOrganizationRuns is the canonical route_template for
	// /api/v2/organizations/{organization_name}/runs subject to the stricter
	// per-organisation runs-per-minute rolling budget.
	RouteOrganizationRuns = "organizations_runs"
	// RouteExplorerWorkspaces is the canonical route_template for
	// /api/v2/organizations/{organization_name}/explorer.
	RouteExplorerWorkspaces = "explorer_workspaces"
	// SourceAPI is the BudgetRequest.Source value for core Terraform API reads.
	SourceAPI = string(transport.AuthScopeAPI)
	// SourceAudit is the BudgetRequest.Source value for audit trail reads.
	SourceAudit = string(transport.AuthScopeAudit)
	// SourceNativeMetrics is the BudgetRequest.Source value for HCP native metrics scrapes.
	SourceNativeMetrics = string(transport.AuthScopeNativeMetrics)
)

var (
	_ transport.BudgetHook      = (*TransportAdapter)(nil)
	_ transport.RequestObserver = (*TransportAdapter)(nil)
)

// DefaultBudgetOverrides returns the standard Terraform budget overrides derived
// from cfg (currently the per-organisation runs list rolling limit) followed by
// any caller-supplied per-source or per-route overrides.
func DefaultBudgetOverrides(cfg config.SchedulerConfig, extra ...scheduler.BudgetOverride) []scheduler.BudgetOverride {
	runsPerMin := cfg.OrganizationRunsPerMinute
	if runsPerMin <= 0 {
		runsPerMin = config.DefaultOrganizationRunsPerMinute
	}
	out := make([]scheduler.BudgetOverride, 0, 1+len(extra))
	out = append(out, scheduler.BudgetOverride{
		Name:     "organization_runs",
		Route:    RouteOrganizationRuns,
		Scope:    scheduler.BucketScopeOrganization,
		Limit:    scheduler.RateLimit{Limit: runsPerMin, Window: time.Minute},
		Isolated: false,
	})
	out = append(out, extra...)
	return out
}

// BudgetOption customizes a Budget constructed by NewBudgetFromConfig.
type BudgetOption func(*scheduler.BudgetConfig)

// WithBudgetClock sets the Clock used by the rolling budget.
func WithBudgetClock(clk scheduler.Clock) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.Clock = clk
	}
}

// WithRequestRecorder attaches a RequestRecorder (such as *snapshot.Store) that
// receives the duration of every observed HTTP attempt.
func WithRequestRecorder(r scheduler.RequestRecorder) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.RequestRecorder = r
	}
}

// WithCatalogue overrides the telemetry catalogue used for dimension normalization.
func WithCatalogue(cat *telemetry.Catalogue) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.Catalogue = cat
	}
}

// WithExtraOverrides appends per-source or per-route overrides (such as isolated
// audit/native_metrics buckets or an Explorer rate cap).
func WithExtraOverrides(overrides ...scheduler.BudgetOverride) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.Overrides = append(c.Overrides, overrides...)
	}
}

// WithPrincipalLimits configures per-principal rolling limit overrides.
func WithPrincipalLimits(limits map[string]scheduler.RateLimit) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.PrincipalLimits = maps.Clone(limits)
	}
}

// WithDefaultPause overrides the fallback 429 cooldown when neither Retry-After
// nor X-RateLimit-Reset is present.
func WithDefaultPause(d time.Duration) BudgetOption {
	return func(c *scheduler.BudgetConfig) {
		c.DefaultPause = d
	}
}

// NewBudgetFromConfig constructs a rolling scheduler.Budget configured from
// config.SchedulerConfig with Terraform's per-organisation runs list limit.
func NewBudgetFromConfig(cfg config.SchedulerConfig, opts ...BudgetOption) (*scheduler.Budget, error) {
	bcfg := scheduler.BudgetConfig{
		RequestsPerSecond: cfg.RequestsPerSecond,
		Overrides:         DefaultBudgetOverrides(cfg),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&bcfg)
		}
	}
	return scheduler.NewBudget(bcfg)
}

// AdapterOption customizes a TransportAdapter.
type AdapterOption func(*TransportAdapter)

// WithOrganizationIDs maps configured organisation names/aliases to immutable
// organisation IDs for the request duration metric.
func WithOrganizationIDs(orgIDByName map[string]string) AdapterOption {
	return func(a *TransportAdapter) {
		a.orgIDByName = maps.Clone(orgIDByName)
	}
}

// WithOrganizationIDResolver supplies a lookup for organisation IDs that are
// only learned at runtime (an organisation configured without an id). It is
// consulted after the static map and returns "" while the ID is unknown.
func WithOrganizationIDResolver(resolve func(orgName string) string) AdapterOption {
	return func(a *TransportAdapter) {
		a.resolveOrgID = resolve
	}
}

// TransportAdapter bridges internal/terraform/transport (BudgetHook and
// RequestObserver) to the product-generic scheduler.Budget.
type TransportAdapter struct {
	budget       *scheduler.Budget
	orgIDByName  map[string]string
	resolveOrgID func(orgName string) string
}

// NewTransportAdapter creates a TransportAdapter backed by budget.
func NewTransportAdapter(budget *scheduler.Budget, opts ...AdapterOption) *TransportAdapter {
	a := &TransportAdapter{budget: budget}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a
}

// Acquire implements transport.BudgetHook so every outbound HTTP attempt
// (including retries and pagination pages) passes through the rolling budget.
func (a *TransportAdapter) Acquire(ctx context.Context, meta transport.RequestMeta) error {
	if a == nil || a.budget == nil {
		return nil
	}
	return a.budget.Acquire(ctx, scheduler.BudgetRequest{
		Principal:     meta.Principal,
		Organization:  meta.Organization,
		Source:        string(meta.AuthScope),
		RouteTemplate: meta.RouteTemplate,
		PathTemplate:  meta.PathTemplate,
		Attempt:       meta.Attempt,
		Page:          meta.Page,
	})
}

// ObserveRequest implements transport.RequestObserver so 429 Retry-After /
// X-RateLimit-Reset responses pause shared buckets globally and every attempt
// is recorded in http.client.request.duration when a RequestRecorder is configured.
func (a *TransportAdapter) ObserveRequest(ctx context.Context, event transport.RequestEvent) {
	if a == nil || a.budget == nil {
		return
	}
	// The organisation name is never used as an ID: until the immutable ID
	// is known the request is recorded at global scope.
	orgID := a.orgIDByName[event.Organization]
	if orgID == "" && a.resolveOrgID != nil {
		orgID = a.resolveOrgID(event.Organization)
	}
	a.budget.Observe(ctx, scheduler.RequestOutcome{
		Principal:      event.Principal,
		Organization:   event.Organization,
		OrganizationID: orgID,
		Source:         string(event.AuthScope),
		RouteTemplate:  event.RouteTemplate,
		PathTemplate:   event.PathTemplate,
		Method:         event.Method,
		ServerAddress:  event.ServerAddress,
		ServerPort:     event.ServerPort,
		ErrorType:      requestErrorType(event),
		StatusCode:     event.StatusCode,
		RateLimited:    event.StatusCode == http.StatusTooManyRequests || event.ErrorClass == transport.ClassRateLimited,
		RetryAfter:     event.RetryAfter,
		RateLimitReset: event.RateLimitReset,
		Duration:       event.Duration,
		Attempt:        event.Attempt,
		Page:           event.Page,
		Err:            event.Err,
	})
}

// requestErrorType returns the error.type the HTTP metric conventions ask for: the
// status code of an error response, otherwise the class of the failure.
func requestErrorType(event transport.RequestEvent) string {
	if event.StatusCode >= http.StatusBadRequest {
		return telemetry.ResponseStatusCode(event.StatusCode)
	}
	return string(event.ErrorClass)
}

// CountReadError is a transport.ReadErrorHook that counts a failed read against
// the job run that ctx belongs to. A 404 for a resource that may not exist is
// left out, because collectors read some resources to learn whether they exist.
func CountReadError(ctx context.Context, err error) {
	if transport.IsAbsent(err) {
		return
	}
	scheduler.RecordError(ctx, ClassifyError(err).Kind)
}

// ClassifyError implements scheduler.ErrorClassifier for HCP Terraform
// transport errors.
func ClassifyError(err error) scheduler.ErrorClassification {
	if err == nil {
		return scheduler.ErrorClassification{Kind: scheduler.ErrorNone}
	}
	// A collector that knows a 404 is a stable whole-feature answer marks it
	// explicitly; other absent errors (for example a transiently missing
	// child resource) stay permanent so they are retried at the normal interval.
	var ce *scheduler.ClassifiedError
	if errors.As(err, &ce) && ce.Kind == scheduler.ErrorUnavailable {
		return scheduler.ErrorClassification{Kind: scheduler.ErrorUnavailable}
	}
	switch transport.ErrorClassOf(err) {
	case transport.ClassDenied, transport.ClassHidden:
		return scheduler.ErrorClassification{Kind: scheduler.ErrorDenied}
	case transport.ClassRateLimited:
		retryAfter, _ := transport.RetryAfterOf(err)
		return scheduler.ErrorClassification{
			Kind:       scheduler.ErrorRateLimited,
			RetryAfter: retryAfter,
		}
	case transport.ClassTransient:
		return scheduler.ErrorClassification{Kind: scheduler.ErrorTransient}
	case transport.ClassCanceled:
		return scheduler.ErrorClassification{Kind: scheduler.ErrorCanceled}
	case transport.ClassMalformed, transport.ClassAbsent:
		return scheduler.ErrorClassification{Kind: scheduler.ErrorPermanent}
	default:
		return scheduler.ErrorClassification{Kind: scheduler.ErrorNone}
	}
}
