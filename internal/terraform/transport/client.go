package transport

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
)

// Client performs read-only Core JSON:API and Explorer reads bound to a single
// origin and AuthScopeAPI credential.
type Client struct {
	base             *baseClient
	organizationPath string
	resolvedID       atomic.Pointer[string]
}

// ResolvedOrganizationID returns the immutable ID learned from the configured
// organisation's metadata, or an empty string before a successful lookup.
func (c *Client) ResolvedOrganizationID() string {
	if id := c.resolvedID.Load(); id != nil {
		return *id
	}
	return ""
}

// NewClient constructs a read-only Core JSON:API & Explorer client.
func NewClient(cfg ClientConfig) (*Client, error) {
	base, err := newBaseClient(cfg, AuthScopeAPI)
	if err != nil {
		return nil, err
	}
	return &Client{base: base}, nil
}

// Organization returns the configured organisation name/alias.
func (c *Client) Organization() string { return c.base.organization }

// Principal returns the effective rate-limit principal name.
func (c *Client) Principal() string { return c.base.principal }

// Origin returns the canonical bound origin (scheme://host[:port]).
func (c *Client) Origin() string { return c.base.origin.String() }

// AuthScope returns AuthScopeAPI.
func (c *Client) AuthScope() AuthScope { return c.base.scope }

// String returns a redacted summary of the client.
func (c *Client) String() string {
	return fmt.Sprintf("transport.Client{org=%q, scope=%q, origin=%q}", c.base.organization, c.base.scope, c.base.origin.String())
}

// GoString returns a redacted summary of the client for %#v formatting.
func (c *Client) GoString() string { return c.String() }

// GetJSONAPIResource fetches and decodes a single approved JSON:API resource.
func (c *Client) GetJSONAPIResource(ctx context.Context, rawPath string, opts ...RequestOption) (*JSONAPIResource, error) {
	reqOpts := applyRequestOptions(opts)
	var decoded *JSONAPIResource
	resp, err := c.base.executeGET(ctx, rawPath, reqOpts.query, reqOpts, 0, func(body []byte, _ string) error {
		var decErr error
		decoded, decErr = decodeJSONAPIResource(body)
		return decErr
	})
	if err != nil {
		return nil, err
	}
	if rawPath == c.organizationPath && c.resolvedID.Load() == nil {
		var attrs struct {
			ExternalID string `json:"external-id"`
		}
		if decoded.Data.DecodeAttributes(&attrs) == nil {
			id := cmp.Or(strings.TrimSpace(attrs.ExternalID), strings.TrimSpace(decoded.Data.ID))
			if id != "" {
				c.resolvedID.CompareAndSwap(nil, &id)
			}
		}
	}
	decoded.ResponseMeta = resp.meta
	return decoded, nil
}

// GetJSONAPIPage fetches and decodes a single page from an approved JSON:API list endpoint.
func (c *Client) GetJSONAPIPage(ctx context.Context, rawPath string, opts ...RequestOption) (*JSONAPIPage, error) {
	reqOpts := applyRequestOptions(opts)
	pageNum, ok := explicitPageNumberFromQuery(reqOpts.query)
	if !ok {
		pageNum = 1
	}
	var decoded *JSONAPIPage
	resp, err := c.base.executeGET(ctx, rawPath, reqOpts.query, reqOpts, pageNum, func(body []byte, _ string) error {
		var decErr error
		decoded, decErr = decodeJSONAPIPage(body)
		return decErr
	})
	if err != nil {
		return nil, err
	}
	decoded.ResponseMeta = resp.meta
	return decoded, nil
}

// IterateJSONAPI walks a paginated JSON:API list endpoint, validating every
// links.next URL as strictly same-origin and matching rawPath, detecting URL
// and page-number cycles, and enforcing MaxPages.
func (c *Client) IterateJSONAPI(ctx context.Context, rawPath string, fn func(*JSONAPIPage) error, opts ...RequestOption) error {
	if fn == nil {
		return fmt.Errorf("page callback must not be nil")
	}
	reqOpts := applyRequestOptions(opts)
	route, ok := MatchApprovedRoute(c.base.scope, rawPath)
	if !ok {
		return &Error{
			Class:     ClassMalformed,
			AuthScope: c.base.scope,
			Message:   fmt.Sprintf("path %q is not approved for auth scope %q", rawPath, c.base.scope),
		}
	}

	maxPages := c.base.maxPages
	if reqOpts.maxPages > 0 {
		maxPages = reqOpts.maxPages
	}

	visitedURLs := make(map[string]struct{})
	visitedPages := make(map[int]struct{})
	currentQuery := cloneValues(reqOpts.query)
	currentPageNum, hasExplicitPage := explicitPageNumberFromQuery(currentQuery)

	for pageCount := 1; ; pageCount++ {
		if pageCount > maxPages {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       fmt.Sprintf("pagination exceeded %d page limit", maxPages),
			}
		}

		canonKey := canonicalRequestKey(c.base.origin, rawPath, currentQuery)
		if _, seen := visitedURLs[canonKey]; seen {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "pagination cycle detected (repeated URL)",
			}
		}
		visitedURLs[canonKey] = struct{}{}
		if hasExplicitPage && currentPageNum > 0 {
			visitedPages[currentPageNum] = struct{}{}
		}

		reportedPage := pageCount
		if hasExplicitPage && currentPageNum > 0 {
			reportedPage = currentPageNum
		}

		var page *JSONAPIPage
		resp, err := c.base.executeGET(ctx, rawPath, currentQuery, reqOpts, reportedPage, func(body []byte, _ string) error {
			var decErr error
			page, decErr = decodeJSONAPIPage(body)
			return decErr
		})
		if err != nil {
			return err
		}
		page.ResponseMeta = resp.meta

		if page.Pagination.CurrentPage > 0 {
			visitedPages[page.Pagination.CurrentPage] = struct{}{}
		}

		if err := fn(page); err != nil {
			return err
		}

		nextQuery, nextPageNum, nextHasPage, hasNext, err := c.resolveNextJSONAPIPage(route, rawPath, currentQuery, page, visitedURLs, visitedPages)
		if err != nil {
			return err
		}
		if !hasNext {
			return nil
		}
		currentQuery = nextQuery
		currentPageNum = nextPageNum
		hasExplicitPage = nextHasPage
	}
}

func (c *Client) resolveNextJSONAPIPage(
	route RouteMatch,
	initialPath string,
	currentQuery url.Values,
	page *JSONAPIPage,
	visitedURLs map[string]struct{},
	visitedPages map[int]struct{},
) (nextQuery url.Values, nextPageNum int, hasExplicitPage bool, hasNext bool, err error) {
	if page.Links.Next != nil && strings.TrimSpace(*page.Links.Next) != "" {
		rawNext := strings.TrimSpace(*page.Links.Next)
		parsed, parseErr := url.Parse(rawNext)
		if parseErr != nil {
			return nil, 0, false, false, &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "malformed links.next URL",
				Cause:         sanitizeError(parseErr, c.base.token),
			}
		}
		if parsed.User != nil || parsed.Opaque != "" {
			return nil, 0, false, false, &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "links.next URL must not contain userinfo or opaque data",
			}
		}
		if parsed.IsAbs() || parsed.Host != "" {
			if !sameOrigin(c.base.origin, parsed) {
				return nil, 0, false, false, &Error{
					Class:         ClassMalformed,
					AuthScope:     c.base.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Message:       "cross-origin links.next URL rejected",
				}
			}
		}
		nextPath := parsed.Path
		if nextPath == "" {
			nextPath = initialPath
		}
		if _, ok := MatchApprovedRoute(c.base.scope, nextPath); !ok || nextPath != initialPath {
			return nil, 0, false, false, &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "links.next path diverged from initial endpoint",
			}
		}
		if parsed.RawPath != "" {
			if _, ok := MatchApprovedRoute(c.base.scope, parsed.RawPath); !ok || parsed.RawPath != parsed.EscapedPath() {
				return nil, 0, false, false, &Error{
					Class:         ClassMalformed,
					AuthScope:     c.base.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Message:       "links.next RawPath is not approved",
				}
			}
		}
		if err := ValidateApprovedQuery(c.base.scope, route.PathTemplate, parsed.RawQuery); err != nil {
			return nil, 0, false, false, &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "links.next query rejected: " + err.Error(),
			}
		}
		q := parsed.Query()
		nextPage, hasPage := explicitPageNumberFromQuery(q)
		if !hasPage && page.Pagination.NextPage != nil {
			nextPage = *page.Pagination.NextPage
			hasPage = true
		}
		canonKey := canonicalRequestKey(c.base.origin, nextPath, q)
		if _, seen := visitedURLs[canonKey]; seen {
			return nil, 0, false, false, &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       "pagination cycle detected in links.next",
			}
		}
		if hasPage {
			if nextPage <= 0 {
				return nil, 0, false, false, &Error{
					Class:         ClassMalformed,
					AuthScope:     c.base.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Message:       fmt.Sprintf("invalid next-page %d", nextPage),
				}
			}
			if _, seen := visitedPages[nextPage]; seen {
				return nil, 0, false, false, &Error{
					Class:         ClassMalformed,
					AuthScope:     c.base.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Message:       fmt.Sprintf("pagination cycle detected (revisiting page %d)", nextPage),
				}
			}
			if page.Pagination.CurrentPage > 0 && nextPage <= page.Pagination.CurrentPage {
				return nil, 0, false, false, &Error{
					Class:         ClassMalformed,
					AuthScope:     c.base.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Message:       fmt.Sprintf("pagination cycle detected (next page %d <= current page %d)", nextPage, page.Pagination.CurrentPage),
				}
			}
		}
		return q, nextPage, hasPage, true, nil
	}

	if page.Pagination.NextPage == nil {
		return nil, 0, false, false, nil
	}

	nextPage := *page.Pagination.NextPage
	if nextPage <= 0 {
		return nil, 0, false, false, &Error{
			Class:         ClassMalformed,
			AuthScope:     c.base.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Message:       fmt.Sprintf("invalid next-page %d", nextPage),
		}
	}
	if _, seen := visitedPages[nextPage]; seen {
		return nil, 0, false, false, &Error{
			Class:         ClassMalformed,
			AuthScope:     c.base.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Message:       fmt.Sprintf("pagination cycle detected (revisiting page %d)", nextPage),
		}
	}
	if page.Pagination.CurrentPage > 0 && nextPage <= page.Pagination.CurrentPage {
		return nil, 0, false, false, &Error{
			Class:         ClassMalformed,
			AuthScope:     c.base.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Message:       fmt.Sprintf("pagination cycle detected (next page %d <= current page %d)", nextPage, page.Pagination.CurrentPage),
		}
	}

	q := cloneValues(currentQuery)
	if q == nil {
		q = make(url.Values)
	}
	q.Set("page[number]", strconv.Itoa(nextPage))
	return q, nextPage, true, true, nil
}

// QueryExplorer executes a single-page HCP Terraform Explorer query.
// By default it applies DefaultExplorerTimeout (60s) unless overridden via WithRequestTimeout.
func (c *Client) QueryExplorer(ctx context.Context, orgName string, query ExplorerQuery, opts ...RequestOption) (*JSONAPIPage, error) {
	path, reqOpts, err := buildExplorerRequest(orgName, query, opts)
	if err != nil {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: c.base.scope,
			Message:   err.Error(),
		}
	}
	return c.GetJSONAPIPage(ctx, path, reqOpts...)
}

// IterateExplorer walks all pages of an HCP Terraform Explorer query.
func (c *Client) IterateExplorer(ctx context.Context, orgName string, query ExplorerQuery, fn func(*JSONAPIPage) error, opts ...RequestOption) error {
	path, reqOpts, err := buildExplorerRequest(orgName, query, opts)
	if err != nil {
		return &Error{
			Class:     ClassMalformed,
			AuthScope: c.base.scope,
			Message:   err.Error(),
		}
	}
	return c.IterateJSONAPI(ctx, path, fn, reqOpts...)
}

func buildExplorerRequest(orgName string, query ExplorerQuery, opts []RequestOption) (string, []RequestOption, error) {
	escapedOrg, err := EscapePathSegment(orgName)
	if err != nil {
		return "", nil, fmt.Errorf("invalid explorer organization name: %w", err)
	}
	q := cloneValues(query.ExtraParams)
	if q == nil {
		q = make(url.Values)
	}
	entityType := strings.TrimSpace(query.Type)
	if entityType == "" {
		entityType = "workspaces"
	}
	q.Set("type", entityType)
	if len(query.Fields) > 0 {
		fields := make([]string, 0, len(query.Fields))
		for _, f := range query.Fields {
			if t := strings.TrimSpace(f); t != "" {
				fields = append(fields, t)
			}
		}
		if len(fields) > 0 {
			q.Set("fields", strings.Join(fields, ","))
		}
	}
	if query.PageNumber > 0 {
		q.Set("page[number]", strconv.Itoa(query.PageNumber))
	}
	if query.PageSize > 0 {
		q.Set("page[size]", strconv.Itoa(query.PageSize))
	}

	combined := make([]RequestOption, 0, len(opts)+2)
	combined = append(combined, WithRequestTimeout(DefaultExplorerTimeout), WithQuery(q))
	combined = append(combined, opts...)
	return "/api/v2/organizations/" + escapedOrg + "/explorer", combined, nil
}

// AuditClient performs read-only /api/v2/organization/audit-trail reads bound
// to a single origin and dedicated AuthScopeAudit credential.
type AuditClient struct {
	base *baseClient
}

// NewAuditClient constructs a read-only Audit Trail client.
func NewAuditClient(cfg ClientConfig) (*AuditClient, error) {
	base, err := newBaseClient(cfg, AuthScopeAudit)
	if err != nil {
		return nil, err
	}
	return &AuditClient{base: base}, nil
}

// Organization returns the configured organisation name/alias.
func (c *AuditClient) Organization() string { return c.base.organization }

// Principal returns the effective rate-limit principal name.
func (c *AuditClient) Principal() string { return c.base.principal }

// Origin returns the canonical bound origin (scheme://host[:port]).
func (c *AuditClient) Origin() string { return c.base.origin.String() }

// AuthScope returns AuthScopeAudit.
func (c *AuditClient) AuthScope() AuthScope { return c.base.scope }

// String returns a redacted summary of the audit client.
func (c *AuditClient) String() string {
	return fmt.Sprintf("transport.AuditClient{org=%q, scope=%q, origin=%q}", c.base.organization, c.base.scope, c.base.origin.String())
}

// GoString returns a redacted summary of the audit client for %#v formatting.
func (c *AuditClient) GoString() string { return c.String() }

// GetAuditTrailPage fetches and decodes a single page from /api/v2/organization/audit-trail.
func (c *AuditClient) GetAuditTrailPage(ctx context.Context, query AuditQuery, opts ...RequestOption) (*AuditTrailPage, error) {
	reqOpts := applyRequestOptions(opts)
	q := buildAuditQueryValues(query, reqOpts.query)
	pageNum, ok := explicitPageNumberFromQuery(q)
	if !ok {
		pageNum = 1
	}

	var decoded *AuditTrailPage
	resp, err := c.base.executeGET(ctx, "/api/v2/organization/audit-trail", q, reqOpts, pageNum, func(body []byte, _ string) error {
		var decErr error
		decoded, decErr = decodeAuditTrailPage(body)
		return decErr
	})
	if err != nil {
		return nil, err
	}
	decoded.ResponseMeta = resp.meta
	return decoded, nil
}

// IterateAuditTrail walks all audit trail pages while keeping the exclusive
// since parameter fixed, detecting page cycles, and enforcing MaxPages.
func (c *AuditClient) IterateAuditTrail(ctx context.Context, query AuditQuery, fn func(*AuditTrailPage) error, opts ...RequestOption) error {
	if fn == nil {
		return fmt.Errorf("page callback must not be nil")
	}
	reqOpts := applyRequestOptions(opts)
	maxPages := c.base.maxPages
	if reqOpts.maxPages > 0 {
		maxPages = reqOpts.maxPages
	}

	const auditPath = "/api/v2/organization/audit-trail"
	route, _ := MatchApprovedRoute(AuthScopeAudit, auditPath)

	visitedPages := make(map[int]struct{})
	current := query
	if current.PageNumber <= 0 {
		current.PageNumber = 1
	}

	for pageCount := 1; ; pageCount++ {
		if pageCount > maxPages {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       fmt.Sprintf("audit pagination exceeded %d page limit", maxPages),
			}
		}
		if _, seen := visitedPages[current.PageNumber]; seen {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       fmt.Sprintf("audit pagination cycle detected (revisiting page %d)", current.PageNumber),
			}
		}
		visitedPages[current.PageNumber] = struct{}{}

		page, err := c.GetAuditTrailPage(ctx, current, opts...)
		if err != nil {
			return err
		}
		if page.Pagination.CurrentPage > 0 {
			visitedPages[page.Pagination.CurrentPage] = struct{}{}
		}
		if err := fn(page); err != nil {
			return err
		}
		if page.Pagination.NextPage == nil {
			return nil
		}
		nextPage := *page.Pagination.NextPage
		if nextPage <= 0 {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       fmt.Sprintf("invalid audit next_page %d", nextPage),
			}
		}
		if _, seen := visitedPages[nextPage]; seen || (page.Pagination.CurrentPage > 0 && nextPage <= page.Pagination.CurrentPage) {
			return &Error{
				Class:         ClassMalformed,
				AuthScope:     c.base.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Message:       fmt.Sprintf("audit pagination cycle detected (next_page=%d current_page=%d)", nextPage, page.Pagination.CurrentPage),
			}
		}
		current.PageNumber = nextPage
	}
}

func buildAuditQueryValues(query AuditQuery, extra url.Values) url.Values {
	q := cloneValues(extra)
	if q == nil {
		q = make(url.Values)
	}
	if !query.Since.IsZero() {
		q.Set("since", query.Since.UTC().Format(time.RFC3339Nano))
	}
	if query.PageNumber > 0 {
		q.Set("page[number]", strconv.Itoa(query.PageNumber))
	}
	if query.PageSize > 0 {
		q.Set("page[size]", strconv.Itoa(query.PageSize))
	}
	return q
}

// NativeMetricsClient fetches the HCP Terraform native Prometheus metrics feed
// bound to a single origin and dedicated AuthScopeNativeMetrics credential.
type NativeMetricsClient struct {
	base *baseClient
}

// NewNativeMetricsClient constructs a read-only HCP Native Metrics client.
func NewNativeMetricsClient(cfg ClientConfig) (*NativeMetricsClient, error) {
	base, err := newBaseClient(cfg, AuthScopeNativeMetrics)
	if err != nil {
		return nil, err
	}
	return &NativeMetricsClient{base: base}, nil
}

// Organization returns the configured organisation name/alias.
func (c *NativeMetricsClient) Organization() string { return c.base.organization }

// Principal returns the effective rate-limit principal name.
func (c *NativeMetricsClient) Principal() string { return c.base.principal }

// Origin returns the canonical bound origin (scheme://host[:port]).
func (c *NativeMetricsClient) Origin() string { return c.base.origin.String() }

// AuthScope returns AuthScopeNativeMetrics.
func (c *NativeMetricsClient) AuthScope() AuthScope { return c.base.scope }

// String returns a redacted summary of the native metrics client.
func (c *NativeMetricsClient) String() string {
	return fmt.Sprintf("transport.NativeMetricsClient{org=%q, scope=%q, origin=%q}", c.base.organization, c.base.scope, c.base.origin.String())
}

// GoString returns a redacted summary of the native metrics client for %#v formatting.
func (c *NativeMetricsClient) GoString() string { return c.String() }

// GetNativeMetrics fetches /telemetry/hcpt/{organization_id}/metrics as raw Prometheus text.
func (c *NativeMetricsClient) GetNativeMetrics(ctx context.Context, orgID string, opts ...RequestOption) (*NativeMetricsResponse, error) {
	escapedID, err := EscapePathSegment(orgID)
	if err != nil {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: c.base.scope,
			Message:   fmt.Sprintf("invalid native metrics organization ID: %v", err),
		}
	}
	reqOpts := applyRequestOptions(opts)
	rawPath := "/telemetry/hcpt/" + escapedID + "/metrics"
	resp, err := c.base.executeGET(ctx, rawPath, reqOpts.query, reqOpts, 0, nil)
	if err != nil {
		return nil, err
	}
	return &NativeMetricsResponse{
		Body:         resp.body,
		ContentType:  resp.contentType,
		ResponseMeta: resp.meta,
	}, nil
}

// OrgClientOptions supplies shared transport hooks and bounds when constructing
// isolated per-scope clients for an organisation via NewOrgClients.
type OrgClientOptions struct {
	UserAgent        string
	Version          string
	RequestTimeout   time.Duration
	MaxResponseBytes int64
	MaxPages         int
	Retry            RetryPolicy
	Clock            Clock
	Sleep            SleepFunc
	BudgetHook       BudgetHook
	Observer         RequestObserver
	ReadErrorHook    ReadErrorHook
	// NewBaseTransport supplies a separate underlying transport for each
	// client. If nil, each client uses the default transport construction.
	NewBaseTransport func() http.RoundTripper
}

// OrgClients groups the strictly isolated transport clients for a single
// configured Terraform organisation. Each non-nil client holds only its own
// origin and config.Secret.
type OrgClients struct {
	Organization  string
	Principal     string
	API           *Client
	Audit         *AuditClient
	NativeMetrics *NativeMetricsClient
}

// NewOrgClients builds isolated API, optional Audit, and optional NativeMetrics
// clients from a validated OrganizationConfig.
func NewOrgClients(org config.OrganizationConfig, opts OrgClientOptions) (*OrgClients, error) {
	orgName := org.EffectiveName()
	principal := org.EffectivePrincipal()

	clientConfig := func(origin string, scope AuthScope, token config.Secret) ClientConfig {
		cfg := ClientConfig{
			Origin:           origin,
			Organization:     orgName,
			Principal:        principal,
			AuthScope:        scope,
			Token:            token,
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
		}
		if opts.NewBaseTransport != nil {
			cfg.BaseTransport = opts.NewBaseTransport()
		}
		return cfg
	}

	apiClient, err := NewClient(clientConfig(org.EffectiveAPIURL(), AuthScopeAPI, org.Token))
	if err != nil {
		return nil, fmt.Errorf("organization %q api client: %w", orgName, err)
	}

	if org.ID == "" {
		apiClient.organizationPath = "/api/v2/organizations/" + url.PathEscape(org.Name)
	}
	bundle := &OrgClients{
		Organization: orgName,
		Principal:    principal,
		API:          apiClient,
	}

	if org.Audit.Enabled {
		auditOrigin := org.Audit.APIURL
		if auditOrigin == "" {
			auditOrigin = org.EffectiveAPIURL()
		}
		auditClient, err := NewAuditClient(clientConfig(auditOrigin, AuthScopeAudit, org.Audit.Token))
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
		nmClient, err := NewNativeMetricsClient(clientConfig(nmOrigin, AuthScopeNativeMetrics, org.NativeMetrics.Token))
		if err != nil {
			return nil, fmt.Errorf("organization %q native metrics client: %w", orgName, err)
		}
		bundle.NativeMetrics = nmClient
	}

	return bundle, nil
}

func explicitPageNumberFromQuery(q url.Values) (int, bool) {
	if len(q) == 0 {
		return 0, false
	}
	raw := strings.TrimSpace(q.Get("page[number]"))
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return n, true
}

func canonicalRequestKey(origin *url.URL, path string, q url.Values) string {
	u := url.URL{
		Scheme:   origin.Scheme,
		Host:     origin.Host,
		Path:     path,
		RawQuery: q.Encode(),
	}
	return u.String()
}

func cloneValues(in url.Values) url.Values {
	if len(in) == 0 {
		return nil
	}
	out := make(url.Values, len(in))
	for k, vals := range in {
		cp := make([]string, len(vals))
		copy(cp, vals)
		out[k] = cp
	}
	return out
}
