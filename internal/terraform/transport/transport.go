package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
)

const (
	// DefaultUserAgent is sent when neither UserAgent nor Version is configured.
	DefaultUserAgent = "hcp2otel/dev"
	// DefaultRequestTimeout is the default per-attempt timeout for Terraform reads.
	DefaultRequestTimeout = 30 * time.Second
	// DefaultExplorerTimeout is the default per-attempt timeout for Explorer queries
	// (matching HCP Terraform's documented 60-second Explorer query timeout).
	DefaultExplorerTimeout = 60 * time.Second
	// DefaultMaxResponseBytes caps upstream response bodies at 16 MiB.
	DefaultMaxResponseBytes int64 = 16 << 20
	// DefaultMaxPages bounds pagination loops to prevent runaway walks.
	DefaultMaxPages = 1000
	// DefaultMaxAttempts is the default total HTTP attempts per read (1 initial + 2 retries).
	DefaultMaxAttempts = 3
	// DefaultInitialBackoff is the base retry delay before exponential backoff.
	DefaultInitialBackoff = 200 * time.Millisecond
	// DefaultMaxBackoff caps exponential retry delay.
	DefaultMaxBackoff = 5 * time.Second
	// DefaultMaxRetryAfter caps the Retry-After wait the transport will sleep inline
	// before returning ClassRateLimited / ClassTransient to the caller/scheduler.
	DefaultMaxRetryAfter = 30 * time.Second
)

const (
	acceptJSONAPI       = "application/vnd.api+json"
	acceptJSON          = "application/json"
	acceptNativeMetrics = "text/plain; version=0.0.4, application/openmetrics-text; version=1.0.0; q=0.5"
)

// AuthScope identifies the distinct credential and endpoint domain for a client.
type AuthScope string

const (
	// AuthScopeAPI covers Core JSON:API and Explorer reads using OrganizationConfig.Token.
	AuthScopeAPI AuthScope = "api"
	// AuthScopeAudit covers /api/v2/organization/audit-trail using OrganizationConfig.Audit.Token.
	AuthScopeAudit AuthScope = "audit"
	// AuthScopeNativeMetrics covers /telemetry/hcpt/{org-id}/metrics using OrganizationConfig.NativeMetrics.Token.
	AuthScopeNativeMetrics AuthScope = "native_metrics"
)

// IsValid reports whether s is a supported AuthScope.
func (s AuthScope) IsValid() bool {
	switch s {
	case AuthScopeAPI, AuthScopeAudit, AuthScopeNativeMetrics:
		return true
	default:
		return false
	}
}

// String returns the canonical scope name.
func (s AuthScope) String() string { return string(s) }

func (s AuthScope) defaultAcceptHeader() string {
	switch s {
	case AuthScopeAPI:
		return acceptJSONAPI
	case AuthScopeAudit:
		return acceptJSON
	case AuthScopeNativeMetrics:
		return acceptNativeMetrics
	default:
		return acceptJSONAPI
	}
}

func (s AuthScope) validContentType(rawHeader string) bool {
	trimmed := strings.TrimSpace(rawHeader)
	if trimmed == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(trimmed)
	if err != nil {
		return false
	}
	mediaType = strings.ToLower(mediaType)
	switch s {
	case AuthScopeAPI, AuthScopeAudit:
		return mediaType == "application/vnd.api+json" || mediaType == "application/json"
	case AuthScopeNativeMetrics:
		return mediaType == "text/plain" || mediaType == "application/openmetrics-text"
	default:
		return false
	}
}

// Clock provides current UTC timestamps for Retry-After parsing and request timing.
// *fixture.FakeClock implements Clock directly.
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

// SleepFunc waits for d or returns early if ctx is canceled.
type SleepFunc func(ctx context.Context, d time.Duration) error

func defaultSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// RequestMeta describes a single outbound HTTP attempt prior to dispatch.
type RequestMeta struct {
	Organization  string
	Principal     string
	AuthScope     AuthScope
	RouteTemplate string
	PathTemplate  string
	Attempt       int
	Page          int
}

// BudgetHook gates every outbound HTTP attempt (including pagination pages and
// retries) before it hits the wire. Returning a non-nil error aborts the attempt.
type BudgetHook interface {
	Acquire(ctx context.Context, meta RequestMeta) error
}

// BudgetHookFunc adapts a function to BudgetHook.
type BudgetHookFunc func(ctx context.Context, meta RequestMeta) error

// Acquire invokes f(ctx, meta).
func (f BudgetHookFunc) Acquire(ctx context.Context, meta RequestMeta) error {
	return f(ctx, meta)
}

// RequestEvent records the outcome of one outbound HTTP attempt, including
// retries, pagination pages, refused redirects and transport errors.
type RequestEvent struct {
	Organization   string
	Principal      string
	AuthScope      AuthScope
	RouteTemplate  string
	PathTemplate   string
	Method         string
	ServerAddress  string
	ServerPort     string
	StatusClass    string
	StatusCode     int
	ErrorClass     ErrorClass
	RetryAfter     time.Duration
	RateLimitReset time.Time
	Duration       time.Duration
	Attempt        int
	Page           int
	Err            error
}

// RequestObserver receives one RequestEvent for every HTTP attempt.
type RequestObserver interface {
	ObserveRequest(ctx context.Context, event RequestEvent)
}

// RequestObserverFunc adapts a function to RequestObserver.
type RequestObserverFunc func(ctx context.Context, event RequestEvent)

// ObserveRequest invokes f(ctx, event).
func (f RequestObserverFunc) ObserveRequest(ctx context.Context, event RequestEvent) {
	f(ctx, event)
}

// RetryPolicy controls bounded retries inside the transport.
// Set MaxAttempts to 1 to disable transport-level retries and delegate all
// retry scheduling to an external scheduler.
type RetryPolicy struct {
	MaxAttempts       int
	InitialBackoff    time.Duration
	MaxBackoff        time.Duration
	MaxRetryAfter     time.Duration
	DisableRetryOn429 bool
	// Jitter optionally transforms a computed backoff duration (for deterministic tests
	// or custom jitter strategies). When nil, exact exponential backoff is used.
	Jitter func(time.Duration) time.Duration
}

func (p RetryPolicy) normalized() RetryPolicy {
	out := p
	if out.MaxAttempts <= 0 {
		out.MaxAttempts = DefaultMaxAttempts
	}
	if out.InitialBackoff <= 0 {
		out.InitialBackoff = DefaultInitialBackoff
	}
	if out.MaxBackoff <= 0 {
		out.MaxBackoff = DefaultMaxBackoff
	}
	if out.MaxBackoff < out.InitialBackoff {
		out.MaxBackoff = out.InitialBackoff
	}
	if out.MaxRetryAfter <= 0 {
		out.MaxRetryAfter = DefaultMaxRetryAfter
	}
	return out
}

func (p RetryPolicy) backoffForAttempt(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := p.InitialBackoff
	for i := 1; i < attempt; i++ {
		if d >= p.MaxBackoff/2 {
			d = p.MaxBackoff
			break
		}
		d *= 2
	}
	if d > p.MaxBackoff {
		d = p.MaxBackoff
	}
	if p.Jitter != nil {
		d = max(p.Jitter(d), 0)
	}
	return d
}

// ReadErrorHook is called once for a read that failed for good, after any
// retries. RequestObserver by contrast sees every attempt. ctx is the caller's.
type ReadErrorHook func(ctx context.Context, err error)

// ClientConfig configures one origin-bound, auth-scoped read-only client.
type ClientConfig struct {
	Origin           string
	Organization     string
	Principal        string
	AuthScope        AuthScope
	Token            config.Secret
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
	BaseTransport    http.RoundTripper
}

// String returns a redacted representation of ClientConfig.
func (c ClientConfig) String() string {
	return fmt.Sprintf("ClientConfig{org=%q, principal=%q, scope=%q, origin=%q, token=%s}",
		c.Organization, c.Principal, c.AuthScope, c.Origin, c.Token.String())
}

// GoString returns a redacted representation of ClientConfig for %#v formatting.
func (c ClientConfig) GoString() string { return c.String() }

// NewReadOnlyRoundTripper constructs an http.RoundTripper enforcing GET-only
// requests, single-origin binding, approved route allowlisting, User-Agent and
// scoped Bearer authentication. Adapters such as go-tfe can mount this
// RoundTripper on an http.Client with a redirect-refusing CheckRedirect to
// preserve the same transport security guarantees.
func NewReadOnlyRoundTripper(cfg ClientConfig) (http.RoundTripper, error) {
	origin, err := validateOrigin(cfg.Origin)
	if err != nil {
		return nil, err
	}
	if !cfg.AuthScope.IsValid() {
		return nil, fmt.Errorf("invalid auth scope %q", cfg.AuthScope)
	}
	if !cfg.Token.IsSet() {
		return nil, fmt.Errorf("auth scope %q requires a non-empty token", cfg.AuthScope)
	}
	base := cfg.BaseTransport
	if base == nil {
		base = cloneDefaultTransport()
	}
	return &scopedRoundTripper{
		base:      base,
		origin:    origin,
		scope:     cfg.AuthScope,
		token:     cfg.Token,
		userAgent: resolveUserAgent(cfg.UserAgent, cfg.Version),
		accept:    cfg.AuthScope.defaultAcceptHeader(),
	}, nil
}

type scopedRoundTripper struct {
	base      http.RoundTripper
	origin    *url.URL
	scope     AuthScope
	token     config.Secret
	userAgent string
	accept    string
}

func (rt *scopedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   "nil HTTP request or URL",
		}
	}
	if req.Method != http.MethodGet {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   fmt.Sprintf("read-only transport rejects HTTP method %s", req.Method),
		}
	}
	if req.URL.Opaque != "" {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   "opaque request URL blocked before attaching credentials",
		}
	}
	if req.URL.User != nil {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   "request URL userinfo blocked before attaching credentials",
		}
	}
	if !sameOrigin(rt.origin, req.URL) {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   "cross-origin request blocked before attaching credentials",
		}
	}
	if req.Host != "" && !sameHostPort(rt.origin, req.Host) {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   "mismatched Host header blocked before attaching credentials",
		}
	}
	route, ok := MatchApprovedRoute(rt.scope, req.URL.Path)
	if !ok {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   fmt.Sprintf("path %q is not approved for auth scope %q", req.URL.Path, rt.scope),
		}
	}
	escapedPath := req.URL.EscapedPath()
	escapedRoute, ok := MatchApprovedRoute(rt.scope, escapedPath)
	if !ok || escapedRoute.PathTemplate != route.PathTemplate {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: rt.scope,
			Message:   fmt.Sprintf("escaped path %q is not approved for auth scope %q", escapedPath, rt.scope),
		}
	}
	if req.URL.RawPath != "" {
		rawRoute, ok := MatchApprovedRoute(rt.scope, req.URL.RawPath)
		if !ok || rawRoute.PathTemplate != route.PathTemplate || req.URL.RawPath != escapedPath {
			return nil, &Error{
				Class:     ClassMalformed,
				AuthScope: rt.scope,
				Message:   "smuggled RawPath blocked before attaching credentials",
			}
		}
	}
	if err := ValidateApprovedQuery(rt.scope, route.PathTemplate, req.URL.RawQuery); err != nil {
		return nil, &Error{
			Class:         ClassMalformed,
			AuthScope:     rt.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Message:       err.Error(),
		}
	}

	cloned := req.Clone(req.Context())
	cloned.Header.Set("Authorization", "Bearer "+rt.token.Value())
	cloned.Header.Set("User-Agent", rt.userAgent)
	if cloned.Header.Get("Accept") == "" {
		cloned.Header.Set("Accept", rt.accept)
	}

	resp, err := rt.base.RoundTrip(cloned)
	if err != nil {
		return nil, sanitizeError(err, rt.token)
	}
	return resp, nil
}

type baseClient struct {
	origin           *url.URL
	organization     string
	principal        string
	scope            AuthScope
	token            config.Secret
	userAgent        string
	requestTimeout   time.Duration
	maxResponseBytes int64
	maxPages         int
	retry            RetryPolicy
	clock            Clock
	sleep            SleepFunc
	budgetHook       BudgetHook
	observer         RequestObserver
	readErrorHook    ReadErrorHook
	httpClient       *http.Client
}

func newBaseClient(cfg ClientConfig, expectedScope AuthScope) (*baseClient, error) {
	if cfg.AuthScope == "" {
		cfg.AuthScope = expectedScope
	}
	if cfg.AuthScope != expectedScope {
		return nil, fmt.Errorf("client requires auth scope %q, got %q", expectedScope, cfg.AuthScope)
	}
	origin, err := validateOrigin(cfg.Origin)
	if err != nil {
		return nil, err
	}
	if !cfg.Token.IsSet() {
		return nil, fmt.Errorf("auth scope %q requires a non-empty token", expectedScope)
	}
	rt, err := NewReadOnlyRoundTripper(cfg)
	if err != nil {
		return nil, err
	}

	principal := strings.TrimSpace(cfg.Principal)
	if principal == "" {
		principal = config.DefaultPrincipal
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	maxBytes := cfg.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}
	maxPages := cfg.MaxPages
	if maxPages <= 0 {
		maxPages = DefaultMaxPages
	}
	clk := cfg.Clock
	if clk == nil {
		clk = systemClock{}
	}
	sleep := cfg.Sleep
	if sleep == nil {
		sleep = defaultSleep
	}

	hc := &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Never follow redirects automatically so Authorization headers can never
			// cross origins or hit unapproved paths.
			return http.ErrUseLastResponse
		},
	}

	return &baseClient{
		origin:           origin,
		organization:     strings.TrimSpace(cfg.Organization),
		principal:        principal,
		scope:            expectedScope,
		token:            cfg.Token,
		userAgent:        resolveUserAgent(cfg.UserAgent, cfg.Version),
		requestTimeout:   timeout,
		maxResponseBytes: maxBytes,
		maxPages:         maxPages,
		retry:            cfg.Retry.normalized(),
		clock:            clk,
		sleep:            sleep,
		budgetHook:       cfg.BudgetHook,
		observer:         cfg.Observer,
		readErrorHook:    cfg.ReadErrorHook,
		httpClient:       hc,
	}, nil
}

type requestOptions struct {
	query            url.Values
	notFoundAsHidden bool
	requestTimeout   time.Duration
	maxPages         int
}

// RequestOption customises a single read or paginated walk.
type RequestOption func(*requestOptions)

// WithQuery merges extra query parameters onto the request.
func WithQuery(q url.Values) RequestOption {
	return func(o *requestOptions) {
		if len(q) == 0 {
			return
		}
		if o.query == nil {
			o.query = make(url.Values, len(q))
		}
		for k, vals := range q {
			cp := make([]string, len(vals))
			copy(cp, vals)
			o.query[k] = cp
		}
	}
}

// WithPage sets page[number] and/or page[size] query parameters.
func WithPage(number, size int) RequestOption {
	return func(o *requestOptions) {
		if o.query == nil {
			o.query = make(url.Values)
		}
		if number > 0 {
			o.query.Set("page[number]", fmt.Sprintf("%d", number))
		}
		if size > 0 {
			o.query.Set("page[size]", fmt.Sprintf("%d", size))
		}
	}
}

// FirstPageOptions appends explicit first-page pagination after the given options
// when pageSize is positive. Otherwise it leaves the given options unchanged.
func FirstPageOptions(pageSize int, opts ...RequestOption) []RequestOption {
	if pageSize > 0 {
		return append(opts, WithPage(1, pageSize))
	}
	return opts
}

// WithInclude sets the JSON:API include query parameter.
func WithInclude(relations ...string) RequestOption {
	return func(o *requestOptions) {
		if len(relations) == 0 {
			return
		}
		cleaned := make([]string, 0, len(relations))
		for _, r := range relations {
			if t := strings.TrimSpace(r); t != "" {
				cleaned = append(cleaned, t)
			}
		}
		if len(cleaned) == 0 {
			return
		}
		if o.query == nil {
			o.query = make(url.Values)
		}
		o.query.Set("include", strings.Join(cleaned, ","))
	}
}

// WithNotFoundAsHidden classifies an HTTP 404 on this request as ClassHidden
// rather than ClassAbsent (use when querying a known-existing parent or
// configured organisation where HCP 404 hides insufficient permissions).
func WithNotFoundAsHidden() RequestOption {
	return func(o *requestOptions) {
		o.notFoundAsHidden = true
	}
}

// WithRequestTimeout overrides the per-attempt timeout for this operation.
func WithRequestTimeout(d time.Duration) RequestOption {
	return func(o *requestOptions) {
		if d > 0 {
			o.requestTimeout = d
		}
	}
}

// WithMaxPages overrides the maximum number of pages walked by an iterator.
func WithMaxPages(n int) RequestOption {
	return func(o *requestOptions) {
		if n > 0 {
			o.maxPages = n
		}
	}
}

func applyRequestOptions(opts []RequestOption) requestOptions {
	var out requestOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&out)
		}
	}
	return out
}

type rawResponse struct {
	body        []byte
	contentType string
	meta        ResponseMeta
}

func (b *baseClient) executeGET(
	ctx context.Context,
	rawPath string,
	query url.Values,
	reqOpts requestOptions,
	pageNum int,
	validate func(body []byte, contentType string) error,
) (*rawResponse, error) {
	resp, err := b.executeGETWithRetry(ctx, rawPath, query, reqOpts, pageNum, validate)
	if err != nil && b.readErrorHook != nil {
		b.readErrorHook(ctx, err)
	}
	return resp, err
}

func (b *baseClient) executeGETWithRetry(
	ctx context.Context,
	rawPath string,
	query url.Values,
	reqOpts requestOptions,
	pageNum int,
	validate func(body []byte, contentType string) error,
) (*rawResponse, error) {
	route, ok := MatchApprovedRoute(b.scope, rawPath)
	if !ok {
		return nil, &Error{
			Class:     ClassMalformed,
			AuthScope: b.scope,
			Message:   fmt.Sprintf("path %q is not approved for auth scope %q", rawPath, b.scope),
		}
	}

	targetURL := *b.origin
	targetURL.Path = rawPath
	if len(query) > 0 {
		targetURL.RawQuery = query.Encode()
	}
	if err := ValidateApprovedQuery(b.scope, route.PathTemplate, targetURL.RawQuery); err != nil {
		return nil, &Error{
			Class:         ClassMalformed,
			AuthScope:     b.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Message:       err.Error(),
		}
	}

	timeout := b.requestTimeout
	if reqOpts.requestTimeout > 0 {
		timeout = reqOpts.requestTimeout
	}

	maxAttempts := b.retry.MaxAttempts
	var lastErr *Error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, &Error{
				Class:         ClassCanceled,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Attempts:      attempt - 1,
				Message:       "request canceled before dispatch",
				Cause:         err,
			}
		}

		if b.budgetHook != nil {
			meta := RequestMeta{
				Organization:  b.organization,
				Principal:     b.principal,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Attempt:       attempt,
				Page:          pageNum,
			}
			if err := b.budgetHook.Acquire(ctx, meta); err != nil {
				class := ClassTransient
				var te *Error
				switch {
				case errors.As(err, &te):
					class = te.Class
				case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), ctx.Err() != nil:
					class = ClassCanceled
				}
				return nil, &Error{
					Class:         class,
					AuthScope:     b.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					Attempts:      attempt - 1,
					Message:       "budget acquisition failed",
					Cause:         sanitizeError(err, b.token),
				}
			}
		}

		attemptCtx := ctx
		var cancel context.CancelFunc
		if timeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, timeout)
		}

		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, targetURL.String(), nil)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			return nil, &Error{
				Class:         ClassMalformed,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				Attempts:      attempt,
				Message:       "build HTTP request",
				Cause:         sanitizeError(err, b.token),
			}
		}

		started := b.clock.Now()
		statusCode, headers, body, oversized, doErr, readErr := b.doSingleAttempt(req)
		if cancel != nil {
			cancel()
		}

		now := b.clock.Now()
		duration := max(now.Sub(started), 0)

		if doErr != nil {
			te := b.classifyTransportError(ctx, attemptCtx, route, attempt, doErr)
			b.observe(ctx, RequestEvent{
				Organization:  b.organization,
				Principal:     b.principal,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				StatusClass:   "error",
				StatusCode:    0,
				ErrorClass:    te.Class,
				Duration:      duration,
				Attempt:       attempt,
				Page:          pageNum,
				Err:           te,
			})
			lastErr = te
			if te.Class == ClassTransient && attempt < maxAttempts {
				if sleepErr := b.sleep(ctx, b.retry.backoffForAttempt(attempt)); sleepErr != nil {
					return nil, b.canceledDuringBackoff(route, attempt, sleepErr)
				}
				continue
			}
			return nil, te
		}

		statusClass := StatusClassFromHTTP(statusCode)

		// The status alone classifies a 429. An unreadable or oversized body carries
		// on below, so its Retry-After reaches the budget and the scheduler.
		limited := statusCode == http.StatusTooManyRequests

		if readErr != nil && !limited {
			te := b.classifyTransportError(ctx, attemptCtx, route, attempt, readErr)
			te.StatusCode = statusCode
			b.observe(ctx, RequestEvent{
				Organization:  b.organization,
				Principal:     b.principal,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				StatusClass:   "error",
				StatusCode:    statusCode,
				ErrorClass:    te.Class,
				Duration:      duration,
				Attempt:       attempt,
				Page:          pageNum,
				Err:           te,
			})
			lastErr = te
			if te.Class == ClassTransient && attempt < maxAttempts {
				if sleepErr := b.sleep(ctx, b.retry.backoffForAttempt(attempt)); sleepErr != nil {
					return nil, b.canceledDuringBackoff(route, attempt, sleepErr)
				}
				continue
			}
			return nil, te
		}

		if oversized && !limited {
			te := &Error{
				Class:         ClassMalformed,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				StatusCode:    statusCode,
				Attempts:      attempt,
				Message:       fmt.Sprintf("response body exceeded %d byte limit", b.maxResponseBytes),
			}
			b.observe(ctx, RequestEvent{
				Organization:  b.organization,
				Principal:     b.principal,
				AuthScope:     b.scope,
				RouteTemplate: route.RouteTemplate,
				PathTemplate:  route.PathTemplate,
				StatusClass:   statusClass,
				StatusCode:    statusCode,
				ErrorClass:    te.Class,
				Duration:      duration,
				Attempt:       attempt,
				Page:          pageNum,
				Err:           te,
			})
			return nil, te
		}

		rateLimitReset, hasReset := ParseRateLimitReset(headers.Get("X-RateLimit-Reset"))
		retryAfter, hasRetryAfter := ParseRetryAfter(headers.Get("Retry-After"), now)
		if !hasRetryAfter && hasReset {
			retryAfter = max(rateLimitReset.Sub(now), 0)
		}

		if statusCode >= 200 && statusCode <= 299 {
			ct := headers.Get("Content-Type")
			if !b.scope.validContentType(ct) {
				te := &Error{
					Class:         ClassMalformed,
					AuthScope:     b.scope,
					RouteTemplate: route.RouteTemplate,
					PathTemplate:  route.PathTemplate,
					StatusCode:    statusCode,
					Attempts:      attempt,
					Message:       fmt.Sprintf("unexpected Content-Type %q", sanitizeText(ct, b.token)),
				}
				b.observe(ctx, RequestEvent{
					Organization:   b.organization,
					Principal:      b.principal,
					AuthScope:      b.scope,
					RouteTemplate:  route.RouteTemplate,
					PathTemplate:   route.PathTemplate,
					StatusClass:    statusClass,
					StatusCode:     statusCode,
					ErrorClass:     te.Class,
					RateLimitReset: rateLimitReset,
					Duration:       duration,
					Attempt:        attempt,
					Page:           pageNum,
					Err:            te,
				})
				return nil, te
			}

			if validate != nil {
				if valErr := validate(body, ct); valErr != nil {
					te := &Error{
						Class:         ClassMalformed,
						AuthScope:     b.scope,
						RouteTemplate: route.RouteTemplate,
						PathTemplate:  route.PathTemplate,
						StatusCode:    statusCode,
						Attempts:      attempt,
						Message:       "malformed response payload",
						Cause:         sanitizeError(valErr, b.token),
					}
					b.observe(ctx, RequestEvent{
						Organization:   b.organization,
						Principal:      b.principal,
						AuthScope:      b.scope,
						RouteTemplate:  route.RouteTemplate,
						PathTemplate:   route.PathTemplate,
						StatusClass:    statusClass,
						StatusCode:     statusCode,
						ErrorClass:     te.Class,
						RateLimitReset: rateLimitReset,
						Duration:       duration,
						Attempt:        attempt,
						Page:           pageNum,
						Err:            te,
					})
					return nil, te
				}
			}

			var serverDate time.Time
			if rawDate := headers.Get("Date"); rawDate != "" {
				if parsed, err := http.ParseTime(rawDate); err == nil {
					serverDate = parsed.UTC()
				}
			}
			b.observe(ctx, RequestEvent{
				Organization:   b.organization,
				Principal:      b.principal,
				AuthScope:      b.scope,
				RouteTemplate:  route.RouteTemplate,
				PathTemplate:   route.PathTemplate,
				StatusClass:    statusClass,
				StatusCode:     statusCode,
				RateLimitReset: rateLimitReset,
				Duration:       duration,
				Attempt:        attempt,
				Page:           pageNum,
			})
			return &rawResponse{
				body:        body,
				contentType: ct,
				meta: ResponseMeta{
					StatusCode:     statusCode,
					Date:           serverDate,
					RateLimitReset: rateLimitReset,
					Attempts:       attempt,
				},
			}, nil
		}

		te := b.classifyHTTPError(route, statusCode, headers, body, retryAfter, rateLimitReset, attempt, reqOpts.notFoundAsHidden)
		b.observe(ctx, RequestEvent{
			Organization:   b.organization,
			Principal:      b.principal,
			AuthScope:      b.scope,
			RouteTemplate:  route.RouteTemplate,
			PathTemplate:   route.PathTemplate,
			StatusClass:    statusClass,
			StatusCode:     statusCode,
			ErrorClass:     te.Class,
			RetryAfter:     retryAfter,
			RateLimitReset: rateLimitReset,
			Duration:       duration,
			Attempt:        attempt,
			Page:           pageNum,
			Err:            te,
		})
		lastErr = te

		if b.shouldRetryHTTPError(te, attempt, maxAttempts) {
			delay := max(b.retry.backoffForAttempt(attempt), te.RetryAfter)
			if sleepErr := b.sleep(ctx, delay); sleepErr != nil {
				return nil, b.canceledDuringBackoff(route, attempt, sleepErr)
			}
			continue
		}
		return nil, te
	}

	return nil, lastErr
}

func (b *baseClient) shouldRetryHTTPError(te *Error, attempt, maxAttempts int) bool {
	if attempt >= maxAttempts {
		return false
	}
	if te.RetryAfter > b.retry.MaxRetryAfter {
		return false
	}
	switch te.Class {
	case ClassTransient:
		return true
	case ClassRateLimited:
		return !b.retry.DisableRetryOn429
	default:
		return false
	}
}

func (b *baseClient) classifyTransportError(parentCtx, attemptCtx context.Context, route RouteMatch, attempt int, err error) *Error {
	sanitized := sanitizeError(err, b.token)
	var existing *Error
	if errors.As(err, &existing) {
		cp := *existing
		if cp.RouteTemplate == "" {
			cp.RouteTemplate = route.RouteTemplate
		}
		if cp.PathTemplate == "" {
			cp.PathTemplate = route.PathTemplate
		}
		cp.Attempts = attempt
		return &cp
	}
	if parentCtx.Err() != nil {
		return &Error{
			Class:         ClassCanceled,
			AuthScope:     b.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Attempts:      attempt,
			Message:       "request canceled by caller context",
			Cause:         parentCtx.Err(),
		}
	}
	if attemptCtx.Err() == context.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
		return &Error{
			Class:         ClassTransient,
			AuthScope:     b.scope,
			RouteTemplate: route.RouteTemplate,
			PathTemplate:  route.PathTemplate,
			Attempts:      attempt,
			Message:       "request timed out",
			Cause:         sanitized,
		}
	}
	return &Error{
		Class:         ClassTransient,
		AuthScope:     b.scope,
		RouteTemplate: route.RouteTemplate,
		PathTemplate:  route.PathTemplate,
		Attempts:      attempt,
		Message:       "upstream transport failure",
		Cause:         sanitized,
	}
}

func (b *baseClient) classifyHTTPError(
	route RouteMatch,
	statusCode int,
	headers http.Header,
	body []byte,
	retryAfter time.Duration,
	rateLimitReset time.Time,
	attempt int,
	notFoundAsHidden bool,
) *Error {
	apiErrs := parseJSONAPIErrors(body, b.token)
	te := &Error{
		AuthScope:      b.scope,
		RouteTemplate:  route.RouteTemplate,
		PathTemplate:   route.PathTemplate,
		StatusCode:     statusCode,
		RetryAfter:     retryAfter,
		RateLimitReset: rateLimitReset,
		Attempts:       attempt,
		APIErrors:      apiErrs,
	}

	switch {
	case statusCode >= 300 && statusCode <= 399:
		te.Class = ClassMalformed
		loc := strings.TrimSpace(headers.Get("Location"))
		if loc == "" {
			te.Message = fmt.Sprintf("refused HTTP %d redirect", statusCode)
		} else if parsed, err := url.Parse(loc); err == nil && (parsed.IsAbs() || parsed.Host != "") && !sameOrigin(b.origin, parsed) {
			te.Message = fmt.Sprintf("refused cross-origin HTTP %d redirect", statusCode)
		} else {
			te.Message = fmt.Sprintf("refused HTTP %d redirect", statusCode)
		}
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		te.Class = ClassDenied
		te.Message = summarizeAPIErrors(apiErrs, http.StatusText(statusCode))
	case statusCode == http.StatusNotFound:
		te.MayBeHidden = true
		if notFoundAsHidden || apiErrorsHintHidden(apiErrs) {
			te.Class = ClassHidden
		} else {
			te.Class = ClassAbsent
		}
		te.Message = summarizeAPIErrors(apiErrs, http.StatusText(statusCode))
	case statusCode == http.StatusTooManyRequests:
		te.Class = ClassRateLimited
		te.Message = summarizeAPIErrors(apiErrs, http.StatusText(statusCode))
	case statusCode >= 500 && statusCode <= 599:
		te.Class = ClassTransient
		te.Message = summarizeAPIErrors(apiErrs, http.StatusText(statusCode))
	default:
		te.Class = ClassMalformed
		te.Message = summarizeAPIErrors(apiErrs, http.StatusText(statusCode))
	}
	return te
}

func (b *baseClient) canceledDuringBackoff(route RouteMatch, attempts int, err error) *Error {
	return &Error{
		Class:         ClassCanceled,
		AuthScope:     b.scope,
		RouteTemplate: route.RouteTemplate,
		PathTemplate:  route.PathTemplate,
		Attempts:      attempts,
		Message:       "canceled while waiting to retry",
		Cause:         err,
	}
}

func (b *baseClient) observe(ctx context.Context, event RequestEvent) {
	if b.observer != nil {
		event.Method = http.MethodGet
		event.ServerAddress, event.ServerPort = canonicalHostPort(b.origin.Scheme, b.origin.Host)
		b.observer.ObserveRequest(ctx, event)
	}
}

func (b *baseClient) doSingleAttempt(req *http.Request) (statusCode int, headers http.Header, data []byte, oversized bool, doErr, readErr error) {
	resp, err := b.httpClient.Do(req) //nolint:gosec // origin, GET method and path are strictly validated by scopedRoundTripper
	if err != nil {
		return 0, nil, nil, false, err, nil
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	statusCode = resp.StatusCode
	headers = resp.Header.Clone()
	limited := io.LimitReader(resp.Body, b.maxResponseBytes+1)
	data, readErr = io.ReadAll(limited)
	if readErr != nil {
		return statusCode, headers, nil, false, nil, readErr
	}
	if int64(len(data)) > b.maxResponseBytes {
		return statusCode, headers, nil, true, nil, nil
	}
	return statusCode, headers, data, false, nil, nil
}

func resolveUserAgent(explicit, version string) string {
	if ua := strings.TrimSpace(explicit); ua != "" {
		return ua
	}
	if v := strings.TrimSpace(version); v != "" {
		return "hcp2otel/" + v
	}
	return DefaultUserAgent
}

func validateOrigin(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("origin URL must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid origin URL %q: %w", trimmed, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return nil, fmt.Errorf("origin URL %q must use http or https scheme", trimmed)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("origin URL %q must include a host", trimmed)
	}
	if u.User != nil || u.Opaque != "" {
		return nil, fmt.Errorf("origin URL must not contain userinfo or opaque data")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("origin URL %q must not contain query or fragment", trimmed)
	}
	if u.Path != "" && u.Path != "/" {
		return nil, fmt.Errorf("origin URL %q must not contain a path", trimmed)
	}
	return &url.URL{
		Scheme: scheme,
		Host:   strings.ToLower(u.Host),
	}, nil
}

func sameOrigin(bound, target *url.URL) bool {
	if bound == nil || target == nil || target.User != nil || target.Opaque != "" {
		return false
	}
	boundScheme := strings.ToLower(bound.Scheme)
	targetScheme := strings.ToLower(target.Scheme)
	if boundScheme != targetScheme {
		return false
	}
	return sameHostPort(bound, target.Host)
}

func sameHostPort(bound *url.URL, targetHost string) bool {
	if bound == nil || targetHost == "" {
		return false
	}
	bh, bp := canonicalHostPort(bound.Scheme, bound.Host)
	th, tp := canonicalHostPort(bound.Scheme, targetHost)
	return bh != "" && bh == th && bp == tp
}

func canonicalHostPort(scheme, hostport string) (host, port string) {
	h := strings.ToLower(hostport)
	if splitHost, splitPort, err := net.SplitHostPort(h); err == nil {
		host = strings.Trim(splitHost, "[]")
		port = splitPort
	} else {
		host = strings.Trim(h, "[]")
	}
	if port == "" {
		switch strings.ToLower(scheme) {
		case "https":
			port = "443"
		case "http":
			port = "80"
		}
	}
	return host, port
}

func cloneDefaultTransport() http.RoundTripper {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		return dt.Clone()
	}
	return &http.Transport{}
}
