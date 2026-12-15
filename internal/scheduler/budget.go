package scheduler

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// RateLimit defines a strict rolling window cap of at most Limit requests in
// any sliding duration of length Window.
type RateLimit struct {
	Limit  int
	Window time.Duration
}

// Validate reports whether r defines a positive limit and window.
func (r RateLimit) Validate() error {
	if r.Limit < 1 {
		return fmt.Errorf("%w: rate limit must be >= 1, got %d", ErrInvalidConfig, r.Limit)
	}
	if r.Window <= 0 {
		return fmt.Errorf("%w: rate limit window must be > 0, got %v", ErrInvalidConfig, r.Window)
	}
	return nil
}

// RateLimitFromRPS converts a floating-point requests-per-second rate into an
// exact rolling RateLimit. Integer rates >= 1 use a 1-second window; fractional
// rates scale the window so average throughput matches rps without exceeding
// Limit in any Window.
func RateLimitFromRPS(rps float64) (RateLimit, error) {
	if math.IsNaN(rps) || math.IsInf(rps, 0) || rps <= 0 {
		return RateLimit{}, fmt.Errorf("%w: requests_per_second must be > 0, got %v", ErrInvalidConfig, rps)
	}
	limit := int(math.Ceil(rps))
	if limit < 1 {
		limit = 1
	}
	window := time.Duration(math.Round((float64(limit) / rps) * float64(time.Second)))
	if window <= 0 {
		window = time.Second
	}
	return RateLimit{Limit: limit, Window: window}, nil
}

// BucketScope controls how a BudgetOverride partitions its rolling buckets.
type BucketScope string

const (
	// BucketScopePrincipal shares one override bucket per credential principal.
	BucketScopePrincipal BucketScope = "principal"
	// BucketScopeOrganization creates one override bucket per organisation.
	BucketScopeOrganization BucketScope = "organization"
	// BucketScopeGlobal applies one override bucket across all callers.
	BucketScopeGlobal BucketScope = "global"
)

// IsValid reports whether s is a supported BucketScope.
func (s BucketScope) IsValid() bool {
	switch s {
	case BucketScopePrincipal, BucketScopeOrganization, BucketScopeGlobal:
		return true
	default:
		return false
	}
}

// BudgetOverride defines a per-source or per-route rolling rate limit.
//
// When Isolated is false (default), matching requests must acquire both this
// override bucket and the principal's shared bucket atomically (for example, an
// organisation runs limit of 20/min layered inside the user's 10/s limit).
// When Isolated is true, matching requests use only the override bucket(s) and
// do not consume from or pause the shared principal bucket (for example,
// dedicated audit trail or native metrics tokens).
type BudgetOverride struct {
	Name     string
	Source   string
	Route    string
	Scope    BucketScope
	Limit    RateLimit
	Isolated bool
}

func (o BudgetOverride) normalized() (BudgetOverride, error) {
	out := o
	out.Name = strings.TrimSpace(out.Name)
	out.Source = strings.TrimSpace(out.Source)
	out.Route = strings.TrimSpace(out.Route)
	if out.Source == "" && out.Route == "" {
		return BudgetOverride{}, fmt.Errorf("%w: budget override must specify source or route", ErrInvalidConfig)
	}
	if out.Name == "" {
		if out.Route != "" {
			out.Name = out.Route
		} else {
			out.Name = out.Source
		}
	}
	if out.Scope == "" {
		out.Scope = BucketScopeOrganization
	}
	if !out.Scope.IsValid() {
		return BudgetOverride{}, fmt.Errorf("%w: invalid budget override scope %q", ErrInvalidConfig, out.Scope)
	}
	if err := out.Limit.Validate(); err != nil {
		return BudgetOverride{}, fmt.Errorf("budget override %q: %w", out.Name, err)
	}
	return out, nil
}

func (o BudgetOverride) matches(source, route string) bool {
	if o.Source != "" && o.Source != source {
		return false
	}
	if o.Route != "" && o.Route != route {
		return false
	}
	return true
}

// CounterWriter records cumulative counter observations (for example
// hcp2otel.request.count). *snapshot.Store and snapshot.Writer implement it.
type CounterWriter interface {
	AddCounter(obs telemetry.Observation) error
}

// BudgetConfig configures a rolling Budget.
type BudgetConfig struct {
	// RequestsPerSecond sets the default rolling per-principal limit
	// (defaults to config.DefaultRequestsPerSecond = 10).
	RequestsPerSecond float64
	// DefaultPrincipalLimit optionally overrides RequestsPerSecond with an exact
	// RateLimit when Limit > 0.
	DefaultPrincipalLimit RateLimit
	// PrincipalLimits optionally configures per-principal rolling limit overrides.
	PrincipalLimits map[string]RateLimit
	// Overrides defines per-source and per-route rolling budget limits.
	Overrides []BudgetOverride
	// DefaultPause is applied when a 429 response has neither Retry-After nor
	// X-RateLimit-Reset (defaults to DefaultRateLimitPause = 1s).
	DefaultPause time.Duration
	// Clock supplies time and timers (defaults to SystemClock{}).
	Clock Clock
	// CounterWriter optionally increments hcp2otel.request.count on Observe.
	CounterWriter CounterWriter
	// Catalogue optionally normalizes route_template and status_class enums
	// (defaults to telemetry.DefaultCatalogue()).
	Catalogue *telemetry.Catalogue
}

// BudgetRequest describes a single outbound upstream HTTP attempt requesting a
// rolling budget slot (including retries and pagination pages).
type BudgetRequest struct {
	Principal     string
	Organization  string
	Source        string
	RouteTemplate string
	PathTemplate  string
	Attempt       int
	Page          int
}

// RequestOutcome describes the observed result of one outbound HTTP attempt.
type RequestOutcome struct {
	Principal      string
	Organization   string
	OrganizationID string
	Source         string
	RouteTemplate  string
	PathTemplate   string
	StatusClass    string
	StatusCode     int
	RateLimited    bool
	RetryAfter     time.Duration
	RateLimitReset time.Time
	Duration       time.Duration
	Attempt        int
	Page           int
	Err            error
}

// BucketStats summarizes the live rolling state of one budget bucket.
type BucketStats struct {
	ID               string
	Name             string
	Scope            BucketScope
	Key              string
	Limit            int
	Window           time.Duration
	UsedInWindow     int
	BlockedUntil     time.Time
	TotalAcquired    uint64
	TotalRateLimited uint64
}

// BudgetStats summarizes all active rolling buckets and queued waiters.
type BudgetStats struct {
	Waiting int
	Buckets []BucketStats
}

type rollingBucket struct {
	id               string
	name             string
	scope            BucketScope
	key              string
	limit            RateLimit
	timestamps       []time.Time
	blockedUntil     time.Time
	totalAcquired    uint64
	totalRateLimited uint64
}

func (rb *rollingBucket) evictLocked(now time.Time) {
	if len(rb.timestamps) == 0 {
		return
	}
	drop := 0
	for drop < len(rb.timestamps) && !rb.timestamps[drop].Add(rb.limit.Window).After(now) {
		drop++
	}
	if drop > 0 {
		rb.timestamps = rb.timestamps[drop:]
	}
}

func (rb *rollingBucket) nextAvailableLocked(now time.Time) time.Time {
	rb.evictLocked(now)
	ready := now
	if rb.blockedUntil.After(ready) {
		ready = rb.blockedUntil
	}
	if len(rb.timestamps) >= rb.limit.Limit {
		slotAt := rb.timestamps[0].Add(rb.limit.Window)
		if slotAt.After(ready) {
			ready = slotAt
		}
	}
	return ready
}

func (rb *rollingBucket) consumeLocked(now time.Time) {
	rb.evictLocked(now)
	rb.timestamps = append(rb.timestamps, now)
	rb.totalAcquired++
}

func (rb *rollingBucket) pauseLocked(until time.Time) {
	rb.totalRateLimited++
	if until.After(rb.blockedUntil) {
		rb.blockedUntil = until
	}
}

type budgetWaiter struct {
	groupKey string
	orgKey   string
	buckets  []*rollingBucket
	grantCh  chan struct{}
	granted  bool
	removed  bool
}

type fairGroup struct {
	queues  map[string][]*budgetWaiter
	lastOrg string
}

// Budget enforces strict rolling per-principal, per-organisation and per-source
// request rate limits with organisation-fair round-robin turn-taking and global
// 429 Retry-After / X-RateLimit-Reset backoff propagation.
type Budget struct {
	defaultLimit    RateLimit
	principalLimits map[string]RateLimit
	overrides       []BudgetOverride
	defaultPause    time.Duration
	clock           Clock
	counterWriter   CounterWriter
	routeDim        telemetry.DimensionSpec
	hasRouteDim     bool
	statusDim       telemetry.DimensionSpec
	hasStatusDim    bool

	mu      sync.Mutex
	buckets map[string]*rollingBucket
	groups  map[string]*fairGroup
	waiting int
}

// NewBudget creates a validated rolling Budget.
func NewBudget(cfg BudgetConfig) (*Budget, error) {
	var defaultLimit RateLimit
	var err error
	if cfg.DefaultPrincipalLimit.Limit > 0 || cfg.DefaultPrincipalLimit.Window > 0 {
		if err = cfg.DefaultPrincipalLimit.Validate(); err != nil {
			return nil, err
		}
		defaultLimit = cfg.DefaultPrincipalLimit
	} else {
		rps := cfg.RequestsPerSecond
		if rps == 0 {
			rps = config.DefaultRequestsPerSecond
		}
		defaultLimit, err = RateLimitFromRPS(rps)
		if err != nil {
			return nil, err
		}
	}

	principalLimits := make(map[string]RateLimit, len(cfg.PrincipalLimits))
	for k, lim := range cfg.PrincipalLimits {
		name := normalizePrincipal(k)
		if err := lim.Validate(); err != nil {
			return nil, fmt.Errorf("principal %q: %w", name, err)
		}
		principalLimits[name] = lim
	}

	overrides := make([]BudgetOverride, 0, len(cfg.Overrides))
	for _, raw := range cfg.Overrides {
		ov, err := raw.normalized()
		if err != nil {
			return nil, err
		}
		overrides = append(overrides, ov)
	}

	defaultPause := cfg.DefaultPause
	if defaultPause <= 0 {
		defaultPause = DefaultRateLimitPause
	}
	clk := cfg.Clock
	if clk == nil {
		clk = SystemClock{}
	}
	cat := cfg.Catalogue
	if cat == nil {
		cat = telemetry.DefaultCatalogue()
	}

	var routeDim, statusDim telemetry.DimensionSpec
	var hasRouteDim, hasStatusDim bool
	if inst, ok := cat.Lookup(telemetry.MetricRequestCount); ok {
		for _, d := range inst.Dimensions {
			switch d.Key {
			case telemetry.AttrRouteTemplate:
				routeDim = d
				hasRouteDim = true
			case telemetry.AttrStatusClass:
				statusDim = d
				hasStatusDim = true
			}
		}
	}

	return &Budget{
		defaultLimit:    defaultLimit,
		principalLimits: principalLimits,
		overrides:       overrides,
		defaultPause:    defaultPause,
		clock:           clk,
		counterWriter:   cfg.CounterWriter,
		routeDim:        routeDim,
		hasRouteDim:     hasRouteDim,
		statusDim:       statusDim,
		hasStatusDim:    hasStatusDim,
		buckets:         make(map[string]*rollingBucket),
		groups:          make(map[string]*fairGroup),
	}, nil
}

// Acquire blocks until all rolling buckets applicable to req have capacity at
// the same instant (and it is the organisation's fair turn), then atomically
// consumes one slot from each applicable bucket. Returns ctx.Err() if ctx is
// canceled while waiting.
func (b *Budget) Acquire(ctx context.Context, req BudgetRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	b.mu.Lock()
	buckets, groupKey, orgKey := b.resolveBucketsLocked(req.Principal, req.Organization, req.Source, req.RouteTemplate)
	now := b.clock.Now().UTC()

	// Grant any waiting callers whose windows have already opened before
	// checking whether this newly arrived caller may proceed immediately.
	b.grantEligibleLocked(now)

	if !maxWaitUntilLocked(buckets, now).After(now) {
		for _, rb := range buckets {
			rb.consumeLocked(now)
		}
		b.groupLocked(groupKey).lastOrg = orgKey
		b.mu.Unlock()
		return nil
	}

	w := &budgetWaiter{
		groupKey: groupKey,
		orgKey:   orgKey,
		buckets:  buckets,
		grantCh:  make(chan struct{}, 1),
	}
	grp := b.groupLocked(groupKey)
	grp.queues[orgKey] = append(grp.queues[orgKey], w)
	b.waiting++

	for {
		if w.granted {
			b.mu.Unlock()
			return nil
		}
		now = b.clock.Now().UTC()
		b.grantEligibleLocked(now)
		if w.granted {
			b.mu.Unlock()
			return nil
		}
		waitUntil := maxWaitUntilLocked(w.buckets, now)
		if !waitUntil.After(now) {
			waitUntil = now.Add(time.Nanosecond)
		}
		b.mu.Unlock()

		timer := newTimerAt(b.clock, waitUntil)
		select {
		case <-ctx.Done():
			timer.Stop()
			b.mu.Lock()
			if !w.removed {
				b.removeWaiterLocked(w)
			}
			b.mu.Unlock()
			return ctx.Err()
		case <-w.grantCh:
			timer.Stop()
			return nil
		case <-timer.C():
			b.mu.Lock()
		}
	}
}

// Observe records the outcome of one completed HTTP attempt. When
// outcome.RateLimited is true, the affected rolling bucket(s) are paused until
// Retry-After or X-RateLimit-Reset elapses across all callers sharing those
// buckets. When a CounterWriter is configured, Observe increments
// hcp2otel.request.count with bounded route_template and status_class enums.
func (b *Budget) Observe(_ context.Context, outcome RequestOutcome) {
	now := b.clock.Now().UTC()

	if outcome.RateLimited {
		var pauseUntil time.Time
		if outcome.RetryAfter > 0 {
			pauseUntil = now.Add(outcome.RetryAfter)
		}
		if !outcome.RateLimitReset.IsZero() && outcome.RateLimitReset.After(pauseUntil) {
			pauseUntil = outcome.RateLimitReset.UTC()
		}
		if !pauseUntil.After(now) {
			pauseUntil = now.Add(b.defaultPause)
		}

		b.mu.Lock()
		buckets, _, _ := b.resolveBucketsLocked(outcome.Principal, outcome.Organization, outcome.Source, outcome.RouteTemplate)
		for _, rb := range buckets {
			rb.pauseLocked(pauseUntil)
		}
		b.mu.Unlock()
	}

	if b.counterWriter != nil {
		b.recordRequestCounter(outcome, now)
	}
}

// Stats returns an immutable, deterministically sorted snapshot of all rolling
// buckets and current waiter counts at the clock's current time.
func (b *Budget) Stats() BudgetStats {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.clock.Now().UTC()
	out := make([]BucketStats, 0, len(b.buckets))
	for _, rb := range b.buckets {
		rb.evictLocked(now)
		out = append(out, BucketStats{
			ID:               rb.id,
			Name:             rb.name,
			Scope:            rb.scope,
			Key:              rb.key,
			Limit:            rb.limit.Limit,
			Window:           rb.limit.Window,
			UsedInWindow:     len(rb.timestamps),
			BlockedUntil:     rb.blockedUntil,
			TotalAcquired:    rb.totalAcquired,
			TotalRateLimited: rb.totalRateLimited,
		})
	}
	slices.SortFunc(out, func(a, b BucketStats) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return BudgetStats{
		Waiting: b.waiting,
		Buckets: out,
	}
}

func (b *Budget) recordRequestCounter(outcome RequestOutcome, now time.Time) {
	routeVal := telemetry.ValueUnknown
	if b.hasRouteDim {
		routeVal = b.routeDim.Normalize(outcome.RouteTemplate)
	} else if trimmed := strings.TrimSpace(outcome.RouteTemplate); trimmed != "" {
		routeVal = trimmed
	}

	statusVal := telemetry.ValueUnknown
	if b.hasStatusDim {
		statusVal = b.statusDim.Normalize(outcome.StatusClass)
	} else if trimmed := strings.TrimSpace(outcome.StatusClass); trimmed != "" {
		statusVal = trimmed
	}

	// Only the immutable organisation ID may label the counter. The configured
	// organisation name is never a substitute: until the ID is known the
	// request is counted at global scope with no organisation label.
	orgID := strings.TrimSpace(outcome.OrganizationID)

	obs := telemetry.Observation{
		Instrument: telemetry.MetricRequestCount,
		Scope:      telemetry.ScopeGlobal,
		Attributes: []telemetry.Attribute{
			{Key: telemetry.AttrRouteTemplate, Value: routeVal},
			{Key: telemetry.AttrStatusClass, Value: statusVal},
		},
		Value:      1,
		ObservedAt: now,
	}
	if orgID != "" && telemetry.ValidateSafeValue(orgID) == nil {
		obs.Scope = telemetry.ScopeOrganization
		obs.OrganizationID = orgID
	}
	_ = b.counterWriter.AddCounter(obs)
}

func (b *Budget) resolveBucketsLocked(principalRaw, orgRaw, sourceRaw, routeRaw string) (buckets []*rollingBucket, groupKey, orgKey string) {
	principal := normalizePrincipal(principalRaw)
	org := strings.TrimSpace(orgRaw)
	source := strings.TrimSpace(sourceRaw)
	route := strings.TrimSpace(routeRaw)

	isolated := false
	matched := make([]BudgetOverride, 0, 2)
	for _, ov := range b.overrides {
		if ov.matches(source, route) {
			matched = append(matched, ov)
			if ov.Isolated {
				isolated = true
			}
		}
	}

	seen := make(map[string]struct{}, len(matched)+1)
	if !isolated {
		lim, ok := b.principalLimits[principal]
		if !ok {
			lim = b.defaultLimit
		}
		id := "principal:" + principal
		rb := b.getOrCreateBucketLocked(id, "principal", BucketScopePrincipal, principal, lim)
		buckets = append(buckets, rb)
		seen[id] = struct{}{}
	}

	for _, ov := range matched {
		key := overrideKey(ov.Scope, principal, org)
		id := fmt.Sprintf("override:%s:%s:%s", ov.Name, ov.Scope, key)
		if _, dup := seen[id]; dup {
			continue
		}
		rb := b.getOrCreateBucketLocked(id, ov.Name, ov.Scope, key, ov.Limit)
		buckets = append(buckets, rb)
		seen[id] = struct{}{}
	}

	if isolated && len(buckets) > 0 {
		groupKey = buckets[0].id
	} else {
		groupKey = "principal:" + principal
	}
	orgKey = org
	if orgKey == "" {
		orgKey = principal
	}
	return buckets, groupKey, orgKey
}

func (b *Budget) getOrCreateBucketLocked(id, name string, scope BucketScope, key string, lim RateLimit) *rollingBucket {
	if existing, ok := b.buckets[id]; ok {
		return existing
	}
	rb := &rollingBucket{
		id:    id,
		name:  name,
		scope: scope,
		key:   key,
		limit: lim,
	}
	b.buckets[id] = rb
	return rb
}

func (b *Budget) groupLocked(groupKey string) *fairGroup {
	grp, ok := b.groups[groupKey]
	if !ok {
		grp = &fairGroup{
			queues: make(map[string][]*budgetWaiter),
		}
		b.groups[groupKey] = grp
	}
	return grp
}

func (b *Budget) grantEligibleLocked(now time.Time) {
	if b.waiting == 0 {
		return
	}
	groupKeys := make([]string, 0, len(b.groups))
	for k, grp := range b.groups {
		if len(grp.queues) > 0 {
			groupKeys = append(groupKeys, k)
		}
	}
	slices.Sort(groupKeys)

	for _, gk := range groupKeys {
		grp := b.groups[gk]
		for {
			granted := false
			orgs := rotatedKeys(grp.queues, grp.lastOrg)
			for _, org := range orgs {
				queue := grp.queues[org]
				idx := -1
				for i, w := range queue {
					if !maxWaitUntilLocked(w.buckets, now).After(now) {
						idx = i
						break
					}
				}
				if idx < 0 {
					continue
				}
				w := queue[idx]
				for _, rb := range w.buckets {
					rb.consumeLocked(now)
				}
				queue = slices.Delete(queue, idx, idx+1)
				if len(queue) == 0 {
					delete(grp.queues, org)
				} else {
					grp.queues[org] = queue
				}
				b.waiting--
				w.granted = true
				w.removed = true
				grp.lastOrg = org
				select {
				case w.grantCh <- struct{}{}:
				default:
				}
				granted = true
				break
			}
			if !granted {
				break
			}
		}
	}
}

func (b *Budget) removeWaiterLocked(target *budgetWaiter) {
	grp, ok := b.groups[target.groupKey]
	if !ok {
		target.removed = true
		return
	}
	queue := grp.queues[target.orgKey]
	for i, w := range queue {
		if w == target {
			queue = slices.Delete(queue, i, i+1)
			if len(queue) == 0 {
				delete(grp.queues, target.orgKey)
			} else {
				grp.queues[target.orgKey] = queue
			}
			b.waiting--
			break
		}
	}
	target.removed = true
}

func maxWaitUntilLocked(buckets []*rollingBucket, now time.Time) time.Time {
	latest := now
	for _, rb := range buckets {
		if ready := rb.nextAvailableLocked(now); ready.After(latest) {
			latest = ready
		}
	}
	return latest
}

func overrideKey(scope BucketScope, principal, org string) string {
	switch scope {
	case BucketScopeGlobal:
		return "global"
	case BucketScopePrincipal:
		return principal
	case BucketScopeOrganization:
		if org != "" {
			return org
		}
		return principal
	default:
		return principal
	}
}

func normalizePrincipal(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return config.DefaultPrincipal
	}
	return trimmed
}

// rotatedKeys returns map keys in deterministic ascending order rotated so the
// first key is strictly greater than lastKey (wrapping around so lastKey is last).
func rotatedKeys[V any](m map[string]V, lastKey string) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if lastKey == "" {
		return keys
	}
	start := 0
	for i, k := range keys {
		if k > lastKey {
			start = i
			break
		}
	}
	if start == 0 {
		return keys
	}
	out := make([]string, 0, len(keys))
	out = append(out, keys[start:]...)
	out = append(out, keys[:start]...)
	return out
}
