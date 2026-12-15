package access

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	productName   = "terraform"
	collectorName = "tokens"
)

type orgRuntimeState struct {
	resolvedOrgID string
}

// Collector polls visible teams, memberships, safe access grants, and team
// authentication token expiry windows, publishing organization-scoped gauges
// to a snapshot.Writer.
type Collector struct {
	writer                    snapshot.Writer
	catalogue                 *telemetry.Catalogue
	inventory                 inventory.Provider
	interval                  time.Duration
	capabilityRecheckInterval time.Duration
	pageSize                  int
	clock                     func() time.Time
	collectTokenTTLPolicies   bool
	collectOrganizationToken  bool
	collectAgentTokens        bool
	collectProjectTeamAccess  bool

	expiryBandSpec          telemetry.DimensionSpec
	hasTeamMetric           bool
	visibilitySpec          telemetry.DimensionSpec
	tokenAccessSpec         telemetry.DimensionSpec
	hasMemberMetric         bool
	memberTypeSpec          telemetry.DimensionSpec
	hasGrantMetric          bool
	grantTypeSpec           telemetry.DimensionSpec
	hasRevokedMetric        bool
	hasTypedTokenMetric     bool
	typedTokenTypeSpec      telemetry.DimensionSpec
	typedTokenBandSpec      telemetry.DimensionSpec
	hasTTLPolicyCountMetric bool
	ttlPolicyTypeSpec       telemetry.DimensionSpec
	hasTTLMaxMetric         bool
	ttlMaxTypeSpec          telemetry.DimensionSpec

	hasOrgMembershipMetric bool
	orgMembershipSpec      telemetry.DimensionSpec
	hasRunTaskMetric       bool
	runTaskEnabledSpec     telemetry.DimensionSpec
	runTaskGlobalSpec      telemetry.DimensionSpec
	runTaskEnforcementSpec telemetry.DimensionSpec
	projectTeamAccessSpec  telemetry.DimensionSpec

	mu       sync.RWMutex
	orgState map[string]*orgRuntimeState
}

// NewCollector constructs a validated access and token expiry Collector.
func NewCollector(cfg Config) (*Collector, error) {
	if cfg.Writer == nil {
		return nil, fmt.Errorf("access: snapshot writer must not be nil")
	}

	cat := cfg.Catalogue
	if cat == nil {
		if reader, ok := cfg.Writer.(snapshot.Reader); ok && reader.Catalogue() != nil {
			cat = reader.Catalogue()
		} else {
			var err error
			cat, err = telemetry.DefaultCatalogue().WithExtra(ExtraInstruments()...)
			if err != nil {
				return nil, fmt.Errorf("access: extend default catalogue: %w", err)
			}
		}
	}

	expiryBandSpec, err := lookupDimensionSpec(cat, telemetry.MetricTokenCount, telemetry.AttrExpiryBand)
	if err != nil {
		return nil, err
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = config.DefaultTokensInterval
	}
	recheck := cfg.CapabilityRecheckInterval
	if recheck <= 0 {
		recheck = scheduler.DefaultCapabilityRecheckInterval
	}
	if cfg.PageSize < 0 || cfg.PageSize > 100 {
		return nil, fmt.Errorf("access: page size must be between 0 and 100, got %d", cfg.PageSize)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	c := &Collector{
		writer:                    cfg.Writer,
		catalogue:                 cat,
		inventory:                 cfg.Inventory,
		interval:                  interval,
		capabilityRecheckInterval: recheck,
		pageSize:                  cfg.PageSize,
		clock:                     clk,
		collectTokenTTLPolicies:   cfg.CollectTokenTTLPolicies,
		collectOrganizationToken:  cfg.CollectOrganizationToken,
		collectAgentTokens:        cfg.CollectAgentTokens,
		expiryBandSpec:            expiryBandSpec,
		orgState:                  make(map[string]*orgRuntimeState),
	}

	if _, ok := cat.Lookup(MetricTeamCount); ok {
		visSpec, err := lookupDimensionSpec(cat, MetricTeamCount, AttrVisibility)
		if err != nil {
			return nil, err
		}
		accSpec, err := lookupDimensionSpec(cat, MetricTeamCount, AttrTokenAccess)
		if err != nil {
			return nil, err
		}
		c.hasTeamMetric = true
		c.visibilitySpec = visSpec
		c.tokenAccessSpec = accSpec
	}
	if _, ok := cat.Lookup(MetricMembershipCount); ok {
		memSpec, err := lookupDimensionSpec(cat, MetricMembershipCount, AttrMemberType)
		if err != nil {
			return nil, err
		}
		c.hasMemberMetric = true
		c.memberTypeSpec = memSpec
	}
	if _, ok := cat.Lookup(MetricGrantCount); ok {
		grantSpec, err := lookupDimensionSpec(cat, MetricGrantCount, AttrGrantType)
		if err != nil {
			return nil, err
		}
		c.hasGrantMetric = true
		c.grantTypeSpec = grantSpec
	}
	if _, ok := cat.Lookup(MetricRevokedTokenCount); ok {
		c.hasRevokedMetric = true
	}
	if _, ok := cat.Lookup(MetricTypedTokenCount); ok {
		typeSpec, err := lookupDimensionSpec(cat, MetricTypedTokenCount, AttrTokenType)
		if err != nil {
			return nil, err
		}
		bandSpec, err := lookupDimensionSpec(cat, MetricTypedTokenCount, telemetry.AttrExpiryBand)
		if err != nil {
			return nil, err
		}
		c.hasTypedTokenMetric = true
		c.typedTokenTypeSpec = typeSpec
		c.typedTokenBandSpec = bandSpec
	}
	if _, ok := cat.Lookup(MetricTokenTTLPolicyCount); ok {
		typeSpec, err := lookupDimensionSpec(cat, MetricTokenTTLPolicyCount, AttrTokenType)
		if err != nil {
			return nil, err
		}
		c.hasTTLPolicyCountMetric = true
		c.ttlPolicyTypeSpec = typeSpec
	}
	if _, ok := cat.Lookup(MetricTokenTTLMaxSeconds); ok {
		typeSpec, err := lookupDimensionSpec(cat, MetricTokenTTLMaxSeconds, AttrTokenType)
		if err != nil {
			return nil, err
		}
		c.hasTTLMaxMetric = true
		c.ttlMaxTypeSpec = typeSpec
	}
	if _, ok := cat.Lookup(MetricOrganizationMembershipCount); ok {
		spec, err := lookupDimensionSpec(cat, MetricOrganizationMembershipCount, telemetry.AttrStatus)
		if err != nil {
			return nil, err
		}
		c.hasOrgMembershipMetric = true
		c.orgMembershipSpec = spec
	}
	if _, ok := cat.Lookup(MetricRunTaskCount); ok {
		enabledSpec, err := lookupDimensionSpec(cat, MetricRunTaskCount, AttrRunTaskEnabled)
		if err != nil {
			return nil, err
		}
		globalSpec, err := lookupDimensionSpec(cat, MetricRunTaskCount, AttrRunTaskGlobal)
		if err != nil {
			return nil, err
		}
		enforcementSpec, err := lookupDimensionSpec(cat, MetricRunTaskCount, AttrRunTaskEnforcement)
		if err != nil {
			return nil, err
		}
		c.hasRunTaskMetric = true
		c.runTaskEnabledSpec = enabledSpec
		c.runTaskGlobalSpec = globalSpec
		c.runTaskEnforcementSpec = enforcementSpec
	}
	if cfg.CollectProjectTeamAccess {
		if _, ok := cat.Lookup(MetricProjectTeamAccessCount); ok {
			spec, err := lookupDimensionSpec(cat, MetricProjectTeamAccessCount, AttrAccess)
			if err != nil {
				return nil, err
			}
			c.collectProjectTeamAccess = true
			c.projectTeamAccessSpec = spec
		}
	}

	return c, nil
}

func lookupDimensionSpec(cat *telemetry.Catalogue, instrument, key string) (telemetry.DimensionSpec, error) {
	inst, ok := cat.Lookup(instrument)
	if !ok {
		return telemetry.DimensionSpec{}, fmt.Errorf("access: instrument %q missing from catalogue", instrument)
	}
	for _, d := range inst.Dimensions {
		if d.Key == key {
			return d, nil
		}
	}
	return telemetry.DimensionSpec{}, fmt.Errorf("access: dimension %q missing from instrument %q", key, instrument)
}

// Collect performs a complete access, membership, grant, and token expiry scan
// for org using the collector's configured clock and interval.
func (c *Collector) Collect(ctx context.Context, org config.OrganizationConfig, client *transport.Client) (OrgAccessSummary, error) {
	return c.CollectAt(ctx, org, client, c.clock().UTC(), c.interval)
}

// CollectAt performs a complete access, membership, grant, and token expiry
// scan for org at collectedAt using the supplied polling interval.
func (c *Collector) CollectAt(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
	collectedAt time.Time,
	interval time.Duration,
) (OrgAccessSummary, error) {
	if client == nil {
		return OrgAccessSummary{}, fmt.Errorf("access: transport client must not be nil")
	}
	if org.Name == "" {
		return OrgAccessSummary{}, fmt.Errorf("access: organization name must not be empty")
	}
	if collectedAt.IsZero() {
		collectedAt = c.clock().UTC()
	} else {
		collectedAt = collectedAt.UTC()
	}
	if interval <= 0 {
		interval = c.interval
	}

	host := extractHost(client.Origin(), org.EffectiveAPIURL())
	effectiveName := org.EffectiveName()

	orgID, orgRead, err := c.resolveOrganizationID(ctx, org, client)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		// No ID yet: the configured name is not an ID, so record nothing. The
		// returned error keeps the job failing on /status.
		if fallbackKey, known := c.failurePartitionKey(effectiveName, host, org); known {
			c.recordFailure(ctx, fallbackKey, interval, collectedAt, safeErr)
		}
		return OrgAccessSummary{}, safeErr
	}

	c.mu.Lock()
	c.ensureOrgStateLocked(effectiveName).resolvedOrgID = orgID
	c.mu.Unlock()

	partKey := snapshot.PartitionKey{
		Product:        productName,
		Host:           host,
		OrganizationID: orgID,
		Collector:      collectorName,
		Scope:          telemetry.ScopeOrganization,
	}

	teams, teamsDenied, err := c.fetchTeams(ctx, org.Name, client)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return OrgAccessSummary{}, safeErr
	}

	tokens, tokensDenied, err := c.fetchOrgTeamTokens(ctx, org.Name, client)
	if err != nil {
		safeErr := sanitizeUpstreamError(err)
		c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
		return OrgAccessSummary{}, safeErr
	}

	var (
		ttlRes   ttlPoliciesFetchResult
		orgTok   orgTokenFetchResult
		agentRes agentTokensFetchResult
	)
	if c.collectTokenTTLPolicies {
		ttlRes, err = c.fetchTokenTTLPolicies(ctx, org.Name, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}
	if c.collectOrganizationToken {
		orgTok, err = c.fetchOrgAuthToken(ctx, org.Name, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}
	if c.collectAgentTokens {
		agentRes, err = c.fetchAgentPoolsAndTokens(ctx, org.Name, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}

	summary := OrgAccessSummary{
		OrganizationName:            org.Name,
		OrganizationID:              orgID,
		Host:                        host,
		CollectedAt:                 collectedAt,
		TeamsDenied:                 teamsDenied,
		TokensDenied:                tokensDenied,
		VisibleTeams:                len(teams),
		TeamsByVisibility:           make(map[string]int),
		MembershipsByType:           make(map[string]int),
		GrantsByType:                make(map[string]int),
		ActiveTokensByBand:          newBandCounter(),
		TokenTTLPoliciesDenied:      ttlRes.denied,
		OrgTokenDenied:              orgTok.denied,
		AgentTokensDenied:           agentRes.denied,
		AgentPoolsScanned:           agentRes.poolsScanned,
		AccessibleAgentTokenPools:   agentRes.accessiblePools,
		InaccessibleAgentTokenPools: agentRes.inaccessiblePools,
	}

	coreSucceeded := !teamsDenied || !tokensDenied
	ttlSucceeded := c.collectTokenTTLPolicies && ttlRes.available
	orgTokSucceeded := c.collectOrganizationToken && orgTok.available
	agentTokSucceeded := c.collectAgentTokens && agentRes.available

	if !coreSucceeded && !ttlSucceeded && !orgTokSucceeded && !agentTokSucceeded {
		summary.Coverage = snapshot.CoverageDenied
		failErr := firstNonNilError(ttlRes.err, orgTok.err, agentRes.err)
		if failErr == nil {
			failErr = &transport.Error{
				Class:         transport.ClassDenied,
				AuthScope:     transport.AuthScopeAPI,
				RouteTemplate: "team_tokens",
				PathTemplate:  "/api/v2/organizations/{organization_name}/team-tokens",
				StatusCode:    http.StatusForbidden,
				Message:       "teams and team authentication token reads denied or hidden",
			}
		} else {
			failErr = sanitizeUpstreamError(failErr)
		}
		c.recordFailure(ctx, partKey, interval, collectedAt, failErr)
		return summary.Clone(), failErr
	}

	type teamKey struct {
		visibility  string
		tokenAccess string
	}
	teamCounts := make(map[teamKey]int)
	var (
		hasOrgAccessGrants     bool
		hasTokenMgmtGrants     bool
		partialGrantVisibility bool
		partialTeamVisibility  bool
		visibleTeamIDs         = make(map[string]struct{}, len(teams))
	)

	if !teamsDenied {
		tokenAccessState := "accessible"
		if tokensDenied {
			tokenAccessState = "denied"
			summary.InaccessibleTokenTeams = len(teams)
		} else {
			summary.AccessibleTokenTeams = len(teams)
		}

		for _, tm := range teams {
			visibleTeamIDs[tm.id] = struct{}{}
			summary.TeamsByVisibility[tm.visibility]++
			teamCounts[teamKey{visibility: tm.visibility, tokenAccess: tokenAccessState}]++

			if tm.hasMembershipCount {
				summary.KnownMemberships += tm.membershipTotal
				if tm.hasMemberBreakdown {
					summary.MembershipsByType["user"] += tm.nonServiceUsers
					summary.MembershipsByType["service_account"] += tm.serviceUsers
				} else {
					summary.MembershipsByType[telemetry.ValueUnknown] += tm.membershipTotal
				}
			} else {
				summary.UnknownMembershipTeams++
			}

			if tm.hasOrgAccess {
				hasOrgAccessGrants = true
				summary.GrantsByType["organization_access"] += tm.orgAccessGrants
			}
			if tm.hasTokenMgmt {
				hasTokenMgmtGrants = true
				if tm.tokenMgmtAllowed {
					summary.GrantsByType["token_management"]++
				}
			}
			if !tm.hasOrgAccess && !tm.hasTokenMgmt {
				summary.UnknownGrantTeams++
			}
		}

		for _, tm := range teams {
			if (hasOrgAccessGrants && !tm.hasOrgAccess) || (hasTokenMgmtGrants && !tm.hasTokenMgmt) {
				partialGrantVisibility = true
				break
			}
		}
	}

	if !tokensDenied {
		for _, tok := range tokens {
			if !teamsDenied && tok.teamID != "" {
				if _, ok := visibleTeamIDs[tok.teamID]; !ok {
					partialTeamVisibility = true
				}
			}
			if tok.revoked {
				summary.RevokedTokens++
				continue
			}
			band := classifyExpiryBand(tok.expiredAt, collectedAt)
			summary.ActiveTokensByBand[c.expiryBandSpec.Normalize(band)]++
		}
	}

	if c.collectTokenTTLPolicies && ttlRes.available {
		summary.TokenTTLPoliciesByType = make(map[string]int)
		summary.TokenTTLMaxSecondsByType = make(map[string]float64)
		for _, pol := range ttlRes.policies {
			tt := normalizeTokenType(pol.tokenType)
			if c.hasTTLPolicyCountMetric {
				tt = c.ttlPolicyTypeSpec.Normalize(tt)
			}
			summary.TokenTTLPoliciesByType[tt]++
			if pol.hasMaxTTL {
				if prev, ok := summary.TokenTTLMaxSecondsByType[tt]; !ok || pol.maxTTLSeconds > prev {
					summary.TokenTTLMaxSecondsByType[tt] = pol.maxTTLSeconds
				}
			}
		}
	}

	if c.collectOrganizationToken && orgTok.available && !orgTok.notFound {
		summary.OrgTokensByBand = newBandCounter()
		if orgTok.token != nil {
			if orgTok.token.revoked {
				summary.RevokedOrgTokens++
			} else {
				band := classifyExpiryBand(orgTok.token.expiredAt, collectedAt)
				summary.OrgTokensByBand[c.expiryBandSpec.Normalize(band)]++
			}
		}
	}

	if c.collectAgentTokens && agentRes.available {
		summary.AgentTokensByBand = newBandCounter()
		for _, tok := range agentRes.tokens {
			if tok.revoked {
				summary.RevokedAgentTokens++
				continue
			}
			band := classifyExpiryBand(tok.expiredAt, collectedAt)
			summary.AgentTokensByBand[c.expiryBandSpec.Normalize(band)]++
		}
	}

	var memRes membershipCountsResult
	var taskRes runTasksResult
	if c.hasOrgMembershipMetric {
		memRes, err = c.fetchMembershipCounts(ctx, org.Name, orgRead, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}
	if c.hasRunTaskMetric {
		taskRes, err = c.fetchRunTasks(ctx, org.Name, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}

	var ptaRes projectTeamAccessResult
	if c.collectProjectTeamAccess {
		ptaRes, err = c.fetchProjectTeamAccess(ctx, org, orgID, client)
		if err != nil {
			safeErr := sanitizeUpstreamError(err)
			c.recordFailure(ctx, partKey, interval, collectedAt, safeErr)
			return OrgAccessSummary{}, safeErr
		}
	}

	summary.MembershipsDenied = memRes.denied
	summary.RunTasksDenied = taskRes.denied
	if memRes.available {
		summary.OrganizationMembershipsByStatus = memRes.byStatus
	}
	if taskRes.available {
		summary.RunTasksByKey = make(map[RunTaskKey]int, len(taskRes.tasks))
		for _, tk := range taskRes.tasks {
			summary.RunTasksByKey[RunTaskKey{
				Enabled:     c.runTaskEnabledSpec.Normalize(tk.enabled),
				Global:      c.runTaskGlobalSpec.Normalize(tk.global),
				Enforcement: c.runTaskEnforcementSpec.Normalize(tk.enforcement),
			}]++
		}
	}

	summary.ProjectTeamAccessDenied = ptaRes.denied
	if c.collectProjectTeamAccess {
		summary.ProjectTeamAccessByProject = ptaRes.byProject
		if ptaRes.complete {
			summary.ProjectTeamAccessByLevel = make(map[string]int)
			for _, levels := range ptaRes.byProject {
				for lvl, n := range levels {
					summary.ProjectTeamAccessByLevel[lvl] += n
				}
			}
		}
	}

	coverage := snapshot.CoverageHealthy
	if (c.collectProjectTeamAccess && !ptaRes.complete) || teamsDenied || tokensDenied || summary.UnknownMembershipTeams > 0 || summary.UnknownGrantTeams > 0 || partialGrantVisibility || partialTeamVisibility ||
		ttlRes.denied || ttlRes.unavailable ||
		orgTok.denied || orgTok.unavailable ||
		agentRes.denied || agentRes.unavailable || agentRes.partial ||
		(c.hasOrgMembershipMetric && !memRes.available) || (c.hasRunTaskMetric && !taskRes.available) {
		coverage = snapshot.CoveragePartial
	}
	summary.Coverage = coverage

	observations := make([]telemetry.Observation, 0, len(telemetry.TokenExpiryBands)+len(teamCounts)+8)

	// Emit token expiry bands only when /team-tokens was accessible (never
	// fabricate zero token counts when token reads were denied).
	if !tokensDenied {
		for _, band := range telemetry.TokenExpiryBands {
			observations = append(observations, telemetry.NewGauge(
				telemetry.MetricTokenCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(summary.ActiveTokensByBand[band]),
				telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: band},
			).WithObservedAt(collectedAt))
		}

		if c.hasRevokedMetric {
			observations = append(observations, telemetry.NewGauge(
				MetricRevokedTokenCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(summary.RevokedTokens),
			).WithObservedAt(collectedAt))
		}
	}

	if !teamsDenied && c.hasTeamMetric {
		if len(teams) == 0 {
			tokenAccessVal := telemetry.ValueUnknown
			if tokensDenied {
				tokenAccessVal = "denied"
			}
			observations = append(observations, telemetry.NewGauge(
				MetricTeamCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrVisibility, Value: telemetry.ValueUnknown},
				telemetry.Attribute{Key: AttrTokenAccess, Value: tokenAccessVal},
			).WithObservedAt(collectedAt))
		} else {
			keys := make([]teamKey, 0, len(teamCounts))
			for k := range teamCounts {
				keys = append(keys, k)
			}
			slices.SortFunc(keys, func(a, b teamKey) int {
				if a.visibility != b.visibility {
					return strings.Compare(a.visibility, b.visibility)
				}
				return strings.Compare(a.tokenAccess, b.tokenAccess)
			})
			for _, k := range keys {
				observations = append(observations, telemetry.NewGauge(
					MetricTeamCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(teamCounts[k]),
					telemetry.Attribute{Key: AttrVisibility, Value: c.visibilitySpec.Normalize(k.visibility)},
					telemetry.Attribute{Key: AttrTokenAccess, Value: c.tokenAccessSpec.Normalize(k.tokenAccess)},
				).WithObservedAt(collectedAt))
			}
		}
	}

	if !teamsDenied && c.hasMemberMetric {
		if len(teams) == 0 {
			observations = append(observations, telemetry.NewGauge(
				MetricMembershipCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrMemberType, Value: telemetry.ValueUnknown},
			).WithObservedAt(collectedAt))
		} else if summary.UnknownMembershipTeams < len(teams) {
			if len(summary.MembershipsByType) == 0 {
				observations = append(observations, telemetry.NewGauge(
					MetricMembershipCount,
					telemetry.ScopeOrganization,
					orgID,
					0,
					telemetry.Attribute{Key: AttrMemberType, Value: telemetry.ValueUnknown},
				).WithObservedAt(collectedAt))
			} else {
				for _, mtype := range MemberTypes {
					if count, ok := summary.MembershipsByType[mtype]; ok {
						observations = append(observations, telemetry.NewGauge(
							MetricMembershipCount,
							telemetry.ScopeOrganization,
							orgID,
							float64(count),
							telemetry.Attribute{Key: AttrMemberType, Value: c.memberTypeSpec.Normalize(mtype)},
						).WithObservedAt(collectedAt))
					}
				}
			}
		}
	}

	if !teamsDenied && c.hasGrantMetric {
		if len(teams) == 0 {
			observations = append(observations, telemetry.NewGauge(
				MetricGrantCount,
				telemetry.ScopeOrganization,
				orgID,
				0,
				telemetry.Attribute{Key: AttrGrantType, Value: telemetry.ValueUnknown},
			).WithObservedAt(collectedAt))
		} else if hasOrgAccessGrants || hasTokenMgmtGrants {
			if hasOrgAccessGrants {
				observations = append(observations, telemetry.NewGauge(
					MetricGrantCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(summary.GrantsByType["organization_access"]),
					telemetry.Attribute{Key: AttrGrantType, Value: c.grantTypeSpec.Normalize("organization_access")},
				).WithObservedAt(collectedAt))
			}
			if hasTokenMgmtGrants {
				observations = append(observations, telemetry.NewGauge(
					MetricGrantCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(summary.GrantsByType["token_management"]),
					telemetry.Attribute{Key: AttrGrantType, Value: c.grantTypeSpec.Normalize("token_management")},
				).WithObservedAt(collectedAt))
			}
		}
	}

	if c.hasTypedTokenMetric {
		if c.collectOrganizationToken && orgTok.available && !orgTok.notFound {
			for _, band := range telemetry.TokenExpiryBands {
				observations = append(observations, telemetry.NewGauge(
					MetricTypedTokenCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(summary.OrgTokensByBand[band]),
					telemetry.Attribute{Key: AttrTokenType, Value: c.typedTokenTypeSpec.Normalize("organization")},
					telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: c.typedTokenBandSpec.Normalize(band)},
				).WithObservedAt(collectedAt))
			}
		}
		if c.collectAgentTokens && agentRes.available {
			for _, band := range telemetry.TokenExpiryBands {
				observations = append(observations, telemetry.NewGauge(
					MetricTypedTokenCount,
					telemetry.ScopeOrganization,
					orgID,
					float64(summary.AgentTokensByBand[band]),
					telemetry.Attribute{Key: AttrTokenType, Value: c.typedTokenTypeSpec.Normalize("agent")},
					telemetry.Attribute{Key: telemetry.AttrExpiryBand, Value: c.typedTokenBandSpec.Normalize(band)},
				).WithObservedAt(collectedAt))
			}
		}
	}

	if c.collectTokenTTLPolicies && ttlRes.available {
		if c.hasTTLPolicyCountMetric {
			if len(summary.TokenTTLPoliciesByType) == 0 {
				observations = append(observations, telemetry.NewGauge(
					MetricTokenTTLPolicyCount,
					telemetry.ScopeOrganization,
					orgID,
					0,
					telemetry.Attribute{Key: AttrTokenType, Value: telemetry.ValueUnknown},
				).WithObservedAt(collectedAt))
			} else {
				for _, tt := range TokenTypes {
					if cnt, ok := summary.TokenTTLPoliciesByType[tt]; ok {
						observations = append(observations, telemetry.NewGauge(
							MetricTokenTTLPolicyCount,
							telemetry.ScopeOrganization,
							orgID,
							float64(cnt),
							telemetry.Attribute{Key: AttrTokenType, Value: c.ttlPolicyTypeSpec.Normalize(tt)},
						).WithObservedAt(collectedAt))
					}
				}
			}
		}
		if c.hasTTLMaxMetric && len(summary.TokenTTLMaxSecondsByType) > 0 {
			for _, tt := range TokenTypes {
				if maxSec, ok := summary.TokenTTLMaxSecondsByType[tt]; ok {
					observations = append(observations, telemetry.NewGauge(
						MetricTokenTTLMaxSeconds,
						telemetry.ScopeOrganization,
						orgID,
						maxSec,
						telemetry.Attribute{Key: AttrTokenType, Value: c.ttlMaxTypeSpec.Normalize(tt)},
					).WithObservedAt(collectedAt))
				}
			}
		}
	}

	// Never fabricate zeros for a denied, hidden or unreadable posture read.
	if memRes.available {
		for _, st := range OrganizationMembershipStatuses {
			n, ok := memRes.byStatus[st]
			if !ok && st != telemetry.ValueUnknown {
				continue
			}
			if st == telemetry.ValueUnknown && n == 0 {
				continue
			}
			observations = append(observations, telemetry.NewGauge(
				MetricOrganizationMembershipCount,
				telemetry.ScopeOrganization,
				orgID,
				float64(n),
				telemetry.Attribute{Key: telemetry.AttrStatus, Value: c.orgMembershipSpec.Normalize(st)},
			).WithObservedAt(collectedAt))
		}
	}
	if taskRes.available {
		for _, enabled := range RunTaskBools {
			for _, global := range RunTaskBools {
				for _, enf := range RunTaskEnforcements {
					n := summary.RunTasksByKey[RunTaskKey{Enabled: enabled, Global: global, Enforcement: enf}]
					// Zero-fill the valid combinations so absence means unreadable,
					// never zero; unexpected combinations appear only when present.
					valid := enabled != telemetry.ValueUnknown &&
						((global == "false" && enf == "none") || (global == "true" && (enf == "advisory" || enf == "mandatory")))
					if n == 0 && !valid {
						continue
					}
					observations = append(observations, telemetry.NewGauge(
						MetricRunTaskCount,
						telemetry.ScopeOrganization,
						orgID,
						float64(n),
						telemetry.Attribute{Key: AttrRunTaskEnabled, Value: enabled},
						telemetry.Attribute{Key: AttrRunTaskGlobal, Value: global},
						telemetry.Attribute{Key: AttrRunTaskEnforcement, Value: enf},
					).WithObservedAt(collectedAt))
				}
			}
		}
	}

	// Never fabricate zeros for a project that was not read. The organization
	// total is published only when every project was read.
	if c.collectProjectTeamAccess {
		accessGauge := func(scope telemetry.Scope, projectID string, levels map[string]int) {
			for _, lvl := range ProjectTeamAccessLevels {
				n := levels[lvl]
				if lvl == telemetry.ValueUnknown && n == 0 {
					continue
				}
				g := telemetry.NewGauge(
					MetricProjectTeamAccessCount,
					scope,
					orgID,
					float64(n),
					telemetry.Attribute{Key: AttrAccess, Value: c.projectTeamAccessSpec.Normalize(lvl)},
				).WithObservedAt(collectedAt)
				if projectID != "" {
					g = g.WithProject(projectID)
				}
				observations = append(observations, g)
			}
		}
		if ptaRes.complete {
			accessGauge(telemetry.ScopeOrganization, "", summary.ProjectTeamAccessByLevel)
		}
		for _, id := range slices.Sorted(maps.Keys(ptaRes.byProject)) {
			accessGauge(telemetry.ScopeProject, id, ptaRes.byProject[id])
		}
	}

	for i, obs := range observations {
		if err := c.catalogue.ValidateObservation(obs); err != nil {
			return OrgAccessSummary{}, fmt.Errorf("access: validate observation[%d]: %w", i, err)
		}
	}

	if err := c.writer.Publish(snapshot.PartitionUpdate{
		Key:          partKey,
		Observations: observations,
		Coverage:     coverage,
		CollectedAt:  collectedAt,
		Interval:     interval,
		Complete:     true,
	}); err != nil {
		return OrgAccessSummary{}, fmt.Errorf("access: publish snapshot: %w", err)
	}

	return summary.Clone(), nil
}

// Job returns a ClassStandard scheduler.Job ready to register on scheduler.Scheduler
// when org.Collectors.Tokens is enabled (opt-in, default 1h interval).
func (c *Collector) Job(org config.OrganizationConfig, client *transport.Client, opts ...JobOption) scheduler.Job {
	jo := jobOptions{
		interval:                  c.interval,
		capabilityRecheckInterval: c.capabilityRecheckInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&jo)
		}
	}

	orgID := org.ID
	if orgID == "" && c.inventory != nil {
		if snap, ok := c.inventory.Snapshot(org.EffectiveName()); ok && snap.OrganizationID != "" {
			orgID = snap.OrganizationID
		} else if snap, ok := c.inventory.Snapshot(org.Name); ok && snap.OrganizationID != "" {
			orgID = snap.OrganizationID
		}
	}
	orgID = scheduler.OrganizationPartitionID(orgID, org)

	origin := org.EffectiveAPIURL()
	if client != nil {
		origin = client.Origin()
	}

	return scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        productName,
			Host:           extractHost(origin, org.EffectiveAPIURL()),
			OrganizationID: orgID,
			Collector:      collectorName,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     scheduler.ClassStandard,
		Interval:                  jo.interval,
		Timeout:                   jo.timeout,
		MaxJitter:                 jo.maxJitter,
		CapabilityRecheckInterval: jo.capabilityRecheckInterval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			now := c.clock().UTC()
			if rc.Clock != nil {
				now = rc.Clock.Now().UTC()
			}
			_, err := c.CollectAt(ctx, org, client, now, jo.interval)
			return err
		},
	}
}

type organizationIDAttributes struct {
	ExternalID  string `json:"external-id"`
	Permissions struct {
		CanManageUsers *bool `json:"can-manage-users"`
	} `json:"permissions"`
}

// canManageUsers reports whether the organization response said the caller may
// manage users. A missing field is false: the membership read then only shows
// the caller's own membership, so it is not trusted as a seat count.
func (a organizationIDAttributes) canManageUsers() bool {
	return a.Permissions.CanManageUsers != nil && *a.Permissions.CanManageUsers
}

// organizationRead is what one organization response yields for access.
type organizationRead struct {
	id             string
	canManageUsers bool
}

func (c *Collector) resolveOrganizationID(
	ctx context.Context,
	org config.OrganizationConfig,
	client *transport.Client,
) (string, *organizationRead, error) {
	if org.ID != "" {
		return org.ID, nil, nil
	}
	if c.inventory != nil {
		if snap, ok := c.inventory.Snapshot(org.EffectiveName()); ok && snap.OrganizationID != "" {
			return snap.OrganizationID, nil, nil
		}
		if org.Name != org.EffectiveName() {
			if snap, ok := c.inventory.Snapshot(org.Name); ok && snap.OrganizationID != "" {
				return snap.OrganizationID, nil, nil
			}
		}
	}
	read, err := c.readOrganization(ctx, org.Name, client)
	if err != nil {
		return "", nil, err
	}
	return read.id, &read, nil
}

// readOrganization reads the organization resource once and returns its
// identifier and the caller's can-manage-users permission.
func (c *Collector) readOrganization(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (organizationRead, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return organizationRead{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/organizations/"+escapedOrg,
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		return organizationRead{}, err
	}

	var attrs organizationIDAttributes
	if err := res.Data.DecodeAttributes(&attrs); err != nil {
		return organizationRead{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "decode organization attributes",
		}
	}

	orgID := attrs.ExternalID
	if orgID == "" {
		orgID = res.Data.ID
	}
	if orgID == "" {
		return organizationRead{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "organization response missing identifier",
		}
	}
	return organizationRead{id: orgID, canManageUsers: attrs.canManageUsers()}, nil
}

// teamAttributes decodes only privacy-safe team metadata. Fields such as
// name, description, sso-team-id, permissions, and scim-group-name are
// intentionally omitted so they are never decoded or emitted.
type teamAttributes struct {
	Visibility                 string          `json:"visibility"`
	UsersCount                 *int            `json:"users-count"`
	NonServiceUsersCount       *int            `json:"non-service-users-count"`
	AllowMemberTokenManagement *bool           `json:"allow-member-token-management"`
	OrganizationAccess         optionalBoolMap `json:"organization-access"`
}

type optionalBoolMap struct {
	Present bool
	Values  map[string]bool
}

func (m *optionalBoolMap) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	var raw map[string]*bool
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return err
	}
	m.Present = true
	m.Values = make(map[string]bool, len(raw))
	for k, v := range raw {
		if v != nil {
			m.Values[k] = *v
		}
	}
	return nil
}

type teamRecord struct {
	id                 string
	visibility         string
	hasMembershipCount bool
	membershipTotal    int
	hasMemberBreakdown bool
	nonServiceUsers    int
	serviceUsers       int
	hasOrgAccess       bool
	orgAccessGrants    int
	hasTokenMgmt       bool
	tokenMgmtAllowed   bool
}

func (c *Collector) fetchTeams(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) ([]teamRecord, bool, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	seen := make(map[string]struct{})
	var teams []teamRecord

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/teams",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs teamAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: "decode team attributes",
					}
				}

				rec := teamRecord{
					id:         item.ID,
					visibility: normalizeVisibility(attrs.Visibility),
				}
				if attrs.UsersCount != nil && *attrs.UsersCount >= 0 {
					rec.hasMembershipCount = true
					rec.membershipTotal = *attrs.UsersCount
					if attrs.NonServiceUsersCount != nil && *attrs.NonServiceUsersCount >= 0 && *attrs.NonServiceUsersCount <= *attrs.UsersCount {
						rec.hasMemberBreakdown = true
						rec.nonServiceUsers = *attrs.NonServiceUsersCount
						rec.serviceUsers = *attrs.UsersCount - *attrs.NonServiceUsersCount
					}
				} else if rel, ok := item.Relationships["organization-memberships"]; ok {
					if ids, manyOK := rel.Many(); manyOK {
						rec.hasMembershipCount = true
						rec.membershipTotal = len(ids)
					}
				}

				if attrs.OrganizationAccess.Present {
					rec.hasOrgAccess = true
					for _, granted := range attrs.OrganizationAccess.Values {
						if granted {
							rec.orgAccessGrants++
						}
					}
				}
				if attrs.AllowMemberTokenManagement != nil {
					rec.hasTokenMgmt = true
					rec.tokenMgmtAllowed = *attrs.AllowMemberTokenManagement
				}

				teams = append(teams, rec)
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
				return nil, false, err
			}
			return nil, true, nil
		}
		return nil, false, err
	}

	slices.SortFunc(teams, func(a, b teamRecord) int {
		return strings.Compare(a.id, b.id)
	})
	return teams, false, nil
}

func normalizeVisibility(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "organization":
		return "organization"
	case "secret":
		return "secret"
	default:
		return telemetry.ValueUnknown
	}
}

// teamTokenAttributes decodes only expiry and revocation metadata. Secret token
// values, descriptions, and creator relationships are intentionally omitted.
type teamTokenAttributes struct {
	ExpiredAt optionalTimestamp `json:"expired-at"`
	Revoked   *bool             `json:"revoked"`
	RevokedAt *string           `json:"revoked-at"`
}

type optionalTimestamp struct {
	Present bool
	Null    bool
	Invalid bool
	Time    time.Time
}

func (o *optionalTimestamp) UnmarshalJSON(data []byte) error {
	o.Present = true
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		o.Null = true
		return nil
	}
	var raw string
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		o.Invalid = true
		return nil
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		o.Invalid = true
		return nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		o.Invalid = true
		return nil
	}
	o.Time = parsed.UTC()
	return nil
}

type tokenRecord struct {
	id        string
	teamID    string
	revoked   bool
	expiredAt optionalTimestamp
}

func (c *Collector) fetchOrgTeamTokens(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) ([]tokenRecord, bool, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return nil, false, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	seen := make(map[string]struct{})
	var tokens []tokenRecord

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/team-tokens",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs teamTokenAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: "decode team authentication token attributes",
					}
				}

				revoked := attrs.Revoked != nil && *attrs.Revoked
				if !revoked && attrs.RevokedAt != nil && strings.TrimSpace(*attrs.RevokedAt) != "" {
					revoked = true
				}
				teamID, _ := item.RelationshipID("team")

				tokens = append(tokens, tokenRecord{
					id:        item.ID,
					teamID:    teamID,
					revoked:   revoked,
					expiredAt: attrs.ExpiredAt,
				})
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if transport.IsDeniedOrHidden(err) {
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
				return nil, false, err
			}
			return nil, true, nil
		}
		return nil, false, err
	}

	return tokens, false, nil
}

// tokenTTLPolicyAttributes decodes only bounded token-type and max-ttl-ms metadata.
type tokenTTLPolicyAttributes struct {
	TokenType string `json:"token-type"`
	MaxTTLMs  *int64 `json:"max-ttl-ms"`
}

type tokenTTLPolicyRecord struct {
	tokenType     string
	hasMaxTTL     bool
	maxTTLSeconds float64
}

type ttlPoliciesFetchResult struct {
	policies    []tokenTTLPolicyRecord
	available   bool
	denied      bool
	unavailable bool
	err         error
}

func (c *Collector) fetchTokenTTLPolicies(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (ttlPoliciesFetchResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return ttlPoliciesFetchResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	seen := make(map[string]struct{})
	var policies []tokenTTLPolicyRecord

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/token-ttl-policies",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}

				var attrs tokenTTLPolicyAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: "decode token-ttl-policy attributes",
					}
				}

				rec := tokenTTLPolicyRecord{
					tokenType: normalizeTokenType(attrs.TokenType),
				}
				if attrs.MaxTTLMs != nil && *attrs.MaxTTLMs >= 0 {
					rec.hasMaxTTL = true
					rec.maxTTLSeconds = float64(*attrs.MaxTTLMs) / 1000.0
				}
				policies = append(policies, rec)
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return ttlPoliciesFetchResult{}, err
		}
		if transport.IsDeniedOrHidden(err) {
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
				return ttlPoliciesFetchResult{}, err
			}
			return ttlPoliciesFetchResult{denied: true, err: err}, nil
		}
		return ttlPoliciesFetchResult{unavailable: true, err: err}, nil
	}

	return ttlPoliciesFetchResult{policies: policies, available: true}, nil
}

type membershipCountsResult struct {
	byStatus    map[string]int
	available   bool
	denied      bool
	unavailable bool
	err         error
}

// fetchMembershipCounts reads meta.status-counts from a single one-item page of
// organization memberships. It never requests include=user and never decodes
// the returned membership resource, so no member identity is retained.
//
// Without the can-manage-users permission the API lists only the caller's own
// membership, so the count would be a wrong seat total. The read is then
// skipped and reported as denied (permission-limited). known is the
// organization response already read this scan, or nil to read it here.
func (c *Collector) fetchMembershipCounts(
	ctx context.Context,
	orgName string,
	known *organizationRead,
	client *transport.Client,
) (membershipCountsResult, error) {
	if known == nil {
		read, err := c.readOrganization(ctx, orgName, client)
		if err != nil {
			return classifyPostureError[membershipCountsResult](err, func(denied bool) membershipCountsResult {
				return membershipCountsResult{denied: denied, unavailable: !denied, err: err}
			})
		}
		known = &read
	}
	if !known.canManageUsers {
		return membershipCountsResult{denied: true}, nil
	}
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return membershipCountsResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}
	page, err := client.GetJSONAPIPage(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/organization-memberships",
		transport.WithPage(1, 1),
		transport.WithNotFoundAsHidden(),
	)
	if err != nil {
		return classifyPostureError[membershipCountsResult](err, func(denied bool) membershipCountsResult {
			return membershipCountsResult{denied: denied, unavailable: !denied, err: err}
		})
	}
	total, hasTotal := page.StatusCounts["total"]
	active, hasActive := page.StatusCounts["active"]
	invited, hasInvited := page.StatusCounts["invited"]
	if !hasTotal || !hasActive || !hasInvited || total < 0 || active < 0 || invited < 0 {
		return membershipCountsResult{unavailable: true}, nil
	}
	by := map[string]int{"active": active, "invited": invited}
	if rest := total - active - invited; rest > 0 {
		by[telemetry.ValueUnknown] = rest
	}
	return membershipCountsResult{byStatus: by, available: true}, nil
}

type runTaskAttributes struct {
	Enabled             *bool `json:"enabled"`
	GlobalConfiguration *struct {
		Enabled          *bool  `json:"enabled"`
		EnforcementLevel string `json:"enforcement-level"`
	} `json:"global-configuration"`
}

type runTaskRecord struct {
	enabled     string
	global      string
	enforcement string
}

type runTasksResult struct {
	tasks       []runTaskRecord
	available   bool
	denied      bool
	unavailable bool
	err         error
}

// fetchRunTasks counts organization run tasks from the enabled and
// global-configuration attributes only. Task names, descriptions, URLs and HMAC
// keys are never decoded.
func (c *Collector) fetchRunTasks(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (runTasksResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return runTasksResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}
	seen := make(map[string]struct{})
	var tasks []runTaskRecord
	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/tasks",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if _, dup := seen[item.ID]; dup {
					continue
				}
				seen[item.ID] = struct{}{}
				var attrs runTaskAttributes
				if decErr := item.DecodeAttributes(&attrs); decErr != nil {
					return &transport.Error{
						Class:   transport.ClassMalformed,
						Message: "decode run task attributes",
					}
				}
				rec := runTaskRecord{enabled: boolString(attrs.Enabled), global: "false", enforcement: "none"}
				if gc := attrs.GlobalConfiguration; gc != nil && gc.Enabled != nil && *gc.Enabled {
					rec.global = "true"
					rec.enforcement = strings.ToLower(strings.TrimSpace(gc.EnforcementLevel))
				}
				tasks = append(tasks, rec)
			}
			return nil
		},
		c.listOptions(transport.WithNotFoundAsHidden())...,
	)
	if err != nil {
		return classifyPostureError[runTasksResult](err, func(denied bool) runTasksResult {
			return runTasksResult{denied: denied, unavailable: !denied, err: err}
		})
	}
	return runTasksResult{tasks: tasks, available: true}, nil
}

type projectTeamAccessAttributes struct {
	Access string `json:"access"`
}

type projectTeamAccessResult struct {
	// byProject holds access level counts for each project that was read in full.
	byProject map[string]map[string]int
	// complete is true only when every project was read.
	complete bool
	denied   bool
}

// inventoryProjectIDs returns the visible project IDs from the inventory
// snapshot, without any upstream request. ok is false when no project list is
// known.
func (c *Collector) inventoryProjectIDs(org config.OrganizationConfig) ([]string, bool) {
	if c.inventory == nil {
		return nil, false
	}
	snap, ok := c.inventory.Snapshot(org.EffectiveName())
	if !ok && org.Name != org.EffectiveName() {
		snap, ok = c.inventory.Snapshot(org.Name)
	}
	if !ok {
		return nil, false
	}
	if known, has := snap.Capabilities["projects"]; has && !known {
		return nil, false
	}
	return slices.Sorted(maps.Keys(snap.Projects)), true
}

// fetchProjectTeamAccess counts team access grants by level for each project
// in the inventory snapshot, one paginated team-projects read per project, at
// most ProjectTeamAccessProjectLimit projects. Only the access attribute is
// decoded: team IDs, team names and per-area permissions are never retained.
//
// A hidden project (404) is skipped; a 403 or any other failure stops the
// fan-out, since the remaining projects would fail the same way.
func (c *Collector) fetchProjectTeamAccess(
	ctx context.Context,
	org config.OrganizationConfig,
	orgID string,
	client *transport.Client,
) (projectTeamAccessResult, error) {
	res := projectTeamAccessResult{byProject: make(map[string]map[string]int)}
	ids, ok := c.inventoryProjectIDs(org)
	if !ok {
		return res, nil
	}
	complete := true
	if len(ids) > ProjectTeamAccessProjectLimit {
		admitter, err := telemetry.NewEntityAdmitter(ProjectTeamAccessProjectLimit)
		if err != nil {
			return res, err
		}
		admission, err := admitter.Admit(orgID, ids)
		if err != nil {
			return res, &transport.Error{Class: transport.ClassMalformed, Message: "invalid project identifier"}
		}
		ids = admission.AdmittedIDs()
		complete = false
	}

	for _, id := range ids {
		levels := make(map[string]int)
		seen := make(map[string]struct{})
		err := client.IterateJSONAPI(
			ctx,
			"/api/v2/team-projects",
			func(page *transport.JSONAPIPage) error {
				for _, item := range page.Data {
					if _, dup := seen[item.ID]; dup {
						continue
					}
					seen[item.ID] = struct{}{}
					var attrs projectTeamAccessAttributes
					if decErr := item.DecodeAttributes(&attrs); decErr != nil {
						return &transport.Error{
							Class:   transport.ClassMalformed,
							Message: "decode team-project attributes",
						}
					}
					levels[c.projectTeamAccessSpec.Normalize(attrs.Access)]++
				}
				return nil
			},
			c.listOptions(
				transport.WithNotFoundAsHidden(),
				transport.WithQuery(url.Values{"filter[project][id]": {id}}),
			)...,
		)
		if err != nil {
			if _, abort := classifyPostureError[struct{}](err, func(bool) struct{} { return struct{}{} }); abort != nil {
				return projectTeamAccessResult{}, abort
			}
			complete = false
			res.denied = res.denied || transport.IsDeniedOrHidden(err)
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusNotFound {
				continue
			}
			break
		}
		res.byProject[id] = levels
	}
	res.complete = complete
	return res, nil
}

func boolString(b *bool) string {
	switch {
	case b == nil:
		return telemetry.ValueUnknown
	case *b:
		return "true"
	default:
		return "false"
	}
}

// classifyPostureError turns a read error into a degraded result: only
// cancellation and 401 abort the scan; denied, hidden and other failures
// degrade that read alone.
func classifyPostureError[R any](err error, degraded func(denied bool) R) (R, error) {
	var zero R
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return zero, err
	}
	if transport.IsDeniedOrHidden(err) {
		var te *transport.Error
		if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
			return zero, err
		}
		return degraded(true), nil
	}
	return degraded(false), nil
}

type orgTokenFetchResult struct {
	token       *tokenRecord
	available   bool
	denied      bool
	unavailable bool
	// notFound is a 404: no token or not authorised, so the count is unknown.
	notFound bool
	err      error
}

func (c *Collector) fetchOrgAuthToken(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (orgTokenFetchResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return orgTokenFetchResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	res, err := client.GetJSONAPIResource(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/authentication-token",
	)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return orgTokenFetchResult{}, err
		}
		// A 404 means either "no organisation token" or "not authorised", so
		// coverage stays healthy and no count is emitted (absence = unknown).
		var nf *transport.Error
		if errors.As(err, &nf) && nf.StatusCode == http.StatusNotFound {
			return orgTokenFetchResult{available: true, notFound: true}, nil
		}
		if transport.IsDeniedOrHidden(err) {
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
				return orgTokenFetchResult{}, err
			}
			return orgTokenFetchResult{denied: true, err: err}, nil
		}
		return orgTokenFetchResult{unavailable: true, err: err}, nil
	}

	var attrs teamTokenAttributes
	if decErr := res.Data.DecodeAttributes(&attrs); decErr != nil {
		return orgTokenFetchResult{
			unavailable: true,
			err: &transport.Error{
				Class:   transport.ClassMalformed,
				Message: "decode organization authentication token attributes",
			},
		}, nil
	}

	revoked := attrs.Revoked != nil && *attrs.Revoked
	if !revoked && attrs.RevokedAt != nil && strings.TrimSpace(*attrs.RevokedAt) != "" {
		revoked = true
	}

	return orgTokenFetchResult{
		token: &tokenRecord{
			id:        res.Data.ID,
			revoked:   revoked,
			expiredAt: attrs.ExpiredAt,
		},
		available: true,
	}, nil
}

type agentTokensFetchResult struct {
	tokens            []tokenRecord
	poolsScanned      int
	accessiblePools   int
	inaccessiblePools int
	available         bool
	denied            bool
	unavailable       bool
	partial           bool
	err               error
}

func (c *Collector) fetchAgentPoolsAndTokens(
	ctx context.Context,
	orgName string,
	client *transport.Client,
) (agentTokensFetchResult, error) {
	escapedOrg, err := transport.EscapePathSegment(orgName)
	if err != nil {
		return agentTokensFetchResult{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "invalid organization name",
		}
	}

	opts := c.listOptions(transport.WithNotFoundAsHidden())
	seenPools := make(map[string]struct{})
	var poolIDs []string

	err = client.IterateJSONAPI(
		ctx,
		"/api/v2/organizations/"+escapedOrg+"/agent-pools",
		func(page *transport.JSONAPIPage) error {
			for _, item := range page.Data {
				if item.ID == "" {
					continue
				}
				if _, dup := seenPools[item.ID]; dup {
					continue
				}
				seenPools[item.ID] = struct{}{}
				poolIDs = append(poolIDs, item.ID)
			}
			return nil
		},
		opts...,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return agentTokensFetchResult{}, err
		}
		if transport.IsDeniedOrHidden(err) {
			var te *transport.Error
			if errors.As(err, &te) && te.StatusCode == http.StatusUnauthorized {
				return agentTokensFetchResult{}, err
			}
			return agentTokensFetchResult{denied: true, err: err}, nil
		}
		return agentTokensFetchResult{unavailable: true, err: err}, nil
	}

	slices.Sort(poolIDs)
	res := agentTokensFetchResult{
		poolsScanned: len(poolIDs),
	}
	if len(poolIDs) == 0 {
		res.available = true
		return res, nil
	}

	seenTokens := make(map[string]struct{})
	for _, poolID := range poolIDs {
		escapedPool, escErr := transport.EscapePathSegment(poolID)
		if escErr != nil {
			res.partial = true
			continue
		}

		var poolTokens []tokenRecord
		tokErr := client.IterateJSONAPI(
			ctx,
			"/api/v2/agent-pools/"+escapedPool+"/authentication-tokens",
			func(page *transport.JSONAPIPage) error {
				for _, item := range page.Data {
					if _, dup := seenTokens[item.ID]; dup {
						continue
					}
					seenTokens[item.ID] = struct{}{}

					var attrs teamTokenAttributes
					if decErr := item.DecodeAttributes(&attrs); decErr != nil {
						return &transport.Error{
							Class:   transport.ClassMalformed,
							Message: "decode agent authentication token attributes",
						}
					}
					revoked := attrs.Revoked != nil && *attrs.Revoked
					if !revoked && attrs.RevokedAt != nil && strings.TrimSpace(*attrs.RevokedAt) != "" {
						revoked = true
					}
					poolTokens = append(poolTokens, tokenRecord{
						id:        item.ID,
						revoked:   revoked,
						expiredAt: attrs.ExpiredAt,
					})
				}
				return nil
			},
			opts...,
		)
		if tokErr != nil {
			if errors.Is(tokErr, context.Canceled) || errors.Is(tokErr, context.DeadlineExceeded) {
				return agentTokensFetchResult{}, tokErr
			}
			if transport.IsDeniedOrHidden(tokErr) {
				var te *transport.Error
				if errors.As(tokErr, &te) && te.StatusCode == http.StatusUnauthorized {
					return agentTokensFetchResult{}, tokErr
				}
				res.inaccessiblePools++
				res.partial = true
				if res.err == nil {
					res.err = tokErr
				}
				continue
			}
			res.unavailable = true
			if res.err == nil {
				res.err = tokErr
			}
			continue
		}

		res.accessiblePools++
		res.tokens = append(res.tokens, poolTokens...)
	}

	if res.accessiblePools > 0 {
		res.available = true
	} else if res.inaccessiblePools > 0 && !res.unavailable {
		res.denied = true
	}
	return res, nil
}

func normalizeTokenType(raw string) string {
	norm := strings.ReplaceAll(strings.ToLower(strings.TrimSpace(raw)), "-", "_")
	switch norm {
	case "organization", "organization_token", "org", "org_token":
		return "organization"
	case "team", "team_token":
		return "team"
	case "user", "user_token":
		return "user"
	case "agent", "agent_token", "agent_pool", "agent_pool_token":
		return "agent"
	case "audit", "audit_token", "audit_trail", "audit_trails", "audit_trail_token":
		return "audit"
	default:
		return telemetry.ValueUnknown
	}
}

func firstNonNilError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// classifyExpiryBand maps expired-at strictly against now in UTC without ever
// inferring expiry from token creation or last-used age.
func classifyExpiryBand(expiredAt optionalTimestamp, now time.Time) string {
	if !expiredAt.Present || expiredAt.Invalid {
		return telemetry.ValueUnknown
	}
	if expiredAt.Null {
		return "none"
	}
	nowUTC := now.UTC()
	expUTC := expiredAt.Time.UTC()
	if !expUTC.After(nowUTC) {
		return "expired"
	}
	sevenDays := nowUTC.Add(7 * 24 * time.Hour)
	if !expUTC.After(sevenDays) {
		return "0-7d"
	}
	thirtyDays := nowUTC.Add(30 * 24 * time.Hour)
	if !expUTC.After(thirtyDays) {
		return "7-30d"
	}
	return "later"
}

func newBandCounter() map[string]int {
	m := make(map[string]int, len(telemetry.TokenExpiryBands))
	for _, band := range telemetry.TokenExpiryBands {
		m[band] = 0
	}
	return m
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
	_ = c.writer.RecordFailure(key, cov, interval, collectedAt, safeErrorMessage(err))
}

// failurePartitionKey returns the partition to record a failure under. The configured
// organisation name is never an ID: known is false until the immutable ID is
// configured or has been resolved, and then nothing is recorded.
func (c *Collector) failurePartitionKey(effectiveName, host string, org config.OrganizationConfig) (snapshot.PartitionKey, bool) {
	c.mu.RLock()
	own := ""
	if st := c.orgState[effectiveName]; st != nil {
		own = st.resolvedOrgID
	}
	c.mu.RUnlock()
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

// sanitizeUpstreamError strips unvetted upstream error body details, raw payloads,
// and PII/token-bearing messages while preserving *transport.Error classification
// for scheduler backoff and denied-read suspension.
func sanitizeUpstreamError(err error) error {
	if err == nil {
		return nil
	}
	var te *transport.Error
	if errors.As(err, &te) {
		return &transport.Error{
			Class:          te.Class,
			AuthScope:      te.AuthScope,
			RouteTemplate:  te.RouteTemplate,
			PathTemplate:   te.PathTemplate,
			StatusCode:     te.StatusCode,
			RetryAfter:     te.RetryAfter,
			RateLimitReset: te.RateLimitReset,
			MayBeHidden:    te.MayBeHidden,
			Attempts:       te.Attempts,
			Message:        safeClassSummary(te.Class, te.StatusCode),
		}
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if cls := transport.ErrorClassOf(err); cls != "" {
		return fmt.Errorf("access collection failed (%s)", cls)
	}
	return errors.New("access collection failed")
}

func safeClassSummary(class transport.ErrorClass, statusCode int) string {
	switch class {
	case transport.ClassDenied:
		return "upstream access denied"
	case transport.ClassHidden:
		return "upstream resource hidden or inaccessible"
	case transport.ClassAbsent:
		return "upstream resource not found"
	case transport.ClassRateLimited:
		return "upstream rate limit exceeded"
	case transport.ClassTransient:
		if statusCode >= 500 {
			return fmt.Sprintf("upstream server error (status %d)", statusCode)
		}
		return "upstream transient transport error"
	case transport.ClassMalformed:
		return "upstream malformed response"
	case transport.ClassCanceled:
		return "request canceled"
	default:
		return "upstream transport error"
	}
}

func safeErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	return sanitizeUpstreamError(err).Error()
}

func extractHost(origin, fallbackURL string) string {
	for _, raw := range []string{origin, fallbackURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return "unknown"
}
