package fixture

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	mediaTypeJSONAPI = "application/vnd.api+json"
	mediaTypeJSON    = "application/json"
	mediaTypeMetrics = "text/plain; version=0.0.4; charset=utf-8"

	maxJSONAPIPageSize = 100
	maxAuditPageSize   = 1000
)

// Options configures a deterministic offline Terraform fixture Server.
type Options struct {
	// Clock supplies deterministic timestamps for Date, Retry-After, and rate-limit headers.
	// Defaults to NewFakeClock(DefaultClockTime).
	Clock Clock

	// AllowedHosts restricts accepted Host header hostnames (ignoring port unless port is included).
	// When empty, only loopback hosts (localhost, 127.0.0.1, ::1) are accepted.
	AllowedHosts []string

	// AllowedOrigin, when non-empty, rejects requests carrying a mismatched Origin header with 403.
	AllowedOrigin string

	// RequireAuth, when true, rejects API/metrics requests without a Bearer token with 401.
	RequireAuth bool

	// ValidTokens restricts accepted Bearer tokens when non-empty. Implies RequireAuth.
	ValidTokens []string

	// DefaultPageSize sets the default page[size] when omitted by callers (1..100, default 20).
	DefaultPageSize int

	// EnableWebhookReceiver enables POST /webhooks/test-receiver for signature and payload tests.
	EnableWebhookReceiver bool

	// WebhookSecret configures the HMAC-SHA512 secret checked by /webhooks/test-receiver.
	WebhookSecret string
}

// Server is an embeddable, deterministic offline HTTP fixture server for HCP Terraform surfaces.
type Server struct {
	clock                 Clock
	allowedHosts          []string
	allowedOrigin         string
	requireAuth           bool
	validTokens           map[string]bool
	enableWebhookReceiver bool
	webhookSecret         string

	dataset    *fixtureDataset
	catalogue  *Catalogue
	accounting *RequestAccounting
	faults     *faultRegistry
	webhooks   *webhookInbox

	mu                    sync.RWMutex
	defaultPageSize       int
	explorerDenied        bool
	missingOptionalFields bool

	routes []routeDef
}

type routeDef struct {
	template string
	methods  []string
	handle   func(w http.ResponseWriter, r *http.Request, params map[string]string, shaping []FaultRule) int
}

// NewServer constructs a fixture Server backed by embedded synthetic testdata.
func NewServer(opts Options) (*Server, error) {
	ds, err := loadDataset()
	if err != nil {
		return nil, err
	}
	cat, err := LoadCatalogue()
	if err != nil {
		return nil, err
	}
	clk := opts.Clock
	if clk == nil {
		clk = NewFakeClock(DefaultClockTime)
	}
	pageSize := opts.DefaultPageSize
	if pageSize <= 0 || pageSize > 100 {
		pageSize = 20
	}
	validTokens := make(map[string]bool, len(opts.ValidTokens))
	for _, tok := range opts.ValidTokens {
		if tok != "" {
			validTokens[tok] = true
		}
	}
	requireAuth := opts.RequireAuth || len(validTokens) > 0

	s := &Server{
		clock:                 clk,
		allowedHosts:          slices.Clone(opts.AllowedHosts),
		allowedOrigin:         opts.AllowedOrigin,
		requireAuth:           requireAuth,
		validTokens:           validTokens,
		enableWebhookReceiver: opts.EnableWebhookReceiver,
		webhookSecret:         opts.WebhookSecret,
		dataset:               ds,
		catalogue:             cat,
		accounting:            NewRequestAccounting(),
		faults:                &faultRegistry{},
		webhooks:              &webhookInbox{},
		defaultPageSize:       pageSize,
	}
	s.routes = s.buildRoutes()
	return s, nil
}

// StartTestServer starts an httptest.Server mounted on loopback serving s.
func StartTestServer(opts Options) (*Server, *httptest.Server, error) {
	srv, err := NewServer(opts)
	if err != nil {
		return nil, nil, err
	}
	ts := httptest.NewServer(srv)
	return srv, ts, nil
}

// Accounting returns the server's request accounting tracker.
func (s *Server) Accounting() *RequestAccounting { return s.accounting }

// Catalogue returns the embedded OpenAPI read catalogue and documented gaps.
func (s *Server) Catalogue() *Catalogue { return s.catalogue }

// Clock returns the server's injected clock.
func (s *Server) Clock() Clock { return s.clock }

// AddFault registers a deterministic fault or response-shaping rule.
func (s *Server) AddFault(rule FaultRule) { s.faults.add(rule) }

// ClearFaults removes all registered fault rules.
func (s *Server) ClearFaults() { s.faults.clear() }

// SetExplorerDenied toggles 403 Forbidden responses on the Explorer endpoint.
func (s *Server) SetExplorerDenied(denied bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.explorerDenied = denied
}

// SetMissingOptionalFields toggles omission of optional attributes and relationships.
func (s *Server) SetMissingOptionalFields(missing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.missingOptionalFields = missing
}

// SetDefaultPageSize updates the default page size (clamped to 1..100).
func (s *Server) SetDefaultPageSize(size int) {
	if size < 1 {
		size = 1
	}
	if size > 100 {
		size = 100
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.defaultPageSize = size
}

// ReceivedWebhooks returns a copy of webhook deliveries received at /webhooks/test-receiver.
func (s *Server) ReceivedWebhooks() []WebhookDelivery {
	return s.webhooks.list()
}

// ServeHTTP handles incoming HTTP requests with strict destination, method, and fault controls.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := s.clock.Now().UTC()
	w.Header().Set("Date", now.Format(http.TimeFormat))
	authHeader := r.Header.Get("Authorization")

	if !s.isHostAllowed(r.Host) {
		writeJSONAPIError(w, http.StatusMisdirectedRequest, "Misdirected Request", fmt.Sprintf("Unexpected destination host %q", r.Host))
		s.accounting.record(r.Method, "__rejected_host__", r.URL.Path, r.Host, authHeader, http.StatusMisdirectedRequest, now)
		return
	}

	if s.allowedOrigin != "" {
		if origin := r.Header.Get("Origin"); origin != "" && origin != s.allowedOrigin {
			writeJSONAPIError(w, http.StatusForbidden, "Forbidden", fmt.Sprintf("Unexpected origin %q", origin))
			s.accounting.record(r.Method, "__rejected_origin__", r.URL.Path, r.Host, authHeader, http.StatusForbidden, now)
			return
		}
	}

	rt, params, matched := s.matchRoute(r.URL.Path)
	if !matched {
		writeJSONAPIError(w, http.StatusNotFound, "Not Found", fmt.Sprintf("Unknown endpoint %q", r.URL.Path))
		s.accounting.record(r.Method, "__unmatched__", r.URL.Path, r.Host, authHeader, http.StatusNotFound, now)
		return
	}

	if !slices.Contains(rt.methods, r.Method) {
		w.Header().Set("Allow", strings.Join(rt.methods, ", "))
		writeJSONAPIError(w, http.StatusMethodNotAllowed, "Method Not Allowed", fmt.Sprintf("Method %s not allowed on %s", r.Method, rt.template))
		s.accounting.record(r.Method, rt.template, r.URL.Path, r.Host, authHeader, http.StatusMethodNotAllowed, now)
		return
	}

	if rt.template != "/webhooks/test-receiver" && rt.template != "/_fixture/redirect" && !s.isAuthorized(authHeader) {
		writeJSONAPIError(w, http.StatusUnauthorized, "Unauthorized", "Missing or invalid bearer token")
		s.accounting.record(r.Method, rt.template, r.URL.Path, r.Host, authHeader, http.StatusUnauthorized, now)
		return
	}

	pageNum := 1
	if rawPage := r.URL.Query().Get("page[number]"); rawPage != "" {
		if n, err := strconv.Atoi(rawPage); err == nil && n > 0 {
			pageNum = n
		}
	}

	shortCircuit, shaping := s.faults.match(rt.template, r.URL.Path, pageNum)
	if shortCircuit != nil {
		if shortCircuit.Kind == FaultConnectionReset {
			// Record before aborting in case Hijack is unavailable and ErrAbortHandler unwinds.
			s.accounting.record(r.Method, rt.template, r.URL.Path, r.Host, authHeader, 0, now)
			_ = applyShortCircuitFault(w, now, *shortCircuit)
			return
		}
		status := applyShortCircuitFault(w, now, *shortCircuit)
		s.accounting.record(r.Method, rt.template, r.URL.Path, r.Host, authHeader, status, now)
		return
	}

	hw := w
	if r.Method == http.MethodHead {
		hw = &headResponseWriter{ResponseWriter: w}
	}
	status := rt.handle(hw, r, params, shaping)
	s.accounting.record(r.Method, rt.template, r.URL.Path, r.Host, authHeader, status, now)
}

func (s *Server) isHostAllowed(host string) bool {
	if host == "" {
		return len(s.allowedHosts) == 0
	}
	hostname := host
	if h, _, err := net.SplitHostPort(host); err == nil {
		hostname = h
	}
	if len(s.allowedHosts) == 0 {
		switch strings.ToLower(hostname) {
		case "localhost", "127.0.0.1", "::1":
			return true
		default:
			return false
		}
	}
	for _, allowed := range s.allowedHosts {
		if strings.EqualFold(host, allowed) || strings.EqualFold(hostname, allowed) {
			return true
		}
	}
	return false
}

func (s *Server) isAuthorized(authHeader string) bool {
	if !s.requireAuth {
		return true
	}
	const prefix = "Bearer "
	if !strings.HasPrefix(authHeader, prefix) {
		return false
	}
	token := strings.TrimSpace(strings.TrimPrefix(authHeader, prefix))
	if token == "" {
		return false
	}
	if len(s.validTokens) > 0 {
		return s.validTokens[token]
	}
	return true
}

func (s *Server) matchRoute(reqPath string) (routeDef, map[string]string, bool) {
	reqSegs := splitPath(reqPath)
	for _, rt := range s.routes {
		rtSegs := splitPath(rt.template)
		if len(reqSegs) != len(rtSegs) {
			continue
		}
		params := make(map[string]string)
		ok := true
		for i := range rtSegs {
			if strings.HasPrefix(rtSegs[i], "{") && strings.HasSuffix(rtSegs[i], "}") {
				if reqSegs[i] == "" {
					ok = false
					break
				}
				key := rtSegs[i][1 : len(rtSegs[i])-1]
				params[key] = reqSegs[i]
			} else if rtSegs[i] != reqSegs[i] {
				ok = false
				break
			}
		}
		if ok {
			return rt, params, true
		}
	}
	return routeDef{}, nil, false
}

func splitPath(p string) []string {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "/")
}

func (s *Server) buildRoutes() []routeDef {
	readMethods := []string{http.MethodGet, http.MethodHead}
	routes := []routeDef{
		{
			template: "/api/v2/organizations",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, _ map[string]string, shaping []FaultRule) int {
				return s.serveList(w, r, s.dataset.organizations, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.organizations, p["organization_name"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/projects",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.projects, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/projects/{project_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.projects, p["project_id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/workspaces",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.workspaces, "organization", p["organization_name"])
				if projID := r.URL.Query().Get("filter[project][id]"); projID != "" {
					items = s.dataset.filterByRel(items, "project", projID)
				}
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/workspaces/{workspace_name}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				for _, ws := range s.dataset.filterByRel(s.dataset.workspaces, "organization", p["organization_name"]) {
					if attrString(ws, "name") == p["workspace_name"] {
						return s.serveSingleResource(w, r, ws, shaping)
					}
				}
				return notFoundResource(w, "workspace", p["workspace_name"])
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.workspaces, p["workspace_id"], shaping)
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}/current-assessment-result",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				ws, ok := s.dataset.findByID(s.dataset.workspaces, p["workspace_id"])
				if !ok {
					return notFoundResource(w, "workspace", p["workspace_id"])
				}
				asmtID := relID(ws, "current-assessment-result")
				if asmtID == "" {
					return notFoundResource(w, "assessment-result", p["workspace_id"])
				}
				return s.serveSingleByID(w, r, s.dataset.assessmentResults, asmtID, shaping)
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}/assessment-results",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.workspaces, p["workspace_id"]); !ok {
					return notFoundResource(w, "workspace", p["workspace_id"])
				}
				items := s.dataset.filterByRel(s.dataset.assessmentResults, "workspace", p["workspace_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/assessment-results/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.assessmentResults, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/runs",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.runsForOrg(p["organization_name"])
				if statusFilter := r.URL.Query().Get("filter[status]"); statusFilter != "" {
					allowed := strings.Split(statusFilter, ",")
					var filtered []Resource
					for _, run := range items {
						if slices.Contains(allowed, attrString(run, "status")) {
							filtered = append(filtered, run)
						}
					}
					items = filtered
				}
				// /organizations/{org}/runs uses pagination-without-totals per OpenAPI spec.
				return s.serveList(w, r, items, false, shaping)
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}/runs",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.workspaces, p["workspace_id"]); !ok {
					return notFoundResource(w, "workspace", p["workspace_id"])
				}
				items := s.dataset.filterByRel(s.dataset.runs, "workspace", p["workspace_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/runs/{run_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.runs, p["run_id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/agent-pools",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.agentPools, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/agent-pools/{agent_pool_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.agentPools, p["agent_pool_id"], shaping)
			},
		},
		{
			template: "/api/v2/agent-pools/{agent_pool_id}/agents",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.agentPools, p["agent_pool_id"]); !ok {
					return notFoundResource(w, "agent-pool", p["agent_pool_id"])
				}
				items := s.dataset.filterByRel(s.dataset.agents, "agent-pool", p["agent_pool_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/agents/{agent_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.agents, p["agent_id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/teams",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.teams, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/teams/{team_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.teams, p["team_id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/team-tokens",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.teamTokens, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/organization-memberships",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.organizationMemberships, "organization", p["organization_name"])
				counts := map[string]int{"total": len(items), "active": 0, "invited": 0}
				for _, it := range items {
					if st, _ := it.Attributes["status"].(string); st == "active" || st == "invited" {
						counts[st]++
					}
				}
				return s.serveListWithMeta(w, r, items, true, shaping, map[string]any{"status-counts": counts})
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/tasks",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.runTasks, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/metrics-tokens",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.metricsTokens, "organization", p["organization_name"])
				if s.shouldStripOptional(shaping) {
					items = stripOptionalFields(items)
				}
				writeJSON(w, http.StatusOK, mediaTypeJSONAPI, map[string]any{"data": items})
				return http.StatusOK
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/policies",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.policies, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/policies/{policy_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.policies, p["policy_id"], shaping)
			},
		},
		{
			template: "/api/v2/runs/{run_id}/policy-checks",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.runs, p["run_id"]); !ok {
					return notFoundResource(w, "run", p["run_id"])
				}
				items := s.dataset.filterByRel(s.dataset.policyChecks, "run", p["run_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/policy-checks/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.policyChecks, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/runs/{run_id}/tf-policy-evaluations",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.runs, p["run_id"]); !ok {
					return notFoundResource(w, "run", p["run_id"])
				}
				items := s.dataset.filterByRel(s.dataset.tfPolicyEvaluations, "run", p["run_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/tf-policy-evaluations/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.tfPolicyEvaluations, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/cost-estimates/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.costEstimates, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/plans/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.plans, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/runs/{id}/plan",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				run, ok := s.dataset.findByID(s.dataset.runs, p["id"])
				if !ok {
					return notFoundResource(w, "run", p["id"])
				}
				return s.serveSingleByID(w, r, s.dataset.plans, relID(run, "plan"), shaping)
			},
		},
		{
			template: "/api/v2/applies/{id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.applies, p["id"], shaping)
			},
		},
		{
			template: "/api/v2/configuration-versions/{configuration_version_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.configurationVersions, p["configuration_version_id"], shaping)
			},
		},
		{
			template: "/api/v2/runs/{run_id}/configuration-version",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				run, ok := s.dataset.findByID(s.dataset.runs, p["run_id"])
				if !ok {
					return notFoundResource(w, "run", p["run_id"])
				}
				return s.serveSingleByID(w, r, s.dataset.configurationVersions, relID(run, "configuration-version"), shaping)
			},
		},
		{
			template: "/api/v2/runs/{run_id}/task-stages",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.runs, p["run_id"]); !ok {
					return notFoundResource(w, "run", p["run_id"])
				}
				items := s.dataset.filterByRel(s.dataset.taskStages, "run", p["run_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/task-stages/{task_stage_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.taskStages, p["task_stage_id"], shaping)
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}/current-state-version",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				ws, ok := s.dataset.findByID(s.dataset.workspaces, p["workspace_id"])
				if !ok {
					return notFoundResource(w, "workspace", p["workspace_id"])
				}
				svID := relID(ws, "current-state-version")
				if svID == "" {
					return notFoundResource(w, "state-version", p["workspace_id"])
				}
				return s.serveSingleByID(w, r, s.dataset.stateVersions, svID, shaping)
			},
		},
		{
			template: "/api/v2/state-versions/{state_version_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.stateVersions, p["state_version_id"], shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/stacks",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.stacks, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/stacks/{stack_id}",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				return s.serveSingleByID(w, r, s.dataset.stacks, p["stack_id"], shaping)
			},
		},
		{
			template: "/api/v2/workspaces/{workspace_id}/notification-configurations",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.workspaces, p["workspace_id"]); !ok {
					return notFoundResource(w, "workspace", p["workspace_id"])
				}
				items := s.dataset.filterByRel(s.dataset.notificationConfigurations, "subscribable", p["workspace_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/projects/{project_id}/notification-configurations",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if _, ok := s.dataset.findByID(s.dataset.projects, p["project_id"]); !ok {
					return notFoundResource(w, "project", p["project_id"])
				}
				items := s.dataset.filterByRel(s.dataset.notificationConfigurations, "subscribable", p["project_id"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/registry-modules",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				items := s.dataset.filterByRel(s.dataset.registryModules, "organization", p["organization_name"])
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organizations/{organization_name}/explorer",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, shaping []FaultRule) int {
				s.mu.RLock()
				denied := s.explorerDenied
				s.mu.RUnlock()
				if denied {
					writeJSONAPIError(w, http.StatusForbidden, "Forbidden", "Explorer access denied for principal")
					return http.StatusForbidden
				}
				if !s.orgExists(p["organization_name"]) {
					return notFoundResource(w, "organization", p["organization_name"])
				}
				var rows []Resource
				switch r.URL.Query().Get("type") {
				case "workspaces":
					rows = s.dataset.explorerWorkspaces
				case "modules":
					rows = s.dataset.explorerModules
				default:
					writeJSONAPIError(w, http.StatusBadRequest, "Bad Request", "Explorer query requires type=workspaces or type=modules")
					return http.StatusBadRequest
				}
				items := s.dataset.filterByRel(rows, "organization", p["organization_name"])
				if fields := r.URL.Query().Get("fields"); fields != "" {
					items = projectExplorerFields(items, fields)
				}
				return s.serveList(w, r, items, true, shaping)
			},
		},
		{
			template: "/api/v2/organization/audit-trail",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, _ map[string]string, shaping []FaultRule) int {
				return s.serveAuditTrail(w, r, shaping)
			},
		},
		{
			template: "/telemetry/hcpt/{organization_id}/metrics",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, r *http.Request, p map[string]string, _ []FaultRule) int {
				orgID := p["organization_id"]
				if orgID != "org-example-01" && orgID != "example-org" {
					return notFoundResource(w, "organization", orgID)
				}
				w.Header().Set("Content-Type", mediaTypeMetrics)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(s.dataset.nativeMetricsText))
				return http.StatusOK
			},
		},
		{
			template: "/_fixture/redirect",
			methods:  readMethods,
			handle: func(w http.ResponseWriter, _ *http.Request, _ map[string]string, _ []FaultRule) int {
				w.Header().Set("Location", "https://unexpected.example.invalid/outside")
				writeJSONAPIError(w, http.StatusFound, "Found", "Synthetic redirect to unexpected destination")
				return http.StatusFound
			},
		},
	}

	if s.enableWebhookReceiver {
		routes = append(routes, routeDef{
			template: "/webhooks/test-receiver",
			methods:  []string{http.MethodPost},
			handle: func(w http.ResponseWriter, r *http.Request, _ map[string]string, _ []FaultRule) int {
				return s.handleWebhookReceiver(w, r)
			},
		})
	}
	return routes
}

func (s *Server) orgExists(orgName string) bool {
	_, ok := s.dataset.findByID(s.dataset.organizations, orgName)
	return ok
}

func (s *Server) runsForOrg(orgName string) []Resource {
	wsIDs := make(map[string]bool)
	for _, ws := range s.dataset.filterByRel(s.dataset.workspaces, "organization", orgName) {
		wsIDs[ws.ID] = true
	}
	var out []Resource
	for _, run := range s.dataset.runs {
		if wsIDs[relID(run, "workspace")] {
			out = append(out, run)
		}
	}
	return out
}

func (s *Server) shouldStripOptional(shaping []FaultRule) bool {
	s.mu.RLock()
	global := s.missingOptionalFields
	s.mu.RUnlock()
	if global {
		return true
	}
	for _, rule := range shaping {
		if rule.Kind == FaultMissingOptionalFields {
			return true
		}
	}
	return false
}

func (s *Server) serveSingleByID(w http.ResponseWriter, r *http.Request, items []Resource, id string, shaping []FaultRule) int {
	if id == "" {
		return notFoundResource(w, "resource", "")
	}
	item, ok := s.dataset.findByID(items, id)
	if !ok {
		return notFoundResource(w, "resource", id)
	}
	return s.serveSingleResource(w, r, item, shaping)
}

func (s *Server) serveSingleResource(w http.ResponseWriter, r *http.Request, item Resource, shaping []FaultRule) int {
	cp := cloneResource(item)
	if s.shouldStripOptional(shaping) {
		cp = stripOptionalFields([]Resource{cp})[0]
	}
	payload := map[string]any{"data": cp}
	if inc := s.dataset.resolveIncluded([]Resource{item}, r.URL.Query().Get("include")); len(inc) > 0 {
		if s.shouldStripOptional(shaping) {
			inc = stripOptionalFields(inc)
		}
		payload["included"] = inc
	}
	writeJSON(w, http.StatusOK, mediaTypeJSONAPI, payload)
	return http.StatusOK
}

func (s *Server) serveList(w http.ResponseWriter, r *http.Request, items []Resource, includeTotals bool, shaping []FaultRule) int {
	return s.serveListWithMeta(w, r, items, includeTotals, shaping, nil)
}

// serveListWithMeta is serveList plus extra top-level meta members (for
// example status-counts) merged beside meta.pagination.
func (s *Server) serveListWithMeta(w http.ResponseWriter, r *http.Request, items []Resource, includeTotals bool, shaping []FaultRule, extraMeta map[string]any) int {
	page, size, ok := s.parsePageParams(w, r, maxJSONAPIPageSize)
	if !ok {
		return http.StatusBadRequest
	}

	pageItems, totalPages, prevPage, nextPage := paginateSlice(items, page, size, shaping)

	outItems := make([]Resource, len(pageItems))
	for i, it := range pageItems {
		outItems[i] = cloneResource(it)
	}
	if s.shouldStripOptional(shaping) {
		outItems = stripOptionalFields(outItems)
	}

	pagination := map[string]any{
		"current-page": page,
		"page-size":    size,
		"prev-page":    prevPage,
		"next-page":    nextPage,
	}
	if includeTotals {
		pagination["total-pages"] = totalPages
		pagination["total-count"] = len(items)
	}

	links := buildJSONAPILinks(r, page, size, totalPages, prevPage, nextPage, includeTotals)
	meta := map[string]any{"pagination": pagination}
	for k, v := range extraMeta {
		meta[k] = v
	}
	payload := map[string]any{
		"data":  outItems,
		"meta":  meta,
		"links": links,
	}
	if inc := s.dataset.resolveIncluded(pageItems, r.URL.Query().Get("include")); len(inc) > 0 {
		if s.shouldStripOptional(shaping) {
			inc = stripOptionalFields(inc)
		}
		payload["included"] = inc
	}

	writeJSON(w, http.StatusOK, mediaTypeJSONAPI, payload)
	return http.StatusOK
}

func (s *Server) serveAuditTrail(w http.ResponseWriter, r *http.Request, shaping []FaultRule) int {
	page, size, ok := s.parsePageParams(w, r, maxAuditPageSize)
	if !ok {
		return http.StatusBadRequest
	}

	events := s.dataset.auditEvents
	if rawSince := strings.TrimSpace(r.URL.Query().Get("since")); rawSince != "" {
		since, err := time.Parse(time.RFC3339Nano, rawSince)
		if err != nil {
			writeJSONAPIError(w, http.StatusBadRequest, "Bad Request", fmt.Sprintf("Invalid since timestamp %q", rawSince))
			return http.StatusBadRequest
		}
		var filtered []AuditEvent
		for _, ev := range events {
			ts, err := time.Parse(time.RFC3339Nano, ev.Timestamp)
			if err == nil && ts.After(since) {
				filtered = append(filtered, ev)
			}
		}
		events = filtered
	}

	pageEvents, totalPages, prevPage, nextPage := paginateSlice(events, page, size, shaping)
	if pageEvents == nil {
		pageEvents = []AuditEvent{}
	}

	payload := map[string]any{
		"data": pageEvents,
		"pagination": map[string]any{
			"current_page": page,
			"page_size":    size,
			"prev_page":    prevPage,
			"next_page":    nextPage,
			"total_pages":  totalPages,
			"total_count":  len(events),
		},
	}
	writeJSON(w, http.StatusOK, mediaTypeJSON, payload)
	return http.StatusOK
}

func (s *Server) parsePageParams(w http.ResponseWriter, r *http.Request, maxSize int) (page, size int, ok bool) {
	s.mu.RLock()
	size = s.defaultPageSize
	s.mu.RUnlock()

	page = 1
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeJSONAPIError(w, http.StatusBadRequest, "Bad Request", fmt.Sprintf("Invalid page[number] %q", raw))
			return 0, 0, false
		}
		page = n
	}
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxSize {
			writeJSONAPIError(w, http.StatusBadRequest, "Bad Request", fmt.Sprintf("Invalid page[size] %q", raw))
			return 0, 0, false
		}
		size = n
	}
	return page, size, true
}

func paginateSlice[T any](items []T, page, size int, shaping []FaultRule) (pageItems []T, totalPages int, prevPage, nextPage any) {
	total := len(items)
	if total == 0 {
		return []T{}, 0, nil, nil
	}
	totalPages = (total + size - 1) / size

	effectivePage := page
	for _, rule := range shaping {
		if rule.Kind == FaultRepeatPage {
			src := rule.SourcePage
			if src <= 0 {
				src = 1
			}
			effectivePage = src
			break
		}
	}

	start := (effectivePage - 1) * size
	if start >= total {
		pageItems = []T{}
	} else {
		end := min(start+size, total)
		pageItems = slices.Clone(items[start:end])
	}

	for _, rule := range shaping {
		if rule.Kind == FaultOverlapPage && page > 1 {
			overlapIdx := (page-1)*size - 1
			if overlapIdx >= 0 && overlapIdx < total {
				pageItems = append([]T{items[overlapIdx]}, pageItems...)
			}
		}
	}

	if page > 1 {
		prevPage = min(page-1, totalPages)
	}
	if page < totalPages {
		nextPage = page + 1
	}
	return pageItems, totalPages, prevPage, nextPage
}

func buildJSONAPILinks(r *http.Request, page, size, totalPages int, prevPage, nextPage any, includeLast bool) map[string]any {
	pageURL := func(p int) string {
		u := *r.URL
		if u.Scheme == "" {
			if r.TLS != nil {
				u.Scheme = "https"
			} else {
				u.Scheme = "http"
			}
		}
		if u.Host == "" {
			u.Host = r.Host
		}
		q := url.Values{}
		for k, vs := range r.URL.Query() {
			q[k] = slices.Clone(vs)
		}
		q.Set("page[number]", strconv.Itoa(p))
		q.Set("page[size]", strconv.Itoa(size))
		u.RawQuery = q.Encode()
		return u.String()
	}

	links := map[string]any{
		"self":  pageURL(page),
		"first": pageURL(1),
		"prev":  nil,
		"next":  nil,
	}
	if p, ok := prevPage.(int); ok {
		links["prev"] = pageURL(p)
	}
	if n, ok := nextPage.(int); ok {
		links["next"] = pageURL(n)
	}
	if includeLast {
		if totalPages > 0 {
			links["last"] = pageURL(totalPages)
		} else {
			links["last"] = nil
		}
	}
	return links
}

func projectExplorerFields(items []Resource, fieldsParam string) []Resource {
	wanted := make(map[string]bool)
	for f := range strings.SplitSeq(fieldsParam, ",") {
		name := strings.TrimSpace(f)
		if name != "" {
			wanted[strings.ReplaceAll(name, "_", "-")] = true
		}
	}
	if len(wanted) == 0 {
		return items
	}
	out := make([]Resource, len(items))
	for i, it := range items {
		cp := cloneResource(it)
		for k := range cp.Attributes {
			if !wanted[k] {
				delete(cp.Attributes, k)
			}
		}
		out[i] = cp
	}
	return out
}

func notFoundResource(w http.ResponseWriter, kind, id string) int {
	writeJSONAPIError(w, http.StatusNotFound, "Not Found", fmt.Sprintf("%s %q not found", kind, id))
	return http.StatusNotFound
}

func writeJSONAPIError(w http.ResponseWriter, status int, title, detail string) {
	writeJSON(w, status, mediaTypeJSONAPI, map[string]any{
		"errors": []map[string]any{
			{
				"status": strconv.Itoa(status),
				"title":  title,
				"detail": detail,
			},
		},
	})
}

func writeJSON(w http.ResponseWriter, status int, contentType string, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", mediaTypeJSONAPI)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"errors":[{"status":"500","title":"Internal Server Error","detail":"json marshal failure"}]}`))
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type headResponseWriter struct {
	http.ResponseWriter
}

func (h *headResponseWriter) Write(p []byte) (int, error) {
	return len(p), nil
}
