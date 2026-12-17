package proof

import (
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// UpstreamOptions configures a fast, deterministic offline synthetic HCP
// Terraform, Audit Trail, and Native Metrics server.
type UpstreamOptions struct {
	OrgName          string
	OrgID            string
	ProjectCount     int
	WorkspaceCount   int
	AssessmentActive int
	BusyRunPages     int
	RunsPerPage      int
	Canaries         CanarySet
	BaseTime         time.Time
}

// RouteFault configures a deterministic HTTP error injection rule on Upstream.
type RouteFault struct {
	StatusCode   int
	RetryAfter   time.Duration
	Detail       string
	Remaining    int // 0 means unlimited until cleared
	InjectCanary bool
}

// RequestLog records a single observed HTTP request on Upstream.
type RequestLog struct {
	Method       string
	Path         string
	ExplorerType string
	StatusCode   int
	Timestamp    time.Time
}

type synthResource struct {
	ID            string         `json:"id"`
	Type          string         `json:"type"`
	Attributes    map[string]any `json:"attributes"`
	Relationships map[string]any `json:"relationships,omitempty"`
	Links         map[string]any `json:"links,omitempty"`
}

// Upstream is an offline synthetic HCP Terraform, Audit Trail, and Native
// Metrics HTTP server built for 10,000-workspace scale and fault recovery proof.
type Upstream struct {
	opts   UpstreamOptions
	server *httptest.Server

	// Scale dataset generated at startup. Tests can replace a workspace page
	// or assessment under mu. The records themselves stay immutable.
	orgResource   synthResource
	projects      []synthResource
	workspaces    []synthResource
	explorerRows  []synthResource
	workspaceByID map[string]synthResource
	assessments   map[string]synthResource
	agentPools    []synthResource
	agents        []synthResource
	teams         []synthResource
	teamTokens    []synthResource
	runTasks      []synthResource
	policies      []synthResource
	policyChecks  map[string][]synthResource
	costEstimates map[string]synthResource
	plans         map[string]synthResource
	applies       map[string]synthResource
	configVers    map[string]synthResource
	stateVersions map[string]synthResource
	stacks        []synthResource
	varsets       []synthResource
	nativeMetrics string

	// Expected ground-truth sums for verification.
	ExpectedTotalWorkspaces int
	ExpectedTotalResources  int
	ExpectedProjectCounts   map[string]int
	ExpectedProjectResource map[string]int

	mu            sync.Mutex
	validAPITok   map[string]bool
	validAuditTok map[string]bool
	runs          []synthResource
	runsByID      map[string]synthResource
	auditEvents   []map[string]any
	faults        map[string]*RouteFault
	requests      []RequestLog
	statusCounts  map[int]int
	routeCounts   map[string]int
}

// NewUpstream constructs and starts a synthetic local HTTP upstream server.
func NewUpstream(t *testing.T, opts UpstreamOptions) *Upstream {
	t.Helper()
	if opts.OrgName == "" {
		opts.OrgName = "proof-org"
	}
	if opts.OrgID == "" {
		opts.OrgID = "org-proof-01"
	}
	if opts.ProjectCount <= 0 {
		opts.ProjectCount = 10
	}
	if opts.WorkspaceCount <= 0 {
		opts.WorkspaceCount = 100
	}
	if opts.AssessmentActive < 0 {
		opts.AssessmentActive = 0
	}
	if opts.BusyRunPages <= 0 {
		opts.BusyRunPages = 3
	}
	if opts.RunsPerPage <= 0 {
		opts.RunsPerPage = 50
	}
	if opts.BaseTime.IsZero() {
		opts.BaseTime = time.Now().UTC().Truncate(time.Second)
	}

	u := &Upstream{
		opts:                    opts,
		workspaceByID:           make(map[string]synthResource, opts.WorkspaceCount),
		assessments:             make(map[string]synthResource),
		policyChecks:            make(map[string][]synthResource),
		costEstimates:           make(map[string]synthResource),
		plans:                   make(map[string]synthResource),
		applies:                 make(map[string]synthResource),
		configVers:              make(map[string]synthResource),
		stateVersions:           make(map[string]synthResource),
		ExpectedProjectCounts:   make(map[string]int, opts.ProjectCount),
		ExpectedProjectResource: make(map[string]int, opts.ProjectCount),
		validAPITok:             map[string]bool{opts.Canaries.APIToken: true},
		validAuditTok:           map[string]bool{opts.Canaries.AuditToken: true},
		runsByID:                make(map[string]synthResource),
		faults:                  make(map[string]*RouteFault),
		statusCounts:            make(map[int]int),
		routeCounts:             make(map[string]int),
	}
	u.buildDataset()

	u.server = httptest.NewServer(http.HandlerFunc(u.serveHTTP))
	t.Cleanup(u.server.Close)
	return u
}

// URL returns the base HTTP origin of the synthetic upstream.
func (u *Upstream) URL() string {
	return u.server.URL
}

// SetValidAPITokens replaces the accepted API bearer tokens.
func (u *Upstream) SetValidAPITokens(tokens ...string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	m := make(map[string]bool, len(tokens))
	for _, tok := range tokens {
		if tok != "" {
			m[tok] = true
		}
	}
	u.validAPITok = m
}

// SetValidAuditTokens replaces the accepted audit bearer tokens.
func (u *Upstream) SetValidAuditTokens(tokens ...string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	m := make(map[string]bool, len(tokens))
	for _, tok := range tokens {
		if tok != "" {
			m[tok] = true
		}
	}
	u.validAuditTok = m
}

// SetFault registers or removes (when fault == nil) a route fault rule.
// Use routePrefix "*" to match all API routes, or an exact path / suffix pattern.
func (u *Upstream) SetFault(key string, fault *RouteFault) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if fault == nil {
		delete(u.faults, key)
		return
	}
	cp := *fault
	u.faults[key] = &cp
}

// ClearFaults removes all active fault rules.
func (u *Upstream) ClearFaults() {
	u.mu.Lock()
	defer u.mu.Unlock()
	clear(u.faults)
}

// TransitionRun updates an existing run's status and timestamps (e.g. active -> applied).
func (u *Upstream) TransitionRun(runID, newStatus string, at time.Time) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for i := range u.runs {
		if u.runs[i].ID != runID {
			continue
		}
		at = at.UTC()
		attrs := make(map[string]any, len(u.runs[i].Attributes)+2)
		for k, v := range u.runs[i].Attributes {
			attrs[k] = v
		}
		attrs["status"] = newStatus
		attrs["updated-at"] = at.Format(time.RFC3339)

		oldST, _ := u.runs[i].Attributes["status-timestamps"].(map[string]any)
		st := make(map[string]any, len(oldST)+4)
		for k, v := range oldST {
			st[k] = v
		}
		switch newStatus {
		case "applied":
			st["confirmed-at"] = at.Add(-20 * time.Second).Format(time.RFC3339)
			st["apply-queued-at"] = at.Add(-15 * time.Second).Format(time.RFC3339)
			st["applying-at"] = at.Add(-10 * time.Second).Format(time.RFC3339)
			st["applied-at"] = at.Format(time.RFC3339)
		case "errored":
			st["errored-at"] = at.Format(time.RFC3339)
		case "canceled":
			attrs["canceled-at"] = at.Format(time.RFC3339)
			st["canceled-at"] = at.Format(time.RFC3339)
		case "discarded":
			st["discarded-at"] = at.Format(time.RFC3339)
		}
		attrs["status-timestamps"] = st
		cp := u.runs[i]
		cp.Attributes = attrs
		u.runs[i] = cp
		u.runsByID[runID] = cp
		return
	}
}

// AddRun prepends a newly created run at the top of the newest runs page.
func (u *Upstream) AddRun(runID, wsID, status string, createdAt time.Time) {
	u.mu.Lock()
	defer u.mu.Unlock()
	rec := u.makeRunResource(runID, wsID, status, false, createdAt.UTC())
	u.runs = append([]synthResource{rec}, u.runs...)
	u.runsByID[runID] = rec
}

// AddAuditEvent appends a synthetic audit event with seeded email/IP/token metadata.
func (u *Upstream) AddAuditEvent(id string, at time.Time, action string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	ev := map[string]any{
		"id":        id,
		"version":   "0",
		"type":      "organization",
		"timestamp": at.UTC().Format(time.RFC3339Nano),
		"auth": map[string]any{
			"accessor_id":     "user-canary-01",
			"description":     u.opts.Canaries.AuditToken,
			"email":           u.opts.Canaries.UserEmail,
			"type":            "User",
			"organization_id": u.opts.OrgID,
		},
		"request": map[string]any{
			"id":         "req-" + id,
			"ip_address": "198.51.100.42",
			"user_agent": "terraform-cli/" + u.opts.Canaries.RawErrorDetail,
		},
		"resource": map[string]any{
			"id":     "run-audit-" + id,
			"type":   "run",
			"action": action,
			"meta": map[string]any{
				"status":  "applied",
				"message": u.opts.Canaries.RunMessage,
			},
		},
	}
	u.auditEvents = append([]map[string]any{ev}, u.auditEvents...)
}

// SignWebhookPayload returns the signed JSON payload and X-TFE-Notification-Signature
// header value for a webhook hint carrying sensitive canary fields that must be stripped.
func (u *Upstream) SignWebhookPayload(runID, wsID, trigger, runStatus string, updatedAt time.Time) (body []byte, signature string) {
	payload := map[string]any{
		"payload_version":               1,
		"notification_configuration_id": "nc-proof-01",
		"run_url":                       "https://app.terraform.example.invalid/app/" + u.opts.OrgName + "/workspaces/ws/runs/" + runID + "?token=" + u.opts.Canaries.APIToken,
		"run_id":                        runID,
		"run_message":                   u.opts.Canaries.RunMessage,
		"run_created_at":                updatedAt.Add(-2 * time.Minute).UTC().Format(time.RFC3339Nano),
		"run_created_by":                u.opts.Canaries.UserEmail,
		"user_email":                    u.opts.Canaries.UserEmail,
		"workspace_id":                  wsID,
		"workspace_name":                wsID,
		"organization_name":             u.opts.OrgName,
		"raw_secret_echo":               u.opts.Canaries.WebhookSecret,
		"notifications": []map[string]any{
			{
				"message":        u.opts.Canaries.RunMessage,
				"trigger":        trigger,
				"run_status":     runStatus,
				"run_updated_at": updatedAt.UTC().Format(time.RFC3339Nano),
				"run_updated_by": u.opts.Canaries.UserEmail,
			},
		},
	}
	raw, _ := json.Marshal(payload)
	mac := hmac.New(sha512.New, []byte(u.opts.Canaries.WebhookSecret))
	_, _ = mac.Write(raw)
	return raw, hex.EncodeToString(mac.Sum(nil))
}

// RequestStats returns total requests, per-status counts, and per-route counts.
func (u *Upstream) RequestStats() (total int, byStatus map[int]int, byRoute map[string]int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	byStatus = make(map[int]int, len(u.statusCounts))
	for k, v := range u.statusCounts {
		byStatus[k] = v
	}
	byRoute = make(map[string]int, len(u.routeCounts))
	for k, v := range u.routeCounts {
		byRoute[k] = v
	}
	return len(u.requests), byStatus, byRoute
}

// RequestTimestamps returns observed request timestamps whose path contains substr.
func (u *Upstream) RequestTimestamps(substr string) []RequestLog {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []RequestLog
	for _, r := range u.requests {
		if substr == "" || strings.Contains(r.Path, substr) {
			out = append(out, r)
		}
	}
	return out
}

// teamProjectGrants returns the synthetic team access grants of one project:
// one read and one admin grant, with per-area permissions that must never
// reach the output.
func (u *Upstream) teamProjectGrants(projectID string) []synthResource {
	var grants []synthResource
	for i, level := range []string{"read", "admin"} {
		grants = append(grants, synthResource{
			ID:   fmt.Sprintf("tprj-%s-%d", projectID, i),
			Type: "team-projects",
			Attributes: map[string]any{
				"access":         level,
				"project-access": map[string]any{"settings": "read", "teams": "none"},
			},
			Relationships: map[string]any{
				"project": map[string]any{"data": map[string]any{"id": projectID, "type": "projects"}},
				"team":    map[string]any{"data": map[string]any{"id": fmt.Sprintf("team-proof-%d", i), "type": "teams"}},
			},
		})
	}
	return grants
}

func (u *Upstream) buildDataset() {
	base := u.opts.BaseTime
	can := u.opts.Canaries

	u.orgResource = synthResource{
		ID:   u.opts.OrgName,
		Type: "organizations",
		Attributes: map[string]any{
			"external-id":              u.opts.OrgID,
			"created-at":               base.Add(-720 * time.Hour).Format(time.RFC3339),
			"email":                    can.UserEmail,
			"collaborator-auth-policy": "two_factor_mandatory",
			"plan-identifier":          "standard",
			"cost-estimation-enabled":  true,
			"assessments-enforced":     false,
			"stacks-enabled":           true,
			"default-execution-mode":   "remote",
			"permissions":              map[string]any{"can-manage-users": true},
		},
	}

	u.projects = make([]synthResource, u.opts.ProjectCount)
	for p := range u.opts.ProjectCount {
		pid := fmt.Sprintf("prj-proof-%02d", p)
		u.projects[p] = synthResource{
			ID:   pid,
			Type: "projects",
			Attributes: map[string]any{
				"name":                   fmt.Sprintf("Projet été\t %02d", p),
				"description":            can.VariableValue,
				"created-at":             base.Add(-500 * time.Hour).Format(time.RFC3339),
				"default-execution-mode": "remote",
			},
			Relationships: map[string]any{
				"organization": map[string]any{"data": map[string]any{"id": u.opts.OrgName, "type": "organizations"}},
			},
		}
	}

	execModes := []string{"remote", "agent", "local"}
	u.workspaces = make([]synthResource, u.opts.WorkspaceCount)
	u.explorerRows = make([]synthResource, u.opts.WorkspaceCount)

	for i := range u.opts.WorkspaceCount {
		wsID := fmt.Sprintf("ws-proof-%05d", i)
		wsName := fmt.Sprintf("island-%05d", i)
		projID := fmt.Sprintf("prj-proof-%02d", i%u.opts.ProjectCount)
		mode := execModes[i%len(execModes)]
		locked := i%5 == 0
		resCount := (i % 7) + 1
		assessEnabled := i < u.opts.AssessmentActive
		driftedInt := 0
		allChecks := true
		if i%11 == 0 {
			driftedInt = 1
		}
		if i%13 == 0 {
			allChecks = false
		}

		u.ExpectedTotalWorkspaces++
		u.ExpectedTotalResources += resCount
		u.ExpectedProjectCounts[projID]++
		u.ExpectedProjectResource[projID] += resCount

		svID := fmt.Sprintf("sv-proof-%05d", i)
		asmtID := fmt.Sprintf("asmt-proof-%05d", i)

		ws := synthResource{
			ID:   wsID,
			Type: "workspaces",
			Attributes: map[string]any{
				"name":                wsName,
				"description":         fmt.Sprintf("desc-%s-%s", can.VariableValue, can.OutputValue),
				"created-at":          base.Add(-400 * time.Hour).Format(time.RFC3339),
				"updated-at":          base.Add(-1 * time.Minute).Format(time.RFC3339),
				"locked":              locked,
				"locked-reason":       can.RunMessage,
				"execution-mode":      mode,
				"terraform-version":   "1.9.8",
				"resource-count":      resCount + 2,
				"assessments-enabled": assessEnabled,
				"auto-apply":          false,
				"environment":         "production",
			},
			Relationships: map[string]any{
				"organization":              map[string]any{"data": map[string]any{"id": u.opts.OrgName, "type": "organizations"}},
				"project":                   map[string]any{"data": map[string]any{"id": projID, "type": "projects"}},
				"current-assessment-result": map[string]any{"data": map[string]any{"id": asmtID, "type": "assessment-results"}},
				"current-state-version":     map[string]any{"data": map[string]any{"id": svID, "type": "state-versions"}},
				"agent-pool":                map[string]any{"data": map[string]any{"id": "apool-proof-01", "type": "agent-pools"}},
			},
		}
		u.workspaces[i] = ws
		u.workspaceByID[wsID] = ws

		u.explorerRows[i] = synthResource{
			ID:   wsID,
			Type: "visibility-workspace",
			Attributes: map[string]any{
				"workspace-name":                  wsName,
				"workspace-created-at":            base.Add(-400 * time.Hour).Format(time.RFC3339),
				"workspace-updated-at":            base.Add(-1 * time.Minute).Format(time.RFC3339),
				"workspace-terraform-version":     "1.9.8",
				"state-version-terraform-version": "1.9.8",
				"current-rum-count":               resCount,
				"current-run-external-id":         "",
				"current-run-status":              "applied",
				"drifted":                         driftedInt,
				"all-checks-succeeded":            allChecks,
				"vcs-repo-identifier":             "example-org/" + wsID,
				"tags":                            can.VariableValue,
			},
			Relationships: map[string]any{
				"organization": map[string]any{"data": map[string]any{"id": u.opts.OrgName, "type": "organizations"}},
			},
		}

		if i < u.opts.AssessmentActive || i < 5 {
			driftedBool := driftedInt == 1
			succeeded := allChecks && !driftedBool
			u.assessments[asmtID] = synthResource{
				ID:   asmtID,
				Type: "assessment-results",
				Attributes: map[string]any{
					"succeeded":            succeeded,
					"all-checks-succeeded": allChecks,
					"checks-passed":        4,
					"checks-failed":        0,
					"checks-errored":       0,
					"checks-unknown":       0,
					"created-at":           base.Add(-5 * time.Minute).Format(time.RFC3339),
					"drifted":              driftedBool,
					"resources-drifted":    driftedInt,
					"resources-undrifted":  resCount - driftedInt,
					"error-message":        can.RawErrorDetail,
				},
				Relationships: map[string]any{
					"workspace": map[string]any{"data": map[string]any{"id": wsID, "type": "workspaces"}},
				},
			}
		}

		if i < 5 {
			u.stateVersions[svID] = synthResource{
				ID:   svID,
				Type: "state-versions",
				Attributes: map[string]any{
					"serial":                         10 + i,
					"terraform-version":              "1.9.8",
					"resources-processed":            true,
					"billable-rum-count":             resCount,
					"created-at":                     base.Add(-10 * time.Minute).Format(time.RFC3339),
					"hosted-state-download-url":      can.StateDownloadURL,
					"hosted-json-state-download-url": can.StateDownloadURL,
					"hosted-state-upload-url":        can.StateDownloadURL,
					"json-state-outputs": map[string]any{
						"db_password": map[string]any{"value": can.OutputValue, "sensitive": true},
					},
					"error-message": can.RawErrorDetail,
				},
				Relationships: map[string]any{
					"workspace": map[string]any{"data": map[string]any{"id": wsID, "type": "workspaces"}},
				},
			}
		}
	}

	// Build busy runs across BusyRunPages pages (mix of active + terminal runs).
	totalRuns := u.opts.BusyRunPages * u.opts.RunsPerPage
	u.runs = make([]synthResource, 0, totalRuns)
	for r := range totalRuns {
		runID := fmt.Sprintf("run-proof-%04d", r)
		wsID := fmt.Sprintf("ws-proof-%05d", r%u.opts.WorkspaceCount)
		createdAt := base.Add(-time.Duration(r+1) * 15 * time.Second)

		status := "applied"
		switch r % 10 {
		case 0:
			status = "planning"
		case 1:
			status = "applying"
		case 2:
			status = "errored"
		case 3:
			status = "canceled"
		case 4:
			status = "discarded"
		case 5:
			status = "planned_and_finished"
		}
		planOnly := status == "planned_and_finished"
		rec := u.makeRunResource(runID, wsID, status, planOnly, createdAt)
		u.runs = append(u.runs, rec)
		u.runsByID[runID] = rec
	}

	// Agent pools & agents.
	u.agentPools = []synthResource{
		{
			ID:   "apool-proof-01",
			Type: "agent-pools",
			Attributes: map[string]any{
				"name":                 "proof-pool",
				"organization-scoped":  true,
				"created-at":           base.Add(-200 * time.Hour).Format(time.RFC3339),
				"excluded-from-limits": false,
			},
			Relationships: map[string]any{
				"organization": map[string]any{"data": map[string]any{"id": u.opts.OrgName, "type": "organizations"}},
			},
		},
	}
	u.agents = []synthResource{
		{
			ID:   "agent-proof-01",
			Type: "agents",
			Attributes: map[string]any{
				"name":         "agent-01",
				"status":       "idle",
				"ip-address":   "198.51.100.77",
				"last-ping-at": base.Add(-10 * time.Second).Format(time.RFC3339),
			},
			Relationships: map[string]any{
				"agent-pool": map[string]any{"data": map[string]any{"id": "apool-proof-01", "type": "agent-pools"}},
			},
		},
	}

	// Teams and team tokens (with token secret seeded so redaction is verified).
	u.teams = []synthResource{
		{
			ID:   "team-proof-01",
			Type: "teams",
			Attributes: map[string]any{
				"name": "platform-owners",
			},
		},
	}
	u.teamTokens = []synthResource{
		{
			ID:   "ttok-proof-01",
			Type: "authentication-tokens",
			Attributes: map[string]any{
				"description":  "token-" + can.APIToken,
				"token":        can.APIToken,
				"created-at":   base.Add(-48 * time.Hour).Format(time.RFC3339),
				"expired-at":   base.Add(48 * time.Hour).Format(time.RFC3339),
				"last-used-at": base.Add(-1 * time.Hour).Format(time.RFC3339),
			},
			Relationships: map[string]any{
				"team": map[string]any{"data": map[string]any{"id": "team-proof-01", "type": "teams"}},
			},
		},
	}

	u.runTasks = []synthResource{
		{
			ID:   "task-proof-01",
			Type: "tasks",
			Attributes: map[string]any{
				"name":                 "proof-scanner",
				"url":                  "https://run-task.example.invalid/hook",
				"hmac-key":             can.APIToken,
				"enabled":              true,
				"global-configuration": map[string]any{"enabled": true, "stages": []string{"post-plan"}, "enforcement-level": "mandatory"},
			},
		},
	}

	// Policies & varsets & stacks.
	u.policies = []synthResource{
		{
			ID:   "pol-proof-01",
			Type: "policies",
			Attributes: map[string]any{
				"name":        "enforce-tags",
				"description": can.PolicyBody,
				"body":        can.PolicyBody,
				"enforce": []map[string]any{
					{"path": "enforce-tags.sentinel", "mode": "hard-mandatory"},
				},
			},
		},
	}
	u.varsets = []synthResource{
		{
			ID:   "varset-proof-01",
			Type: "varsets",
			Attributes: map[string]any{
				"name":        "shared-vars",
				"description": can.VariableValue,
				"global":      true,
				"vars": []map[string]any{
					{"key": "DB_SECRET", "value": can.VariableValue, "sensitive": true},
				},
			},
		},
	}
	u.stacks = []synthResource{
		{
			ID:   "stk-proof-01",
			Type: "stacks",
			Attributes: map[string]any{
				"name":                "core-stack",
				"description":         can.PolicyBody,
				"created-at":          base.Add(-100 * time.Hour).Format(time.RFC3339),
				"updated-at":          base.Add(-1 * time.Minute).Format(time.RFC3339),
				"speculative-enabled": true,
				"error-message":       can.RawErrorDetail,
			},
			Relationships: map[string]any{
				"organization": map[string]any{"data": map[string]any{"id": u.opts.OrgName, "type": "organizations"}},
				"project":      map[string]any{"data": map[string]any{"id": "prj-proof-00", "type": "projects"}},
			},
		},
	}

	// Initial audit events.
	u.auditEvents = []map[string]any{
		{
			"id":        "aud-proof-002",
			"version":   "0",
			"type":      "organization",
			"timestamp": base.Add(-10 * time.Second).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id":     "user-canary-01",
				"description":     can.AuditToken,
				"email":           can.UserEmail,
				"type":            "User",
				"organization_id": u.opts.OrgID,
			},
			"request": map[string]any{
				"id":         "req-proof-002",
				"ip_address": "198.51.100.42",
			},
			"resource": map[string]any{
				"id":     "run-proof-0000",
				"type":   "run",
				"action": "create",
				"meta":   map[string]any{"status": "planning", "message": can.RunMessage},
			},
		},
		{
			"id":        "aud-proof-001",
			"version":   "0",
			"type":      "organization",
			"timestamp": base.Add(-20 * time.Second).Format(time.RFC3339Nano),
			"auth": map[string]any{
				"accessor_id":     "user-canary-01",
				"description":     can.AuditToken,
				"email":           can.UserEmail,
				"type":            "User",
				"organization_id": u.opts.OrgID,
			},
			"request": map[string]any{
				"id":         "req-proof-001",
				"ip_address": "198.51.100.42",
			},
			"resource": map[string]any{
				"id":     "ws-proof-00000",
				"type":   "workspace",
				"action": "lock",
				"meta":   map[string]any{"locked": true},
			},
		},
	}

	u.nativeMetrics = `# HELP terraform_tfc_agents Number of TFC agents.
# TYPE terraform_tfc_agents gauge
terraform_tfc_agents{pool="apool-proof-01",status="idle"} 1
# HELP terraform_stacks_billable_resources Stacks billable resources.
# TYPE terraform_stacks_billable_resources gauge
terraform_stacks_billable_resources 12
`
}

func (u *Upstream) makeRunResource(runID, wsID, status string, planOnly bool, createdAt time.Time) synthResource {
	can := u.opts.Canaries
	planID := "plan-" + runID
	applyID := "apply-" + runID
	cvID := "cv-" + runID
	ceID := "ce-" + runID
	pchkID := "pchk-" + runID

	st := map[string]any{
		"plan-queued-at": createdAt.Add(2 * time.Second).Format(time.RFC3339),
		"planning-at":    createdAt.Add(5 * time.Second).Format(time.RFC3339),
	}
	switch status {
	case "applied":
		st["planned-at"] = createdAt.Add(10 * time.Second).Format(time.RFC3339)
		st["confirmed-at"] = createdAt.Add(15 * time.Second).Format(time.RFC3339)
		st["apply-queued-at"] = createdAt.Add(17 * time.Second).Format(time.RFC3339)
		st["applying-at"] = createdAt.Add(20 * time.Second).Format(time.RFC3339)
		st["applied-at"] = createdAt.Add(30 * time.Second).Format(time.RFC3339)
	case "errored":
		st["planned-at"] = createdAt.Add(10 * time.Second).Format(time.RFC3339)
		st["errored-at"] = createdAt.Add(25 * time.Second).Format(time.RFC3339)
	case "canceled":
		st["planned-at"] = createdAt.Add(10 * time.Second).Format(time.RFC3339)
		st["canceled-at"] = createdAt.Add(18 * time.Second).Format(time.RFC3339)
	case "discarded":
		st["planned-at"] = createdAt.Add(10 * time.Second).Format(time.RFC3339)
		st["discarded-at"] = createdAt.Add(18 * time.Second).Format(time.RFC3339)
	case "planned_and_finished":
		st["planned-at"] = createdAt.Add(10 * time.Second).Format(time.RFC3339)
		st["planned-and-finished-at"] = createdAt.Add(12 * time.Second).Format(time.RFC3339)
	}

	u.plans[planID] = synthResource{
		ID:   planID,
		Type: "plans",
		Attributes: map[string]any{
			"status":        "finished",
			"has-changes":   !planOnly,
			"error-message": can.RawErrorDetail,
			"output-values": map[string]any{"secret": can.OutputValue},
			"log-read-url":  can.StateDownloadURL,
		},
	}
	u.applies[applyID] = synthResource{
		ID:   applyID,
		Type: "applies",
		Attributes: map[string]any{
			"status":        "finished",
			"error-message": can.RawErrorDetail,
			"log-read-url":  can.StateDownloadURL,
		},
	}
	u.configVers[cvID] = synthResource{
		ID:   cvID,
		Type: "configuration-versions",
		Attributes: map[string]any{
			"source":        "tfe-api",
			"status":        "uploaded",
			"speculative":   planOnly,
			"error-message": can.RawErrorDetail,
		},
	}
	u.costEstimates[ceID] = synthResource{
		ID:   ceID,
		Type: "cost-estimates",
		Attributes: map[string]any{
			"status":                "finished",
			"prior-monthly-cost":    "10.00",
			"proposed-monthly-cost": "15.00",
			"delta-monthly-cost":    "5.00",
			"currency":              "USD",
			"error-message":         can.RawErrorDetail,
		},
	}
	u.policyChecks[runID] = []synthResource{
		{
			ID:   pchkID,
			Type: "policy-checks",
			Attributes: map[string]any{
				"status": "passed",
				"scope":  "organization",
				"result": map[string]any{
					"result":        true,
					"passed":        1,
					"total-failed":  0,
					"soft-failed":   0,
					"hard-failed":   0,
					"advisory-fail": 0,
					"message":       can.PolicyBody,
				},
			},
			Relationships: map[string]any{
				"run": map[string]any{"data": map[string]any{"id": runID, "type": "runs"}},
			},
		},
	}

	return synthResource{
		ID:   runID,
		Type: "runs",
		Attributes: map[string]any{
			"created-at":        createdAt.Format(time.RFC3339),
			"updated-at":        createdAt.Add(30 * time.Second).Format(time.RFC3339),
			"status":            status,
			"source":            "tfe-api",
			"trigger-reason":    "manual",
			"is-destroy":        false,
			"plan-only":         planOnly,
			"has-changes":       !planOnly,
			"auto-apply":        false,
			"message":           can.RunMessage,
			"created-by-email":  can.UserEmail,
			"error-message":     can.RawErrorDetail,
			"variables":         map[string]any{"SECRET_VAR": can.VariableValue},
			"terraform-version": "1.9.8",
			"status-timestamps": st,
		},
		Relationships: map[string]any{
			"workspace":             map[string]any{"data": map[string]any{"id": wsID, "type": "workspaces"}},
			"plan":                  map[string]any{"data": map[string]any{"id": planID, "type": "plans"}},
			"apply":                 map[string]any{"data": map[string]any{"id": applyID, "type": "applies"}},
			"configuration-version": map[string]any{"data": map[string]any{"id": cvID, "type": "configuration-versions"}},
			"cost-estimate":         map[string]any{"data": map[string]any{"id": ceID, "type": "cost-estimates"}},
			"policy-checks":         map[string]any{"data": []map[string]any{{"id": pchkID, "type": "policy-checks"}}},
		},
	}
}

func (u *Upstream) serveHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	path := r.URL.Path

	record := func(status int) {
		u.mu.Lock()
		u.requests = append(u.requests, RequestLog{
			Method:       r.Method,
			Path:         path,
			ExplorerType: r.URL.Query().Get("type"),
			StatusCode:   status,
			Timestamp:    now,
		})
		u.statusCounts[status]++
		u.routeCounts[path]++
		u.mu.Unlock()
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeUpstreamError(w, http.StatusMethodNotAllowed, "Method Not Allowed", "read-only upstream")
		record(http.StatusMethodNotAllowed)
		return
	}

	// Check Bearer token against appropriate scope.
	tok := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	isAudit := path == "/api/v2/organization/audit-trail"

	u.mu.Lock()
	var authorized bool
	if isAudit {
		authorized = u.validAuditTok[tok]
	} else {
		authorized = u.validAPITok[tok]
	}
	fault := u.matchFaultLocked(path)
	u.mu.Unlock()

	if !authorized {
		writeUpstreamError(w, http.StatusUnauthorized, "Unauthorized", "invalid token: "+u.opts.Canaries.RawErrorDetail)
		record(http.StatusUnauthorized)
		return
	}

	if fault != nil {
		if fault.RetryAfter > 0 {
			secs := max(int(fault.RetryAfter.Seconds()), 1)
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(fault.RetryAfter).Unix(), 10))
		}
		detail := fault.Detail
		if fault.InjectCanary || detail == "" {
			detail = u.opts.Canaries.RawErrorDetail
		}
		writeUpstreamError(w, fault.StatusCode, http.StatusText(fault.StatusCode), detail)
		record(fault.StatusCode)
		return
	}

	orgPrefix := "/api/v2/organizations/" + u.opts.OrgName

	switch {
	case path == orgPrefix:
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": u.orgResource})
		record(http.StatusOK)

	case path == orgPrefix+"/projects":
		status := writePagedJSONAPI(w, r, u.projects, 100, true)
		record(status)

	case path == orgPrefix+"/workspaces":
		u.mu.Lock()
		workspaces := u.workspaces
		u.mu.Unlock()
		status := writePagedJSONAPI(w, r, workspaces, 100, true)
		record(status)

	case path == orgPrefix+"/registry-modules":
		modules := []synthResource{{
			ID: "mod-proof-01", Type: "registry-modules",
			Attributes: map[string]any{
				"name": "network", "namespace": "example", "provider": "aws",
				"registry-name": "private", "status": "setup_complete",
				"version-statuses": []map[string]string{{"version": "1.2.3", "status": "ok"}},
			},
		}}
		record(writePagedJSONAPI(w, r, modules, 100, true))

	case path == orgPrefix+"/explorer":
		rows := u.explorerRows
		switch r.URL.Query().Get("type") {
		case "modules":
			rows = []synthResource{
				{ID: "dep-01", Type: "explorer-results", Attributes: map[string]any{
					"name": "network", "source": "app.terraform.io/example/network/aws", "version": "1.2.1",
					"workspace-count": 1, "workspaces": "island-00000",
				}},
				{ID: "dep-02", Type: "explorer-results", Attributes: map[string]any{
					"name": "external", "source": "git::" + u.opts.Canaries.StateDownloadURL,
					"workspace-count": 1, "workspaces": "island-00000",
				}},
			}
		case "workspaces":
		default:
			rows = nil
		}
		record(writePagedJSONAPI(w, r, rows, 100, true))

	case path == orgPrefix+"/runs":
		u.mu.Lock()
		runsCopy := make([]synthResource, len(u.runs))
		copy(runsCopy, u.runs)
		u.mu.Unlock()
		status := writePagedJSONAPI(w, r, runsCopy, 100, false)
		record(status)

	case strings.HasPrefix(path, "/api/v2/workspaces/") && strings.HasSuffix(path, "/runs"):
		wsID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v2/workspaces/"), "/runs")
		u.mu.Lock()
		var wsRuns []synthResource
		for _, run := range u.runs {
			if rel, ok := run.Relationships["workspace"].(map[string]any); ok {
				if data, ok := rel["data"].(map[string]any); ok && data["id"] == wsID {
					wsRuns = append(wsRuns, run)
				}
			}
		}
		u.mu.Unlock()
		status := writePagedJSONAPI(w, r, wsRuns, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/runs/") && strings.HasSuffix(path, "/policy-checks"):
		runID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v2/runs/"), "/policy-checks")
		items := u.policyChecks[runID]
		status := writePagedJSONAPI(w, r, items, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/runs/") && strings.HasSuffix(path, "/tf-policy-evaluations"):
		status := writePagedJSONAPI(w, r, nil, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/runs/") && strings.HasSuffix(path, "/task-stages"):
		status := writePagedJSONAPI(w, r, nil, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/runs/"):
		runID := strings.TrimPrefix(path, "/api/v2/runs/")
		u.mu.Lock()
		rec, ok := u.runsByID[runID]
		u.mu.Unlock()
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", u.opts.Canaries.RawErrorDetail)
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": rec})
		record(http.StatusOK)

	case strings.HasPrefix(path, "/api/v2/workspaces/") && strings.HasSuffix(path, "/current-assessment-result"):
		wsID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v2/workspaces/"), "/current-assessment-result")
		ws, ok := u.workspaceByID[wsID]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", u.opts.Canaries.RawErrorDetail)
			record(http.StatusNotFound)
			return
		}
		asmtID := extractRelID(ws, "current-assessment-result")
		u.mu.Lock()
		asmt, hasAsmt := u.assessments[asmtID]
		u.mu.Unlock()
		if !hasAsmt {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "assessment not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": asmt})
		record(http.StatusOK)

	case strings.HasPrefix(path, "/api/v2/workspaces/") && strings.HasSuffix(path, "/current-state-version"):
		wsID := strings.TrimSuffix(strings.TrimPrefix(path, "/api/v2/workspaces/"), "/current-state-version")
		ws, ok := u.workspaceByID[wsID]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", u.opts.Canaries.RawErrorDetail)
			record(http.StatusNotFound)
			return
		}
		svID := extractRelID(ws, "current-state-version")
		sv, hasSV := u.stateVersions[svID]
		if !hasSV {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "state version not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": sv})
		record(http.StatusOK)

	case path == orgPrefix+"/agent-pools":
		status := writePagedJSONAPI(w, r, u.agentPools, 100, true)
		record(status)

	case path == "/api/v2/agent-pools/apool-proof-01/agents":
		status := writePagedJSONAPI(w, r, u.agents, 100, true)
		record(status)

	case path == orgPrefix+"/teams":
		status := writePagedJSONAPI(w, r, u.teams, 100, true)
		record(status)

	case path == orgPrefix+"/team-tokens":
		status := writePagedJSONAPI(w, r, u.teamTokens, 100, true)
		record(status)

	case path == orgPrefix+"/organization-memberships":
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{
			"data": []map[string]any{{
				"id":         "ou-proof-01",
				"type":       "organization-memberships",
				"attributes": map[string]any{"status": "active", "email": "member@example.invalid"},
			}},
			"meta": map[string]any{"status-counts": map[string]any{"total": 3, "active": 2, "invited": 1}},
		})
		record(http.StatusOK)

	case path == orgPrefix+"/tasks":
		status := writePagedJSONAPI(w, r, u.runTasks, 100, true)
		record(status)

	case path == "/api/v2/team-projects":
		status := writePagedJSONAPI(w, r, u.teamProjectGrants(r.URL.Query().Get("filter[project][id]")), 100, true)
		record(status)

	case path == orgPrefix+"/policies":
		status := writePagedJSONAPI(w, r, u.policies, 100, true)
		record(status)

	case path == orgPrefix+"/policy-sets":
		status := writePagedJSONAPI(w, r, nil, 100, true)
		record(status)

	case path == orgPrefix+"/varsets":
		status := writePagedJSONAPI(w, r, u.varsets, 100, true)
		record(status)

	case path == orgPrefix+"/stacks":
		status := writePagedJSONAPI(w, r, u.stacks, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/stacks/") && strings.HasSuffix(path, "/stack-configurations"):
		status := writePagedJSONAPI(w, r, nil, 100, true)
		record(status)

	case strings.HasPrefix(path, "/api/v2/cost-estimates/"):
		ceID := strings.TrimPrefix(path, "/api/v2/cost-estimates/")
		ce, ok := u.costEstimates[ceID]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "cost estimate not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": ce})
		record(http.StatusOK)

	case strings.HasPrefix(path, "/api/v2/plans/"):
		id := strings.TrimPrefix(path, "/api/v2/plans/")
		p, ok := u.plans[id]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "plan not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": p})
		record(http.StatusOK)

	case strings.HasPrefix(path, "/api/v2/applies/"):
		id := strings.TrimPrefix(path, "/api/v2/applies/")
		a, ok := u.applies[id]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "apply not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": a})
		record(http.StatusOK)

	case strings.HasPrefix(path, "/api/v2/configuration-versions/"):
		id := strings.TrimPrefix(path, "/api/v2/configuration-versions/")
		cv, ok := u.configVers[id]
		if !ok {
			writeUpstreamError(w, http.StatusNotFound, "Not Found", "configuration version not found")
			record(http.StatusNotFound)
			return
		}
		writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{"data": cv})
		record(http.StatusOK)

	case isAudit:
		u.mu.Lock()
		evs := make([]map[string]any, len(u.auditEvents))
		copy(evs, u.auditEvents)
		u.mu.Unlock()
		if rawSince := strings.TrimSpace(r.URL.Query().Get("since")); rawSince != "" {
			if since, err := time.Parse(time.RFC3339Nano, rawSince); err == nil {
				filtered := make([]map[string]any, 0, len(evs))
				for _, ev := range evs {
					if rawTS, ok := ev["timestamp"].(string); ok {
						if ts, err := time.Parse(time.RFC3339Nano, rawTS); err == nil && ts.After(since) {
							filtered = append(filtered, ev)
						}
					}
				}
				evs = filtered
			}
		}
		writeUpstreamJSON(w, http.StatusOK, "application/json", map[string]any{
			"data": evs,
			"pagination": map[string]any{
				"current_page": 1,
				"page_size":    1000,
				"prev_page":    nil,
				"next_page":    nil,
				"total_pages":  1,
				"total_count":  len(evs),
			},
		})
		record(http.StatusOK)

	case path == "/telemetry/hcpt/"+u.opts.OrgID+"/metrics":
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(u.nativeMetrics))
		record(http.StatusOK)

	default:
		writeUpstreamError(w, http.StatusNotFound, "Not Found", u.opts.Canaries.RawErrorDetail)
		record(http.StatusNotFound)
	}
}

func (u *Upstream) matchFaultLocked(path string) *RouteFault {
	// Exact match first, then suffix match, then wildcard "*".
	candidates := []string{path}
	for k := range u.faults {
		if k != path && k != "*" && strings.HasSuffix(path, k) {
			candidates = append(candidates, k)
		}
	}
	candidates = append(candidates, "*")

	for _, key := range candidates {
		f, ok := u.faults[key]
		if !ok || f == nil {
			continue
		}
		cp := *f
		if f.Remaining > 0 {
			f.Remaining--
			if f.Remaining == 0 {
				delete(u.faults, key)
			}
		}
		return &cp
	}
	return nil
}

func writePagedJSONAPI(w http.ResponseWriter, r *http.Request, items []synthResource, defaultSize int, includeTotals bool) int {
	page := 1
	size := defaultSize
	if raw := r.URL.Query().Get("page[number]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			page = n
		}
	}
	if raw := r.URL.Query().Get("page[size]"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 100 {
			size = n
		}
	}

	total := len(items)
	totalPages := 0
	if total > 0 {
		totalPages = (total + size - 1) / size
	}
	start := (page - 1) * size
	var pageItems []synthResource
	if start < total {
		end := min(start+size, total)
		pageItems = items[start:end]
	} else {
		pageItems = []synthResource{}
	}

	var prevPage, nextPage any
	if page > 1 {
		prevPage = min(page-1, totalPages)
	}
	if page < totalPages {
		nextPage = page + 1
	}

	pagination := map[string]any{
		"current-page": page,
		"page-size":    size,
		"prev-page":    prevPage,
		"next-page":    nextPage,
	}
	if includeTotals {
		pagination["total-pages"] = totalPages
		pagination["total-count"] = total
	}

	pageURL := func(p int) string {
		q := r.URL.Query()
		q.Set("page[number]", strconv.Itoa(p))
		q.Set("page[size]", strconv.Itoa(size))
		return "http://" + r.Host + r.URL.Path + "?" + q.Encode()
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
	if includeLast := includeTotals; includeLast && totalPages > 0 {
		links["last"] = pageURL(totalPages)
	}

	writeUpstreamJSON(w, http.StatusOK, "application/vnd.api+json", map[string]any{
		"data":  pageItems,
		"meta":  map[string]any{"pagination": pagination},
		"links": links,
	})
	return http.StatusOK
}

func writeUpstreamJSON(w http.ResponseWriter, status int, contentType string, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeUpstreamError(w http.ResponseWriter, status int, title, detail string) {
	writeUpstreamJSON(w, status, "application/vnd.api+json", map[string]any{
		"errors": []map[string]any{
			{
				"status": strconv.Itoa(status),
				"title":  title,
				"detail": detail,
			},
		},
	})
}

func extractRelID(res synthResource, relName string) string {
	rel, ok := res.Relationships[relName].(map[string]any)
	if !ok {
		return ""
	}
	data, ok := rel["data"].(map[string]any)
	if !ok {
		return ""
	}
	id, _ := data["id"].(string)
	return id
}
