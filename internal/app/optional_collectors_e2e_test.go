package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestCompiledBinary_YAMLOptionalCollectorsAndPerOrgIsolation(t *testing.T) {
	root := locateRepoRoot(t)
	tmpDir := t.TempDir()
	binPath := filepath.Join(tmpDir, "hcp2otel")

	buildCtx, buildCancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer buildCancel()
	buildCmd := exec.CommandContext(buildCtx, "go", "build", "-trimpath", "-o", binPath, "./cmd/hcp2otel")
	buildCmd.Dir = root
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/hcp2otel failed: %v\n%s", err, string(out))
	}

	const (
		tokFull = "synthetic-full-org-token"
		tokMin  = "synthetic-minimal-org-token"
	)

	now := time.Now().UTC()
	var reqMu sync.Mutex
	requestsByToken := map[string][]string{}

	mux := http.NewServeMux()
	writeJSON := func(w http.ResponseWriter, body any) {
		w.Header().Set("Content-Type", "application/vnd.api+json")
		if err := json.NewEncoder(w).Encode(body); err != nil {
			t.Errorf("encode json: %v", err)
		}
	}

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		reqMu.Lock()
		requestsByToken[auth] = append(requestsByToken[auth], r.URL.Path)
		reqMu.Unlock()

		orgName := "org-full"
		orgID := "org-full-01"
		wsID := "ws-full-01"
		prjID := "prj-full-01"
		runID := "run-full-01"
		poolID := "apool-full-01"
		if auth == tokMin {
			orgName = "org-minimal"
			orgID = "org-min-02"
			wsID = "ws-min-02"
			prjID = "prj-min-02"
			runID = "run-min-02"
			poolID = "apool-min-02"
		}

		p := r.URL.Path
		switch p {
		case "/api/v2/organizations/" + orgName:
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   orgID,
					"type": "organizations",
					"attributes": map[string]any{
						"name":                  orgName,
						"stacks-enabled":        true,
						"assessments-enforced":  false,
						"two-factor-conformant": true,
						"permissions":           map[string]any{"can-manage-users": true},
					},
					"relationships": map[string]any{
						"subscription": map[string]any{
							"data": map[string]any{"id": "sub-01", "type": "subscriptions"},
						},
					},
				},
			})

		case "/api/v2/organizations/" + orgName + "/projects":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":         prjID,
						"type":       "projects",
						"attributes": map[string]any{"name": "core-project"},
					},
				},
			})

		case "/api/v2/organizations/" + orgName + "/workspaces":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   wsID,
						"type": "workspaces",
						"attributes": map[string]any{
							"name":                "app-prod",
							"execution-mode":      "remote",
							"locked":              false,
							"resource-count":      5,
							"terraform-version":   "1.9.0",
							"auto-apply":          false,
							"assessments-enabled": true,
							"vcs-repo":            map[string]any{"identifier": "synthetic/repo"},
							"updated-at":          now.Add(-5 * time.Minute).Format(time.RFC3339),
						},
						"relationships": map[string]any{
							"project": map[string]any{
								"data": map[string]any{"id": prjID, "type": "projects"},
							},
						},
					},
				},
			})

		case "/api/v2/organizations/" + orgName + "/explorer":
			http.Error(w, `{"errors":[{"status":"403","title":"forbidden"}]}`, http.StatusForbidden)

		case "/api/v2/organizations/" + orgName + "/runs":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   runID,
						"type": "runs",
						"attributes": map[string]any{
							"status":       "applied",
							"created-at":   now.Add(-4 * time.Minute).Format(time.RFC3339),
							"has-changes":  true,
							"is-destroy":   false,
							"plan-only":    false,
							"refresh-only": false,
							"status-timestamps": map[string]any{
								"plan-queued-at":  now.Add(-4 * time.Minute).Format(time.RFC3339),
								"planning-at":     now.Add(-3*time.Minute - 50*time.Second).Format(time.RFC3339),
								"planned-at":      now.Add(-3 * time.Minute).Format(time.RFC3339),
								"apply-queued-at": now.Add(-2*time.Minute - 50*time.Second).Format(time.RFC3339),
								"applying-at":     now.Add(-2 * time.Minute).Format(time.RFC3339),
								"applied-at":      now.Add(-1 * time.Minute).Format(time.RFC3339),
							},
						},
						"relationships": map[string]any{
							"workspace":             map[string]any{"data": map[string]any{"id": wsID, "type": "workspaces"}},
							"plan":                  map[string]any{"data": map[string]any{"id": "plan-01", "type": "plans"}},
							"apply":                 map[string]any{"data": map[string]any{"id": "apply-01", "type": "applies"}},
							"configuration-version": map[string]any{"data": map[string]any{"id": "cv-01", "type": "configuration-versions"}},
							"cost-estimate":         map[string]any{"data": map[string]any{"id": "ce-01", "type": "cost-estimates"}},
							"policy-checks": map[string]any{
								"data": []map[string]any{{"id": "pchk-01", "type": "policy-checks"}},
							},
							"tf-policy-evaluations": map[string]any{
								"data": []map[string]any{{"id": "peval-01", "type": "tf-policy-evaluations"}},
							},
							"task-stages": map[string]any{
								"data": []map[string]any{{"id": "ts-01", "type": "task-stages"}},
							},
						},
					},
				},
			})

		case "/api/v2/workspaces/" + wsID + "/current-assessment-result":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "asmt-01",
					"type": "assessment-results",
					"attributes": map[string]any{
						"succeeded":  true,
						"drifted":    false,
						"created-at": now.Add(-10 * time.Minute).Format(time.RFC3339),
					},
				},
			})

		case "/api/v2/organizations/" + orgName + "/agent-pools":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   poolID,
						"type": "agent-pools",
						"attributes": map[string]any{
							"name":                "pool-main",
							"organization-scoped": true,
						},
					},
				},
			})

		case "/api/v2/agent-pools/" + poolID + "/agents":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "agent-01",
						"type": "agents",
						"attributes": map[string]any{
							"status":       "idle",
							"last-ping-at": now.Add(-15 * time.Second).Format(time.RFC3339),
						},
					},
				},
			})

		// Policy endpoints (#46 + core policy)
		case "/api/v2/organizations/org-full/policy-sets":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "polset-01",
						"type": "policy-sets",
						"attributes": map[string]any{
							"kind":         "opa",
							"global":       true,
							"overridable":  true,
							"policy-count": 3,
						},
					},
				},
			})

		case "/api/v2/runs/run-full-01/policy-checks":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "pchk-01",
						"type": "policy-checks",
						"attributes": map[string]any{
							"status": "passed",
							"result": map[string]any{
								"result":          true,
								"passed":          2,
								"advisory-failed": 0,
								"soft-failed":     0,
								"hard-failed":     0,
							},
							"status-timestamps": map[string]any{
								"passed-at": now.Add(-2 * time.Minute).Format(time.RFC3339),
							},
						},
					},
				},
			})

		case "/api/v2/policy-checks/pchk-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "pchk-01",
					"type": "policy-checks",
					"attributes": map[string]any{
						"status": "passed",
						"result": map[string]any{"result": true, "passed": 2},
						"status-timestamps": map[string]any{
							"passed-at": now.Add(-2 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/runs/run-full-01/tf-policy-evaluations":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "peval-01",
						"type": "tf-policy-evaluations",
						"attributes": map[string]any{
							"status":      "passed",
							"policy-kind": "opa",
							"result-count": map[string]any{
								"passed":           1,
								"advisory-failed":  0,
								"mandatory-failed": 0,
								"errored":          0,
							},
							"status-timestamps": map[string]any{
								"passed-at": now.Add(-2 * time.Minute).Format(time.RFC3339),
							},
						},
					},
				},
			})

		case "/api/v2/tf-policy-evaluations/peval-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "peval-01",
					"type": "tf-policy-evaluations",
					"attributes": map[string]any{
						"status":      "passed",
						"policy-kind": "opa",
						"result-count": map[string]any{
							"passed":           1,
							"advisory-failed":  0,
							"mandatory-failed": 0,
							"errored":          0,
						},
						"status-timestamps": map[string]any{
							"passed-at": now.Add(-2 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/tf-policy-evaluations/peval-01/tf-policy-set-outcomes":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "pso-01",
						"type": "tf-policy-set-outcomes",
						"attributes": map[string]any{
							"overridable": true,
							"result-count": map[string]any{
								"passed":           1,
								"advisory-failed":  0,
								"mandatory-failed": 0,
								"errored":          0,
							},
						},
					},
				},
			})

		case "/api/v2/runs/run-full-01/task-stages":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "ts-01",
						"type": "task-stages",
						"attributes": map[string]any{
							"stage":  "pre_plan",
							"status": "passed",
							"status-timestamps": map[string]any{
								"passed-at": now.Add(-3 * time.Minute).Format(time.RFC3339),
							},
						},
						"relationships": map[string]any{
							"task-results": map[string]any{
								"data": []map[string]any{{"id": "tr-01", "type": "task-results"}},
							},
						},
					},
				},
			})

		case "/api/v2/task-stages/ts-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "ts-01",
					"type": "task-stages",
					"attributes": map[string]any{
						"stage":  "pre_plan",
						"status": "passed",
					},
					"relationships": map[string]any{
						"task-results": map[string]any{
							"data": []map[string]any{{"id": "tr-01", "type": "task-results"}},
						},
					},
				},
			})

		case "/api/v2/task-results/tr-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "tr-01",
					"type": "task-results",
					"attributes": map[string]any{
						"stage":                            "pre_plan",
						"status":                           "passed",
						"workspace-task-enforcement-level": "mandatory",
						"task-result-outcomes-count":       1,
					},
				},
			})

		case "/api/v2/task-results/tr-01/outcomes":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "tro-01",
						"type": "task-result-outcomes",
						"attributes": map[string]any{
							"outcome-id": "check-01",
							"created-at": now.Add(-3 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		// Cost estimate endpoint
		case "/api/v2/cost-estimates/ce-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "ce-01",
					"type": "cost-estimates",
					"attributes": map[string]any{
						"status":                    "finished",
						"resources-count":           3,
						"matched-resources-count":   3,
						"unmatched-resources-count": 0,
						"prior-monthly-cost":        "100.00",
						"proposed-monthly-cost":     "125.50",
						"delta-monthly-cost":        "25.50",
						"currency":                  "USD",
					},
				},
			})

		// Run detail endpoints
		case "/api/v2/plans/plan-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "plan-01",
					"type": "plans",
					"attributes": map[string]any{
						"status":                "finished",
						"has-changes":           true,
						"resource-additions":    2,
						"resource-changes":      1,
						"resource-destructions": 0,
						"resource-imports":      0,
						"status-timestamps": map[string]any{
							"queued-at":   now.Add(-4 * time.Minute).Format(time.RFC3339),
							"started-at":  now.Add(-3*time.Minute - 50*time.Second).Format(time.RFC3339),
							"finished-at": now.Add(-3 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/applies/apply-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "apply-01",
					"type": "applies",
					"attributes": map[string]any{
						"status":                "finished",
						"resource-additions":    2,
						"resource-changes":      1,
						"resource-destructions": 0,
						"resource-imports":      0,
						"status-timestamps": map[string]any{
							"queued-at":   now.Add(-2*time.Minute - 50*time.Second).Format(time.RFC3339),
							"started-at":  now.Add(-2 * time.Minute).Format(time.RFC3339),
							"finished-at": now.Add(-1 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/configuration-versions/cv-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "cv-01",
					"type": "configuration-versions",
					"attributes": map[string]any{
						"status":          "uploaded",
						"source":          "tfe-api",
						"speculative":     false,
						"auto-queue-runs": true,
						"provisional":     false,
					},
				},
			})

		// Access / tokens endpoints (#46 + core access)
		case "/api/v2/organizations/org-full/teams":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "team-01",
						"type": "teams",
						"attributes": map[string]any{
							"visibility":          "organization",
							"users-count":         2,
							"organization-access": map[string]any{"manage-workspaces": true},
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/team-tokens":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "at-team-01",
						"type": "authentication-tokens",
						"attributes": map[string]any{
							"created-at": now.Add(-24 * time.Hour).Format(time.RFC3339),
							"expired-at": now.Add(15 * 24 * time.Hour).Format(time.RFC3339),
						},
						"relationships": map[string]any{
							"team": map[string]any{"data": map[string]any{"id": "team-01", "type": "teams"}},
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/organization-memberships":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{
					"id":         "ou-01",
					"type":       "organization-memberships",
					"attributes": map[string]any{"status": "active"},
				}},
				"meta": map[string]any{"status-counts": map[string]any{"total": 5, "active": 4, "invited": 1}},
			})

		case "/api/v2/organizations/org-full/tasks":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{
					"id":   "task-01",
					"type": "tasks",
					"attributes": map[string]any{
						"enabled":              true,
						"global-configuration": map[string]any{"enabled": true, "stages": []string{"post-plan"}, "enforcement-level": "advisory"},
					},
				}},
			})

		case "/api/v2/organizations/org-full/token-ttl-policies":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "ttl-01",
						"type": "token-ttl-policies",
						"attributes": map[string]any{
							"token-type": "team",
							"max-ttl-ms": 2592000000,
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/authentication-token":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "at-org-01",
					"type": "authentication-tokens",
					"attributes": map[string]any{
						"created-at": now.Add(-48 * time.Hour).Format(time.RFC3339),
						"expired-at": now.Add(5 * 24 * time.Hour).Format(time.RFC3339),
					},
				},
			})

		case "/api/v2/agent-pools/apool-full-01/authentication-tokens":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "at-agent-01",
						"type": "authentication-tokens",
						"attributes": map[string]any{
							"created-at": now.Add(-72 * time.Hour).Format(time.RFC3339),
							"expired-at": now.Add(20 * 24 * time.Hour).Format(time.RFC3339),
						},
					},
				},
			})

		// Stacks endpoints (#47 + base stacks)
		case "/api/v2/organizations/org-full/stacks":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "st-01",
						"type": "stacks",
						"attributes": map[string]any{
							"speculative-enabled": true,
						},
						"relationships": map[string]any{
							"project": map[string]any{"data": map[string]any{"id": prjID, "type": "projects"}},
						},
					},
				},
			})

		case "/api/v2/stacks/st-01/stack-configurations":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{"id": "stc-01", "type": "stack-configurations", "attributes": map[string]any{"sequence-number": 1}}},
			})

		case "/api/v2/stack-configurations/stc-01/stack-deployment-groups":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{"id": "sdg-01", "type": "stack-deployment-groups", "attributes": map[string]any{"name": "prod"}}},
			})

		case "/api/v2/stack-deployment-groups/sdg-01/stack-deployment-runs":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "sdr-01",
						"type": "stack-deployment-runs",
						"attributes": map[string]any{
							"status":     "succeeded",
							"created-at": now.Add(-10 * time.Minute).Format(time.RFC3339),
							"updated-at": now.Add(-9 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/stack-deployment-runs/sdr-01/stack-deployment-steps":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{"id": "sds-01", "type": "stack-deployment-steps", "attributes": map[string]any{"status": "completed"}}},
			})

		case "/api/v2/stacks/st-01/stack-deployments":
			writeJSON(w, map[string]any{
				"data": []map[string]any{{"id": "sd-01", "type": "stack-deployments", "attributes": map[string]any{"name": "prod"}}},
			})

		case "/api/v2/stacks/st-01/stack-deployments/prod/stack-deployment-runs":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "sdr-direct-01",
						"type": "stack-deployment-runs",
						"attributes": map[string]any{
							"status":     "pending_operator",
							"created-at": now.Add(-5 * time.Minute).Format(time.RFC3339),
							"updated-at": now.Add(-4 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		// Registry endpoints
		case "/api/v2/organizations/org-full/registry-modules":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "mod-01",
						"type": "registry-modules",
						"attributes": map[string]any{
							"registry-name": "private",
							"provider":      "aws",
							"status":        "setup_complete",
							"version-statuses": []map[string]any{
								{"version": "1.2.0", "status": "ok"},
							},
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/registry-providers":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "prov-01",
						"type": "registry-providers",
						"attributes": map[string]any{
							"registry-name": "private",
						},
					},
				},
			})

		// Governance endpoints (#47 + base governance)
		case "/api/v2/workspaces/ws-full-01/run-triggers":
			writeJSON(w, map[string]any{"data": []any{}})

		case "/api/v2/organizations/org-full/varsets":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":         "varset-01",
						"type":       "varsets",
						"attributes": map[string]any{"global": true},
					},
				},
			})

		case "/api/v2/organizations/org-full/recoverable-items":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "rec-01",
						"type": "recoverable-items",
						"attributes": map[string]any{
							"expires-at":          now.Add(3 * 24 * time.Hour).Format(time.RFC3339),
							"unmanaged-resources": 4,
						},
					},
				},
			})

		case "/api/v2/workspace-transfers":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "wt-01",
						"type": "workspace-transfers",
						"attributes": map[string]any{
							"status":                 "pending",
							"source-organization-id": "org-full-01",
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/hyok-configurations":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "hyok-01",
						"type": "hyok-configurations",
						"attributes": map[string]any{
							"status":  "active",
							"primary": true,
						},
					},
				},
			})

		case "/api/v2/hyok-configurations/hyok-01/hyok-customer-key-versions":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "hkv-01",
						"type": "hyok-customer-key-versions",
						"attributes": map[string]any{
							"status":             "active",
							"workspaces-secured": 2,
						},
					},
				},
			})

		// State metadata endpoint
		case "/api/v2/workspaces/ws-full-01/current-state-version":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "sv-01",
					"type": "state-versions",
					"attributes": map[string]any{
						"serial":              12,
						"size":                4096,
						"resources-processed": true,
						"created-at":          now.Add(-20 * time.Minute).Format(time.RFC3339),
					},
				},
			})

		// Subscription endpoints (#44)
		case "/api/v2/organizations/org-full/feature-sets":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "fs-01",
						"type": "feature-sets",
						"attributes": map[string]any{
							"is-current":             true,
							"default-agents-ceiling": 10,
							"stacks":                 true,
							"assessments":            true,
						},
					},
				},
			})

		case "/api/v2/subscriptions/sub-01":
			writeJSON(w, map[string]any{
				"data": map[string]any{
					"id":   "sub-01",
					"type": "subscriptions",
					"attributes": map[string]any{
						"is-active":      true,
						"agents-ceiling": 15,
						"runs-ceiling":   25,
						"end-at":         now.Add(60 * 24 * time.Hour).Format(time.RFC3339),
					},
				},
			})

		// VCS endpoints (#45)
		case "/api/v2/organizations/org-full/vcs-events":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "vcsev-01",
						"type": "vcs-events",
						"attributes": map[string]any{
							"level":            "warning",
							"suggested-action": "reauthorize",
							"created-at":       now.Add(-5 * time.Minute).Format(time.RFC3339),
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/oauth-clients":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "oc-01",
						"type": "oauth-clients",
						"attributes": map[string]any{
							"service-provider":          "github",
							"organization-scoped":       true,
							"affected-workspaces-count": 3,
						},
					},
				},
			})

		case "/api/v2/organizations/org-full/github-app-installations":
			writeJSON(w, map[string]any{
				"data": []map[string]any{
					{
						"id":   "gha-01",
						"type": "github-app-installations",
						"attributes": map[string]any{
							"installation-type": "organization",
							"disconnected":      false,
							"suspended":         false,
						},
					},
				},
			})

		default:
			http.Error(w, fmt.Sprintf(`{"errors":[{"status":"404","title":"not found: %s"}]}`, p), http.StatusNotFound)
		}
	})

	upstream := httptest.NewServer(mux)
	t.Cleanup(upstream.Close)

	adminAddr := reserveE2ELoopbackAddr(t)
	promAddr := reserveE2ELoopbackAddr(t)
	stateDir := filepath.Join(tmpDir, "state")

	cfgYAML := fmt.Sprintf(`
terraform:
  api_url: %s
  organizations:
    - name: org-full
      id: org-full-01
      principal: p-full
      token_env: TOK_FULL
      collectors:
        inventory: true
        runs: true
        assessments: true
        agents: true
        policies: true
        cost_estimates: true
        cost_financial_detail: true
        run_details: true
        tokens: true
        token_ttl_policies: true
        organization_token: true
        agent_tokens: true
        stacks: true
        stack_deployments: true
        registry: true
        governance: true
        recoverable_items: true
        workspace_transfers: true
        hyok: true
        state: true
        subscriptions: true
        vcs: true
    - name: org-minimal
      id: org-min-02
      principal: p-min
      token_env: TOK_MIN
      collectors:
        inventory: true
        runs: true
        assessments: true
        agents: true
otlp:
  enabled: false
prometheus:
  enabled: true
  listen: %s
  path: /metrics
scheduler:
  requests_per_second: 500
  organization_runs_per_minute: 500
  workers: 8
  inventory_interval: 300ms
  runs_interval: 300ms
  assessments_interval: 300ms
  agents_interval: 300ms
  tokens_interval: 300ms
  policies_interval: 300ms
  cost_estimates_interval: 300ms
  run_details_interval: 300ms
  stacks_interval: 300ms
  registry_interval: 300ms
  governance_interval: 300ms
  state_interval: 300ms
  subscriptions_interval: 300ms
  vcs_interval: 300ms
checkpoint:
  directory: %s
admin:
  listen: %s
`, upstream.URL, promAddr, stateDir, adminAddr)

	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
		t.Fatalf("write config.yaml: %v", err)
	}

	// Offline --check-config must succeed with all new YAML fields.
	checkCtx, checkCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer checkCancel()
	checkCmd := exec.CommandContext(checkCtx, binPath, "--check-config", "--config", cfgPath)
	checkCmd.Env = append(os.Environ(), "TOK_FULL="+tokFull, "TOK_MIN="+tokMin)
	if out, err := checkCmd.CombinedOutput(); err != nil {
		t.Fatalf("--check-config failed: %v\n%s", err, string(out))
	}

	runCtx, runCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer runCancel()
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(runCtx, binPath, "--config", cfgPath)
	cmd.Env = append(os.Environ(), "TOK_FULL="+tokFull, "TOK_MIN="+tokMin)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start compiled hcp2otel: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		_ = cmd.Wait()
	})

	// Families expected to be present for org-full-01 and ABSENT for org-min-02.
	optInFamilies := []string{
		// policy + #46 outcomes
		"hcp_terraform_policy_set_count",
		"hcp_terraform_policy_count",
		"hcp_terraform_policy_evaluation_count_total",
		"hcp_terraform_policy_set_outcome_count_total",
		"hcp_terraform_task_stage_count_total",
		"hcp_terraform_task_result_count_total",
		"hcp_terraform_task_result_outcome_count_total",
		// cost + financial detail
		"hcp_terraform_cost_estimate_count",
		"hcp_terraform_cost_delta",
		"hcp_terraform_cost_prior",
		"hcp_terraform_cost_proposed",
		// rundetail
		"hcp_terraform_plan_count_total",
		"hcp_terraform_apply_count_total",
		"hcp_terraform_configuration_version_count_total",
		// tokens + #46 TTL/org/agent tokens
		"hcp_terraform_token_count",
		"hcp_terraform_team_count",
		"hcp_terraform_organization_membership_count",
		"hcp_terraform_run_task_count",
		"hcp_terraform_token_ttl_policy_count",
		"hcp_terraform_token_ttl_max_seconds",
		"hcp_terraform_typed_token_count",
		// stacks + #47 deployments
		"hcp_terraform_stack_count",
		"hcp_terraform_stack_deployment_count",
		"hcp_terraform_stack_deployments_count",
		"hcp_terraform_stack_deployment_run_count",
		"hcp_terraform_stack_deployment_pending_approval_count",
		// registry
		"hcp_terraform_registry_count",
		"hcp_terraform_version_count",
		// governance + #47 recoverable/transfers/HYOK
		"hcp_terraform_governance_execution_count",
		"hcp_terraform_governance_recoverable_item_count",
		"hcp_terraform_governance_recoverable_item_unmanaged_resource_count",
		"hcp_terraform_governance_workspace_transfer_count",
		"hcp_terraform_governance_hyok_configuration_count",
		"hcp_terraform_governance_hyok_key_version_count",
		"hcp_terraform_governance_hyok_workspaces_secured_count",
		// state
		"hcp_terraform_state_serial",
		// #44 subscription
		"hcp_terraform_subscription_ceiling",
		"hcp_terraform_subscription_feature_enabled",
		"hcp_terraform_subscription_status",
		"hcp_terraform_subscription_expiry_remaining_seconds",
		// #45 vcs
		"hcp_terraform_vcs_event_count",
		"hcp_terraform_oauth_client_count",
		"hcp_terraform_oauth_client_affected_workspaces_count",
		"hcp_terraform_github_app_installation_count",
	}

	httpClient := &http.Client{Timeout: 2 * time.Second}
	var lastFams map[string]*dto.MetricFamily
	var missing []string

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		fams, err := scrapePromFamilies(httpClient, "http://"+promAddr+"/metrics")
		if err == nil {
			lastFams = fams
			missing = nil
			for _, fam := range optInFamilies {
				if !hasFamilyForOrg(fams, fam, "org-full-01") {
					missing = append(missing, fam)
				}
			}
			if !hasFamilyForOrg(fams, "hcp_terraform_workspace_count", "org-min-02") {
				missing = append(missing, "org-min-02:hcp_terraform_workspace_count")
			}
			if !hasFamilyForOrg(fams, "hcp_terraform_run_completed_total", "org-min-02") {
				missing = append(missing, "org-min-02:hcp_terraform_run_completed_total")
			}
			if len(missing) == 0 {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}

	if len(missing) > 0 {
		t.Fatalf("compiled binary did not emit all expected opt-in families within timeout; missing=%v\nstdout:\n%s\nstderr:\n%s",
			missing, stdout.String(), stderr.String())
	}

	// Verify both organization and agent token types were emitted for org-full-01.
	for _, tokType := range []string{"organization", "agent"} {
		if !hasLabelValue(lastFams["hcp_terraform_typed_token_count"], "org-full-01", "token_type", tokType) {
			t.Errorf("expected hcp_terraform_typed_token_count with token_type=%q for org-full-01", tokType)
		}
	}

	// Verify telemetry.CollectorNames includes all optional collectors cleanly on collection status.
	for _, colName := range []string{"subscription", "vcs", "policy", "cost", "run_details", "stacks", "registry", "governance", "state", "tokens"} {
		if !hasLabelValue(lastFams["hcp2otel_collection_status"], "org-full-01", "io_m7kni_exporter_collector_name", colName) {
			t.Errorf("expected hcp2otel_collection_status with collector=%q for org-full-01", colName)
		}
	}

	// Verify strict per-org isolation on /metrics: org-min-02 must NOT emit any opt-in metric family.
	for _, fam := range optInFamilies {
		if hasFamilyForOrg(lastFams, fam, "org-min-02") {
			t.Errorf("per-org isolation violated: org-min-02 emitted opt-in metric family %q", fam)
		}
	}

	// Verify strict per-org isolation on HTTP requests: org-min-02 must NEVER hit opt-in endpoints.
	forbiddenSubstringsForMin := []string{
		"/policy-sets", "/policy-checks", "/tf-policy-evaluations", "/task-stages", "/task-results",
		"/cost-estimates/", "/plans/", "/applies/", "/configuration-versions/",
		"/teams", "/team-tokens", "/organization-memberships", "/tasks", "/token-ttl-policies", "/authentication-token", "/authentication-tokens",
		"/stacks", "/registry-modules", "/registry-providers",
		"/run-triggers", "/varsets", "/recoverable-items", "/workspace-transfers", "/hyok-configurations",
		"/current-state-version", "/feature-sets", "/subscriptions/",
		"/vcs-events", "/oauth-clients", "/github-app-installations",
	}
	reqMu.Lock()
	minPaths := slices.Clone(requestsByToken[tokMin])
	reqMu.Unlock()
	if len(minPaths) == 0 {
		t.Fatalf("expected core HTTP requests from org-minimal, got none")
	}
	for _, path := range minPaths {
		for _, bad := range forbiddenSubstringsForMin {
			if strings.Contains(path, bad) {
				t.Errorf("per-org isolation violated: org-minimal requested opt-in route %q (matched %q)", path, bad)
			}
		}
	}
}

func locateRepoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod from %s", wd)
		}
		dir = parent
	}
}

func reserveE2ELoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback addr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func scrapePromFamilies(client *http.Client, url string) (map[string]*dto.MetricFamily, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	return parser.TextToMetricFamilies(bytes.NewReader(body))
}

func hasFamilyForOrg(fams map[string]*dto.MetricFamily, family, orgID string) bool {
	mf, ok := fams[family]
	if !ok || mf == nil {
		return false
	}
	for _, m := range mf.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "hcp_organization_id" && lp.GetValue() == orgID {
				return true
			}
		}
	}
	return false
}

func hasLabelValue(mf *dto.MetricFamily, orgID, labelName, labelVal string) bool {
	if mf == nil {
		return false
	}
	for _, m := range mf.GetMetric() {
		var orgMatch, labelMatch bool
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "hcp_organization_id" && lp.GetValue() == orgID {
				orgMatch = true
			}
			if lp.GetName() == labelName && lp.GetValue() == labelVal {
				labelMatch = true
			}
		}
		if orgMatch && labelMatch {
			return true
		}
	}
	return false
}
