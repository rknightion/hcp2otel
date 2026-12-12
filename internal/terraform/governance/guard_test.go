package governance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

func TestCollectorSafeDispatchBlocksUnsafeEndpointsBeforeHTTP(t *testing.T) {
	var hits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/vnd.api+json")
		_, _ = w.Write([]byte(`{"data":[]}`))
	}))
	defer ts.Close()

	store, err := snapshot.NewStore()
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	coll, err := NewCollector(Config{Writer: store})
	if err != nil {
		t.Fatalf("NewCollector: %v", err)
	}

	client, err := transport.NewClient(transport.ClientConfig{
		Origin: ts.URL,
		Token:  config.NewSecret("synth-guard-token"),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	blockedCases := []struct {
		name  string
		path  string
		query url.Values
	}{
		{"workspace vars", "/api/v2/workspaces/ws-1/vars", nil},
		{"workspace all-vars", "/api/v2/workspaces/ws-1/all-vars", nil},
		{"varset relationship vars", "/api/v2/varsets/varset-1/relationships/vars", nil},
		{"workspace varset vars", "/api/v2/workspaces/ws-1/varsets/varset-1/relationships/vars", nil},
		{"single var", "/api/v2/vars/var-1", nil},
		{"varsets include vars", "/api/v2/organizations/example-org/varsets", url.Values{"include": {"vars"}}},
		{"workspaces include vars", "/api/v2/organizations/example-org/workspaces", url.Values{"include": {"vars"}}},
		{"workspaces include variables", "/api/v2/organizations/example-org/workspaces", url.Values{"include": {"variables"}}},
		{"workspace notification-configurations", "/api/v2/workspaces/ws-1/notification-configurations", nil},
		{"project notification-configurations", "/api/v2/projects/prj-1/notification-configurations", nil},
		{"team notification-configurations", "/api/v2/teams/team-1/notification-configurations", nil},
		{"single notification-configuration", "/api/v2/notification-configurations/nc-1", nil},
		{"oauth-tokens", "/api/v2/organizations/example-org/oauth-tokens", nil},
		{"ssh-keys", "/api/v2/organizations/example-org/ssh-keys", nil},
		{"configuration-version metadata", "/api/v2/configuration-versions/cv-1", nil},
		{"configuration-version download", "/api/v2/configuration-versions/cv-1/download", nil},
		{"state-version outputs", "/api/v2/state-versions/sv-1/outputs", nil},
		{"workspace current-state-version outputs", "/api/v2/workspaces/ws-1/current-state-version-outputs", nil},
		{"plan json-output", "/api/v2/plans/plan-1/json-output", nil},
		{"apply errored-state", "/api/v2/applies/apply-1/errored-state", nil},
		{"workspaces include outputs", "/api/v2/organizations/example-org/workspaces", url.Values{"include": {"outputs"}}},
		{"workspaces include ingress_attributes", "/api/v2/organizations/example-org/workspaces", url.Values{"include": {"ingress_attributes"}}},
		{"encoded slash smuggling to vars", "/api/v2/workspaces/ws-1%2Fvars/run-triggers", nil},
		{"dot-dot traversal", "/api/v2/organizations/example-org/../other/varsets", nil},
		{"hyok encrypted data keys", "/api/v2/hyok-encrypted-data-keys/dek-1", nil},
		{"oidc configurations", "/api/v2/oidc-configurations/oidc-1", nil},
		{"single hyok configuration", "/api/v2/hyok-configurations/hc-1", nil},
		{"single hyok key version", "/api/v2/hyok-customer-key-versions/hkcv-1", nil},
		{"single workspace transfer", "/api/v2/workspace-transfers/wt-1", nil},
		{"recoverable-items include", "/api/v2/organizations/example-org/recoverable-items", url.Values{"include": {"project"}}},
		{"workspace-transfers include", "/api/v2/workspace-transfers", url.Values{"include": {"source-organization"}}},
		{"hyok-configurations include", "/api/v2/organizations/example-org/hyok-configurations", url.Values{"include": {"oidc-configuration"}}},
	}

	ctx := context.Background()
	for _, tc := range blockedCases {
		t.Run("iterate/"+tc.name, func(t *testing.T) {
			var opts []transport.RequestOption
			if len(tc.query) > 0 {
				opts = append(opts, transport.WithQuery(tc.query))
			}
			err := coll.safeIterate(ctx, client, tc.path, tc.query, func(*transport.JSONAPIPage) error {
				return nil
			}, opts...)
			if !errors.Is(err, ErrUnsafeEndpoint) {
				t.Fatalf("safeIterate(%s) err = %v, want ErrUnsafeEndpoint", tc.path, err)
			}
			if !transport.IsMalformed(err) {
				t.Fatalf("safeIterate(%s) err class = %q, want ClassMalformed", tc.path, transport.ErrorClassOf(err))
			}
		})

		t.Run("resource/"+tc.name, func(t *testing.T) {
			var opts []transport.RequestOption
			if len(tc.query) > 0 {
				opts = append(opts, transport.WithQuery(tc.query))
			}
			_, err := coll.safeGetResource(ctx, client, tc.path, tc.query, opts...)
			if !errors.Is(err, ErrUnsafeEndpoint) {
				t.Fatalf("safeGetResource(%s) err = %v, want ErrUnsafeEndpoint", tc.path, err)
			}
			if !transport.IsMalformed(err) {
				t.Fatalf("safeGetResource(%s) err class = %q, want ClassMalformed", tc.path, transport.ErrorClassOf(err))
			}
		})
	}

	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests for rejected endpoints, got %d", hits.Load())
	}

	allowedPlaceholderCases := []struct {
		name string
		path string
	}{
		{"org named vars", "/api/v2/organizations/vars"},
		{"org named vars workspaces", "/api/v2/organizations/vars/workspaces"},
		{"org named vars varsets", "/api/v2/organizations/vars/varsets"},
		{"org named outputs workspaces", "/api/v2/organizations/outputs/workspaces"},
		{"org named outputs varsets", "/api/v2/organizations/outputs/varsets"},
		{"org named vars recoverable-items", "/api/v2/organizations/vars/recoverable-items"},
		{"org named vars hyok-configurations", "/api/v2/organizations/vars/hyok-configurations"},
		{"workspace transfers list", "/api/v2/workspace-transfers"},
		{"hyok key versions list", "/api/v2/hyok-configurations/hc-1/hyok-customer-key-versions"},
	}
	for _, tc := range allowedPlaceholderCases {
		t.Run("allowed/"+tc.name, func(t *testing.T) {
			if err := ValidateSafeEndpoint(tc.path, nil); err != nil {
				t.Fatalf("ValidateSafeEndpoint(%q) unexpectedly rejected valid org placeholder: %v", tc.path, err)
			}
		})
	}
}
