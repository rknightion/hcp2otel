package fixture_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func TestAPISurfaceClassificationMatchesCatalogue(t *testing.T) {
	cat, err := fixture.LoadCatalogue()
	if err != nil {
		t.Fatalf("LoadCatalogue: %v", err)
	}
	sc, err := fixture.LoadSurfaceClassification()
	if err != nil {
		t.Fatalf("LoadSurfaceClassification: %v", err)
	}
	if err := fixture.ValidateClassification(cat, sc); err != nil {
		t.Fatalf("ValidateClassification: %v", err)
	}
	if sc.TotalSpecGETOperations != 248 || sc.TotalDocumentedGaps != 3 || sc.TotalOperations != 251 {
		t.Fatalf("unexpected totals: spec=%d gaps=%d total=%d",
			sc.TotalSpecGETOperations, sc.TotalDocumentedGaps, sc.TotalOperations)
	}

	byPath := make(map[string]fixture.OperationClassification, len(sc.Operations))
	byTag := make(map[string][]fixture.OperationClassification)
	for _, op := range sc.Operations {
		byPath[op.Method+" "+op.Path] = op
		byTag[op.Tag] = append(byTag[op.Tag], op)
	}

	requiredTags := []string{
		"queries",
		"change-requests",
		"feature-sets",
		"subscriptions",
		"developer-portal",
		"registry",
		"teams",
		"team-access",
		"team-projects",
		"admin-saml-settings",
		"saml-idp-certificates",
		"ip-allowlists",
		"oauth-clients",
		"oauth-tokens",
		"authentication-tokens",
		"token-ttl-policies",
		"recoverable-items",
		"state-versions",
		"state-version-outputs",
		"workspace-transfers",
		"audit-trails",
		"explorer",
		"native-metrics",
		"webhooks",
	}
	for _, tag := range requiredTags {
		if len(byTag[tag]) == 0 {
			t.Errorf("expected operations for tag %q in surface classification", tag)
		}
	}

	mustExclude := []string{
		"GET /email-recipient-statuses/unsubscribe",
		"GET /applies/{id}/errored-state",
		"GET /workspaces/{workspace_id}/vars",
		"GET /workspaces/{workspace_id}/all-vars",
		"GET /workspaces/{workspace_id}/current-state-version-outputs",
		"GET /state-versions/{state_version_id}/outputs",
		"GET /plans/{id}/json-output",
		"GET /plans/{id}/json-output-redacted",
		"GET /assessment-results/{id}/log-output",
		"GET /assessment-results/{id}/sanitized-plan",
		"GET /policy-checks/{id}/output",
		"GET /admin/saml-settings",
		"GET /organizations/{organization_name}/ssh-keys",
		"GET /organizations/{organization_name}/oauth-tokens",
		"GET /organizations/{organization_name}/relationships/data-retention-policy",
		"GET /workspaces/{workspace_id}/relationships/data-retention-policy",
	}
	for _, key := range mustExclude {
		op, ok := byPath[key]
		if !ok {
			t.Errorf("missing required sensitive/admin operation %q", key)
			continue
		}
		if op.Collector != fixture.CollectorExcluded {
			t.Errorf("%s collector = %q, want excluded", key, op.Collector)
		}
		if strings.TrimSpace(op.ExclusionReason) == "" {
			t.Errorf("%s missing exclusion_reason", key)
		}
	}

	forbiddenAllowlisted := []string{
		"token", "secret", "password", "private-key", "ssh-key", "hmac-key",
		"value", "state", "json-state", "json-state-outputs", "encrypted-dek",
		"email", "ip-address", "log-read-url", "hosted-state-download-url",
		"tags", "tag-names", "description", "policy-set-description",
		"reason", "title", "message", "comment", "body", "subject",
	}
	for _, op := range sc.Operations {
		for _, field := range op.SafeFields.Allowlisted {
			if slices.Contains(forbiddenAllowlisted, field) ||
				strings.HasSuffix(field, "-description") ||
				strings.HasSuffix(field, "-desc") ||
				strings.HasSuffix(field, "-url") {
				t.Errorf("%s %s allowlisted forbidden sensitive field %q", op.Method, op.Path, field)
			}
		}
	}

	// Verify reference/api-surface.md exists and is linked from reference/reads.md.
	apiSurfacePath := filepath.Join("..", "..", "..", "reference", "api-surface.md")
	apiSurfaceBytes, err := os.ReadFile(apiSurfacePath)
	if err != nil {
		t.Fatalf("read %s: %v", apiSurfacePath, err)
	}
	if !strings.Contains(string(apiSurfaceBytes), fixture.PinnedOpenAPIRevision) {
		t.Errorf("reference/api-surface.md missing OpenAPI revision %q", fixture.PinnedOpenAPIRevision)
	}
	readsPath := filepath.Join("..", "..", "..", "reference", "reads.md")
	readsBytes, err := os.ReadFile(readsPath)
	if err != nil {
		t.Fatalf("read %s: %v", readsPath, err)
	}
	if !strings.Contains(string(readsBytes), "api-surface.md") {
		t.Errorf("reference/reads.md must link to api-surface.md")
	}
}

func TestValidateClassificationRejectsViolations(t *testing.T) {
	cat, err := fixture.LoadCatalogue()
	if err != nil {
		t.Fatalf("LoadCatalogue: %v", err)
	}
	base, err := fixture.LoadSurfaceClassification()
	if err != nil {
		t.Fatalf("LoadSurfaceClassification: %v", err)
	}

	cloneSC := func() *fixture.SurfaceClassification {
		cp := *base
		cp.Operations = slices.Clone(base.Operations)
		return &cp
	}

	t.Run("missing GET operation", func(t *testing.T) {
		sc := cloneSC()
		sc.Operations = sc.Operations[:len(sc.Operations)-1]
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for missing operation")
		}
	})

	t.Run("invalid enum", func(t *testing.T) {
		sc := cloneSC()
		sc.Operations[0].CloudAvailability = "bogus_cloud"
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for invalid cloud_availability enum")
		}
	})

	t.Run("missing exclusion reason on excluded entry", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorExcluded
		})
		if idx < 0 {
			t.Fatal("expected at least one excluded operation")
		}
		sc.Operations[idx].ExclusionReason = "   "
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for blank exclusion_reason on excluded entry")
		}
	})

	t.Run("missing exclusion reason on deferred_candidate", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorDeferredCandidate
		})
		if idx < 0 {
			t.Fatal("expected at least one deferred_candidate operation")
		}
		sc.Operations[idx].ExclusionReason = ""
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for empty exclusion_reason on deferred_candidate")
		}
	})

	t.Run("outbound non-GET write route rejected", func(t *testing.T) {
		sc := cloneSC()
		sc.Operations[0].Method = "POST"
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for non-GET outbound route")
		}
	})

	t.Run("sensitive payload assigned to active collector rejected", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorInventory
		})
		if idx < 0 {
			t.Fatal("expected at least one inventory operation")
		}
		sc.Operations[idx].SafeFields.Sensitivity = fixture.SensitivitySensitivePayload
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for active collector consuming sensitive_payload")
		}
	})

	t.Run("tfe_only assigned to active collector rejected", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorInventory
		})
		if idx < 0 {
			t.Fatal("expected at least one inventory operation")
		}
		sc.Operations[idx].CloudAvailability = fixture.CloudTFEOnly
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for active collector consuming tfe_only surface")
		}
	})

	t.Run("tags in allowlisted rejected", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorInventory
		})
		if idx < 0 {
			t.Fatal("expected at least one inventory operation")
		}
		sc.Operations[idx].SafeFields.Allowlisted = append(slices.Clone(sc.Operations[idx].SafeFields.Allowlisted), "tags")
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for arbitrary tags in allowlisted")
		}
	})

	t.Run("description field in allowlisted rejected", func(t *testing.T) {
		sc := cloneSC()
		idx := slices.IndexFunc(sc.Operations, func(o fixture.OperationClassification) bool {
			return o.Collector == fixture.CollectorInventory
		})
		if idx < 0 {
			t.Fatal("expected at least one inventory operation")
		}
		sc.Operations[idx].SafeFields.Allowlisted = append(slices.Clone(sc.Operations[idx].SafeFields.Allowlisted), "policy-set-description")
		if err := fixture.ValidateClassification(cat, sc); err == nil {
			t.Fatal("expected error for description field in allowlisted")
		}
	})
}

func TestNativeMetricsAllowlistMatchesFixture(t *testing.T) {
	sc, err := fixture.LoadSurfaceClassification()
	if err != nil {
		t.Fatalf("LoadSurfaceClassification: %v", err)
	}

	rawMetrics, err := os.ReadFile(filepath.Join("testdata", "metrics", "native_metrics.txt"))
	if err != nil {
		t.Fatalf("read native_metrics.txt: %v", err)
	}
	fixtureFamilies := make(map[string]bool)
	for _, line := range strings.Split(string(rawMetrics), "\n") {
		if strings.HasPrefix(line, "# TYPE ") {
			fields := strings.Fields(line)
			if len(fields) >= 3 {
				fixtureFamilies[fields[2]] = true
			}
		}
	}
	if len(fixtureFamilies) == 0 {
		t.Fatal("no metric families parsed from native_metrics.txt")
	}

	var nativeOp *fixture.OperationClassification
	for i := range sc.Operations {
		if sc.Operations[i].Path == "/telemetry/hcpt/{organization_id}/metrics" {
			nativeOp = &sc.Operations[i]
			break
		}
	}
	if nativeOp == nil {
		t.Fatal("native-metrics operation missing from classification")
	}

	allowSet := make(map[string]bool, len(nativeOp.SafeFields.Allowlisted))
	for _, metric := range nativeOp.SafeFields.Allowlisted {
		allowSet[metric] = true
		if !fixtureFamilies[metric] {
			t.Errorf("allowlisted native metric %q absent from testdata/metrics/native_metrics.txt", metric)
		}
	}
	for fam := range fixtureFamilies {
		if !allowSet[fam] {
			t.Errorf("fixture native metric family %q missing from native-metrics allowlisted fields", fam)
		}
	}
}

func TestExplorerAllowlistMatchesFixture(t *testing.T) {
	sc, err := fixture.LoadSurfaceClassification()
	if err != nil {
		t.Fatalf("LoadSurfaceClassification: %v", err)
	}

	rawExplorer, err := os.ReadFile(filepath.Join("testdata", "explorer", "workspaces.json"))
	if err != nil {
		t.Fatalf("read explorer/workspaces.json: %v", err)
	}
	var records []fixture.Resource
	if err := json.Unmarshal(rawExplorer, &records); err != nil {
		t.Fatalf("unmarshal explorer/workspaces.json: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("no records in explorer/workspaces.json")
	}

	fixtureFields := map[string]bool{"id": true}
	for _, rec := range records {
		for k := range rec.Attributes {
			fixtureFields[k] = true
		}
		for k := range rec.Relationships {
			fixtureFields["rel:"+k] = true
		}
	}

	var explorerOp *fixture.OperationClassification
	for i := range sc.Operations {
		if sc.Operations[i].Path == "/organizations/{organization_name}/explorer" {
			explorerOp = &sc.Operations[i]
			break
		}
	}
	if explorerOp == nil {
		t.Fatal("explorer operation missing from classification")
	}

	seen := make(map[string]bool)
	for _, f := range explorerOp.SafeFields.Allowlisted {
		seen[f] = true
		if !fixtureFields[f] {
			t.Errorf("allowlisted explorer field %q absent from testdata/explorer/workspaces.json", f)
		}
	}
	for _, f := range explorerOp.SafeFields.ExcludedSensitive {
		seen[f] = true
		if !fixtureFields[f] {
			t.Errorf("excluded explorer field %q absent from testdata/explorer/workspaces.json", f)
		}
	}
	for f := range fixtureFields {
		if !seen[f] {
			t.Errorf("fixture explorer field %q unaccounted for in explorer safe_fields", f)
		}
	}
	if !slices.Contains(explorerOp.SafeFields.Allowlisted, "all-checks-succeeded") {
		t.Errorf("explorer allowlist must include all-checks-succeeded to validate drift results")
	}
}
