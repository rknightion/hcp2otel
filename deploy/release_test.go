package deploy_test

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"
)

type releasePleaseConfig struct {
	ReleaseType            string                          `json:"release-type"`
	IncludeVInTag          bool                            `json:"include-v-in-tag"`
	IncludeComponentInTag  bool                            `json:"include-component-in-tag"`
	Packages               map[string]releasePleasePackage `json:"packages"`
	ChangelogSectionsCount int                             `json:"-"`
	RawChangelogSections   []map[string]any                `json:"changelog-sections"`
}

type releasePleasePackage struct {
	PackageName       string                   `json:"package-name"`
	ChangelogPath     string                   `json:"changelog-path"`
	BumpMinorPreMajor bool                     `json:"bump-minor-pre-major"`
	InitialVersion    string                   `json:"initial-version"`
	ExtraFiles        []releasePleaseExtraFile `json:"extra-files"`
}

type releasePleaseExtraFile struct {
	Type     string `json:"type"`
	Path     string `json:"path"`
	JSONPath string `json:"jsonpath"`
}

type goreleaserConfig struct {
	Version     int    `yaml:"version"`
	ProjectName string `yaml:"project_name"`
	Dist        string `yaml:"dist,omitempty"`
	Builds      []struct {
		ID      string   `yaml:"id"`
		Main    string   `yaml:"main"`
		Binary  string   `yaml:"binary"`
		Env     []string `yaml:"env"`
		Flags   []string `yaml:"flags"`
		LDFlags []string `yaml:"ldflags"`
		GOOS    []string `yaml:"goos"`
		GOArch  []string `yaml:"goarch"`
	} `yaml:"builds"`
	Archives []struct {
		ID           string   `yaml:"id"`
		Formats      []string `yaml:"formats"`
		NameTemplate string   `yaml:"name_template"`
		Files        []any    `yaml:"files"`
	} `yaml:"archives"`
	Checksum struct {
		NameTemplate string `yaml:"name_template"`
		Algorithm    string `yaml:"algorithm"`
	} `yaml:"checksum"`
	SBOMs []struct {
		ID        string   `yaml:"id"`
		Artifacts string   `yaml:"artifacts"`
		Cmd       string   `yaml:"cmd"`
		Documents []string `yaml:"documents"`
		Args      []string `yaml:"args"`
	} `yaml:"sboms"`
	Signs []struct {
		ID        string   `yaml:"id"`
		Cmd       string   `yaml:"cmd"`
		Signature string   `yaml:"signature"`
		Artifacts string   `yaml:"artifacts"`
		Args      []string `yaml:"args"`
	} `yaml:"signs"`
}

func loadManifestVersion(t *testing.T, root string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, ".release-please-manifest.json"))
	if err != nil {
		t.Fatalf("read .release-please-manifest.json: %v", err)
	}
	var manifest map[string]string
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("parse .release-please-manifest.json: %v", err)
	}
	ver := strings.TrimSpace(manifest["."])
	if !regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`).MatchString(ver) {
		t.Fatalf(".release-please-manifest.json root version = %q, want valid semver", ver)
	}
	return ver
}

func TestReleaseVersionConsistency(t *testing.T) {
	root := repoRoot(t)
	manifestVersion := loadManifestVersion(t, root)

	rawCfg, err := os.ReadFile(filepath.Join(root, "release-please-config.json"))
	if err != nil {
		t.Fatalf("read release-please-config.json: %v", err)
	}
	var rpCfg releasePleaseConfig
	if err := json.Unmarshal(rawCfg, &rpCfg); err != nil {
		t.Fatalf("parse release-please-config.json: %v", err)
	}
	if rpCfg.ReleaseType != "go" {
		t.Errorf("release-please-config.json release-type = %q, want go", rpCfg.ReleaseType)
	}
	if !rpCfg.IncludeVInTag {
		t.Errorf("release-please-config.json include-v-in-tag must be true")
	}
	if rpCfg.IncludeComponentInTag {
		t.Errorf("release-please-config.json include-component-in-tag must be false")
	}
	pkg, ok := rpCfg.Packages["."]
	if !ok {
		t.Fatalf("release-please-config.json missing root package '.'")
	}
	if pkg.PackageName != "hcp2otel" {
		t.Errorf("packages['.'].package-name = %q, want hcp2otel", pkg.PackageName)
	}

	var hasChartVersion, hasChartAppVersion bool
	for _, ef := range pkg.ExtraFiles {
		if ef.Path != "charts/hcp2otel/Chart.yaml" {
			continue
		}
		if ef.Type == "generic" {
			hasChartVersion = true
			hasChartAppVersion = true
			continue
		}
		if ef.Type == "yaml" && ef.JSONPath == "$.version" {
			hasChartVersion = true
		}
		if ef.Type == "yaml" && ef.JSONPath == "$.appVersion" {
			hasChartAppVersion = true
		}
	}
	if !hasChartVersion || !hasChartAppVersion {
		t.Errorf("release-please-config.json extra-files must synchronize charts/hcp2otel/Chart.yaml version (%v) and appVersion (%v)",
			hasChartVersion, hasChartAppVersion)
	}

	rawChart, err := os.ReadFile(filepath.Join(root, "charts", "hcp2otel", "Chart.yaml"))
	if err != nil {
		t.Fatalf("read Chart.yaml: %v", err)
	}
	var chartMeta chartMetadata
	if err := yaml.Unmarshal(rawChart, &chartMeta); err != nil {
		t.Fatalf("parse Chart.yaml: %v", err)
	}
	if chartMeta.Version != manifestVersion {
		t.Errorf("Chart.yaml version = %q, want manifest version %q", chartMeta.Version, manifestVersion)
	}
	if chartMeta.AppVersion != manifestVersion {
		t.Errorf("Chart.yaml appVersion = %q, want manifest version %q", chartMeta.AppVersion, manifestVersion)
	}

	docPath := filepath.Join(root, "docs", "release.md")
	docRaw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read docs/release.md: %v", err)
	}
	docText := string(docRaw)
	processRaw, err := os.ReadFile(filepath.Join(root, "RELEASING.md"))
	if err != nil {
		t.Fatalf("read RELEASING.md: %v", err)
	}
	processText := string(processRaw)
	for _, needle := range []string{
		"gh workflow run release.yml",
		"GITHUB_TOKEN",
		"goreleaser check",
	} {
		if !strings.Contains(processText, needle) {
			t.Errorf("RELEASING.md missing release process reference %q", needle)
		}
	}
	for _, needle := range []string{
		"cosign",
		"gh attestation verify",
		"sha256sum -c",
		"GoReleaser",
		"helm package",
		`^https://github\.com/rknightion/\.github/\.github/workflows/binaries\.yml@[0-9a-f]{40}$`,
		`^https://github\.com/rknightion/\.github/\.github/workflows/container-publish\.yml@[0-9a-f]{40}$`,
		"--certificate-github-workflow-repository",
		"rknightion/hcp2otel",
	} {
		if !strings.Contains(docText, needle) {
			t.Errorf("docs/release.md missing verification/tooling reference %q", needle)
		}
	}
	if strings.Contains(docText, "rknightion/hcp2otel/.github/workflows/release.yml") {
		t.Errorf("docs/release.md must verify signatures against the pinned reusable workflow identity, not release.yml")
	}
}

func TestReleaseGoReleaserConfigAndSnapshot(t *testing.T) {
	root := repoRoot(t)
	cfgPath := filepath.Join(root, ".goreleaser.yaml")
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read .goreleaser.yaml: %v", err)
	}

	var cfg goreleaserConfig
	if err := yaml.Unmarshal(rawCfg, &cfg); err != nil {
		t.Fatalf("parse .goreleaser.yaml: %v", err)
	}
	if cfg.Version != 2 {
		t.Errorf(".goreleaser.yaml version = %d, want 2", cfg.Version)
	}
	if cfg.ProjectName != "hcp2otel" {
		t.Errorf(".goreleaser.yaml project_name = %q, want hcp2otel", cfg.ProjectName)
	}
	if len(cfg.Builds) != 1 {
		t.Fatalf(".goreleaser.yaml builds count = %d, want 1", len(cfg.Builds))
	}
	b := cfg.Builds[0]
	if b.Main != "./cmd/hcp2otel" || b.Binary != "hcp2otel" {
		t.Errorf("build main/binary = (%q, %q), want (./cmd/hcp2otel, hcp2otel)", b.Main, b.Binary)
	}
	if !slices.Contains(b.Env, "CGO_ENABLED=0") {
		t.Errorf("build env %v must contain CGO_ENABLED=0", b.Env)
	}
	for _, wantFlag := range []string{"-trimpath", "-buildvcs=false"} {
		if !slices.Contains(b.Flags, wantFlag) {
			t.Errorf("build flags %v missing %q", b.Flags, wantFlag)
		}
	}
	joinedLDFlags := strings.Join(b.LDFlags, " ")
	for _, wantLD := range []string{"-s", "-w", "main.version=", "main.commit=", "main.date="} {
		if !strings.Contains(joinedLDFlags, wantLD) {
			t.Errorf("build ldflags %q missing %q", joinedLDFlags, wantLD)
		}
	}
	if !slices.Contains(b.GOOS, "linux") {
		t.Errorf("build goos %v must include linux", b.GOOS)
	}
	for _, arch := range []string{"amd64", "arm64"} {
		if !slices.Contains(b.GOArch, arch) {
			t.Errorf("build goarch %v must include %s", b.GOArch, arch)
		}
	}

	if len(cfg.Archives) == 0 || !slices.Contains(cfg.Archives[0].Formats, "tar.gz") {
		t.Errorf(".goreleaser.yaml must configure tar.gz archives")
	}
	if cfg.Checksum.Algorithm != "sha256" || !strings.Contains(cfg.Checksum.NameTemplate, "SHA256SUMS") {
		t.Errorf(".goreleaser.yaml checksum = %+v, want sha256 SHA256SUMS", cfg.Checksum)
	}

	var hasSPDX, hasCDX bool
	for _, s := range cfg.SBOMs {
		joined := strings.Join(s.Args, " ") + " " + strings.Join(s.Documents, " ")
		if s.Cmd != "" && s.Cmd != "syft" {
			t.Errorf("sbom %q cmd = %q, want syft", s.ID, s.Cmd)
		}
		if strings.Contains(joined, "spdx") {
			hasSPDX = true
		}
		if strings.Contains(joined, "cyclonedx") || strings.Contains(joined, "cdx") {
			hasCDX = true
		}
	}
	if !hasSPDX || !hasCDX {
		t.Errorf(".goreleaser.yaml sboms must configure both SPDX (%v) and CycloneDX (%v)", hasSPDX, hasCDX)
	}

	var hasCosign bool
	for _, sg := range cfg.Signs {
		if sg.Cmd == "cosign" && strings.Contains(strings.Join(sg.Args, " "), "sign-blob") {
			hasCosign = true
		}
	}
	if !hasCosign {
		t.Errorf(".goreleaser.yaml signs must configure cosign sign-blob")
	}

	goreleaserBin, err := exec.LookPath("goreleaser")
	if err != nil {
		if os.Getenv("REQUIRE_GORELEASER") == "1" {
			t.Fatalf("goreleaser CLI required for goreleaser-snapshot: %v", err)
		}
		t.Skip("goreleaser not installed on PATH; skipping snapshot execution")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	chkCmd := exec.CommandContext(ctx, goreleaserBin, "check")
	chkCmd.Dir = root
	chkCmd.Stdin = strings.NewReader("")
	if out, err := chkCmd.CombinedOutput(); err != nil {
		t.Fatalf("goreleaser check failed: %v\n%s", err, string(out))
	}

	// Run snapshot into a temporary dist directory so repo working tree stays untouched.
	tempDir := t.TempDir()
	tempDist := filepath.Join(tempDir, "dist")
	var rawMap map[string]any
	if err := yaml.Unmarshal(rawCfg, &rawMap); err != nil {
		t.Fatalf("unmarshal .goreleaser.yaml map: %v", err)
	}
	rawMap["dist"] = tempDist
	tempCfgBytes, err := yaml.Marshal(rawMap)
	if err != nil {
		t.Fatalf("marshal temp goreleaser config: %v", err)
	}
	tempCfgPath := filepath.Join(tempDir, ".goreleaser.yaml")
	if err := os.WriteFile(tempCfgPath, tempCfgBytes, 0o600); err != nil {
		t.Fatalf("write temp goreleaser config: %v", err)
	}

	skipParts := []string{"sign", "publish", "announce"}
	_, syftErr := exec.LookPath("syft")
	if syftErr != nil {
		skipParts = append(skipParts, "sbom")
		t.Log("syft not on PATH; running GoReleaser snapshot with --skip=" + strings.Join(skipParts, ","))
	}

	relCtx, relCancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer relCancel()
	relCmd := exec.CommandContext(relCtx, goreleaserBin, "release",
		"--config", tempCfgPath,
		"--snapshot",
		"--clean",
		"--skip="+strings.Join(skipParts, ","),
	)
	relCmd.Dir = root
	relCmd.Stdin = strings.NewReader("")
	if out, err := relCmd.CombinedOutput(); err != nil {
		t.Fatalf("goreleaser snapshot failed: %v\n%s", err, string(out))
	}

	archives, err := filepath.Glob(filepath.Join(tempDist, "hcp2otel_*_linux_*.tar.gz"))
	if err != nil {
		t.Fatalf("glob archives: %v", err)
	}
	if len(archives) != 2 {
		t.Fatalf("expected 2 Linux tar.gz archives in %s, got %v", tempDist, archives)
	}
	for _, arc := range archives {
		entries := readTarGzEntries(t, arc)
		for _, want := range []string{
			"hcp2otel", "LICENSE", "README.md", "docs/release.md",
			"deploy/grafana/dashboards/hcp2otel.json",
			"deploy/grafana/provisioning/dashboards/dashboards.yaml",
			"deploy/grafana/provisioning/datasources/datasources.yaml",
			"deploy/alerts/hcp2otel-rules.yaml",
		} {
			if _, ok := entries[want]; !ok {
				t.Errorf("archive %s missing expected entry %q", filepath.Base(arc), want)
			}
		}
	}

	sumFiles, err := filepath.Glob(filepath.Join(tempDist, "*_SHA256SUMS"))
	if err != nil || len(sumFiles) != 1 {
		t.Fatalf("expected 1 SHA256SUMS file in %s, got %v (err=%v)", tempDist, sumFiles, err)
	}
	verifyChecksumsFile(t, tempDist, sumFiles[0])

	if syftErr == nil {
		spdxFiles, _ := filepath.Glob(filepath.Join(tempDist, "*.spdx.json"))
		cdxFiles, _ := filepath.Glob(filepath.Join(tempDist, "*.cdx.json"))
		if len(spdxFiles) != 2 || len(cdxFiles) != 2 {
			t.Errorf("expected 2 SPDX and 2 CycloneDX SBOMs, got spdx=%v cdx=%v", spdxFiles, cdxFiles)
		}
	}
}

func TestReleaseHelmPackage(t *testing.T) {
	helmBin := requireHelm(t)
	root := repoRoot(t)
	cdir := chartDir(t)
	wantVersion := loadManifestVersion(t, root)

	outDir := t.TempDir()
	out, err := runHelm(t, helmBin, "package", cdir, "-d", outDir)
	if err != nil {
		t.Fatalf("helm package failed: %v\n%s", err, out)
	}

	tgzPath := filepath.Join(outDir, "hcp2otel-"+wantVersion+".tgz")
	if _, err := os.Stat(tgzPath); err != nil {
		t.Fatalf("expected packaged chart %s: %v", tgzPath, err)
	}

	entries := readTarGzEntries(t, tgzPath)
	required := []string{
		"hcp2otel/Chart.yaml",
		"hcp2otel/values.yaml",
		"hcp2otel/values.schema.json",
		"hcp2otel/templates/deployment.yaml",
		"hcp2otel/templates/configmap.yaml",
		"hcp2otel/templates/pvc.yaml",
		"hcp2otel/templates/service.yaml",
		"hcp2otel/templates/serviceaccount.yaml",
	}
	for _, req := range required {
		if _, ok := entries[req]; !ok {
			t.Errorf("packaged chart missing %q", req)
		}
	}

	var meta chartMetadata
	if err := yaml.Unmarshal(entries["hcp2otel/Chart.yaml"], &meta); err != nil {
		t.Fatalf("parse packaged Chart.yaml: %v", err)
	}
	if meta.Version != wantVersion || meta.AppVersion != wantVersion {
		t.Errorf("packaged Chart.yaml version/appVersion = (%q, %q), want %q", meta.Version, meta.AppVersion, wantVersion)
	}

	forbiddenPatterns := []string{"token_env:", "secret_env:", "Authorization:", "Bearer ", "PRIVATE KEY", "ghp_", "glpat-"}
	for name, content := range entries {
		text := string(content)
		for _, pat := range forbiddenPatterns {
			if strings.Contains(text, pat) {
				t.Errorf("packaged chart entry %q contains forbidden secret pattern %q", name, pat)
			}
		}
	}
}

func TestCISuccessRequiresPackagingJobs(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	type step struct {
		Env map[string]string `yaml:"env"`
		Run string            `yaml:"run"`
	}
	var workflow struct {
		Jobs struct {
			CISuccess struct {
				Needs []string `yaml:"needs"`
				Steps []step   `yaml:"steps"`
			} `yaml:"ci-success"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &workflow); err != nil {
		t.Fatal(err)
	}
	gate := workflow.Jobs.CISuccess
	if len(gate.Steps) != 1 || gate.Steps[0].Run == "" {
		t.Fatal("ci-success must have a verdict step")
	}
	verdict := gate.Steps[0]

	cases := []struct {
		name      string
		eventName string
		failedJob string
	}{
		{name: "all jobs successful", eventName: "pull_request"},
		{name: "helm-validate", eventName: "pull_request", failedJob: "helm-validate"},
		{name: "goreleaser-snapshot", eventName: "pull_request", failedJob: "goreleaser-snapshot"},
		{name: "push all jobs successful", eventName: "push"},
		{name: "push zizmor", eventName: "push", failedJob: "zizmor"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{
				"${{ github.event_name }}":                 tc.eventName,
				"${{ needs.changes.outputs.app }}":         "true",
				"${{ needs.changes.outputs.tested_tree }}": "false",
			}
			for _, job := range gate.Needs {
				result := "success"
				// zizmor uploads SARIF on push only; pull requests run enforcing Zizmor in pr-metadata.yml.
				if job == "zizmor" && tc.eventName != "push" {
					result = "skipped"
				}
				if job == tc.failedJob {
					result = "failure"
				}
				values["${{ needs."+job+".result }}"] = result
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-eo", "pipefail", "-c", verdict.Run)
			cmd.Env = os.Environ()
			for key, expression := range verdict.Env {
				cmd.Env = append(cmd.Env, key+"="+values[expression])
			}
			out, err := cmd.CombinedOutput()
			if tc.failedJob == "" {
				if err != nil {
					t.Fatalf("ci-success rejected successful jobs: %v\n%s", err, out)
				}
				return
			}
			if err == nil {
				t.Fatalf("ci-success accepted failed %s job", tc.failedJob)
			}
			want := tc.failedJob + " was 'failure', expected 'success'"
			if !strings.Contains(string(out), want) {
				t.Fatalf("ci-success failed for the wrong reason: %v\n%s\nwant %q", err, out, want)
			}
		})
	}
}

func TestReleaseWorkflowsSecurityAndGates(t *testing.T) {
	root := repoRoot(t)

	ciPin := extractReusablePin(t, filepath.Join(root, ".github", "workflows", "ci.yml"), "rknightion/.github/.github/workflows/")

	workflows := []struct {
		relPath          string
		requireSelfOwned bool
		wantConcurrency  string
		allowedTriggers  []string
	}{
		{
			relPath:          ".github/workflows/release-please.yml",
			requireSelfOwned: true,
			wantConcurrency:  "release-please",
			allowedTriggers:  []string{"workflow_dispatch"},
		},
		{
			relPath:         ".github/workflows/release.yml",
			wantConcurrency: "release-publish",
			allowedTriggers: []string{"workflow_dispatch", "release"},
		},
	}

	pinnedUsesRe := regexp.MustCompile(`^[^@]+@[0-9a-f]{40}$`)
	var workflowAbsPaths []string

	for _, wf := range workflows {
		absPath := filepath.Join(root, wf.relPath)
		workflowAbsPaths = append(workflowAbsPaths, absPath)

		raw, err := os.ReadFile(absPath)
		if err != nil {
			t.Fatalf("read %s: %v", wf.relPath, err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", wf.relPath, err)
		}

		onMap, ok := doc["on"].(map[string]any)
		if !ok || len(onMap) == 0 {
			t.Fatalf("%s missing 'on' trigger map", wf.relPath)
		}
		if _, hasPush := onMap["push"]; hasPush {
			t.Errorf("%s must never trigger on push to main", wf.relPath)
		}
		for trig := range onMap {
			if !slices.Contains(wf.allowedTriggers, trig) {
				t.Errorf("%s unexpected trigger %q (allowed %v)", wf.relPath, trig, wf.allowedTriggers)
			}
		}

		conc, ok := doc["concurrency"].(map[string]any)
		if !ok {
			t.Fatalf("%s missing top-level concurrency block", wf.relPath)
		}
		if grp, _ := conc["group"].(string); grp != wf.wantConcurrency {
			t.Errorf("%s concurrency.group = %q, want %q", wf.relPath, grp, wf.wantConcurrency)
		}
		if cip, ok := conc["cancel-in-progress"].(bool); !ok || cip {
			t.Errorf("%s concurrency.cancel-in-progress = %v, want false", wf.relPath, conc["cancel-in-progress"])
		}

		perms, ok := doc["permissions"].(map[string]any)
		if !ok || len(perms) != 0 {
			t.Errorf("%s top-level permissions must be empty {}, got %v", wf.relPath, doc["permissions"])
		}

		jobs, ok := doc["jobs"].(map[string]any)
		if !ok || len(jobs) == 0 {
			t.Fatalf("%s has no jobs", wf.relPath)
		}

		var hasReleaseEnv bool
		for jobName, rawJob := range jobs {
			jobMap, ok := rawJob.(map[string]any)
			if !ok {
				t.Fatalf("%s job %s is not a map", wf.relPath, jobName)
			}
			if _, ok := jobMap["permissions"].(map[string]any); !ok {
				t.Errorf("%s job %s missing explicit permissions block", wf.relPath, jobName)
			}
			if envName, _ := jobMap["environment"].(string); envName == "release" {
				hasReleaseEnv = true
			}

			if uses, ok := jobMap["uses"].(string); ok {
				if wf.requireSelfOwned {
					t.Errorf("%s job %s must stay self-contained without reusable uses %q", wf.relPath, jobName, uses)
				}
				if !pinnedUsesRe.MatchString(uses) {
					t.Errorf("%s job %s uses %q is not pinned to a 40-char commit SHA", wf.relPath, jobName, uses)
				}
				if strings.HasPrefix(uses, "rknightion/.github/") && !strings.HasSuffix(uses, "@"+ciPin) {
					t.Errorf("%s job %s reusable pin mismatch: %q, want @%s", wf.relPath, jobName, uses, ciPin)
				}
			}

			if steps, ok := jobMap["steps"].([]any); ok {
				for idx, rawStep := range steps {
					stepMap, ok := rawStep.(map[string]any)
					if !ok {
						continue
					}
					uses, _ := stepMap["uses"].(string)
					if uses == "" {
						continue
					}
					if !pinnedUsesRe.MatchString(uses) {
						t.Errorf("%s job %s step[%d] uses %q is not pinned to a 40-char commit SHA", wf.relPath, jobName, idx, uses)
					}
					if strings.HasPrefix(uses, "actions/checkout@") {
						withMap, _ := stepMap["with"].(map[string]any)
						persist, hasPersist := withMap["persist-credentials"].(bool)
						if !hasPersist || persist {
							t.Errorf("%s job %s step[%d] actions/checkout must set persist-credentials: false", wf.relPath, jobName, idx)
						}
					}
				}
			}
		}

		if !hasReleaseEnv {
			t.Errorf("%s must gate behind environment: release", wf.relPath)
		}

		if wf.relPath == ".github/workflows/release.yml" {
			assertReleaseHelmValidatePinnedRevision(t, jobs)
		}
		if wf.relPath == ".github/workflows/release-please.yml" {
			assertReleasePleasePublishHandoff(t, jobs)
		}
	}

	if arbitreBin, err := exec.LookPath("arbitre"); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		args := append([]string{"--profile", "correctness", "--color=always"}, workflowAbsPaths...)
		cmd := exec.CommandContext(ctx, arbitreBin, args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("arbitre failed: %v\n%s", err, string(out))
		}
	} else if actionlintBin, err := exec.LookPath("actionlint"); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		args := append([]string{"-color"}, workflowAbsPaths...)
		cmd := exec.CommandContext(ctx, actionlintBin, args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("actionlint failed: %v\n%s", err, string(out))
		}
	}

	if zizmorBin, err := exec.LookPath("zizmor"); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		args := append([]string{"--persona=regular", "--no-progress"}, workflowAbsPaths...)
		cmd := exec.CommandContext(ctx, zizmorBin, args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("zizmor failed: %v\n%s", err, string(out))
		}
	}
}

func assertReleasePleasePublishHandoff(t *testing.T, jobs map[string]any) {
	t.Helper()
	rp, ok := jobs["release-please"].(map[string]any)
	if !ok {
		t.Fatalf("release-please.yml missing release-please job")
	}
	steps, ok := rp["steps"].([]any)
	if !ok {
		t.Fatalf("release-please.yml missing steps")
	}
	var hasReleaseID, hasReleaseCreatedGuard, hasTagEnv, hasDispatchHint bool
	for _, rawStep := range steps {
		stepMap, ok := rawStep.(map[string]any)
		if !ok {
			continue
		}
		if uses, _ := stepMap["uses"].(string); strings.HasPrefix(uses, "googleapis/release-please-action@") {
			if id, _ := stepMap["id"].(string); id == "release" {
				hasReleaseID = true
			}
		}
		if ifExpr, _ := stepMap["if"].(string); strings.Contains(ifExpr, "steps.release.outputs.release_created") {
			hasReleaseCreatedGuard = true
			envMap, _ := stepMap["env"].(map[string]any)
			if tagVal, _ := envMap["TAG"].(string); strings.Contains(tagVal, "steps.release.outputs.tag_name") {
				hasTagEnv = true
			}
			if runScript, _ := stepMap["run"].(string); strings.Contains(runScript, "gh workflow run release.yml") && strings.Contains(runScript, "GITHUB_STEP_SUMMARY") {
				hasDispatchHint = true
			}
		}
	}
	if !hasReleaseID || !hasReleaseCreatedGuard || !hasTagEnv || !hasDispatchHint {
		t.Errorf("release-please.yml must consume release outputs to print required release.yml dispatch summary (id=%v guard=%v tagEnv=%v hint=%v)",
			hasReleaseID, hasReleaseCreatedGuard, hasTagEnv, hasDispatchHint)
	}
}

func assertReleaseHelmValidatePinnedRevision(t *testing.T, jobs map[string]any) {
	t.Helper()
	hv, ok := jobs["helm-validate"].(map[string]any)
	if !ok {
		t.Fatalf("release.yml missing helm-validate job")
	}
	steps, ok := hv["steps"].([]any)
	if !ok || len(steps) == 0 {
		t.Fatalf("release.yml helm-validate must define steps checking out the resolved release commit")
	}
	var checkedOutCommit, ranHelmLint, ranHelmTemplate, ranHelmPackage bool
	for _, rawStep := range steps {
		stepMap, ok := rawStep.(map[string]any)
		if !ok {
			continue
		}
		if uses, _ := stepMap["uses"].(string); strings.HasPrefix(uses, "actions/checkout@") {
			withMap, _ := stepMap["with"].(map[string]any)
			if ref, _ := withMap["ref"].(string); ref == "${{ needs.approve.outputs.commit }}" {
				checkedOutCommit = true
			}
		}
		if runScript, _ := stepMap["run"].(string); runScript != "" {
			if strings.Contains(runScript, "helm lint --strict") {
				ranHelmLint = true
			}
			if strings.Contains(runScript, "helm template") {
				ranHelmTemplate = true
			}
			if strings.Contains(runScript, "helm package") {
				ranHelmPackage = true
			}
		}
	}
	if !checkedOutCommit {
		t.Errorf("release.yml helm-validate must checkout ref: ${{ needs.approve.outputs.commit }}")
	}
	if !ranHelmLint || !ranHelmTemplate || !ranHelmPackage {
		t.Errorf("release.yml helm-validate must run helm lint --strict (%v), helm template (%v), and helm package (%v)",
			ranHelmLint, ranHelmTemplate, ranHelmPackage)
	}
}

func extractReusablePin(t *testing.T, workflowPath, prefix string) string {
	t.Helper()
	raw, err := os.ReadFile(workflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", workflowPath, err)
	}
	re := regexp.MustCompile(regexp.QuoteMeta(prefix) + `[^@]+@([0-9a-f]{40})`)
	matches := re.FindStringSubmatch(string(raw))
	if len(matches) != 2 {
		t.Fatalf("could not find 40-char pin for %s in %s", prefix, workflowPath)
	}
	return matches[1]
}

func readTarGzEntries(t *testing.T, tgzPath string) map[string][]byte {
	t.Helper()
	f, err := os.Open(tgzPath)
	if err != nil {
		t.Fatalf("open %s: %v", tgzPath, err)
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader %s: %v", tgzPath, err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	entries := make(map[string][]byte)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read tar %s: %v", tgzPath, err)
		}
		if hdr.Typeflag == tar.TypeDir {
			continue
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read tar entry %s in %s: %v", hdr.Name, tgzPath, err)
		}
		entries[strings.TrimPrefix(hdr.Name, "./")] = data
	}
	return entries
}

func verifyChecksumsFile(t *testing.T, dir, sumPath string) {
	t.Helper()
	raw, err := os.ReadFile(sumPath)
	if err != nil {
		t.Fatalf("read checksums %s: %v", sumPath, err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) == 0 {
		t.Fatalf("checksums file %s is empty", sumPath)
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("unexpected checksum line %q", line)
		}
		wantHex, fileName := fields[0], fields[1]
		data, err := os.ReadFile(filepath.Join(dir, fileName))
		if err != nil {
			t.Fatalf("read checksummed file %s: %v", fileName, err)
		}
		sum := sha256.Sum256(data)
		gotHex := hex.EncodeToString(sum[:])
		if gotHex != wantHex {
			t.Errorf("sha256(%s) = %s, want %s", fileName, gotHex, wantHex)
		}
	}
}
