package deploy_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/fixture"
)

func repoRoot(t *testing.T) string {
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
			t.Fatalf("could not locate go.mod starting from %s", wd)
		}
		dir = parent
	}
}

func TestDockerfileHardening(t *testing.T) {
	root := repoRoot(t)

	rawDockerfile, err := os.ReadFile(filepath.Join(root, "Dockerfile"))
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	df := string(rawDockerfile)

	var fromLines []string
	var userLines []string
	for _, line := range strings.Split(df, "\n") {
		trimmed := strings.TrimSpace(line)
		upper := strings.ToUpper(trimmed)
		if strings.HasPrefix(upper, "FROM ") {
			fromLines = append(fromLines, trimmed)
		}
		if strings.HasPrefix(upper, "USER ") {
			userLines = append(userLines, trimmed)
		}
	}
	if len(fromLines) < 2 {
		t.Fatalf("expected multi-stage Dockerfile with >=2 FROM instructions, got %d", len(fromLines))
	}
	for _, from := range fromLines {
		if !strings.Contains(from, "@sha256:") {
			t.Errorf("FROM instruction must pin base image by @sha256 digest: %q", from)
		}
	}
	runtimeFrom := fromLines[len(fromLines)-1]
	if !strings.Contains(runtimeFrom, "gcr.io/distroless/static-debian12:nonroot@sha256:") {
		t.Errorf("runtime FROM = %q, want pinned gcr.io/distroless/static-debian12:nonroot", runtimeFrom)
	}

	if len(userLines) == 0 || userLines[len(userLines)-1] != "USER 65532:65532" {
		t.Errorf("final USER instruction must be USER 65532:65532, got %v", userLines)
	}
	for _, user := range userLines {
		fields := strings.Fields(user)
		if len(fields) >= 2 && (fields[1] == "root" || fields[1] == "0" || strings.HasPrefix(fields[1], "0:")) {
			t.Errorf("Dockerfile must not switch to root user: %q", user)
		}
	}

	requiredSubstrings := []string{
		"CGO_ENABLED=0",
		"-trimpath",
		"-buildvcs=false",
		"STOPSIGNAL SIGTERM",
		"org.opencontainers.image.title=",
		"org.opencontainers.image.description=",
		"org.opencontainers.image.source=",
		"org.opencontainers.image.licenses=",
		"org.opencontainers.image.version=",
		"org.opencontainers.image.revision=",
		"org.opencontainers.image.created=",
	}
	for _, needle := range requiredSubstrings {
		if !strings.Contains(df, needle) {
			t.Errorf("Dockerfile missing %q", needle)
		}
	}
	for _, forbidden := range []string{"Authorization:", "Bearer ", "TFC_TOKEN", "HCP_TOKEN"} {
		if strings.Contains(df, forbidden) {
			t.Errorf("Dockerfile must not contain secret literal %q", forbidden)
		}
	}

	rawDockerignore, err := os.ReadFile(filepath.Join(root, ".dockerignore"))
	if err != nil {
		t.Fatalf("read .dockerignore: %v", err)
	}
	diLines := make(map[string]bool)
	for _, line := range strings.Split(string(rawDockerignore), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && !strings.HasPrefix(trimmed, "#") {
			diLines[trimmed] = true
		}
	}
	for _, wantIgnore := range []string{".git", "codex", "bin", "dist", "*.db", "coverage.out", ".env*"} {
		if !diLines[wantIgnore] {
			t.Errorf(".dockerignore missing entry %q", wantIgnore)
		}
	}

	if hadolintPath, lookErr := exec.LookPath("hadolint"); lookErr == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, hadolintPath, filepath.Join(root, "Dockerfile"))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("hadolint Dockerfile failed: %v\n%s", err, string(out))
		}
	}
}

type composeFile struct {
	Services map[string]composeService `yaml:"services"`
	Volumes  map[string]any            `yaml:"volumes"`
	Secrets  map[string]composeSecret  `yaml:"secrets"`
}

type composeService struct {
	Image           string              `yaml:"image"`
	User            string              `yaml:"user"`
	ReadOnly        bool                `yaml:"read_only"`
	CapDrop         []string            `yaml:"cap_drop"`
	SecurityOpt     []string            `yaml:"security_opt"`
	Tmpfs           []string            `yaml:"tmpfs"`
	Command         []string            `yaml:"command"`
	Ports           []string            `yaml:"ports"`
	Volumes         []string            `yaml:"volumes"`
	Secrets         []composeServiceSec `yaml:"secrets"`
	Environment     any                 `yaml:"environment"`
	StopSignal      string              `yaml:"stop_signal"`
	StopGracePeriod string              `yaml:"stop_grace_period"`
	Restart         string              `yaml:"restart"`
	Deploy          struct {
		Replicas int `yaml:"replicas"`
	} `yaml:"deploy"`
}

type composeServiceSec struct {
	Source string `yaml:"source"`
	Target string `yaml:"target"`
	UID    string `yaml:"uid"`
	GID    string `yaml:"gid"`
	Mode   int    `yaml:"mode"`
}

type composeSecret struct {
	File string `yaml:"file"`
}

func TestComposePackagingAndConfig(t *testing.T) {
	root := repoRoot(t)
	composePath := filepath.Join(root, "deploy", "compose", "docker-compose.yaml")
	rawCompose, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read docker-compose.yaml: %v", err)
	}

	var cf composeFile
	if err := yaml.Unmarshal(rawCompose, &cf); err != nil {
		t.Fatalf("parse docker-compose.yaml: %v", err)
	}
	svc, ok := cf.Services["hcp2otel"]
	if !ok {
		t.Fatalf("docker-compose.yaml missing services.hcp2otel")
	}

	if !svc.ReadOnly {
		t.Errorf("services.hcp2otel.read_only must be true")
	}
	if svc.User != "65532:65532" {
		t.Errorf("services.hcp2otel.user = %q, want 65532:65532", svc.User)
	}
	if !containsString(svc.CapDrop, "ALL") {
		t.Errorf("services.hcp2otel.cap_drop = %v, want ALL", svc.CapDrop)
	}
	if !containsString(svc.SecurityOpt, "no-new-privileges:true") {
		t.Errorf("services.hcp2otel.security_opt = %v, want no-new-privileges:true", svc.SecurityOpt)
	}
	hasTmp := false
	for _, m := range svc.Tmpfs {
		if m == "/tmp" || strings.HasPrefix(m, "/tmp:") {
			hasTmp = true
		}
	}
	if !hasTmp {
		t.Errorf("services.hcp2otel.tmpfs = %v, want /tmp mount", svc.Tmpfs)
	}
	if svc.StopSignal != "SIGTERM" {
		t.Errorf("services.hcp2otel.stop_signal = %q, want SIGTERM", svc.StopSignal)
	}
	if svc.StopGracePeriod != "30s" {
		t.Errorf("services.hcp2otel.stop_grace_period = %q, want 30s", svc.StopGracePeriod)
	}
	if svc.Deploy.Replicas != 1 {
		t.Errorf("services.hcp2otel.deploy.replicas = %d, want 1", svc.Deploy.Replicas)
	}
	if svc.Environment != nil {
		t.Errorf("services.hcp2otel.environment must not define inline env tokens, got %v", svc.Environment)
	}

	if len(svc.Ports) == 0 {
		t.Fatalf("services.hcp2otel.ports must publish loopback admin and metrics ports")
	}
	for _, p := range svc.Ports {
		if !strings.HasPrefix(p, "127.0.0.1:") {
			t.Errorf("published port %q must bind loopback 127.0.0.1", p)
		}
	}

	hasStateVol := false
	hasROConfig := false
	for _, v := range svc.Volumes {
		if strings.HasPrefix(v, "hcp2otel_state:/var/lib/hcp2otel") {
			hasStateVol = true
		}
		if v == "./config.example.yaml:/etc/hcp2otel/config.yaml:ro" {
			hasROConfig = true
		}
	}
	if !hasStateVol {
		t.Errorf("services.hcp2otel.volumes missing named persistent volume for /var/lib/hcp2otel: %v", svc.Volumes)
	}
	if _, ok := cf.Volumes["hcp2otel_state"]; !ok {
		t.Errorf("top-level volumes missing hcp2otel_state")
	}
	if !hasROConfig {
		t.Errorf("services.hcp2otel.volumes missing read-only config mount: %v", svc.Volumes)
	}

	if len(svc.Secrets) < 2 {
		t.Fatalf("services.hcp2otel.secrets must mount secret files, got %d", len(svc.Secrets))
	}
	for _, s := range svc.Secrets {
		if !strings.HasPrefix(s.Target, "/run/secrets/") {
			t.Errorf("secret target %q must mount under /run/secrets/", s.Target)
		}
		topSec, exists := cf.Secrets[s.Source]
		if !exists || strings.TrimSpace(topSec.File) == "" {
			t.Errorf("top-level secrets[%q] must define a file path", s.Source)
		}
	}

	composeCfgPath := filepath.Join(root, "deploy", "compose", "config.example.yaml")
	syntheticSecrets := map[string]string{
		"/run/secrets/terraform_example_token": "synthetic-example-token",
		"/run/secrets/terraform_sandbox_token": "synthetic-sandbox-token",
		"/run/secrets/terraform":               "synthetic-terraform-token",
	}
	for _, cfgFile := range []string{composeCfgPath, filepath.Join(root, "docs", "config.example.yaml")} {
		cfg, err := config.LoadWithOptions(cfgFile, config.LoadOptions{
			LookupEnv: func(key string) (string, bool) {
				if key == "SANDBOX_TOKEN" {
					return "synthetic-sandbox-env-token", true
				}
				return "", false
			},
			ReadFile: func(path string) ([]byte, error) {
				if tok, ok := syntheticSecrets[path]; ok {
					return []byte(tok + "\n"), nil
				}
				return os.ReadFile(path)
			},
		})
		if err != nil {
			t.Fatalf("config.LoadWithOptions(%s) failed: %v", cfgFile, err)
		}
		if len(cfg.Terraform.Organizations) != 2 {
			t.Errorf("%s organizations = %d, want 2", cfgFile, len(cfg.Terraform.Organizations))
		}
		if cfg.Checkpoint.Directory != "/var/lib/hcp2otel" {
			t.Errorf("%s checkpoint.directory = %q, want /var/lib/hcp2otel", cfgFile, cfg.Checkpoint.Directory)
		}
	}

	if dockerPath, lookErr := exec.LookPath("docker"); lookErr == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, dockerPath, "compose", "-f", composePath, "config")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("docker compose config failed: %v\n%s", err, string(out))
		}
	}

	rawDeployDoc, err := os.ReadFile(filepath.Join(root, "docs", "deployment.md"))
	if err != nil {
		t.Fatalf("read docs/deployment.md: %v", err)
	}
	for _, tc := range []struct {
		name string
		text string
	}{
		{"docker-compose.yaml", string(rawCompose)},
		{"docs/deployment.md", string(rawDeployDoc)},
	} {
		for _, want := range []string{"chown 65532:65532", "chmod 0400"} {
			if !strings.Contains(tc.text, want) {
				t.Errorf("%s missing Compose secret permission guidance %q", tc.name, want)
			}
		}
	}
}

func TestSystemdUnitHardening(t *testing.T) {
	root := repoRoot(t)
	unitPath := filepath.Join(root, "deploy", "systemd", "hcp2otel.service")
	rawUnit, err := os.ReadFile(unitPath)
	if err != nil {
		t.Fatalf("read systemd unit: %v", err)
	}

	sections := parseINI(t, string(rawUnit))
	unitSec := sections["Unit"]
	svcSec := sections["Service"]
	installSec := sections["Install"]
	if len(unitSec) == 0 || len(svcSec) == 0 || len(installSec) == 0 {
		t.Fatalf("unit must contain [Unit], [Service], and [Install] sections")
	}

	wantService := map[string]string{
		"Type":                       "simple",
		"DynamicUser":                "yes",
		"StateDirectory":             "hcp2otel",
		"StateDirectoryMode":         "0750",
		"ConfigurationDirectory":     "hcp2otel",
		"ConfigurationDirectoryMode": "0755",
		"ReadOnlyPaths":              "/etc/hcp2otel",
		"KillSignal":                 "SIGTERM",
		"TimeoutStopSec":             "30",
		"Restart":                    "on-failure",
		"ProtectSystem":              "strict",
		"ProtectHome":                "yes",
		"PrivateTmp":                 "yes",
		"PrivateDevices":             "yes",
		"NoNewPrivileges":            "yes",
		"CapabilityBoundingSet":      "",
		"RestrictAddressFamilies":    "AF_INET AF_INET6",
		"MemoryDenyWriteExecute":     "yes",
		"SystemCallFilter":           "@system-service",
		"UMask":                      "0077",
	}
	for k, want := range wantService {
		got, ok := svcSec[k]
		if !ok {
			t.Errorf("systemd [Service] missing %s", k)
			continue
		}
		if got != want {
			t.Errorf("systemd [Service] %s = %q, want %q", k, got, want)
		}
	}

	if cred := svcSec["LoadCredential"]; !strings.HasPrefix(cred, "terraform-example-token:/etc/hcp2otel/") {
		t.Errorf("systemd LoadCredential = %q, want terraform-example-token:/etc/hcp2otel/...", cred)
	}
	if !strings.Contains(svcSec["ExecStartPre"], "--check-config") {
		t.Errorf("systemd ExecStartPre = %q, must run --check-config", svcSec["ExecStartPre"])
	}
	if !strings.Contains(svcSec["ExecStart"], "--config /etc/hcp2otel/config.yaml") {
		t.Errorf("systemd ExecStart = %q, must pass --config /etc/hcp2otel/config.yaml", svcSec["ExecStart"])
	}
	if installSec["WantedBy"] != "multi-user.target" {
		t.Errorf("systemd [Install] WantedBy = %q, want multi-user.target", installSec["WantedBy"])
	}

	rawEnvExample, err := os.ReadFile(filepath.Join(root, "deploy", "systemd", "hcp2otel.env.example"))
	if err != nil {
		t.Fatalf("read hcp2otel.env.example: %v", err)
	}
	for _, forbidden := range []string{"Bearer ", "token=", "SECRET="} {
		if strings.Contains(string(rawEnvExample), forbidden) || strings.Contains(string(rawUnit), forbidden) {
			t.Errorf("systemd files must not embed inline token material (%q)", forbidden)
		}
	}

	if saPath, lookErr := exec.LookPath("systemd-analyze"); lookErr == nil {
		tmpRoot := t.TempDir()
		for _, dir := range []string{"usr/local/bin", "etc/hcp2otel", "etc/systemd/system"} {
			if err := os.MkdirAll(filepath.Join(tmpRoot, dir), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		binStub := filepath.Join(tmpRoot, "usr", "local", "bin", "hcp2otel")
		if err := os.WriteFile(binStub, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		unitCopy := filepath.Join(tmpRoot, "etc", "systemd", "system", "hcp2otel.service")
		if err := os.WriteFile(unitCopy, rawUnit, 0o644); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, saPath, "--root="+tmpRoot, "--recursive-errors=no", "verify", unitCopy)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("systemd-analyze verify failed: %v\n%s", err, string(out))
		}
	}
}

// staticBuildTimeout bounds one `just build-static` run. Measured with a cold Go
// build cache and GOMAXPROCS=2: about 33s on 8 idle cores and about 158s when
// pinned to a single core, so the former 2 minute limit failed on a loaded
// runner. The limit only catches a hang; the test still asserts the same
// reproducibility and static-linking properties.
const staticBuildTimeout = 10 * time.Minute

var staticBuiltInRun bool

func TestReproducibleStaticBuilds(t *testing.T) {
	root := repoRoot(t)
	if _, err := exec.LookPath("just"); err != nil {
		t.Skip("just not installed on PATH")
	}

	runStaticBuild := func() (amdHash, armHash string) {
		ctx, cancel := context.WithTimeout(context.Background(), staticBuildTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, "just", "build-static")
		cmd.Dir = root
		cmd.Stdin = strings.NewReader("")
		cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("just build-static failed: %v\n%s", err, string(out))
		}
		return fileSHA256(t, filepath.Join(root, "dist", "hcp2otel-linux-amd64")),
			fileSHA256(t, filepath.Join(root, "dist", "hcp2otel-linux-arm64"))
	}

	amd1, arm1 := runStaticBuild()
	amd2, arm2 := runStaticBuild()

	if amd1 != amd2 {
		t.Fatalf("linux/amd64 static build is not reproducible: %s != %s", amd1, amd2)
	}
	if arm1 != arm2 {
		t.Fatalf("linux/arm64 static build is not reproducible: %s != %s", arm1, arm2)
	}

	verifyStaticELF(t, filepath.Join(root, "dist", "hcp2otel-linux-amd64"), elf.EM_X86_64)
	verifyStaticELF(t, filepath.Join(root, "dist", "hcp2otel-linux-arm64"), elf.EM_AARCH64)

	if fileBin, err := exec.LookPath("file"); err == nil {
		for _, bin := range []string{"hcp2otel-linux-amd64", "hcp2otel-linux-arm64"} {
			out, err := exec.Command(fileBin, filepath.Join(root, "dist", bin)).CombinedOutput()
			if err != nil {
				t.Fatalf("file %s failed: %v\n%s", bin, err, string(out))
			}
			if !strings.Contains(string(out), "statically linked") {
				t.Errorf("%s is not reported as statically linked by file: %s", bin, string(out))
			}
		}
	}

	if runtime.GOOS == "linux" {
		hostBin := filepath.Join(root, "dist", "hcp2otel-linux-"+runtime.GOARCH)
		if _, err := os.Stat(hostBin); err == nil {
			out, err := exec.Command(hostBin, "--version").CombinedOutput()
			if err != nil {
				t.Fatalf("%s --version failed: %v\n%s", hostBin, err, string(out))
			}
			if !strings.HasPrefix(string(out), "hcp2otel ") || !strings.Contains(string(out), "commit=") {
				t.Errorf("unexpected --version output from static binary: %q", string(out))
			}
		}
	}
	staticBuiltInRun = true
}

func TestStaticBinarySmokeRestart(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux static binary smoke test requires linux host")
	}
	root := repoRoot(t)
	hostBin := ensureHostStaticBinary(t, root)

	const (
		tokExample = "SMOKE_STATIC_TOK_EXAMPLE"
		tokSandbox = "SMOKE_STATIC_TOK_SANDBOX"
	)

	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokExample, tokSandbox},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newSmokeOTLPReceiver(t)
	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, "state")
	if err := os.MkdirAll(stateDir, 0o750); err != nil {
		t.Fatal(err)
	}
	tokFileA := filepath.Join(workDir, "tok-example")
	tokFileB := filepath.Join(workDir, "tok-sandbox")
	if err := os.WriteFile(tokFileA, []byte(tokExample+"\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokFileB, []byte(tokSandbox+"\n"), 0o400); err != nil {
		t.Fatal(err)
	}

	adminAddr := reserveFreeLoopbackAddr(t)
	promAddr := reserveFreeLoopbackAddr(t)
	cfgPath := filepath.Join(workDir, "config.yaml")
	cfgYAML := writeSmokeConfigYAML(ts.URL, otlpRecv.URL(), tokFileA, tokFileB, stateDir, adminAddr, promAddr)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o444); err != nil {
		t.Fatal(err)
	}

	checkOut, err := exec.Command(hostBin, "--check-config", "--config", cfgPath).CombinedOutput()
	if err != nil {
		t.Fatalf("--check-config failed: %v\n%s", err, string(checkOut))
	}

	proc1 := startSmokeProcess(t, hostBin, "--config", cfgPath)
	verifySmokeCycleAndStop(t, "static-1", "http://"+adminAddr, "http://"+promAddr+"/metrics", otlpRecv, func() {
		stopSmokeProcessSIGTERM(t, proc1, 15*time.Second)
	})

	otlpRecv.reset()
	proc2 := startSmokeProcess(t, hostBin, "--config", cfgPath)
	verifySmokeCycleAndStop(t, "static-2", "http://"+adminAddr, "http://"+promAddr+"/metrics", otlpRecv, func() {
		stopSmokeProcessSIGTERM(t, proc2, 15*time.Second)
	})
}

func TestContainerSmokeRestart(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("host-networked Linux container smoke test requires linux")
	}
	dockerBin, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker binary not installed on host")
	}
	infoCtx, infoCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer infoCancel()
	if out, err := exec.CommandContext(infoCtx, dockerBin, "info").CombinedOutput(); err != nil {
		t.Skipf("docker daemon unavailable: %v (%s)", err, strings.TrimSpace(string(out)))
	}

	root := repoRoot(t)
	suffix := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
	imageTag := "hcp2otel-smoke:" + suffix
	volumeName := "hcp2otel-smoke-vol-" + suffix

	buildCtx, buildCancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer buildCancel()
	buildCmd := exec.CommandContext(buildCtx, dockerBin, "build", "-t", imageTag, root)
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("docker build failed: %v\n%s", err, string(out))
	}
	t.Cleanup(func() {
		_ = exec.Command(dockerBin, "rmi", "-f", imageTag).Run()
	})

	if out, err := exec.Command(dockerBin, "volume", "create", volumeName).CombinedOutput(); err != nil {
		t.Fatalf("docker volume create failed: %v\n%s", err, string(out))
	}
	t.Cleanup(func() {
		_ = exec.Command(dockerBin, "volume", "rm", "-f", volumeName).Run()
	})

	const (
		tokExample = "SMOKE_CONTAINER_TOK_EXAMPLE"
		tokSandbox = "SMOKE_CONTAINER_TOK_SANDBOX"
	)
	_, ts, err := fixture.StartTestServer(fixture.Options{
		RequireAuth: true,
		ValidTokens: []string{tokExample, tokSandbox},
	})
	if err != nil {
		t.Fatalf("StartTestServer: %v", err)
	}
	t.Cleanup(ts.Close)

	otlpRecv := newSmokeOTLPReceiver(t)
	workDir := t.TempDir()
	// Ensure UID 65532 inside the container can traverse and read mounted ro config/secrets.
	if err := os.Chmod(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tokFileA := filepath.Join(workDir, "tok-example")
	tokFileB := filepath.Join(workDir, "tok-sandbox")
	if err := os.WriteFile(tokFileA, []byte(tokExample+"\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokFileB, []byte(tokSandbox+"\n"), 0o444); err != nil {
		t.Fatal(err)
	}

	adminAddr := reserveFreeLoopbackAddr(t)
	promAddr := reserveFreeLoopbackAddr(t)
	cfgPath := filepath.Join(workDir, "config.yaml")
	cfgYAML := writeSmokeConfigYAML(
		ts.URL,
		otlpRecv.URL(),
		"/run/secrets/terraform_example_token",
		"/run/secrets/terraform_sandbox_token",
		"/var/lib/hcp2otel",
		adminAddr,
		promAddr,
	)
	if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o444); err != nil {
		t.Fatal(err)
	}

	runContainer := func(name string) {
		args := []string{
			"run", "-d",
			"--name", name,
			"--network=host",
			"--read-only",
			"--cap-drop=ALL",
			"--security-opt=no-new-privileges",
			"--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=16m",
			"-v", volumeName + ":/var/lib/hcp2otel",
			"-v", cfgPath + ":/etc/hcp2otel/config.yaml:ro",
			"-v", tokFileA + ":/run/secrets/terraform_example_token:ro",
			"-v", tokFileB + ":/run/secrets/terraform_sandbox_token:ro",
			imageTag,
			"--config", "/etc/hcp2otel/config.yaml",
		}
		if out, err := exec.Command(dockerBin, args...).CombinedOutput(); err != nil {
			t.Fatalf("docker run %s failed: %v\n%s", name, err, string(out))
		}
	}

	stopContainerSIGTERM := func(name string) {
		if out, err := exec.Command(dockerBin, "kill", "--signal=SIGTERM", name).CombinedOutput(); err != nil {
			t.Fatalf("docker kill SIGTERM %s failed: %v\n%s", name, err, string(out))
		}
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer waitCancel()
		waitOut, err := exec.CommandContext(waitCtx, dockerBin, "wait", name).CombinedOutput()
		if err != nil {
			logs, _ := exec.Command(dockerBin, "logs", name).CombinedOutput()
			t.Fatalf("docker wait %s failed: %v (%s)\nlogs:\n%s", name, err, strings.TrimSpace(string(waitOut)), string(logs))
		}
		if strings.TrimSpace(string(waitOut)) != "0" {
			logs, _ := exec.Command(dockerBin, "logs", name).CombinedOutput()
			t.Fatalf("container %s exited with code %q, want 0\nlogs:\n%s", name, strings.TrimSpace(string(waitOut)), string(logs))
		}
		_ = exec.Command(dockerBin, "rm", "-f", name).Run()
	}

	c1 := "hcp2otel-smoke-1-" + suffix
	t.Cleanup(func() { _ = exec.Command(dockerBin, "rm", "-f", c1).Run() })
	runContainer(c1)
	verifySmokeCycleAndStop(t, "container-1", "http://"+adminAddr, "http://"+promAddr+"/metrics", otlpRecv, func() {
		stopContainerSIGTERM(c1)
	})

	otlpRecv.reset()
	c2 := "hcp2otel-smoke-2-" + suffix
	t.Cleanup(func() { _ = exec.Command(dockerBin, "rm", "-f", c2).Run() })
	runContainer(c2)
	verifySmokeCycleAndStop(t, "container-2", "http://"+adminAddr, "http://"+promAddr+"/metrics", otlpRecv, func() {
		stopContainerSIGTERM(c2)
	})
}

func ensureHostStaticBinary(t *testing.T, root string) string {
	t.Helper()
	arch := runtime.GOARCH
	binPath := filepath.Join(root, "dist", "hcp2otel-linux-"+arch)
	if staticBuiltInRun {
		if info, err := os.Stat(binPath); err == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return binPath
		}
	}
	if justBin, err := exec.LookPath("just"); err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), staticBuildTimeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, justBin, "build-linux-"+arch)
		cmd.Dir = root
		cmd.Stdin = strings.NewReader("")
		cmd.Env = append(os.Environ(), "GOMAXPROCS=2")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("just build-linux-%s failed: %v\n%s", arch, err, string(out))
		}
		return binPath
	}

	outPath := filepath.Join(t.TempDir(), "hcp2otel-linux-"+arch)
	cmd := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-ldflags=-s -w", "-o", outPath, "./cmd/hcp2otel")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch, "GOWORK=off", "GOMAXPROCS=2")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build static binary failed: %v\n%s", err, string(out))
	}
	return outPath
}

func writeSmokeConfigYAML(apiURL, otlpURL, tokFileA, tokFileB, stateDir, adminAddr, promAddr string) string {
	return fmt.Sprintf(`terraform:
  api_url: %q
  organizations:
    - name: example-org
      id: org-example-01
      principal: shared-reader
      token_file: %q
    - name: sandbox-org
      id: org-sandbox-02
      principal: shared-reader
      token_file: %q
otlp:
  enabled: true
  endpoint: %q
  protocol: http/protobuf
  timeout: 3s
  tls:
    insecure: true
prometheus:
  enabled: true
  listen: %q
  path: /metrics
scheduler:
  requests_per_second: 50
  organization_runs_per_minute: 120
  workers: 4
  inventory_interval: 200ms
  runs_interval: 200ms
  runs_initial_lookback: 87600h
  assessments_interval: 500ms
  agents_interval: 500ms
checkpoint:
  directory: %q
admin:
  listen: %q
`, apiURL, tokFileA, tokFileB, otlpURL, promAddr, stateDir, adminAddr)
}

func verifySmokeCycleAndStop(
	t *testing.T,
	label string,
	adminBase string,
	promURL string,
	otlpRecv *smokeOTLPReceiver,
	stopFn func(),
) {
	t.Helper()
	smokeWait(t, 12*time.Second, label+" /healthz and /readyz 200 OK", func() bool {
		hs, _, herr := smokeHTTPGet(adminBase + "/healthz")
		rs, _, rerr := smokeHTTPGet(adminBase + "/readyz")
		return herr == nil && hs == http.StatusOK && rerr == nil && rs == http.StatusOK
	})

	smokeWait(t, 15*time.Second, label+" Prometheus and OTLP metrics without double-counting", func() bool {
		latest := otlpRecv.latestMetrics()
		wsA, okA := sumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-example-01")
		wsB, okB := sumOTLPOrg(latest, telemetry.MetricWorkspaceCount, "org-sandbox-02")
		compA, okCA := sumOTLPOrg(latest, telemetry.MetricRunCompleted, "org-example-01")
		compB, okCB := sumOTLPOrg(latest, telemetry.MetricRunCompleted, "org-sandbox-02")
		if !okA || !okB || !okCA || !okCB || wsA != 5 || wsB != 1 || compA != 4 || compB != 1 {
			return false
		}
		fams, _, err := scrapeProm(promURL)
		if err != nil {
			return false
		}
		pWsA, pokWsA := sumPromOrg(fams, "hcp_terraform_workspace_count", "org-example-01")
		pA, pokA := sumPromOrg(fams, "hcp_terraform_run_completed_total", "org-example-01")
		pB, pokB := sumPromOrg(fams, "hcp_terraform_run_completed_total", "org-sandbox-02")
		return pokWsA && pokA && pokB && pWsA == 5 && pA == 4 && pB == 1
	})

	stopFn()
}

type smokeProcess struct {
	cmd     *exec.Cmd
	stdout  bytes.Buffer
	stderr  bytes.Buffer
	done    chan struct{}
	exitErr error
}

func startSmokeProcess(t *testing.T, bin string, args ...string) *smokeProcess {
	t.Helper()
	cmd := exec.Command(bin, args...)
	sp := &smokeProcess{
		cmd:  cmd,
		done: make(chan struct{}),
	}
	cmd.Stdout = &sp.stdout
	cmd.Stderr = &sp.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	go func() {
		sp.exitErr = cmd.Wait()
		close(sp.done)
	}()
	t.Cleanup(func() {
		select {
		case <-sp.done:
		default:
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-sp.done
		}
	})
	return sp
}

func stopSmokeProcessSIGTERM(t *testing.T, sp *smokeProcess, timeout time.Duration) {
	t.Helper()
	if err := sp.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal SIGTERM: %v", err)
	}
	select {
	case <-sp.done:
		if sp.exitErr != nil {
			t.Fatalf("process exited non-zero after SIGTERM: %v\nstdout:\n%s\nstderr:\n%s", sp.exitErr, sp.stdout.String(), sp.stderr.String())
		}
	case <-time.After(timeout):
		_ = sp.cmd.Process.Kill()
		<-sp.done
		t.Fatalf("process did not exit within %s after SIGTERM\nstdout:\n%s\nstderr:\n%s", timeout, sp.stdout.String(), sp.stderr.String())
	}
}

type smokeOTLPReceiver struct {
	server *httptest.Server

	mu             sync.Mutex
	metricRequests []*collectormetricspb.ExportMetricsServiceRequest
}

func newSmokeOTLPReceiver(t *testing.T) *smokeOTLPReceiver {
	t.Helper()
	r := &smokeOTLPReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, req *http.Request) {
		body, err := readSmokeBody(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var pb collectormetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(body, &pb); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.mu.Lock()
		r.metricRequests = append(r.metricRequests, &pb)
		r.mu.Unlock()
		writeSmokeProto(w, &collectormetricspb.ExportMetricsServiceResponse{})
	})
	mux.HandleFunc("/v1/logs", func(w http.ResponseWriter, req *http.Request) {
		body, err := readSmokeBody(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var pb collectorlogspb.ExportLogsServiceRequest
		if err := proto.Unmarshal(body, &pb); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeSmokeProto(w, &collectorlogspb.ExportLogsServiceResponse{})
	})
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, req *http.Request) {
		body, err := readSmokeBody(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var pb collectortracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(body, &pb); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeSmokeProto(w, &collectortracepb.ExportTraceServiceResponse{})
	})
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

func (r *smokeOTLPReceiver) URL() string { return r.server.URL }

func (r *smokeOTLPReceiver) latestMetrics() *collectormetricspb.ExportMetricsServiceRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.metricRequests) == 0 {
		return nil
	}
	return r.metricRequests[len(r.metricRequests)-1]
}

func (r *smokeOTLPReceiver) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metricRequests = nil
}

func readSmokeBody(req *http.Request) ([]byte, error) {
	var rd io.Reader = req.Body
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		rd = gz
	}
	return io.ReadAll(rd)
}

func writeSmokeProto(w http.ResponseWriter, msg proto.Message) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func smokeHTTPGet(url string) (int, []byte, error) {
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	resp, err := client.Get(url)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func scrapeProm(url string) (map[string]*dto.MetricFamily, string, error) {
	status, raw, err := smokeHTTPGet(url)
	if err != nil {
		return nil, "", err
	}
	if status != http.StatusOK {
		return nil, string(raw), fmt.Errorf("status %d", status)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(bytes.NewReader(raw))
	if err != nil {
		return nil, string(raw), err
	}
	return fams, string(raw), nil
}

func sumPromOrg(fams map[string]*dto.MetricFamily, family, orgID string) (float64, bool) {
	mf, ok := fams[family]
	if !ok {
		return 0, false
	}
	var sum float64
	found := false
	for _, m := range mf.GetMetric() {
		if promLabel(m, "scope") != string(telemetry.ScopeOrganization) {
			continue
		}
		if promLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		found = true
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			sum += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			sum += m.GetCounter().GetValue()
		}
	}
	return sum, found
}

func promLabel(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

func sumOTLPOrg(req *collectormetricspb.ExportMetricsServiceRequest, metricName, orgID string) (float64, bool) {
	if req == nil {
		return 0, false
	}
	var sum float64
	found := false
	for _, rm := range req.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.GetName() != metricName {
					continue
				}
				var dps []*metricspb.NumberDataPoint
				switch data := m.Data.(type) {
				case *metricspb.Metric_Gauge:
					dps = data.Gauge.GetDataPoints()
				case *metricspb.Metric_Sum:
					dps = data.Sum.GetDataPoints()
				}
				for _, dp := range dps {
					if otlpAttr(dp.Attributes, telemetry.AttrScope) != string(telemetry.ScopeOrganization) {
						continue
					}
					if otlpAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					switch v := dp.Value.(type) {
					case *metricspb.NumberDataPoint_AsDouble:
						sum += v.AsDouble
					case *metricspb.NumberDataPoint_AsInt:
						sum += float64(v.AsInt)
					}
				}
			}
		}
	}
	return sum, found
}

func otlpAttr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func smokeWait(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, desc)
}

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func verifyStaticELF(t *testing.T, path string, wantMachine elf.Machine) {
	t.Helper()
	ef, err := elf.Open(path)
	if err != nil {
		t.Fatalf("elf.Open(%s): %v", path, err)
	}
	defer func() { _ = ef.Close() }()
	if ef.Class != elf.ELFCLASS64 {
		t.Errorf("%s ELF class = %v, want ELFCLASS64", path, ef.Class)
	}
	if ef.Machine != wantMachine {
		t.Errorf("%s ELF machine = %v, want %v", path, ef.Machine, wantMachine)
	}
	for _, prog := range ef.Progs {
		if prog.Type == elf.PT_INTERP || prog.Type == elf.PT_DYNAMIC {
			t.Errorf("%s contains dynamic program header %v; expected static binary", path, prog.Type)
		}
	}
}

func parseINI(t *testing.T, raw string) map[string]map[string]string {
	t.Helper()
	sections := make(map[string]map[string]string)
	var current string
	sc := bufio.NewScanner(strings.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			current = strings.TrimSuffix(strings.TrimPrefix(line, "["), "]")
			if sections[current] == nil {
				sections[current] = make(map[string]string)
			}
			continue
		}
		if current == "" {
			t.Fatalf("key=value outside section: %q", line)
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("invalid unit line %q", line)
		}
		sections[current][strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	if err := sc.Err(); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("scan unit file: %v", err)
	}
	return sections
}

func containsString(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}
