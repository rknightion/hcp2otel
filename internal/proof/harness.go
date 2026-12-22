package proof

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// SyncedBuffer is a concurrency-safe bytes.Buffer for capturing subprocess output under -race.
type SyncedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write appends p safely.
func (b *SyncedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// String returns a snapshot of the buffered text.
func (b *SyncedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// BuildBinary compiles the production ./cmd/hcp2otel binary into a temporary directory.
// When the proof test itself is compiled with -race, the child binary is also
// compiled with -race and CGO_ENABLED=1 so race detection covers the subprocess.
func BuildBinary(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "hcp2otel")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	// No -trimpath: it changes every package's cache key, so the build would
	// recompile all the dependencies go test has just compiled.
	args := []string{"build"}
	if proofRaceEnabled {
		args = append(args, "-race")
	}
	args = append(args, "-o", binPath, "../../cmd/hcp2otel")
	cmd := exec.CommandContext(ctx, "go", args...) //nolint:gosec // builds local repo cmd
	if proofRaceEnabled {
		env := make([]string, 0, len(os.Environ())+1)
		for _, e := range os.Environ() {
			if !strings.HasPrefix(e, "CGO_ENABLED=") {
				env = append(env, e)
			}
		}
		cmd.Env = append(env, "CGO_ENABLED=1")
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build hcp2otel binary: %v\n%s", err, string(out))
	}
	return binPath
}

// ReserveAddr allocates an unused loopback TCP address.
func ReserveAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// RunningProc wraps a live compiled hcp2otel child process.
type RunningProc struct {
	cmd     *exec.Cmd
	Stdout  SyncedBuffer
	Stderr  SyncedBuffer
	done    chan struct{}
	exitErr error
}

// StartBinary launches binPath with args and extraEnv.
func StartBinary(t *testing.T, binPath string, extraEnv []string, args ...string) *RunningProc {
	t.Helper()
	cmd := exec.Command(binPath, args...) //nolint:gosec // compiled test binary path
	cmd.Env = append(os.Environ(), extraEnv...)
	rp := &RunningProc{
		cmd:  cmd,
		done: make(chan struct{}),
	}
	cmd.Stdout = &rp.Stdout
	cmd.Stderr = &rp.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", binPath, err)
	}
	go func() {
		rp.exitErr = cmd.Wait()
		close(rp.done)
	}()
	t.Cleanup(func() {
		select {
		case <-rp.done:
		default:
			_ = cmd.Process.Kill()
			<-rp.done
		}
	})
	return rp
}

// PID returns the OS process ID, or 0 if unavailable.
func (p *RunningProc) PID() int {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// stopDeadline is the product's own shutdown bound plus time for the work it
// does outside that bound (saving state, closing the store) and for a -race
// binary's one second exit delay.
const stopDeadline = app.DefaultShutdownTimeout + 5*time.Second

// StopSIGTERM sends SIGTERM, waits up to stopDeadline for a clean zero exit and
// returns the time that took. In GitHub Actions the time also goes to the job
// summary, so a passing run shows it.
func (p *RunningProc) StopSIGTERM(t *testing.T) time.Duration {
	t.Helper()
	start := time.Now()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case <-p.done:
		elapsed := time.Since(start).Round(time.Millisecond)
		reportShutdown(t, elapsed)
		if p.exitErr != nil {
			t.Fatalf("binary exited non-zero after SIGTERM: %v\nstdout:\n%s\nstderr:\n%s", p.exitErr, p.Stdout.String(), p.Stderr.String())
		}
		return elapsed
	case <-time.After(stopDeadline):
		_ = p.cmd.Process.Kill()
		<-p.done
		reportShutdown(t, time.Since(start).Round(time.Millisecond))
		t.Fatalf("binary did not exit within %s after SIGTERM\nstdout:\n%s\nstderr:\n%s", stopDeadline, p.Stdout.String(), p.Stderr.String())
		return 0
	}
}

func reportShutdown(t *testing.T, elapsed time.Duration) {
	t.Helper()
	line := fmt.Sprintf("shutdown of %s took %s (limit %s)", t.Name(), elapsed, stopDeadline)
	t.Log("MEASUREMENT " + line)
	path := os.Getenv("GITHUB_STEP_SUMMARY")
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600) //nolint:gosec // path set by GitHub Actions
	if err != nil {
		t.Logf("write job summary: %v", err)
		return
	}
	if _, err := fmt.Fprintf(f, "- %s\n", line); err != nil {
		t.Logf("write job summary: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Logf("write job summary: %v", err)
	}
}

// ProcessRSSBytes reads the resident set size in bytes for pid (/proc on Linux,
// with ps fallback).
func ProcessRSSBytes(pid int) int64 {
	if pid <= 0 {
		return 0
	}
	procStatus := fmt.Sprintf("/proc/%d/status", pid)
	if raw, err := os.ReadFile(procStatus); err == nil { //nolint:gosec // fixed /proc status path
		for line := range strings.SplitSeq(string(raw), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, parseErr := strconv.ParseInt(fields[1], 10, 64); parseErr == nil {
						return kb * 1024
					}
				}
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // pid integer
	if err != nil {
		return 0
	}
	if kb, parseErr := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); parseErr == nil {
		return kb * 1024
	}
	return 0
}

// CheckpointDBPath returns the canonical bbolt database file path inside stateDir.
func CheckpointDBPath(stateDir string) string {
	return filepath.Join(stateDir, checkpoint.DefaultDBFileName)
}

// DBSizeBytes returns the file size in bytes of the bbolt database inside stateDir.
func DBSizeBytes(stateDir string) (int64, error) {
	info, err := os.Stat(CheckpointDBPath(stateDir))
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// HTTPGet performs a short-timeout loopback GET request.
func HTTPGet(rawURL string) (int, []byte, error) {
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := client.Do(req) //nolint:gosec // loopback test listener
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

// ScrapeProm fetches and parses Prometheus text exposition from rawURL.
func ScrapeProm(rawURL string) (map[string]*dto.MetricFamily, string, error) {
	status, raw, err := HTTPGet(rawURL)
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

// SumPromScope sums gauge or counter series for family matching scope and optional orgID.
func SumPromScope(fams map[string]*dto.MetricFamily, family string, scope telemetry.Scope, orgID string) (float64, bool) {
	mf, ok := fams[family]
	if !ok {
		return 0, false
	}
	var sum float64
	found := false
	for _, m := range mf.GetMetric() {
		if PromLabel(m, "scope") != string(scope) {
			continue
		}
		if orgID != "" && PromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		found = true
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			sum += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			sum += m.GetCounter().GetValue()
		case dto.MetricType_HISTOGRAM:
			sum += float64(m.GetHistogram().GetSampleCount())
		}
	}
	return sum, found
}

// SumPromByProject returns per-project totals for family at scope="project".
func SumPromByProject(fams map[string]*dto.MetricFamily, family, orgID string) map[string]float64 {
	out := make(map[string]float64)
	mf, ok := fams[family]
	if !ok {
		return out
	}
	for _, m := range mf.GetMetric() {
		if PromLabel(m, "scope") != string(telemetry.ScopeProject) {
			continue
		}
		if orgID != "" && PromLabel(m, "hcp_organization_id") != orgID {
			continue
		}
		pid := PromLabel(m, "hcp_project_id")
		switch mf.GetType() {
		case dto.MetricType_GAUGE:
			out[pid] += m.GetGauge().GetValue()
		case dto.MetricType_COUNTER:
			out[pid] += m.GetCounter().GetValue()
		}
	}
	return out
}

// PromLabel returns the label value for name on m.
func PromLabel(m *dto.Metric, name string) string {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue()
		}
	}
	return ""
}

// CountPromSeries counts total Prometheus series across families (including histogram
// buckets, _sum, _count) and distinct admitted workspace IDs on workspace-scoped series.
func CountPromSeries(fams map[string]*dto.MetricFamily) (totalSeries int, workspaceIDs map[string]struct{}) {
	workspaceIDs = make(map[string]struct{})
	for _, mf := range fams {
		for _, m := range mf.GetMetric() {
			switch mf.GetType() {
			case dto.MetricType_HISTOGRAM:
				if h := m.GetHistogram(); h != nil {
					// Each bucket + +Inf + _sum + _count.
					totalSeries += len(h.GetBucket()) + 3
				}
			default:
				totalSeries++
			}
			if PromLabel(m, "scope") == string(telemetry.ScopeWorkspace) {
				if wsID := PromLabel(m, "hcp_workspace_id"); wsID != "" {
					workspaceIDs[wsID] = struct{}{}
				}
			}
		}
	}
	return totalSeries, workspaceIDs
}

// WaitUntil polls cond every 50ms until it returns true or timeout elapses.
func WaitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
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

// WriteSecretFile writes a secret file with 0600 permissions inside dir.
func WriteSecretFile(t *testing.T, dir, name, secret string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatalf("write secret file %q: %v", p, err)
	}
	return p
}
