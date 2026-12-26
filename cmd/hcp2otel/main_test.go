package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type cliCase struct {
	Name       string   `json:"name"`
	Args       []string `json:"args"`
	WantExit   int      `json:"want_exit"`
	WantStdout string   `json:"want_stdout"`
	WantStderr string   `json:"want_stderr"`
}

func TestCLIFixtures(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "cli_cases.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	var cases []cliCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	if len(cases) == 0 {
		t.Fatal("fixture must contain at least one case")
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			gotExit := run(tc.Args, &stdout, &stderr)
			if gotExit != tc.WantExit {
				t.Errorf("exit = %d, want %d (stderr=%q)", gotExit, tc.WantExit, stderr.String())
			}
			if tc.WantStdout != "" && !strings.Contains(stdout.String(), tc.WantStdout) {
				t.Errorf("stdout = %q, want substring %q", stdout.String(), tc.WantStdout)
			}
			if tc.WantStderr != "" && !strings.Contains(stderr.String(), tc.WantStderr) {
				t.Errorf("stderr = %q, want substring %q", stderr.String(), tc.WantStderr)
			}
		})
	}
}

func TestCLI_DaemonLogging(t *testing.T) {
	t.Setenv("CLI_LOG_TEST_TOKEN", "synthetic-log-fixture")
	for _, tc := range []struct {
		name     string
		logYAML  string
		badField string
	}{
		{name: "debug_json", logYAML: "log: {level: debug, format: json}\n"},
		{name: "default"},
		{name: "invalid_level", logYAML: "log: {level: verbose}\n", badField: "log.level"},
		{name: "invalid_format", logYAML: "log: {format: ''}\n", badField: "log.format"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfgPath := filepath.Join(dir, "config.yaml")
			adminAddr := reserveFreeLoopbackAddr(t)
			promAddr := reserveFreeLoopbackAddr(t)
			cfgYAML := fmt.Sprintf(`
terraform:
  api_url: http://127.0.0.1:1
  organizations:
    - name: example
      token_env: CLI_LOG_TEST_TOKEN
otlp:
  enabled: false
prometheus:
  enabled: true
  listen: %q
checkpoint:
  directory: %q
admin:
  listen: %q
`, promAddr, dir, adminAddr) + tc.logYAML
			if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
				t.Fatal(err)
			}

			var out, stderr bytes.Buffer
			args := []string{"--config", cfgPath}
			if tc.badField != "" {
				code := run(append(args, "--check-config"), &out, &stderr)
				if code != 1 || !strings.Contains(stderr.String(), tc.badField+" must be") {
					t.Fatalf("check-config exit = %d, stderr = %q, want validation failure for %s", code, stderr.String(), tc.badField)
				}
				return
			}

			// An already-cancelled context shuts down after startup without waiting for polls.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if code := runContext(ctx, args, &out, &stderr); code != 0 {
				t.Fatalf("daemon exit = %d, stderr = %q", code, stderr.String())
			}
			if out.Len() != 0 {
				t.Fatalf("unexpected stdout: %q", out.String())
			}
			if tc.logYAML == "" {
				if strings.Contains(stderr.String(), "starting daemon") {
					t.Fatalf("unexpected debug diagnostic at the default level: %q", stderr.String())
				}
				return
			}
			for line := range strings.Lines(stderr.String()) {
				var record struct{ Level, Msg string }
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					t.Fatalf("stderr is not JSON lines: %q", stderr.String())
				}
				if record.Level == "DEBUG" && record.Msg == "starting daemon" {
					return
				}
			}
			t.Fatalf("missing JSON debug diagnostic on stderr: %q", stderr.String())
		})
	}
}

func TestCLI_Healthcheck(t *testing.T) {
	for _, tc := range []struct {
		status int
		exit   int
	}{
		{status: http.StatusOK, exit: 0},
		{status: http.StatusServiceUnavailable, exit: 1},
		{status: http.StatusFound, exit: 1},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/other":
					w.WriteHeader(http.StatusOK)
				case r.Method != http.MethodGet || r.URL.Path != "/readyz":
					w.WriteHeader(http.StatusNotFound)
				default:
					w.Header().Set("Location", "/other")
					w.WriteHeader(tc.status)
				}
			}))
			t.Cleanup(server.Close)
			_, port, err := net.SplitHostPort(server.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			cfgPath := filepath.Join(dir, "config.yaml")
			cfgYAML := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      token_file: %q
admin:
  listen: "0.0.0.0:%s"
`, filepath.Join(dir, "not-mounted"), port)
			if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
				t.Fatal(err)
			}
			var stdout, stderr bytes.Buffer
			if exit := run([]string{"-healthcheck", "--config", cfgPath}, &stdout, &stderr); exit != tc.exit {
				t.Fatalf("healthcheck exit = %d, want %d (stderr: %q)", exit, tc.exit, stderr.String())
			}
			if tc.exit != 0 && !strings.Contains(stderr.String(), fmt.Sprintf("HTTP %d", tc.status)) {
				t.Fatalf("healthcheck stderr = %q, want HTTP status %d", stderr.String(), tc.status)
			}
		})
	}
}

func TestCLI_CheckConfigAndFlags(t *testing.T) {
	t.Run("help_lists_config_flags", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := run([]string{"--help"}, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
		if !strings.Contains(errBuf.String(), "-check-config") || !strings.Contains(errBuf.String(), "-config") {
			t.Fatalf("help output missing expected flags: %q", errBuf.String())
		}
	})

	t.Run("check_config_requires_config_flag", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := run([]string{"--check-config"}, &out, &errBuf)
		if code == 0 {
			t.Fatalf("expected non-zero exit when --config is omitted")
		}
	})

	t.Run("valid_two_orgs_and_canary_absent", func(t *testing.T) {
		const (
			canary1 = "CANARY_CLI_SECRET_ALPHA_999"
			canary2 = "CANARY_CLI_SECRET_BETA_888"
		)
		dir := t.TempDir()
		tokFile := filepath.Join(dir, "tok")
		if err := os.WriteFile(tokFile, []byte(canary1+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CLI_SANDBOX_TOK", canary2)

		cfgPath := filepath.Join(dir, "valid.yaml")
		cfgYAML := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      principal: shared-reader
      token_file: %q
    - name: sandbox
      principal: shared-reader
      token_env: CLI_SANDBOX_TOK
otlp:
  enabled: true
  endpoint: https://collector.example:4318
  protocol: http/protobuf
prometheus:
  enabled: true
  listen: 127.0.0.1:9464
`, tokFile)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var out, errBuf bytes.Buffer
		code := run([]string{"--check-config", "--config", cfgPath}, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit = %d, want 0 (stderr: %s)", code, errBuf.String())
		}
		if errBuf.Len() != 0 {
			t.Fatalf("unexpected stderr on valid config: %q", errBuf.String())
		}
		if !strings.Contains(out.String(), "2 organization(s)") {
			t.Fatalf("unexpected stdout: %q", out.String())
		}
		for _, c := range []string{canary1, canary2} {
			if strings.Contains(out.String(), c) || strings.Contains(errBuf.String(), c) {
				t.Fatalf("canary %q leaked to output", c)
			}
		}
	})

	t.Run("invalid_config_never_leaks_canary", func(t *testing.T) {
		const canary = "CANARY_CLI_FAIL_SECRET_777"
		dir := t.TempDir()
		tokFile := filepath.Join(dir, "tok")
		if err := os.WriteFile(tokFile, []byte(canary), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "Authorization=Bearer "+canary)

		cfgPath := filepath.Join(dir, "invalid.yaml")
		cfgYAML := fmt.Sprintf(`
terraform:
  organizations:
    - name: example
      token_file: %q
      audit:
        enabled: true
        token_file: %q
otlp:
  enabled: false
prometheus:
  enabled: true
`, tokFile, tokFile)
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}

		var out, errBuf bytes.Buffer
		code := run([]string{"--check-config", "--config", cfgPath}, &out, &errBuf)
		if code == 0 {
			t.Fatalf("expected non-zero exit for audit without OTLP log sink")
		}
		if strings.Contains(out.String(), canary) || strings.Contains(errBuf.String(), canary) {
			t.Fatalf("canary %q leaked on failure path! stdout=%q stderr=%q", canary, out.String(), errBuf.String())
		}
	})

	t.Run("zero_overlap_valid_via_check_config", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("CLI_ZERO_OVERLAP_TOK", "tok-zero")
		cfgPath := filepath.Join(dir, "zero-overlap.yaml")
		cfgYAML := `
terraform:
  organizations:
    - name: example
      token_env: CLI_ZERO_OVERLAP_TOK
      audit:
        enabled: true
        token_env: CLI_ZERO_OVERLAP_TOK
        overlap: 0s
otlp:
  endpoint: https://collector.example:4318
scheduler:
  runs_overlap: 0s
`
		if err := os.WriteFile(cfgPath, []byte(cfgYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		var out, errBuf bytes.Buffer
		code := run([]string{"--check-config", "--config", cfgPath}, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit = %d, want 0 (stderr: %s)", code, errBuf.String())
		}
	})
}
