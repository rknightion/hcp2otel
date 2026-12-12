package main

import (
	"bytes"
	"encoding/json"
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
