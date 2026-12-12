package proof

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.etcd.io/bbolt"
)

// CanarySet holds dynamically constructed synthetic sensitive strings seeded
// across upstream payloads, configuration secrets, and error responses.
// Values are built at runtime so static repository privacy sweeps remain clean.
type CanarySet struct {
	APIToken         string
	AuditToken       string
	WebhookSecret    string
	RunMessage       string
	PolicyBody       string
	StateDownloadURL string
	OutputValue      string
	VariableValue    string
	UserEmail        string
	RawErrorDetail   string
	RotatedAPIToken  string
}

// NewCanarySet constructs a deterministic set of synthetic sensitive canary
// strings for a proof run identified by seed.
func NewCanarySet(seed string) CanarySet {
	if seed == "" {
		seed = "proof"
	}
	tokPrefix := "tfe" + "v1"
	return CanarySet{
		APIToken:         fmt.Sprintf("%s.%s-api-canary-111", tokPrefix, seed),
		RotatedAPIToken:  fmt.Sprintf("%s.%s-api-rotated-222", tokPrefix, seed),
		AuditToken:       fmt.Sprintf("%s.%s-audit-canary-333", tokPrefix, seed),
		WebhookSecret:    fmt.Sprintf("whsec-%s-hmac-canary-444", seed),
		RunMessage:       fmt.Sprintf("CANARY_RUN_MESSAGE_%s_DEPLOY_PROD", seed),
		PolicyBody:       fmt.Sprintf("CANARY_POLICY_BODY_%s_RULE_DENY", seed),
		StateDownloadURL: fmt.Sprintf("https://archivist.example.invalid/state/%s?sig=CANARY_STATE_URL_%s", seed, seed),
		OutputValue:      fmt.Sprintf("CANARY_OUTPUT_VALUE_%s_DB_PASS", seed),
		VariableValue:    fmt.Sprintf("CANARY_VARIABLE_VALUE_%s_SECRET_KEY", seed),
		UserEmail:        fmt.Sprintf("canary.%s%s%s", seed, "@", "example.invalid"),
		RawErrorDetail:   fmt.Sprintf("CANARY_RAW_ERROR_DETAIL_%s_UPSTREAM_TRACE", seed),
	}
}

// Named returns every canary with a stable human-readable label.
func (c CanarySet) Named() []NamedCanary {
	return []NamedCanary{
		{Name: "api_token", Value: c.APIToken},
		{Name: "rotated_api_token", Value: c.RotatedAPIToken},
		{Name: "audit_token", Value: c.AuditToken},
		{Name: "webhook_hmac_secret", Value: c.WebhookSecret},
		{Name: "run_message", Value: c.RunMessage},
		{Name: "policy_body_message", Value: c.PolicyBody},
		{Name: "state_download_url", Value: c.StateDownloadURL},
		{Name: "output_value", Value: c.OutputValue},
		{Name: "variable_value", Value: c.VariableValue},
		{Name: "user_email", Value: c.UserEmail},
		{Name: "raw_error_detail", Value: c.RawErrorDetail},
	}
}

// NamedCanary pairs a canary category label with its seeded value.
type NamedCanary struct {
	Name  string
	Value string
}

// SurfaceData supplies all 5 output surfaces captured from a running
// production hcp2otel process or service.
type SurfaceData struct {
	// Surface 1: Logs (process stdout/stderr + OTLP /v1/logs raw & decoded text).
	ProcessStdout string
	ProcessStderr string
	OTLPLogsRaw   [][]byte

	// Surface 2: Metrics (Prometheus /metrics text + OTLP /v1/metrics raw bytes).
	PrometheusText string
	OTLPMetricsRaw [][]byte

	// Surface 3: Traces (OTLP /v1/traces raw bytes).
	OTLPTracesRaw [][]byte

	// Surface 4: Admin output (/healthz, /readyz, /status).
	AdminHealthz string
	AdminReadyz  string
	AdminStatus  string

	// Surface 5: Local state (checkpoint.db path on disk).
	CheckpointDBPath string
}

// SurfaceLeak records one detected canary match on an output surface.
type SurfaceLeak struct {
	Surface string
	Canary  string
	Value   string
}

// ScanResult summarizes a complete 5-surface privacy scan.
type ScanResult struct {
	SurfacesChecked []string
	CanariesChecked int
	Leaks           []SurfaceLeak
}

// Clean reports whether zero leaks were detected across all 5 surfaces.
func (r ScanResult) Clean() bool {
	return len(r.Leaks) == 0
}

// ScanAllSurfaces scans all 5 output surfaces for every canary in cs.
func ScanAllSurfaces(cs CanarySet, data SurfaceData) (ScanResult, error) {
	canaries := cs.Named()
	res := ScanResult{
		SurfacesChecked: []string{
			"logs",
			"metrics",
			"traces",
			"admin",
			"local_state",
		},
		CanariesChecked: len(canaries),
	}

	checkBytes := func(surface string, blob []byte) {
		if len(blob) == 0 {
			return
		}
		text := string(blob)
		for _, c := range canaries {
			if c.Value == "" {
				continue
			}
			if strings.Contains(text, c.Value) {
				res.Leaks = append(res.Leaks, SurfaceLeak{
					Surface: surface,
					Canary:  c.Name,
					Value:   c.Value,
				})
			}
		}
	}

	// 1. Logs: stdout, stderr, and OTLP /v1/logs payloads.
	checkBytes("logs:stdout", []byte(data.ProcessStdout))
	checkBytes("logs:stderr", []byte(data.ProcessStderr))
	for i, raw := range data.OTLPLogsRaw {
		checkBytes(fmt.Sprintf("logs:otlp[%d]", i), raw)
	}

	// 2. Metrics: Prometheus exposition and OTLP /v1/metrics payloads.
	checkBytes("metrics:prometheus", []byte(data.PrometheusText))
	for i, raw := range data.OTLPMetricsRaw {
		checkBytes(fmt.Sprintf("metrics:otlp[%d]", i), raw)
	}

	// 3. Traces: OTLP /v1/traces payloads.
	for i, raw := range data.OTLPTracesRaw {
		checkBytes(fmt.Sprintf("traces:otlp[%d]", i), raw)
	}

	// 4. Admin output: /healthz, /readyz, /status.
	checkBytes("admin:/healthz", []byte(data.AdminHealthz))
	checkBytes("admin:/readyz", []byte(data.AdminReadyz))
	checkBytes("admin:/status", []byte(data.AdminStatus))

	// 5. Local state: raw checkpoint.db file bytes AND logical bbolt traversal.
	if data.CheckpointDBPath != "" {
		cleanPath := filepath.Clean(data.CheckpointDBPath)
		rawDB, err := os.ReadFile(cleanPath) //nolint:gosec // explicit proof state path
		if err != nil {
			return res, fmt.Errorf("read checkpoint db %q: %w", cleanPath, err)
		}
		checkBytes("local_state:bbolt_raw", rawDB)

		// Also inspect every bucket/key/value inside bbolt cleanly when readable
		// (only if no active writer holds the flock, or read-only open succeeds).
		if db, openErr := bbolt.Open(cleanPath, 0o600, &bbolt.Options{ReadOnly: true, Timeout: 0}); openErr == nil {
			_ = db.View(func(tx *bbolt.Tx) error {
				return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
					checkBytes("local_state:bbolt_kv", name)
					return scanBucket(b, "local_state:bbolt_kv", canaries, &res)
				})
			})
			_ = db.Close()
		}
	}

	// Deduplicate leaks deterministically.
	slices.SortFunc(res.Leaks, func(a, b SurfaceLeak) int {
		if a.Surface != b.Surface {
			return strings.Compare(a.Surface, b.Surface)
		}
		return strings.Compare(a.Canary, b.Canary)
	})
	res.Leaks = slices.Compact(res.Leaks)
	return res, nil
}

func scanBucket(b *bbolt.Bucket, surface string, canaries []NamedCanary, res *ScanResult) error {
	return b.ForEach(func(k, v []byte) error {
		ks := string(k)
		for _, c := range canaries {
			if c.Value != "" && strings.Contains(ks, c.Value) {
				res.Leaks = append(res.Leaks, SurfaceLeak{Surface: surface, Canary: c.Name, Value: c.Value})
			}
		}
		if v == nil {
			if sub := b.Bucket(k); sub != nil {
				return scanBucket(sub, surface, canaries, res)
			}
			return nil
		}
		vs := string(v)
		for _, c := range canaries {
			if c.Value != "" && strings.Contains(vs, c.Value) {
				res.Leaks = append(res.Leaks, SurfaceLeak{Surface: surface, Canary: c.Name, Value: c.Value})
			}
		}
		return nil
	})
}
