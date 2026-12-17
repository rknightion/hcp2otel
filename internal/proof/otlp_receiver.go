package proof

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// OTLPReceiver is a local HTTP/protobuf OTLP collector for metrics, logs, and
// traces supporting fault injection and full payload inspection.
type OTLPReceiver struct {
	server *httptest.Server

	mu              sync.Mutex
	metricRequests  []*collectormetricspb.ExportMetricsServiceRequest
	logRequests     []*collectorlogspb.ExportLogsServiceRequest
	traceRequests   []*collectortracepb.ExportTraceServiceRequest
	metricsRaw      [][]byte
	logsRaw         [][]byte
	tracesRaw       [][]byte
	logsStatus      int
	metricsStatus   int
	logsRejected    int64
	failedSnapshots int
}

// NewOTLPReceiver starts an httptest.Server listening on loopback.
func NewOTLPReceiver(t *testing.T) *OTLPReceiver {
	t.Helper()
	r := &OTLPReceiver{}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", r.handleMetrics)
	mux.HandleFunc("/v1/logs", r.handleLogs)
	mux.HandleFunc("/v1/traces", r.handleTraces)
	r.server = httptest.NewServer(mux)
	t.Cleanup(r.server.Close)
	return r
}

// URL returns the base HTTP endpoint URL of the OTLP receiver.
func (r *OTLPReceiver) URL() string {
	return r.server.URL
}

// SetLogsStatus configures a non-200 HTTP status returned by /v1/logs (0 resets to 200 OK).
func (r *OTLPReceiver) SetLogsStatus(code int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logsStatus = code
}

// SetMetricsStatus configures a non-200 HTTP status returned by /v1/metrics (0 resets to 200 OK).
func (r *OTLPReceiver) SetMetricsStatus(code int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metricsStatus = code
}

// SetLogsRejectedCount configures PartialSuccess.RejectedLogRecords on /v1/logs.
func (r *OTLPReceiver) SetLogsRejectedCount(n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logsRejected = n
}

// Reset clears captured requests while preserving fault configuration.
func (r *OTLPReceiver) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metricRequests = nil
	r.logRequests = nil
	r.traceRequests = nil
	r.metricsRaw = nil
	r.logsRaw = nil
	r.tracesRaw = nil
	r.logsRejected = 0
	r.failedSnapshots = 0
}

func (r *OTLPReceiver) handleMetrics(w http.ResponseWriter, req *http.Request) {
	body, err := readOTLPHTTPBody(req)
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
	failCode := r.metricsStatus
	if failCode == 0 {
		r.metricRequests = append(r.metricRequests, &pb)
		r.metricsRaw = append(r.metricsRaw, body)
	}
	r.mu.Unlock()

	if failCode != 0 {
		http.Error(w, "otlp metrics sink unavailable", failCode)
		return
	}
	writeOTLPProto(w, &collectormetricspb.ExportMetricsServiceResponse{})
}

func (r *OTLPReceiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	body, err := readOTLPHTTPBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	failCode := r.logsStatus
	rejected := r.logsRejected
	if failCode == 0 {
		r.logRequests = append(r.logRequests, &pb)
		r.logsRaw = append(r.logsRaw, body)
	} else {
		for _, rl := range pb.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				for _, lr := range sl.LogRecords {
					if lr.GetEventName() == "hcp.terraform.workspace.snapshot" {
						r.failedSnapshots++
					}
				}
			}
		}
	}
	r.mu.Unlock()

	if failCode != 0 {
		http.Error(w, "otlp logs sink unavailable", failCode)
		return
	}

	resp := &collectorlogspb.ExportLogsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collectorlogspb.ExportLogsPartialSuccess{
			RejectedLogRecords: rejected,
			ErrorMessage:       "partial rejection",
		}
	}
	writeOTLPProto(w, resp)
}

func (r *OTLPReceiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	body, err := readOTLPHTTPBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pb collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &pb); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.traceRequests = append(r.traceRequests, &pb)
	r.tracesRaw = append(r.tracesRaw, body)
	r.mu.Unlock()

	writeOTLPProto(w, &collectortracepb.ExportTraceServiceResponse{})
}

func readOTLPHTTPBody(req *http.Request) ([]byte, error) {
	var rd io.Reader = req.Body
	if strings.EqualFold(req.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		rd = gz
	}
	return io.ReadAll(io.LimitReader(rd, 64<<20))
}

func writeOTLPProto(w http.ResponseWriter, msg proto.Message) {
	raw, _ := proto.Marshal(msg)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

// MetricsCount returns the number of accepted OTLP metric batches.
func (r *OTLPReceiver) MetricsCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.metricRequests)
}

// LatestMetrics returns the most recently accepted OTLP metrics batch.
func (r *OTLPReceiver) LatestMetrics() *collectormetricspb.ExportMetricsServiceRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.metricRequests) == 0 {
		return nil
	}
	return r.metricRequests[len(r.metricRequests)-1]
}

// HasMetric reports whether any accepted OTLP metrics batch contains metricName
// with at least one data point.
func (r *OTLPReceiver) HasMetric(metricName string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, req := range r.metricRequests {
		for _, rm := range req.ResourceMetrics {
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					if m.GetName() != metricName {
						continue
					}
					if len(otlpNumberDataPoints(m)) > 0 {
						return true
					}
					if h, ok := m.Data.(*metricspb.Metric_Histogram); ok && h.Histogram != nil && len(h.Histogram.GetDataPoints()) > 0 {
						return true
					}
				}
			}
		}
	}
	return false
}

// AllLogs returns all accepted OTLP LogRecords in delivery order.
func (r *OTLPReceiver) AllLogs() []*logpb.LogRecord {
	logs, _ := r.logsSince(0)
	return logs
}

// logsSince returns records from newly accepted requests and the next request
// index. A cursor is valid until Reset clears the captured requests.
func (r *OTLPReceiver) logsSince(index int) ([]*logpb.LogRecord, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*logpb.LogRecord
	for _, req := range r.logRequests[index:] {
		for _, rl := range req.ResourceLogs {
			for _, sl := range rl.ScopeLogs {
				out = append(out, sl.LogRecords...)
			}
		}
	}
	return out, len(r.logRequests)
}

// AllSpans returns all accepted OTLP trace spans in delivery order.
func (r *OTLPReceiver) AllSpans() []*tracepb.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*tracepb.Span
	for _, req := range r.traceRequests {
		for _, rt := range req.ResourceSpans {
			for _, st := range rt.ScopeSpans {
				out = append(out, st.Spans...)
			}
		}
	}
	return out
}

// RawPayloads returns copies of captured raw protobuf payloads per signal.
func (r *OTLPReceiver) RawPayloads() (metricsRaw, logsRaw, tracesRaw [][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	metricsRaw = append([][]byte(nil), r.metricsRaw...)
	logsRaw = append([][]byte(nil), r.logsRaw...)
	tracesRaw = append([][]byte(nil), r.tracesRaw...)
	return metricsRaw, logsRaw, tracesRaw
}

// SumOTLPScope sums gauge or sum datapoints matching metricName, scope, and orgID.
func SumOTLPScope(req *collectormetricspb.ExportMetricsServiceRequest, metricName string, scope telemetry.Scope, orgID string) (float64, bool) {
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
				for _, dp := range otlpNumberDataPoints(m) {
					if OTLPAttr(dp.Attributes, telemetry.AttrScope) != string(scope) {
						continue
					}
					if orgID != "" && OTLPAttr(dp.Attributes, telemetry.AttrOrganizationID) != orgID {
						continue
					}
					found = true
					sum += otlpNumberValue(dp)
				}
			}
		}
	}
	return sum, found
}

// CountOTLPDataPoints returns total data points and distinct workspace IDs on workspace-scoped points.
func CountOTLPDataPoints(req *collectormetricspb.ExportMetricsServiceRequest) (totalPoints int, workspaceSeriesIDs map[string]struct{}) {
	workspaceSeriesIDs = make(map[string]struct{})
	if req == nil {
		return 0, workspaceSeriesIDs
	}
	for _, rm := range req.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				for _, dp := range otlpNumberDataPoints(m) {
					totalPoints++
					if OTLPAttr(dp.Attributes, telemetry.AttrScope) == string(telemetry.ScopeWorkspace) {
						if wsID := OTLPAttr(dp.Attributes, telemetry.AttrWorkspaceID); wsID != "" {
							workspaceSeriesIDs[wsID] = struct{}{}
						}
					}
				}
				if h, ok := m.Data.(*metricspb.Metric_Histogram); ok && h.Histogram != nil {
					totalPoints += len(h.Histogram.GetDataPoints())
				}
			}
		}
	}
	return totalPoints, workspaceSeriesIDs
}

// OTLPAttr returns the string attribute value for key.
func OTLPAttr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func otlpNumberDataPoints(m *metricspb.Metric) []*metricspb.NumberDataPoint {
	switch d := m.Data.(type) {
	case *metricspb.Metric_Gauge:
		return d.Gauge.GetDataPoints()
	case *metricspb.Metric_Sum:
		return d.Sum.GetDataPoints()
	default:
		return nil
	}
}

func otlpNumberValue(dp *metricspb.NumberDataPoint) float64 {
	switch v := dp.Value.(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}
