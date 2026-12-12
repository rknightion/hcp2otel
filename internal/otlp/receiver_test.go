package otlp_test

import (
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	logpb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type capturedSignalMeta struct {
	Headers    http.Header
	GRPCMeta   metadata.MD
	ContentEnc string
	ReceivedAt time.Time
}

type receiverResponseBehavior struct {
	HTTPStatus      int
	HTTPBody        []byte
	PartialRejected int64
	PartialMessage  string
	GRPCError       error
	BlockChan       chan struct{}
	Delay           time.Duration
}

type localOTLPReceiver struct {
	mu sync.Mutex

	metricsReqs []*collectormetricspb.ExportMetricsServiceRequest
	logsReqs    []*collectorlogspb.ExportLogsServiceRequest
	tracesReqs  []*collectortracepb.ExportTraceServiceRequest
	meta        []capturedSignalMeta

	metricsBehavior func(call int) receiverResponseBehavior
	logsBehavior    func(call int) receiverResponseBehavior
	tracesBehavior  func(call int) receiverResponseBehavior

	metricsCalls int
	logsCalls    int
	tracesCalls  int

	httpServer *httptest.Server
	grpcServer *grpc.Server
	grpcAddr   string
	grpcLis    net.Listener
}

func newLocalOTLPReceiver(t *testing.T, tlsServerCfg *tls.Config) *localOTLPReceiver {
	t.Helper()
	r := &localOTLPReceiver{}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics", r.handleHTTPMetrics)
	mux.HandleFunc("/v1/logs", r.handleHTTPLogs)
	mux.HandleFunc("/v1/traces", r.handleHTTPTraces)

	if tlsServerCfg != nil {
		srv := httptest.NewUnstartedServer(mux)
		srv.TLS = tlsServerCfg
		srv.StartTLS()
		r.httpServer = srv
	} else {
		r.httpServer = httptest.NewServer(mux)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc: %v", err)
	}
	r.grpcLis = lis
	r.grpcAddr = lis.Addr().String()

	var grpcOpts []grpc.ServerOption
	if tlsServerCfg != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsServerCfg)))
	}
	r.grpcServer = grpc.NewServer(grpcOpts...)
	collectormetricspb.RegisterMetricsServiceServer(r.grpcServer, &grpcMetricsServer{r: r})
	collectorlogspb.RegisterLogsServiceServer(r.grpcServer, &grpcLogsServer{r: r})
	collectortracepb.RegisterTraceServiceServer(r.grpcServer, &grpcTraceServer{r: r})

	go func() {
		_ = r.grpcServer.Serve(lis)
	}()

	t.Cleanup(func() {
		r.httpServer.Close()
		r.grpcServer.Stop()
		_ = r.grpcLis.Close()
	})
	return r
}

func (r *localOTLPReceiver) HTTPURL() string {
	return r.httpServer.URL
}

func (r *localOTLPReceiver) GRPCAddr() string {
	return r.grpcAddr
}

func (r *localOTLPReceiver) MetricsCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.metricsReqs)
}

func (r *localOTLPReceiver) LogsCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.logsReqs)
}

func (r *localOTLPReceiver) TracesCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.tracesReqs)
}

func (r *localOTLPReceiver) SnapshotCaptured() ([]*collectormetricspb.ExportMetricsServiceRequest, []*collectorlogspb.ExportLogsServiceRequest, []*collectortracepb.ExportTraceServiceRequest, []capturedSignalMeta) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := append([]*collectormetricspb.ExportMetricsServiceRequest(nil), r.metricsReqs...)
	l := append([]*collectorlogspb.ExportLogsServiceRequest(nil), r.logsReqs...)
	tr := append([]*collectortracepb.ExportTraceServiceRequest(nil), r.tracesReqs...)
	meta := append([]capturedSignalMeta(nil), r.meta...)
	return m, l, tr, meta
}

func (r *localOTLPReceiver) allResourceMetrics() []*metricpb.ResourceMetrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*metricpb.ResourceMetrics
	for _, req := range r.metricsReqs {
		out = append(out, req.GetResourceMetrics()...)
	}
	return out
}

func (r *localOTLPReceiver) allLogRecords() []*logpb.LogRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*logpb.LogRecord
	for _, req := range r.logsReqs {
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				out = append(out, sl.GetLogRecords()...)
			}
		}
	}
	return out
}

func (r *localOTLPReceiver) allSpans() []*tracepb.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*tracepb.Span
	for _, req := range r.tracesReqs {
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				out = append(out, ss.GetSpans()...)
			}
		}
	}
	return out
}

func readHTTPProtobufBody(req *http.Request) ([]byte, error) {
	var rd io.Reader = req.Body
	if req.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(req.Body)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		rd = gz
	}
	return io.ReadAll(rd)
}

func applyBehaviorWait(ctx context.Context, beh receiverResponseBehavior) {
	if beh.BlockChan != nil {
		select {
		case <-beh.BlockChan:
		case <-ctx.Done():
		}
	}
	if beh.Delay > 0 {
		t := time.NewTimer(beh.Delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
		}
	}
}

func (r *localOTLPReceiver) handleHTTPMetrics(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.metricsCalls++
	call := r.metricsCalls
	behFn := r.metricsBehavior
	r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(req.Context(), beh)

	if beh.HTTPStatus >= 400 {
		w.WriteHeader(beh.HTTPStatus)
		_, _ = w.Write(beh.HTTPBody)
		return
	}

	raw, err := readHTTPProtobufBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pbReq collectormetricspb.ExportMetricsServiceRequest
	if err := proto.Unmarshal(raw, &pbReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.metricsReqs = append(r.metricsReqs, &pbReq)
	r.meta = append(r.meta, capturedSignalMeta{
		Headers:    req.Header.Clone(),
		ContentEnc: req.Header.Get("Content-Encoding"),
		ReceivedAt: time.Now(),
	})
	r.mu.Unlock()

	resp := &collectormetricspb.ExportMetricsServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectormetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: beh.PartialRejected,
			ErrorMessage:       beh.PartialMessage,
		}
	}
	writeProtoHTTPResponse(w, resp)
}

func (r *localOTLPReceiver) handleHTTPLogs(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.logsCalls++
	call := r.logsCalls
	behFn := r.logsBehavior
	r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(req.Context(), beh)

	if beh.HTTPStatus >= 400 {
		w.WriteHeader(beh.HTTPStatus)
		_, _ = w.Write(beh.HTTPBody)
		return
	}

	raw, err := readHTTPProtobufBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pbReq collectorlogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(raw, &pbReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.logsReqs = append(r.logsReqs, &pbReq)
	r.meta = append(r.meta, capturedSignalMeta{
		Headers:    req.Header.Clone(),
		ContentEnc: req.Header.Get("Content-Encoding"),
		ReceivedAt: time.Now(),
	})
	r.mu.Unlock()

	resp := &collectorlogspb.ExportLogsServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectorlogspb.ExportLogsPartialSuccess{
			RejectedLogRecords: beh.PartialRejected,
			ErrorMessage:       beh.PartialMessage,
		}
	}
	writeProtoHTTPResponse(w, resp)
}

func (r *localOTLPReceiver) handleHTTPTraces(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.tracesCalls++
	call := r.tracesCalls
	behFn := r.tracesBehavior
	r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(req.Context(), beh)

	if beh.HTTPStatus >= 400 {
		w.WriteHeader(beh.HTTPStatus)
		_, _ = w.Write(beh.HTTPBody)
		return
	}

	raw, err := readHTTPProtobufBody(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var pbReq collectortracepb.ExportTraceServiceRequest
	if err := proto.Unmarshal(raw, &pbReq); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	r.mu.Lock()
	r.tracesReqs = append(r.tracesReqs, &pbReq)
	r.meta = append(r.meta, capturedSignalMeta{
		Headers:    req.Header.Clone(),
		ContentEnc: req.Header.Get("Content-Encoding"),
		ReceivedAt: time.Now(),
	})
	r.mu.Unlock()

	resp := &collectortracepb.ExportTraceServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectortracepb.ExportTracePartialSuccess{
			RejectedSpans: beh.PartialRejected,
			ErrorMessage:  beh.PartialMessage,
		}
	}
	writeProtoHTTPResponse(w, resp)
}

func writeProtoHTTPResponse(w http.ResponseWriter, msg proto.Message) {
	b, _ := proto.Marshal(msg)
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

type grpcMetricsServer struct {
	collectormetricspb.UnimplementedMetricsServiceServer
	r *localOTLPReceiver
}

func (s *grpcMetricsServer) Export(ctx context.Context, req *collectormetricspb.ExportMetricsServiceRequest) (*collectormetricspb.ExportMetricsServiceResponse, error) {
	s.r.mu.Lock()
	s.r.metricsCalls++
	call := s.r.metricsCalls
	behFn := s.r.metricsBehavior
	s.r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(ctx, beh)
	if beh.GRPCError != nil {
		return nil, beh.GRPCError
	}
	md, _ := metadata.FromIncomingContext(ctx)
	s.r.mu.Lock()
	s.r.metricsReqs = append(s.r.metricsReqs, proto.Clone(req).(*collectormetricspb.ExportMetricsServiceRequest))
	s.r.meta = append(s.r.meta, capturedSignalMeta{GRPCMeta: md.Copy(), ReceivedAt: time.Now()})
	s.r.mu.Unlock()

	resp := &collectormetricspb.ExportMetricsServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectormetricspb.ExportMetricsPartialSuccess{
			RejectedDataPoints: beh.PartialRejected,
			ErrorMessage:       beh.PartialMessage,
		}
	}
	return resp, nil
}

type grpcLogsServer struct {
	collectorlogspb.UnimplementedLogsServiceServer
	r *localOTLPReceiver
}

func (s *grpcLogsServer) Export(ctx context.Context, req *collectorlogspb.ExportLogsServiceRequest) (*collectorlogspb.ExportLogsServiceResponse, error) {
	s.r.mu.Lock()
	s.r.logsCalls++
	call := s.r.logsCalls
	behFn := s.r.logsBehavior
	s.r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(ctx, beh)
	if beh.GRPCError != nil {
		return nil, beh.GRPCError
	}
	md, _ := metadata.FromIncomingContext(ctx)
	s.r.mu.Lock()
	s.r.logsReqs = append(s.r.logsReqs, proto.Clone(req).(*collectorlogspb.ExportLogsServiceRequest))
	s.r.meta = append(s.r.meta, capturedSignalMeta{GRPCMeta: md.Copy(), ReceivedAt: time.Now()})
	s.r.mu.Unlock()

	resp := &collectorlogspb.ExportLogsServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectorlogspb.ExportLogsPartialSuccess{
			RejectedLogRecords: beh.PartialRejected,
			ErrorMessage:       beh.PartialMessage,
		}
	}
	return resp, nil
}

type grpcTraceServer struct {
	collectortracepb.UnimplementedTraceServiceServer
	r *localOTLPReceiver
}

func (s *grpcTraceServer) Export(ctx context.Context, req *collectortracepb.ExportTraceServiceRequest) (*collectortracepb.ExportTraceServiceResponse, error) {
	s.r.mu.Lock()
	s.r.tracesCalls++
	call := s.r.tracesCalls
	behFn := s.r.tracesBehavior
	s.r.mu.Unlock()

	var beh receiverResponseBehavior
	if behFn != nil {
		beh = behFn(call)
	}
	applyBehaviorWait(ctx, beh)
	if beh.GRPCError != nil {
		return nil, beh.GRPCError
	}
	md, _ := metadata.FromIncomingContext(ctx)
	s.r.mu.Lock()
	s.r.tracesReqs = append(s.r.tracesReqs, proto.Clone(req).(*collectortracepb.ExportTraceServiceRequest))
	s.r.meta = append(s.r.meta, capturedSignalMeta{GRPCMeta: md.Copy(), ReceivedAt: time.Now()})
	s.r.mu.Unlock()

	resp := &collectortracepb.ExportTraceServiceResponse{}
	if beh.PartialRejected > 0 || beh.PartialMessage != "" {
		resp.PartialSuccess = &collectortracepb.ExportTracePartialSuccess{
			RejectedSpans: beh.PartialRejected,
			ErrorMessage:  beh.PartialMessage,
		}
	}
	return resp, nil
}

type testMTLSMaterial struct {
	ServerTLS  *tls.Config
	CAFile     string
	ClientCert string
	ClientKey  string
}

func generateTestMTLS(t *testing.T) testMTLSMaterial {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-otlp-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write ca.pem: %v", err)
	}

	signCert := func(cn string, serial int64, ips []net.IP, eku []x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen key: %v", err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  eku,
			IPAddresses:  ips,
			DNSNames:     []string{"localhost"},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &k.PublicKey, caKey)
		if err != nil {
			t.Fatalf("sign cert: %v", err)
		}
		keyDER, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatalf("marshal key: %v", err)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatalf("load pair: %v", err)
		}
		return pair, certPEM, keyPEM
	}

	srvPair, _, _ := signCert("127.0.0.1", 2, []net.IP{net.ParseIP("127.0.0.1")}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	_, cliCertPEM, cliKeyPEM := signCert("hcp2otel-client", 3, nil, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	cliCertFile := filepath.Join(dir, "client.pem")
	cliKeyFile := filepath.Join(dir, "client.key")
	if err := os.WriteFile(cliCertFile, cliCertPEM, 0o600); err != nil {
		t.Fatalf("write client cert: %v", err)
	}
	if err := os.WriteFile(cliKeyFile, cliKeyPEM, 0o600); err != nil {
		t.Fatalf("write client key: %v", err)
	}

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	return testMTLSMaterial{
		ServerTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{srvPair},
			ClientCAs:    pool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		},
		CAFile:     caFile,
		ClientCert: cliCertFile,
		ClientKey:  cliKeyFile,
	}
}
