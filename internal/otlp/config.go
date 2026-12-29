package otlp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

func toOTELResource(res, fallback telemetry.Resource, extra []telemetry.Attribute) (*resource.Resource, telemetry.Resource, error) {
	effective := res
	if effective.ServiceName == "" {
		effective = fallback
	}
	if err := effective.Validate(); err != nil {
		return nil, telemetry.Resource{}, fmt.Errorf("%w: invalid resource: %w", ErrInvalidConfig, err)
	}
	attrs := append(effective.Attributes(), extra...)
	kvs := make([]attribute.KeyValue, 0, len(attrs))
	for _, a := range attrs {
		kvs = append(kvs, attribute.String(a.Key, a.Value))
	}
	return resource.NewSchemaless(kvs...), effective, nil
}

func toProtoResource(res telemetry.Resource, extra []telemetry.Attribute) *resourcepb.Resource {
	attrs := append(res.Attributes(), extra...)
	kvs := make([]*commonpb.KeyValue, 0, len(attrs))
	for _, a := range attrs {
		kvs = append(kvs, &commonpb.KeyValue{
			Key: a.Key,
			Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_StringValue{StringValue: a.Value},
			},
		})
	}
	return &resourcepb.Resource{Attributes: kvs}
}

func extractHeaders(headers map[string]config.Secret) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		out[k] = v.Value()
	}
	return out
}

func resolveHTTPTarget(sig config.ResolvedOTLPSignal, defaultPath string, signalSpecific bool) (*url.URL, bool, error) {
	raw := strings.TrimSpace(sig.Endpoint)
	if raw == "" {
		return nil, false, fmt.Errorf("%w: empty OTLP HTTP endpoint", ErrInvalidConfig)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, false, fmt.Errorf("%w: invalid OTLP HTTP endpoint: %w", ErrInvalidConfig, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, false, fmt.Errorf("%w: OTLP HTTP endpoint must use http or https scheme, got %q", ErrInvalidConfig, u.Scheme)
	}
	if u.Host == "" {
		return nil, false, fmt.Errorf("%w: OTLP HTTP endpoint missing host", ErrInvalidConfig)
	}

	insecure := sig.Insecure || strings.EqualFold(u.Scheme, "http")
	if sig.Insecure {
		u.Scheme = "http"
	}

	cleanPath := strings.TrimRight(u.Path, "/")
	switch {
	case cleanPath == "":
		u.Path = defaultPath
	case !signalSpecific && !strings.HasSuffix(cleanPath, defaultPath):
		u.Path = path.Join(cleanPath, defaultPath)
	}
	return u, insecure, nil
}

func resolveGRPCTarget(sig config.ResolvedOTLPSignal) (string, bool, error) {
	raw := strings.TrimSpace(sig.Endpoint)
	if raw == "" {
		return "", false, fmt.Errorf("%w: empty OTLP gRPC endpoint", ErrInvalidConfig)
	}
	if !strings.Contains(raw, "://") {
		return raw, sig.Insecure, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("%w: invalid OTLP gRPC endpoint: %w", ErrInvalidConfig, err)
	}
	if u.Host == "" {
		return "", false, fmt.Errorf("%w: OTLP gRPC endpoint missing host", ErrInvalidConfig)
	}
	insecure := sig.Insecure || strings.EqualFold(u.Scheme, "http")
	return u.Host, insecure, nil
}

func buildTLSConfig(sig config.ResolvedOTLPSignal) (*tls.Config, error) {
	if (sig.CertFile == "") != (sig.KeyFile == "") {
		return nil, fmt.Errorf("%w: client cert_file and key_file must both be set together", ErrInvalidConfig)
	}
	if sig.CAFile == "" && sig.CertFile == "" && sig.KeyFile == "" {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if sig.CAFile != "" {
		caBytes, err := os.ReadFile(sig.CAFile)
		if err != nil {
			return nil, fmt.Errorf("%w: read CA certificate %q: %w", ErrInvalidConfig, sig.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("%w: parse CA certificate %q: no PEM certificates found", ErrInvalidConfig, sig.CAFile)
		}
		tlsCfg.RootCAs = pool
	}

	if sig.CertFile != "" && sig.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(sig.CertFile, sig.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("%w: load client keypair: %w", ErrInvalidConfig, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

// newHTTPClient builds the client used by every OTLP/HTTP exporter. It never
// follows redirects, so requests and their headers go only to the configured
// endpoint; a 3xx response is an export failure.
//
// The SDK exporters ignore their own TLS and timeout options when given a
// client, so both are applied here.
func newHTTPClient(sig config.ResolvedOTLPSignal, insecure bool, timeout time.Duration) (*http.Client, *http.Transport, error) {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if !insecure {
		tlsCfg, err := buildTLSConfig(sig)
		if err != nil {
			return nil, nil, err
		}
		tr.TLSClientConfig = tlsCfg
	}
	client := &http.Client{
		Transport: tr,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return client, tr, nil
}

func validateProtocolAndCompression(sig config.ResolvedOTLPSignal) (string, string, error) {
	proto := sig.Protocol
	if proto == "" {
		proto = config.DefaultOTLPProtocol
	}
	switch proto {
	case "http":
		proto = "http/protobuf"
	case "http/protobuf", "grpc":
	default:
		return "", "", fmt.Errorf("%w: unsupported protocol %q", ErrInvalidConfig, proto)
	}

	comp := strings.ToLower(strings.TrimSpace(sig.Compression))
	if comp == "" {
		comp = config.DefaultOTLPCompression
	}
	switch comp {
	case "none", "gzip":
	default:
		return "", "", fmt.Errorf("%w: unsupported compression %q", ErrInvalidConfig, comp)
	}
	return proto, comp, nil
}

// exportFailureReason classifies a failed delivery whose batch is kept.
func exportFailureReason(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var retryable *retryableLogError
	if errors.As(err, &retryable) {
		if retryable.timeout {
			return "timeout"
		}
		return "unavailable"
	}
	return "rejected"
}

func dropReasonFromError(err error) string {
	if err == nil {
		return telemetry.ValueUnknown
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var partial *PartialRejectionError
	if errors.As(err, &partial) {
		return "partial_rejection"
	}
	type errorTyper interface {
		ErrorType() string
	}
	var typer errorTyper
	if errors.As(err, &typer) && typer.ErrorType() == "rejected" {
		return "partial_rejection"
	}
	if strings.Contains(err.Error(), "OTLP partial success:") {
		return "partial_rejection"
	}
	return "rejected"
}
