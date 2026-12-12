package telemetry

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
)

const (
	// DefaultServiceName is the fixed service.name resource attribute for hcp2otel.
	DefaultServiceName = "hcp2otel"
	// DefaultServiceVersion is used when no build version was injected.
	DefaultServiceVersion = "dev"
)

// Resource holds the OpenTelemetry resource identity attached to exported telemetry.
type Resource struct {
	ServiceName       string
	ServiceVersion    string
	ServiceInstanceID string
}

// NewResource constructs a validated Resource with service.name="hcp2otel",
// build version in service.version (defaulting to "dev" if empty), and a unique
// RFC 4122 UUID v4 service.instance.id when instanceID is empty.
func NewResource(version, instanceID string) (Resource, error) {
	v := strings.TrimSpace(version)
	if v == "" {
		v = DefaultServiceVersion
	}
	id := strings.TrimSpace(instanceID)
	if id == "" {
		var err error
		id, err = generateUUIDv4()
		if err != nil {
			return Resource{}, fmt.Errorf("%w: generate instance id: %w", ErrInvalidResource, err)
		}
	}
	res := Resource{
		ServiceName:       DefaultServiceName,
		ServiceVersion:    v,
		ServiceInstanceID: id,
	}
	if err := res.Validate(); err != nil {
		return Resource{}, err
	}
	return res, nil
}

// Validate checks that the resource identity conforms to the hcp2otel contract.
func (r Resource) Validate() error {
	if r.ServiceName != DefaultServiceName {
		return fmt.Errorf("%w: service.name must be %q, got %q", ErrInvalidResource, DefaultServiceName, r.ServiceName)
	}
	if err := ValidateSafeValue(r.ServiceVersion); err != nil {
		return fmt.Errorf("%w: service.version: %w", ErrInvalidResource, err)
	}
	if err := ValidateSafeValue(r.ServiceInstanceID); err != nil {
		return fmt.Errorf("%w: service.instance.id: %w", ErrInvalidResource, err)
	}
	return nil
}

// Attributes returns the resource identity as sorted OTLP attributes.
func (r Resource) Attributes() []Attribute {
	return []Attribute{
		{Key: AttrServiceInstanceID, Value: r.ServiceInstanceID},
		{Key: AttrServiceName, Value: r.ServiceName},
		{Key: AttrServiceVersion, Value: r.ServiceVersion},
	}
}

// PrometheusLabels returns the resource identity with Prometheus-sanitized label names.
func (r Resource) PrometheusLabels() ([]Attribute, error) {
	attrs := r.Attributes()
	out := make([]Attribute, len(attrs))
	for i, a := range attrs {
		key, err := SanitizePrometheusLabel(a.Key)
		if err != nil {
			return nil, err
		}
		out[i] = Attribute{Key: key, Value: a.Value}
	}
	return out, nil
}

func generateUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	var dst [36]byte
	hex.Encode(dst[0:8], b[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], b[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], b[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], b[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], b[10:16])
	return string(dst[:]), nil
}
