package config

import (
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

const (
	resourceAttributesEnv       = "OTEL_RESOURCE_ATTRIBUTES"
	maxResourceAttributes       = 32
	maxResourceAttributeLength  = 255
	resourceAttributesFieldName = "otlp.resource_attributes"
)

var resourceAttributeKeyRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_./-]*$`)

// isReservedResourceAttribute reports whether hcp2otel sets the attribute
// itself to identify the process.
func isReservedResourceAttribute(key string) bool {
	switch key {
	case "service.name", "service.version", "service.instance.id":
		return true
	}
	return false
}

// resolveResourceAttributes merges OTEL_RESOURCE_ATTRIBUTES under the YAML
// attributes. Reserved keys in the variable are ignored, not refused, because
// platforms such as the OpenTelemetry Operator set them on every container.
func (c *Config) resolveResourceAttributes(opts LoadOptions) error {
	raw, ok := lookupNonEmpty(opts.LookupEnv, resourceAttributesEnv)
	if !ok || !c.OTLP.IsEnabled() {
		return nil
	}
	merged := make(map[string]string)
	for pair := range strings.SplitSeq(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, found := strings.Cut(pair, "=")
		if !found {
			return fmt.Errorf("%s: invalid entry (expected key=value pairs)", resourceAttributesEnv)
		}
		key, err := url.PathUnescape(strings.TrimSpace(k))
		if err != nil {
			return fmt.Errorf("%s: invalid percent-encoding in a key", resourceAttributesEnv)
		}
		val, err := url.PathUnescape(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("%s: invalid percent-encoding in the value of %q", resourceAttributesEnv, key)
		}
		if !isReservedResourceAttribute(key) {
			merged[key] = val
		}
	}
	maps.Copy(merged, c.OTLP.ResourceAttributes)
	c.OTLP.ResourceAttributes = merged
	return nil
}

func validateResourceAttributes(attrs map[string]string) error {
	if len(attrs) > maxResourceAttributes {
		return fmt.Errorf("%s: %d attributes exceed the maximum of %d (%s included)", resourceAttributesFieldName, len(attrs), maxResourceAttributes, resourceAttributesEnv)
	}
	for _, k := range slices.Sorted(maps.Keys(attrs)) {
		v := attrs[k]
		switch {
		case isReservedResourceAttribute(k):
			return fmt.Errorf("%s: %q is set by hcp2otel and cannot be changed", resourceAttributesFieldName, k)
		case len(k) > maxResourceAttributeLength || !resourceAttributeKeyRe.MatchString(k):
			return fmt.Errorf("%s: invalid attribute name %q", resourceAttributesFieldName, k)
		case strings.TrimSpace(v) == "":
			return fmt.Errorf("%s: %q must not be empty", resourceAttributesFieldName, k)
		case len(v) > maxResourceAttributeLength:
			return fmt.Errorf("%s: the value of %q is longer than %d bytes", resourceAttributesFieldName, k, maxResourceAttributeLength)
		case strings.ContainsFunc(v, unicode.IsControl):
			return fmt.Errorf("%s: the value of %q contains control characters", resourceAttributesFieldName, k)
		}
	}
	return nil
}
