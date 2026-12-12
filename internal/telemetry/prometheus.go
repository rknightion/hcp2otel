package telemetry

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// PrometheusTranslation describes the Prometheus exposition names and label
// mappings derived from an OTLP instrument definition.
type PrometheusTranslation struct {
	OTLPName    string
	FamilyName  string
	Type        string
	SeriesNames []string
	LabelMap    map[string]string
}

// Clone returns a deep copy of the translation so callers cannot mutate
// catalogue-owned maps or slices.
func (t PrometheusTranslation) Clone() PrometheusTranslation {
	return PrometheusTranslation{
		OTLPName:    t.OTLPName,
		FamilyName:  t.FamilyName,
		Type:        t.Type,
		SeriesNames: slices.Clone(t.SeriesNames),
		LabelMap:    maps.Clone(t.LabelMap),
	}
}

// ucumToPrometheusSuffix maps UCUM base units to conventional Prometheus suffixes
// per the OpenTelemetry Prometheus compatibility specification.
var ucumToPrometheusSuffix = map[string]string{
	"s":    "_seconds",
	"ms":   "_milliseconds",
	"us":   "_microseconds",
	"ns":   "_nanoseconds",
	"min":  "_minutes",
	"h":    "_hours",
	"d":    "_days",
	"By":   "_bytes",
	"KiBy": "_kibibytes",
	"MiBy": "_mebibytes",
	"GiBy": "_gibibytes",
	"1":    "_ratio",
	"%":    "_percent",
	"Hz":   "_hertz",
}

// TranslateMetricName converts an OTLP metric name, kind and UCUM unit into
// the canonical Prometheus metric family name by translating dots to
// underscores and appending conventional unit and _total suffixes at most once.
func TranslateMetricName(otlpName string, kind InstrumentKind, unit string) (string, error) {
	if !kind.IsValid() {
		return "", fmt.Errorf("%w: invalid kind %q", ErrInvalidInstrument, kind)
	}
	base, err := sanitizePrometheusMetricName(otlpName)
	if err != nil {
		return "", err
	}
	unitSuffix, err := prometheusUnitSuffix(unit)
	if err != nil {
		return "", err
	}
	if kind == KindCounter {
		// Strip any existing _total before placing the unit suffix so
		// "<name>.total" + "s" becomes "<name>_seconds_total" and
		// "<name>.seconds.total" + "s" stays "<name>_seconds_total".
		base = strings.TrimSuffix(base, "_total")
	}
	if unitSuffix != "" && !strings.HasSuffix(base, unitSuffix) {
		base += unitSuffix
	}
	if kind == KindCounter && !strings.HasSuffix(base, "_total") {
		base += "_total"
	}
	return base, nil
}

func prometheusUnitSuffix(unit string) (string, error) {
	if unit == "" {
		return "", nil
	}
	// UCUM curly-brace annotations (e.g. "{workspace}", "{run}", "{currency}")
	// describe countable units and are omitted from Prometheus metric names.
	if strings.HasPrefix(unit, "{") && strings.HasSuffix(unit, "}") && len(unit) > 2 {
		inner := unit[1 : len(unit)-1]
		if strings.ContainsAny(inner, "{}") || strings.TrimSpace(inner) == "" {
			return "", fmt.Errorf("%w: malformed UCUM annotation unit %q", ErrInvalidInstrument, unit)
		}
		return "", nil
	}
	suffix, ok := ucumToPrometheusSuffix[unit]
	if !ok {
		return "", fmt.Errorf("%w: unsupported UCUM unit %q", ErrInvalidInstrument, unit)
	}
	return suffix, nil
}

func sanitizePrometheusMetricName(otlpName string) (string, error) {
	if otlpName == "" {
		return "", fmt.Errorf("%w: empty metric name", ErrInvalidInstrument)
	}
	var b strings.Builder
	b.Grow(len(otlpName))
	for i := 0; i < len(otlpName); i++ {
		c := otlpName[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_':
			b.WriteByte(c)
		case c >= '0' && c <= '9':
			if i == 0 {
				return "", fmt.Errorf("%w: metric name %q must not start with a digit", ErrInvalidInstrument, otlpName)
			}
			b.WriteByte(c)
		case c == '.' || c == '-':
			b.WriteByte('_')
		default:
			return "", fmt.Errorf("%w: invalid character %q in metric name %q", ErrInvalidInstrument, c, otlpName)
		}
	}
	out := b.String()
	if strings.HasPrefix(out, "_") || strings.HasSuffix(out, "_") || strings.Contains(out, "__") {
		return "", fmt.Errorf("%w: malformed metric name %q -> %q", ErrInvalidInstrument, otlpName, out)
	}
	return out, nil
}

// SanitizePrometheusLabel converts an OTLP attribute key into a valid
// Prometheus label name.
func SanitizePrometheusLabel(otlpKey string) (string, error) {
	if otlpKey == "" {
		return "", fmt.Errorf("%w: empty attribute key", ErrInvalidInstrument)
	}
	var b strings.Builder
	b.Grow(len(otlpKey))
	for i := 0; i < len(otlpKey); i++ {
		c := otlpKey[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_':
			b.WriteByte(c)
		case c >= '0' && c <= '9':
			if i == 0 {
				return "", fmt.Errorf("%w: attribute key %q must not start with a digit", ErrInvalidInstrument, otlpKey)
			}
			b.WriteByte(c)
		case c == '.' || c == '-':
			b.WriteByte('_')
		default:
			return "", fmt.Errorf("%w: invalid character %q in attribute key %q", ErrInvalidInstrument, c, otlpKey)
		}
	}
	out := b.String()
	if strings.HasPrefix(out, "__") {
		return "", fmt.Errorf("%w: label %q uses Prometheus-reserved __ prefix", ErrInvalidInstrument, out)
	}
	return out, nil
}

// TranslateInstrument computes the Prometheus family name, emitted time-series
// names and OTLP-to-Prometheus label map for a single instrument.
func TranslateInstrument(inst Instrument) (PrometheusTranslation, error) {
	family, err := TranslateMetricName(inst.Name, inst.Kind, inst.Unit)
	if err != nil {
		return PrometheusTranslation{}, fmt.Errorf("instrument %q: %w", inst.Name, err)
	}

	var series []string
	switch inst.Kind {
	case KindGauge, KindCounter:
		series = []string{family}
	case KindHistogram:
		series = []string{family + "_bucket", family + "_sum", family + "_count"}
	}

	labelMap := make(map[string]string)
	reverseLabel := make(map[string]string)
	addLabel := func(otlpKey string) error {
		promKey, err := SanitizePrometheusLabel(otlpKey)
		if err != nil {
			return fmt.Errorf("instrument %q: %w", inst.Name, err)
		}
		if inst.Kind == KindHistogram && promKey == "le" {
			return fmt.Errorf("instrument %q: %w: label %q is reserved for histogram buckets", inst.Name, ErrNameCollision, promKey)
		}
		if prev, exists := reverseLabel[promKey]; exists && prev != otlpKey {
			return fmt.Errorf("instrument %q: %w: attributes %q and %q both map to Prometheus label %q", inst.Name, ErrNameCollision, prev, otlpKey, promKey)
		}
		labelMap[otlpKey] = promKey
		reverseLabel[promKey] = otlpKey
		return nil
	}

	// Always include structural labels applicable to the instrument's scopes.
	if err := addLabel(AttrScope); err != nil {
		return PrometheusTranslation{}, err
	}
	for _, sc := range inst.AllowedScopes {
		switch sc {
		case ScopeOrganization:
			if err := addLabel(AttrOrganizationID); err != nil {
				return PrometheusTranslation{}, err
			}
		case ScopeProject:
			if err := addLabel(AttrOrganizationID); err != nil {
				return PrometheusTranslation{}, err
			}
			if err := addLabel(AttrProjectID); err != nil {
				return PrometheusTranslation{}, err
			}
		case ScopeWorkspace:
			if err := addLabel(AttrOrganizationID); err != nil {
				return PrometheusTranslation{}, err
			}
			if err := addLabel(AttrProjectID); err != nil {
				return PrometheusTranslation{}, err
			}
			if err := addLabel(AttrWorkspaceID); err != nil {
				return PrometheusTranslation{}, err
			}
		}
	}
	for _, dim := range inst.Dimensions {
		if err := addLabel(dim.Key); err != nil {
			return PrometheusTranslation{}, err
		}
	}

	return PrometheusTranslation{
		OTLPName:    inst.Name,
		FamilyName:  family,
		Type:        inst.Kind.String(),
		SeriesNames: series,
		LabelMap:    labelMap,
	}, nil
}

// CheckPrometheusCollisions verifies that no two instruments collide on their
// Prometheus family name or any emitted Prometheus series name (such as
// histogram _bucket/_sum/_count or counter _total suffixes).
func CheckPrometheusCollisions(instruments []Instrument) error {
	seenFamily := make(map[string]string, len(instruments))
	seenSeries := make(map[string]string, len(instruments)*2)

	for _, inst := range instruments {
		tr, err := TranslateInstrument(inst)
		if err != nil {
			return err
		}
		if prev, exists := seenFamily[tr.FamilyName]; exists {
			return fmt.Errorf("%w: instruments %q and %q both map to Prometheus family %q", ErrNameCollision, prev, inst.Name, tr.FamilyName)
		}
		seenFamily[tr.FamilyName] = inst.Name

		for _, s := range tr.SeriesNames {
			if prev, exists := seenSeries[s]; exists {
				return fmt.Errorf("%w: instruments %q and %q both emit Prometheus series %q", ErrNameCollision, prev, inst.Name, s)
			}
			seenSeries[s] = inst.Name
		}
		// Also guard against a histogram family base name matching another
		// metric's emitted series name directly.
		if inst.Kind == KindHistogram {
			if prev, exists := seenSeries[tr.FamilyName]; exists {
				return fmt.Errorf("%w: histogram %q base name %q collides with series from %q", ErrNameCollision, inst.Name, tr.FamilyName, prev)
			}
			seenSeries[tr.FamilyName] = inst.Name
		}
	}
	return nil
}
