package app_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"go.yaml.in/yaml/v4"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

type registryMetric struct {
	Name       string `yaml:"metric_name"`
	Instrument string `yaml:"instrument"`
	Unit       string `yaml:"unit"`
	Attributes []struct {
		Ref   string `yaml:"ref"`
		Level any    `yaml:"requirement_level"`
	} `yaml:"attributes"`
}

// TestCatalogueMatchesTelemetryRegistry compares the instruments the service
// registers with telemetry/registry. The generated constants keep names, units
// and descriptions in step. This covers what they cannot: a metric in only one of
// the two, its kind and its attributes.
func TestCatalogueMatchesTelemetryRegistry(t *testing.T) {
	var doc struct {
		Groups []registryMetric `yaml:"groups"`
	}
	readRegistry(t, "metrics.yaml", &doc)
	var shared struct {
		Imports struct {
			Metrics []string `yaml:"metrics"`
		} `yaml:"imports"`
	}
	readRegistry(t, "shared.yaml", &shared)

	cat, err := app.BuildCatalogue()
	if err != nil {
		t.Fatal(err)
	}

	// The shared registry defines the imported metrics, so only their presence is
	// checked here. The target info metric belongs to the Prometheus exporter.
	declared := map[string]bool{"hcp2otel.target.info": true}
	for _, name := range shared.Imports.Metrics {
		declared[name] = true
		if _, ok := cat.Lookup(name); !ok {
			t.Errorf("shared.yaml imports %s but the catalogue does not register it", name)
		}
	}

	scopeAttrs := []string{telemetry.AttrScope, telemetry.AttrOrganizationID, telemetry.AttrProjectID, telemetry.AttrWorkspaceID}
	for _, m := range doc.Groups {
		if m.Name == "hcp2otel.target.info" {
			continue
		}
		declared[m.Name] = true
		inst, ok := cat.Lookup(m.Name)
		if !ok {
			t.Errorf("%s is in the registry but not in the catalogue", m.Name)
			continue
		}
		if string(inst.Kind) != m.Instrument || inst.Unit != m.Unit {
			t.Errorf("%s is a %s in %s, registry says %s in %s", m.Name, inst.Kind, inst.Unit, m.Instrument, m.Unit)
		}
		want := map[string]bool{}
		for _, a := range m.Attributes {
			if !slices.Contains(scopeAttrs, a.Ref) {
				want[a.Ref] = a.Level == "required"
			}
		}
		for _, d := range inst.Dimensions {
			required, ok := want[d.Key]
			if !ok {
				t.Errorf("%s: attribute %s is missing from the registry", m.Name, d.Key)
			} else if required != d.Required {
				t.Errorf("%s: attribute %s required = %v, registry says %v", m.Name, d.Key, d.Required, required)
			}
			delete(want, d.Key)
		}
		for key := range want {
			t.Errorf("%s: registry attribute %s is not in the catalogue", m.Name, key)
		}
	}
	for _, inst := range cat.Instruments() {
		if !declared[inst.Name] {
			t.Errorf("%s is in the catalogue but not in the registry", inst.Name)
		}
	}
}

func readRegistry(t *testing.T, name string, out any) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "telemetry", "registry", name))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(data, out); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}
