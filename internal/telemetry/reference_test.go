package telemetry_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
)

// The module gauges live with their collector. Include the same definitions
// in the reference and both wire-format fixtures as in the running service.
func referenceCatalogue(t *testing.T) *telemetry.Catalogue {
	t.Helper()
	var modules []telemetry.Instrument
	for _, inst := range registry.ExtraInstruments() {
		if inst.Default == telemetry.DefaultEnabled {
			modules = append(modules, inst)
		}
	}
	cat, err := telemetry.DefaultCatalogue().WithExtra(modules...)
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

func TestMetricReferenceCoversServiceCatalogue(t *testing.T) {
	cat, err := app.BuildCatalogue()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "metrics.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(raw)
	for _, inst := range cat.Instruments() {
		if !strings.Contains(doc, "\n### `"+inst.Name+"`\n") {
			t.Errorf("metric reference missing service family %q", inst.Name)
		}
	}
}

func TestMetricReferenceUpToDate(t *testing.T) {
	cat := referenceCatalogue(t)
	got, err := cat.RenderMarkdownReference()
	if err != nil {
		t.Fatalf("RenderMarkdownReference: %v", err)
	}

	docPath := filepath.Join("..", "..", "docs", "metrics.md")
	if os.Getenv("UPDATE_DOCS") == "1" {
		if err := os.WriteFile(docPath, []byte(got), 0o644); err != nil {
			t.Fatalf("write %s: %v", docPath, err)
		}
		return
	}

	wantBytes, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read %s (run UPDATE_DOCS=1 go test ./internal/telemetry -run TestMetricReferenceUpToDate): %v", docPath, err)
	}
	want := string(wantBytes)
	if got != want {
		t.Fatalf("%s is out of date with internal/telemetry catalogue; regenerate with UPDATE_DOCS=1 go test ./internal/telemetry -run TestMetricReferenceUpToDate", docPath)
	}

	// Verify every instrument's OTLP name, Prometheus name, availability,
	// sensitivity and default collector appear in the generated reference.
	for _, inst := range cat.Instruments() {
		tr, ok := cat.Prometheus(inst.Name)
		if !ok {
			t.Fatalf("missing Prometheus translation for %q", inst.Name)
		}
		for _, needle := range []string{inst.Name, tr.FamilyName, inst.Collector, string(inst.Default), string(inst.Sensitivity), inst.Availability} {
			if !strings.Contains(want, needle) {
				t.Errorf("docs/metrics.md missing %q for instrument %q", needle, inst.Name)
			}
		}
	}
}
