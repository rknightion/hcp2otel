// Command genconfig writes docs/config.schema.json and docs/config.example.yaml
// from the Go configuration definitions in internal/config.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/rknightion/hcp2otel/internal/config"
)

func main() {
	if err := run("."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(root string) error {
	schemaBytes, err := config.GenerateSchema()
	if err != nil {
		return err
	}
	exampleBytes, err := config.GenerateExampleYAML()
	if err != nil {
		return err
	}

	docsDir := filepath.Join(root, "docs")
	if err := os.MkdirAll(docsDir, 0o750); err != nil {
		return fmt.Errorf("create docs dir: %w", err)
	}
	if err := os.WriteFile(filepath.Join(docsDir, "config.schema.json"), schemaBytes, 0o600); err != nil {
		return fmt.Errorf("write config.schema.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(docsDir, "config.example.yaml"), exampleBytes, 0o600); err != nil {
		return fmt.Errorf("write config.example.yaml: %w", err)
	}
	return nil
}
