// Command hcp2otel is the entry point for the HCP Terraform exporter.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/rknightion/hcp2otel/internal/config"
)

var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hcp2otel", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "", "path to the YAML configuration file")
	checkConfig := fs.Bool("check-config", false, "validate the configuration offline and exit")
	showVersion := fs.Bool("version", false, "print the build version")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return 2
	}
	if *showVersion {
		_, _ = fmt.Fprintln(stdout, "hcp2otel", version)
		return 0
	}
	if *checkConfig {
		if *configPath == "" {
			_, _ = fmt.Fprintln(stderr, "error: --config is required with --check-config")
			return 2
		}
		cfg, err := config.Load(*configPath)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "configuration invalid: %v\n", err)
			return 1
		}
		_, _ = fmt.Fprintf(stdout, "configuration valid: %s\n", cfg.Summary())
		return 0
	}
	if *configPath != "" {
		if _, err := config.Load(*configPath); err != nil {
			_, _ = fmt.Fprintf(stderr, "configuration invalid: %v\n", err)
			return 1
		}
	}
	_, _ = fmt.Fprintln(stderr, "hcp2otel is under development. Collection is not available yet.")
	return 1
}
