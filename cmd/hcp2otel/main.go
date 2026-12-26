// Command hcp2otel is the entry point for the HCP Terraform exporter.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/rknightion/hcp2otel/internal/app"
	"github.com/rknightion/hcp2otel/internal/config"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(runContext(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	return runContext(context.Background(), args, stdout, stderr)
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hcp2otel", flag.ContinueOnError)
	fs.SetOutput(stderr)

	configPath := fs.String("config", "", "path to the YAML configuration file")
	checkConfig := fs.Bool("check-config", false, "validate the configuration offline and exit")
	showVersion := fs.Bool("version", false, "print the build version")
	demoMode := fs.Bool("demo", false, "run a self-contained offline demo using synthetic local fixtures")
	demoDuration := fs.Duration("demo-duration", 0, "optional duration to run --demo before exiting cleanly")
	demoAdminListen := fs.String("demo-admin-listen", "", "optional host:port override for the --demo admin listener")
	demoPromListen := fs.String("demo-prometheus-listen", "", "optional host:port override for the --demo Prometheus listener")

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
		if commit == "none" && date == "unknown" {
			_, _ = fmt.Fprintln(stdout, "hcp2otel", version)
		} else {
			_, _ = fmt.Fprintf(stdout, "hcp2otel %s (commit=%s, date=%s)\n", version, commit, date)
		}
		return 0
	}
	if *demoMode {
		if *configPath != "" || *checkConfig {
			_, _ = fmt.Fprintln(stderr, "error: --demo cannot be combined with --config or --check-config")
			return 2
		}
		if *demoDuration < 0 {
			_, _ = fmt.Fprintln(stderr, "error: --demo-duration must be non-negative")
			return 2
		}
		err := app.RunDemo(ctx, app.DemoOptions{
			Version:          version,
			AdminListen:      *demoAdminListen,
			PrometheusListen: *demoPromListen,
			Duration:         *demoDuration,
		}, stdout, stderr)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "demo failed: %v\n", err)
			return 1
		}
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
	if *configPath == "" {
		_, _ = fmt.Fprintln(stderr, "error: --config is required (or pass --demo)")
		return 1
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "configuration invalid: %v\n", err)
		return 1
	}

	var level slog.Level
	_ = level.UnmarshalText([]byte(*cfg.Log.Level)) // config.Load validates the level.
	logOptions := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if *cfg.Log.Format == "json" {
		handler = slog.NewJSONHandler(stderr, logOptions)
	} else {
		handler = slog.NewTextHandler(stderr, logOptions)
	}
	logger := slog.New(handler)
	svc, err := app.New(cfg,
		app.WithVersion(version),
		app.WithLogger(logger),
	)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "service startup failed: %v\n", err)
		return 1
	}
	logger.DebugContext(ctx, "starting daemon")
	if err := svc.Run(ctx); err != nil {
		_, _ = fmt.Fprintf(stderr, "service stopped with error: %v\n", err)
		return 1
	}
	return 0
}
