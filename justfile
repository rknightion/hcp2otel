set shell := ["bash", "-euo", "pipefail", "-c"]

# List available tasks.
default:
    @just --list

# Download Go dependencies.
setup:
    go mod download

# Format Go files.
[group('dev')]
fmt:
    go fmt ./...

# Check formatting without changing files.
[group('check')]
fmt-check:
    files=$(gofmt -l cmd) && test -z "$files"

# Check Go packages.
[group('check')]
lint:
    go vet ./...

# Build the local binary.
[group('build')]
build:
    go build -trimpath -o bin/hcp2otel ./cmd/hcp2otel

# Run package tests and exercise the CLI.
[group('check')]
test: build
    go test ./...
    ./bin/hcp2otel --version | grep -Ex 'hcp2otel .+'
    ./bin/hcp2otel --help

# Run the local gate.
[group('check')]
check: fmt-check lint test
