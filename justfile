set shell := ["bash", "-euo", "pipefail", "-c"]

# Keep this aligned with the vulnerability job in .github/workflows/ci.yml.
# renovate: datasource=go depName=golang.org/x/vuln
govulncheck_version := "v1.11.0"

# List available tasks.
default:
    @just --list </dev/null

# Download Go dependencies.
setup:
    go mod download

# Format Go files and this justfile in place.
[group('dev')]
fmt:
    find . -name '*.go' -not -path './.tools/*' -not -path './codex/*' -not -path './vendor/*' -exec gofmt -w {} +
    just --fmt </dev/null

# Check formatting without changing files.
[group('check')]
[no-exit-message]
fmt-check:
    files="$(find . -name '*.go' -not -path './.tools/*' -not -path './codex/*' -not -path './vendor/*' -exec gofmt -l {} +)"; test -z "$files" || { echo "Go files require formatting:"; echo "$files"; exit 1; }
    just --fmt --check </dev/null

# Check Go packages with go vet.
[group('check')]
[no-exit-message]
lint:
    pkgs=(); while IFS= read -r dir; do pkgs+=("$dir"); done < <(find . -name '*.go' -not -path './.tools/*' -not -path './codex/*' -not -path './vendor/*' -exec dirname {} + | sort -u); [ ${#pkgs[@]} -eq 0 ] || go vet "${pkgs[@]}"

# Build the local binary.
[group('build')]
build:
    go build -trimpath -o bin/hcp2otel ./cmd/hcp2otel

# Run race-enabled Go tests and exercise the CLI.
[group('check')]
[no-exit-message]
test: build test-race
    ./bin/hcp2otel --version | grep -Ex 'hcp2otel .+'
    ./bin/hcp2otel --help

# Run Go tests with the race detector.
[group('check')]
[no-exit-message]
test-race:
    pkgs=(); while IFS= read -r dir; do pkgs+=("$dir"); done < <(find . -name '*.go' -not -path './.tools/*' -not -path './codex/*' -not -path './vendor/*' -exec dirname {} + | sort -u); [ ${#pkgs[@]} -eq 0 ] || CGO_ENABLED=1 go test -race "${pkgs[@]}"

# Verify module checksums and ensure go.mod and go.sum are tidy.
[group('check')]
[no-exit-message]
mod-verify:
    go mod verify
    go mod tidy -diff

# Scan dependencies for known vulnerabilities.
[group('check')]
[no-exit-message]
vuln:
    go run golang.org/x/vuln/cmd/govulncheck@{{ govulncheck_version }} ./...

# Remove build output.
[group('build')]
clean:
    rm -rf bin dist

# Run the local gate.
[group('check')]
check: fmt-check lint test mod-verify
