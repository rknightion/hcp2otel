set shell := ["bash", "-euo", "pipefail", "-c"]

import 'semconv.just'

# Keep this aligned with the vulnerability job in .github/workflows/ci.yml.
# renovate: datasource=go depName=golang.org/x/vuln
govulncheck_version := "v1.11.0"
# renovate: datasource=go depName=gotest.tools/gotestsum
gotestsum_version := "v1.13.0"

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

[private]
_build-linux arch:
    mkdir -p dist
    version="${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}"; \
    commit="${COMMIT:-$(git rev-parse --short=12 HEAD 2>/dev/null || echo none)}"; \
    if [ -n "${DATE:-}" ]; then \
        build_date="$DATE"; \
    elif [ -n "${SOURCE_DATE_EPOCH:-}" ]; then \
        build_date="$(date -u -d "@${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "${SOURCE_DATE_EPOCH}" +%Y-%m-%dT%H:%M:%SZ)"; \
    else \
        build_date="$(TZ=UTC0 git show -s --format=%cd --date=format-local:%Y-%m-%dT%H:%M:%SZ HEAD 2>/dev/null || echo 1970-01-01T00:00:00Z)"; \
    fi; \
    CGO_ENABLED=0 GOOS=linux GOARCH="{{ arch }}" GOWORK=off \
        go build -trimpath -buildvcs=false \
        -ldflags="-s -w -X main.version=${version} -X main.commit=${commit} -X main.date=${build_date}" \
        -o "dist/hcp2otel-linux-{{ arch }}" ./cmd/hcp2otel

# Build a reproducible static Linux amd64 binary into dist/.
[group('build')]
build-linux-amd64: (_build-linux "amd64")

# Build a reproducible static Linux arm64 binary into dist/.
[group('build')]
build-linux-arm64: (_build-linux "arm64")

# Build reproducible static Linux amd64 and arm64 binaries into dist/.
[group('build')]
build-static: build-linux-amd64 build-linux-arm64
    (cd dist && sha256sum hcp2otel-linux-amd64 hcp2otel-linux-arm64 > SHA256SUMS)

# Run race-enabled Go tests and exercise the CLI.
[group('check')]
[no-exit-message]
test: build test-race
    ./bin/hcp2otel --version | grep -Ex 'hcp2otel .+'
    ./bin/hcp2otel --help

# Run Go tests with the race detector. GO_TEST_REPORT=<file> also writes a go test -json report.
[group('check')]
[no-exit-message]
test-race:
    pkgs=(); while IFS= read -r dir; do pkgs+=("$dir"); done < <(find . -name '*.go' -not -path './.tools/*' -not -path './codex/*' -not -path './vendor/*' -exec dirname {} + | sort -u); [ ${#pkgs[@]} -eq 0 ] && exit 0; \
    export CGO_ENABLED=1; \
    if [ -z "${GO_TEST_REPORT:-}" ]; then go test -race "${pkgs[@]}"; \
    else go run gotest.tools/gotestsum@{{ gotestsum_version }} --format standard-quiet --hide-summary=skipped --jsonfile "$GO_TEST_REPORT" -- -race "${pkgs[@]}"; fi

# Require Helm and kubeconform to lint, render and validate the chart.
[group('check')]
helm-check:
    CHECK_HELM_SCHEMAS=1 go test -count=1 ./deploy -run '^Test(Helm|ReleaseHelmPackage)'

# Build and check release archives without publishing or signing them.
[group('check')]
goreleaser-snapshot:
    REQUIRE_GORELEASER=1 go test -count=1 ./deploy -run '^TestReleaseGoReleaserConfigAndSnapshot$'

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
