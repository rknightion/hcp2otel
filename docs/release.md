# Releases and supply chain evidence

`hcp2otel` keeps release versioning, artifact builds, and publication behind explicit approval gates. Merging a pull request to `main` never tags a commit or pushes release artifacts.

## Version synchronisation

Release versions are managed from a single source of truth:

- [.release-please-manifest.json](https://github.com/rknightion/hcp2otel/blob/main/.release-please-manifest.json) tracks the current release version.
- [release-please-config.json](https://github.com/rknightion/hcp2otel/blob/main/release-please-config.json) uses Conventional Commits (`release-type: go`) to update the manifest, `CHANGELOG.md`, and both `$.version` and `$.appVersion` in [charts/hcp2otel/Chart.yaml](https://github.com/rknightion/hcp2otel/blob/main/charts/hcp2otel/Chart.yaml).

## Explicit release approval workflow

Release preparation and artifact publication use an intentional two-step approval flow so merging to `main` or creating a tag with `GITHUB_TOKEN` never publishes binaries, images, or charts unapproved:

1. **Prepare and cut the release ([.github/workflows/release-please.yml](https://github.com/rknightion/hcp2otel/blob/main/.github/workflows/release-please.yml))** - self-contained workflow triggered only by `workflow_dispatch` with confirmation input `release-please` and gated by the GitHub `release` environment. Run it to open or update the release pull request, merge that pull request once ready, and re-run `release-please.yml` to tag `vX.Y.Z` and create the GitHub Release.
2. **Explicitly publish release artifacts ([.github/workflows/release.yml](https://github.com/rknightion/hcp2otel/blob/main/.github/workflows/release.yml))** - because GitHub Actions suppresses automatic `release: published` workflow triggers for releases created by `GITHUB_TOKEN`, cutting a release with `release-please.yml` prints the required dispatch command in its job summary rather than publishing automatically. Run `release.yml` via `workflow_dispatch` and approve the `release` environment gate:

```sh
gh workflow run release.yml -f release_tag="vX.Y.Z" -f confirm=release
```

`release.yml` also accepts `release: types: [published]` (for releases created or published manually in the GitHub UI) and still gates all builds and uploads behind its `approve` job (`environment: release`). Both release workflows set `cancel-in-progress: false` on shared concurrency groups so releases serialise and never cancel mid-publish.

## Release artifact inventory

For release tag `v<version>` (for example `v0.1.0`), the release pipeline produces:

- **Static Linux binaries and archives**: `hcp2otel_<version>_linux_amd64.tar.gz` and `hcp2otel_<version>_linux_arm64.tar.gz` built with GoReleaser (`CGO_ENABLED=0`, `-trimpath`, `-buildvcs=false`, stripped symbols, embedded `version`, `commit`, and `date`). Each archive includes `hcp2otel`, `LICENSE`, `README.md`, the documentation, the [Grafana dashboard and provisioning files](observability.md#install-the-dashboard) and the Prometheus alert rules.
- **Checksums and signatures**: `hcp2otel_<version>_SHA256SUMS` and keyless Cosign Sigstore bundles (`*.sigstore.json`) signed via GitHub Actions OIDC.
- **Software Bills of Materials (SBOMs)**: SPDX (`*.spdx.json`) and CycloneDX (`*.cdx.json`) documents generated with Syft for both binary archives and the container image, attached to the GitHub Release.
- **SLSA build provenance**: `hcp2otel_<version>_SHA256SUMS.intoto.jsonl` attached to the GitHub Release and GitHub artifact attestations for the binary checksums and multi-arch container image.
- **Multi-arch container image**: `ghcr.io/rknightion/hcp2otel:<version>` (`linux/amd64` and `linux/arm64`), built from [Dockerfile](https://github.com/rknightion/hcp2otel/blob/main/Dockerfile), scanned with Trivy, attested for build provenance, and signed with keyless Cosign.
- **OCI Helm chart**: `oci://ghcr.io/rknightion/charts/hcp2otel:<version>` and `hcp2otel-<version>.tgz` attached to the GitHub Release, validated with `helm lint --strict`, `helm template`, and `helm package` against the selected release commit (and checked against Kubernetes API schemas by [deploy/helm_test.go](https://github.com/rknightion/hcp2otel/blob/main/deploy/helm_test.go)), and signed with keyless Cosign.

## Verifying published artifacts

Download the release assets and verify checksums, signatures, and SLSA build provenance before deploying. Signing runs inside the pinned `rknightion/.github` reusable workflows (`binaries.yml` for GoReleaser checksums/archives and `container-publish.yml` for OCI images and Helm charts), so Fulcio certificate identities match those pinned reusable workflow refs paired with repository constraint `rknightion/hcp2otel`:

```sh
# 1. Verify archive SHA-256 digests
sha256sum -c hcp2otel_<version>_SHA256SUMS

# 2. Verify keyless Cosign signature on the checksums file (signed by pinned binaries.yml reusable;
#    replace --certificate-identity-regexp with --certificate-identity and the exact 40-hex SHA
#    from .github/workflows/release.yml if you want to pin a single reusable workflow revision)
cosign verify-blob \
  --certificate-identity-regexp '^https://github\.com/rknightion/\.github/\.github/workflows/binaries\.yml@[0-9a-f]{40}$' \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  --certificate-github-workflow-repository "rknightion/hcp2otel" \
  --bundle hcp2otel_<version>_SHA256SUMS.sigstore.json \
  hcp2otel_<version>_SHA256SUMS

# 3. Verify GitHub SLSA build provenance for an archive and container digest
gh attestation verify hcp2otel_<version>_linux_amd64.tar.gz --repo rknightion/hcp2otel
gh attestation verify oci://ghcr.io/rknightion/hcp2otel@sha256:<digest> --repo rknightion/hcp2otel

# 4. Verify keyless Cosign signature on the OCI container image or Helm chart (signed by pinned container-publish.yml reusable)
cosign verify \
  --certificate-identity-regexp '^https://github\.com/rknightion/\.github/\.github/workflows/container-publish\.yml@[0-9a-f]{40}$' \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com" \
  --certificate-github-workflow-repository "rknightion/hcp2otel" \
  "ghcr.io/rknightion/hcp2otel@sha256:<digest>"
```

## Local offline verification (without publishing)

Validate release configuration, snapshot builds, Helm packaging, and workflow security locally without creating tags or pushing artifacts:

```sh
# Reproducible static Linux binaries + dist/SHA256SUMS
just build-static

# GoReleaser config check and local snapshot archive build
goreleaser check
goreleaser release --snapshot --clean --skip=sign,publish,announce

# Helm chart lint and package
helm lint --strict charts/hcp2otel
helm package charts/hcp2otel -d /tmp/hcp2otel-chart

# Workflow syntax and security checks
actionlint
zizmor --persona=regular .github/workflows/release.yml .github/workflows/release-please.yml

# Automated release configuration and packaging tests
CGO_ENABLED=1 go test -race -v ./deploy -run TestRelease
```

Add `,sbom` to `--skip` if `syft` is not installed locally.
