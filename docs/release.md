---
kind: guide
reader: operator
---

# Releases and supply chain evidence

This page lists what an `hcp2otel` release contains and how to verify it before you deploy. Releases are published only after explicit approval; [the release process](https://github.com/rknightion/hcp2otel/blob/main/RELEASING.md) describes the gates.

## Release artifact inventory

For release tag `v<version>` (for example `v0.1.0`), the release pipeline produces:

- **Static Linux binaries and archives**: `hcp2otel_<version>_linux_amd64.tar.gz` and `hcp2otel_<version>_linux_arm64.tar.gz` built with GoReleaser (`CGO_ENABLED=0`, `-trimpath`, `-buildvcs=false`, stripped symbols, embedded `version`, `commit`, and `date`). Each archive includes `hcp2otel`, `LICENSE`, `README.md`, the documentation, the [Grafana dashboard and provisioning files](observability.md#install-the-dashboard) and the Prometheus alert rules.
- **Checksums and signatures**: `hcp2otel_<version>_SHA256SUMS` and keyless Cosign Sigstore bundles (`*.sigstore.json`) signed via GitHub Actions OIDC.
- **Software Bills of Materials (SBOMs)**: SPDX (`*.spdx.json`) and CycloneDX (`*.cdx.json`) documents generated with Syft for both binary archives and the container image, attached to the GitHub Release.
- **SLSA build provenance**: `hcp2otel_<version>_SHA256SUMS.intoto.jsonl` attached to the GitHub Release and GitHub artifact attestations for the binary checksums and multi-arch container image.
- **Multi-arch container image**: `ghcr.io/rknightion/hcp2otel:<version>` (`linux/amd64` and `linux/arm64`), built from [Dockerfile](https://github.com/rknightion/hcp2otel/blob/main/Dockerfile), scanned with Trivy, attested for build provenance, and signed with keyless Cosign.
- **OCI Helm chart**: `oci://ghcr.io/rknightion/charts/hcp2otel:<version>` and `hcp2otel-<version>.tgz` attached to the GitHub Release, validated with `helm lint --strict`, `helm template`, and `helm package` against the selected release commit, and signed with keyless Cosign.

[Continuous integration](https://github.com/rknightion/hcp2otel/blob/main/.github/workflows/ci.yml) checks packaging on pull requests that change the application and on pushes to `main`. A push to `main` does not repeat these two packaging jobs when the merged pull request already tested the same tree. The Helm job lints and renders the chart, then checks the rendered profiles against Kubernetes API schemas with kubeconform. The GoReleaser snapshot job builds the release archives and checksums without signing or publishing them.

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
