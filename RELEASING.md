# Releasing

How maintainers version, approve and check an `hcp2otel` release. For what a release contains and how to verify it, see [Releases and supply chain evidence](docs/release.md).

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
