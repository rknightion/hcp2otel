# Loop: hcp2otel
tier: guarded
tracker: github
landing: pr
gate: just check
ci-required: ci-success
ci-budget: 5m
guarded-paths: .github/privacy/**, .github/workflows/release.yml, .github/workflows/release-please.yml, internal/config/**, internal/otlp/redact.go, internal/terraform/webhooks/verify.go, charts/**, deploy/**, LOOP.md

Public repository: keep examples and fixtures synthetic. Never commit credentials, tokens,
organisation or tenant IDs, emails, hostnames or internal identifiers in any tracked file, issue
or pull request. Run `just` with stdin from `/dev/null`.

## Focused red proof

Dispatch the pushed comparator and fix SHAs in parallel with the same selector. Check that the
selected test fails as expected on the comparator and passes on the fix. Required PR checks still apply.

```sh
gh workflow run red-proof.yml --repo rknightion/hcp2otel -f ref="$sha" -f package=./internal/snapshot -f run_pattern='^TestStoreConfiguration$'
```

## Queue

- Never queue a `needs-triage` or `needs-owner` issue, or Renovate's Dependency Dashboard.

## Credentials

- Hosted CI runs credential-free against local fixtures and local receivers.
- Never call live HCP hosts without explicit owner approval. Keep credentials outside the
  repository.

## Traps

- Keep Terraform API types and joins inside `internal/terraform`.
- Scrapes read published snapshots only and never call HCP upstream APIs.
- Do not place `.go` files inside gitignored `codex/`; save Go scratch notes as `.go.txt`.
