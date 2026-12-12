# Loop: hcp2otel
tier: guarded
tracker: github
landing: pr
gate: just check
ci-required: ci-success
ci-budget: 5m
guarded-paths: .github/workflows/**, .github/actions/**, .github/privacy/**, internal/config/**, deploy/**, charts/**, justfile, LOOP.md, .release-please-manifest.json, release-please-config.json

Public repository: keep examples and fixtures synthetic. Never commit credentials, tokens,
organisation or tenant IDs, emails, hostnames or internal identifiers in any tracked file, issue
or pull request. Run `just` with stdin from `/dev/null`.

## Queue

- The queue is open issues labelled `ready` (`gh issue list --state open --label ready`).
- Never queue a `needs-triage` or `needs-owner` issue, or Renovate's Dependency Dashboard.
- Only the root writes issues and labels using `gh`; a lane returns the status and AC ticks it
  wants.

## Credentials

- Hosted CI runs credential-free against local fixtures and local receivers.
- Never call live HCP hosts without explicit owner approval. Keep credentials outside the
  repository.

## Traps

- Keep Terraform API types and joins inside `internal/terraform`.
- Scrapes read published snapshots only and never call HCP upstream APIs.
- Do not place `.go` files inside gitignored `codex/`; save Go scratch notes as `.go.txt`.
