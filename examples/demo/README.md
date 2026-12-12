# Offline Demo and Synthetic Token Placeholders

This directory contains synthetic, non-secret demonstration inputs for validating `hcp2otel` from a clean checkout with zero HCP credentials and zero outbound network calls.

## Contents

- [config.yaml](config.yaml) — synthetic two-organisation dual-export configuration validated offline with `--check-config` against [docs/config.schema.json](../../docs/config.schema.json) and `internal/config`.
- `tokens/` — placeholder files containing only `example-synthetic-token-placeholder` for offline `--check-config` smoke tests. Never store real HCP tokens, HMAC secrets, or tenant identifiers in this directory.

## Built-in synthetic upstream data

`hcp2otel --demo` embeds the synthetic fixture server from `internal/terraform/fixture` (backed by `internal/terraform/fixture/testdata/`), covering `example-org` and `sandbox-org`, projects, workspaces, runs, assessments, agent pools, and team tokens, alongside an in-process OTLP HTTP/protobuf receiver, Prometheus `/metrics`, and the private `/admin` listener.

See [the offline quick start](../../docs/quickstart.md) for the full step-by-step walkthrough.
