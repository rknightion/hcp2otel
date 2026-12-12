# hcp2otel

Read [the design](DESIGN.md) and the linked API evidence before changing a collector.
Use the [ready queue](https://github.com/rknightion/hcp2otel/issues?q=is%3Aissue%20is%3Aopen%20label%3Aready).
Check dependencies and claims before starting. When a change lands, revisit its dependants.

Keep examples synthetic. Use local upstreams and receivers for tests. Live checks require explicit approval.
Keep Terraform types in the Terraform adapter. A scrape reads published data and never calls HCP.

## Task interface

Run `just check` before submitting a change. Keep the formatting check in step with new Go packages.
