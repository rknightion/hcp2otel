// Package rundetail enriches changed HCP Terraform runs with bounded,
// metadata-only plan, apply, and configuration version telemetry.
//
// It implements runs.ChangeObserver to queue changed runs and executes a
// scheduler.ClassDetail enrichment pass that follows only approved plan, apply,
// and configuration-version metadata relationships. Content, log, archive
// download, and plan JSON output endpoints are strictly excluded and guarded.
package rundetail
