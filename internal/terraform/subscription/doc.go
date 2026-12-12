// Package subscription implements an opt-in, read-only HCP Terraform
// organization subscription ceilings and feature-set entitlements collector.
//
// It reads /api/v2/organizations/{organization_name},
// /api/v2/organizations/{organization_name}/feature-sets, and
// /api/v2/subscriptions/{id} (when linked on the organization's subscription
// relationship), allowlisting only safe non-billing capacity ceilings,
// lifecycle state, expiry timestamps, and feature entitlement flags.
//
// Billing amounts, invoice details, email addresses, customer names, plan
// descriptions, and other free-text or sensitive fields are strictly excluded
// and never emitted in telemetry, summaries, or error messages.
package subscription
