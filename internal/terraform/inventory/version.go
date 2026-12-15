package inventory

// parseTerraformVersion reduces a workspace Terraform version setting to its
// MAJOR.MINOR and whether it was pinned (exact) or a constraint.
func parseTerraformVersion(raw string) (minor, kind string) {
	return "unknown", "unknown"
}
