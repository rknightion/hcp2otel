package scheduler

import (
	"fmt"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
)

// OrganizationPartitionID returns the OrganizationID to put in an
// organisation job's scheduler Partition: resolvedID when it is known,
// otherwise the organisation's effective name. The name form is in-memory
// routing only: it lets Trigger find the job and lets the snapshot store
// re-key the job's failure class onto the immutable ID. It never names the
// job (see OrganizationJobKey) and is never published.
func OrganizationPartitionID(resolvedID string, org config.OrganizationConfig) string {
	if resolvedID != "" {
		return resolvedID
	}
	return org.EffectiveName()
}

// OrganizationJobKey returns the stable key that names an organisation's
// scheduler jobs: its configured immutable ID, or else its 1-based position in
// the configuration ("org#2"). The key never contains the organisation name or
// alias, and it does not change when the ID is learned later, so a job keeps
// its backoff and suspension state for the life of the process.
func OrganizationJobKey(org config.OrganizationConfig, position int) string {
	if org.ID != "" {
		return org.ID
	}
	return fmt.Sprintf("org#%d", position)
}

// OrganizationJobID returns the job ID for partition p with its organisation
// part replaced by orgKey, a key from OrganizationJobKey.
func OrganizationJobID(p snapshot.PartitionKey, orgKey string) string {
	p.OrganizationID = orgKey
	return PartitionJobID(p)
}
