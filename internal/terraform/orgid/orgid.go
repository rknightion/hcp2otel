// Package orgid resolves the immutable HCP Terraform organisation ID that
// labels published series, without ever falling back to the configured
// organisation name. A name is not an ID: it is mutable, operator chosen and
// can differ between configuration and upstream, so publishing it as
// hcp_organization_id would create series that later split from the real ID.
package orgid

import "errors"

// ErrUnknown reports that no immutable organisation ID is known yet, because
// none is configured and the first inventory scan has not read the
// organisation metadata. Collectors that need the ID wrap it (typically with
// scheduler.AsTransient) so the job retries and shows as failing on /status.
var ErrUnknown = errors.New("organisation ID not yet resolved")

// Resolver is implemented by the inventory collector, which learns the ID as
// soon as it has read the organisation metadata, before any snapshot exists.
type Resolver interface {
	ResolvedOrganizationID(orgName string) string
}

// Resolve returns the immutable organisation ID from, in order:
//
//  1. configID, the operator configured ID;
//  2. collectorResolved, an ID the calling collector has already learned;
//  3. inventory, when it implements Resolver, asked for each of names in turn
//     (effective name first, then the configured name).
//
// known is false, with an empty id, when none of them has an ID. The caller
// then records nothing for the organisation: the name is never substituted.
// inventory may be nil or any value; one that is not a Resolver is skipped.
func Resolve(configID, collectorResolved string, inventory any, names ...string) (id string, known bool) {
	if configID != "" {
		return configID, true
	}
	if collectorResolved != "" {
		return collectorResolved, true
	}
	if r, ok := inventory.(Resolver); ok && r != nil {
		for _, n := range names {
			if n == "" {
				continue
			}
			if id := r.ResolvedOrganizationID(n); id != "" {
				return id, true
			}
		}
	}
	return "", false
}
