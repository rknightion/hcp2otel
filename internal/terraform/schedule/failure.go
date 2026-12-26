package schedule

import (
	"context"
	"errors"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/orgid"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// RecordFailure updates snapshot coverage for a failed collection, unless the
// collection was cancelled. The caller supplies its own error message formatter.
func RecordFailure(ctx context.Context, writer snapshot.Writer, key snapshot.PartitionKey, interval time.Duration, collectedAt time.Time, err error, format func(error) string) {
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return
	}
	coverage := snapshot.CoverageUnavailable
	if transport.IsDeniedOrHidden(err) {
		coverage = snapshot.CoverageDenied
	}
	_ = writer.RecordFailure(key, coverage, interval, collectedAt, format(err))
}

// FailurePartitionKey returns the organisation-scoped key for recording a
// failure before a collector has resolved the organisation for this scan. It
// returns false if no immutable ID is known; a name is never used as an ID.
func FailurePartitionKey(collector, host string, org config.OrganizationConfig, cachedID string, inventory any) (snapshot.PartitionKey, bool) {
	id, known := orgid.Resolve(org.ID, cachedID, inventory, org.EffectiveName(), org.Name)
	if !known {
		return snapshot.PartitionKey{}, false
	}
	return snapshot.PartitionKey{
		Product:        product,
		Host:           host,
		OrganizationID: id,
		Collector:      collector,
		Scope:          telemetry.ScopeOrganization,
	}, true
}
