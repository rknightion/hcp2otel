package schedule

import (
	"context"
	"net/url"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const product = "terraform"

// JobOptions holds the settings of a collector's scheduler.Job that a caller
// can override. A collector fills in its defaults, then calls With.
type JobOptions struct {
	Class                     scheduler.JobClass
	Interval                  time.Duration
	Timeout                   time.Duration
	MaxJitter                 time.Duration
	CapabilityRecheckInterval time.Duration
}

// JobOption customizes the JobOptions of a collector's job.
type JobOption func(*JobOptions)

// With returns o with opts applied in order. Nil options are ignored.
func (o JobOptions) With(opts ...JobOption) JobOptions {
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// WithJobInterval overrides the polling interval. Values of zero or less are
// ignored.
func WithJobInterval(d time.Duration) JobOption {
	return func(o *JobOptions) {
		if d > 0 {
			o.Interval = d
		}
	}
}

// WithJobTimeout sets a per-run timeout. Values of zero or less are ignored.
func WithJobTimeout(d time.Duration) JobOption {
	return func(o *JobOptions) {
		if d > 0 {
			o.Timeout = d
		}
	}
}

// WithJobMaxJitter overrides the initial startup jitter (pass
// scheduler.NoJitter to start immediately).
func WithJobMaxJitter(d time.Duration) JobOption {
	return func(o *JobOptions) {
		o.MaxJitter = d
	}
}

// WithJobCapabilityRecheckInterval overrides the denied-read suspension
// interval. Values of zero or less are ignored.
func WithJobCapabilityRecheckInterval(d time.Duration) JobOption {
	return func(o *JobOptions) {
		if d > 0 {
			o.CapabilityRecheckInterval = d
		}
	}
}

// Host returns the host of origin, else of fallbackURL, for a partition key.
func Host(origin, fallbackURL string) string {
	for _, raw := range []string{origin, fallbackURL} {
		if raw == "" {
			continue
		}
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return telemetry.ValueUnknown
}

// OrganizationJob builds the organization-scoped job of one collector, without
// a Run function. orgID is the immutable organization ID if the collector
// knows it, and "" otherwise. client may be nil.
func OrganizationJob(collector string, org config.OrganizationConfig, client *transport.Client, orgID string, o JobOptions) scheduler.Job {
	origin := org.EffectiveAPIURL()
	if client != nil {
		origin = client.Origin()
	}
	return scheduler.Job{
		Partition: snapshot.PartitionKey{
			Product:        product,
			Host:           Host(origin, org.EffectiveAPIURL()),
			OrganizationID: scheduler.OrganizationPartitionID(orgID, org),
			Collector:      collector,
			Scope:          telemetry.ScopeOrganization,
		},
		Organization:              org.EffectiveName(),
		Principal:                 org.EffectivePrincipal(),
		Class:                     o.Class,
		Interval:                  o.Interval,
		Timeout:                   o.Timeout,
		MaxJitter:                 o.MaxJitter,
		CapabilityRecheckInterval: o.CapabilityRecheckInterval,
	}
}

// RunAt adapts collect to a job Run function. collect receives the current UTC
// time from the scheduler's clock when the run has one, else from clock.
func RunAt(clock func() time.Time, collect func(context.Context, time.Time) error) func(context.Context, scheduler.RunContext) error {
	return func(ctx context.Context, rc scheduler.RunContext) error {
		now := clock().UTC()
		if rc.Clock != nil {
			now = rc.Clock.Now().UTC()
		}
		return collect(ctx, now)
	}
}
