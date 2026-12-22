package app

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
	"github.com/rknightion/hcp2otel/internal/terraform/registry"
)

// Resolve names at delivery, including for records replayed from the durable
// outbox. A configuration change or rename cannot replay an old name.
type detailLogs struct {
	otlp.LogSink
	inventory           *inventory.Collector
	health              *assessments.Collector
	orgs                []config.OrganizationConfig
	workspaces, modules map[string]*snapshotStream
}

func newDetailLogs(sink otlp.LogSink, inv *inventory.Collector, orgs []config.OrganizationConfig) *detailLogs {
	d := &detailLogs{LogSink: sink, inventory: inv, orgs: orgs, workspaces: map[string]*snapshotStream{}, modules: map[string]*snapshotStream{}}
	for _, org := range orgs {
		if org.Signals.WorkspaceDetail.LogsEnabled() && org.Collectors.InventoryEnabled() {
			d.workspaces[org.EffectiveName()] = &snapshotStream{interval: org.Signals.SnapshotEvery()}
		}
		if org.Signals.ModuleUsage.LogsEnabled() {
			d.modules[org.EffectiveName()] = &snapshotStream{interval: org.Signals.SnapshotEvery()}
		}
	}
	return d
}

func (d *detailLogs) withNames(ev otlp.LogEvent) otlp.LogEvent {
	if ev.WorkspaceID == "" && ev.ProjectID == "" {
		return ev
	}
	for _, org := range d.orgs {
		if org.ID != ev.OrganizationID && d.inventory.ResolvedOrganizationID(org.EffectiveName()) != ev.OrganizationID {
			continue
		}
		if !org.Signals.Names.LogsEnabled() {
			return ev
		}
		ws, project := d.inventory.LookupNames(ev.OrganizationID, ev.ProjectID, ev.WorkspaceID)
		if ws == "" && project == "" {
			return ev
		}
		ev.Attributes = maps.Clone(ev.Attributes)
		if ev.Attributes == nil {
			ev.Attributes = make(map[string]string, 2)
		}
		if ws != "" {
			ev.Attributes[telemetry.AttrWorkspaceName] = ws
		}
		if project != "" {
			ev.Attributes[telemetry.AttrProjectName] = project
		}
		return ev
	}
	return ev
}

func (d *detailLogs) ExportLogs(ctx context.Context, events []otlp.LogEvent) (otlp.LogExportResult, error) {
	named := make([]otlp.LogEvent, len(events))
	for i, ev := range events {
		named[i] = d.withNames(ev)
	}
	return d.LogSink.ExportLogs(ctx, named)
}

// A snapshot can be reconstructed, unlike a run or audit event. Keep only
// the latest complete scan per organisation and dataset, outside the durable
// outbox byte budget. The drainer owns the acknowledgement state.
type snapshotStream struct {
	mu       sync.Mutex
	pending  *snapshotScan
	interval time.Duration
	fullAt   time.Time
	accepted map[detailKey][32]byte
}

type snapshotScan struct {
	at      time.Time
	records []otlp.LogEvent
}

type detailKey struct {
	org, workspace, module, version, source string
}

func (s *snapshotStream) replace(scan *snapshotScan) {
	s.mu.Lock()
	s.pending = scan
	s.mu.Unlock()
}

func (d *detailLogs) moduleSnapshot(org config.OrganizationConfig, at time.Time, records []otlp.LogEvent) {
	if stream := d.modules[org.EffectiveName()]; stream != nil {
		stream.replace(&snapshotScan{at: at, records: records})
	}
}

// Coalesce inventory and assessment completions. Only materialise the latest
// workspace view when the drainer is ready, never in a scheduler worker.
func (d *detailLogs) observe(job scheduler.Job, org config.OrganizationConfig) scheduler.Job {
	if d == nil {
		return job
	}
	stream := d.workspaces[org.EffectiveName()]
	if stream == nil {
		return job
	}
	run := job.Run
	job.Run = func(ctx context.Context, rc scheduler.RunContext) error {
		if err := run(ctx, rc); err != nil {
			return err
		}
		stream.replace(&snapshotScan{at: rc.Clock.Now().UTC()})
		return nil
	}
	return job
}

func (d *detailLogs) drain(ctx context.Context) error {
	var errs []error
	for _, org := range d.orgs {
		name := org.EffectiveName()
		if s := d.workspaces[name]; s != nil {
			err := s.send(ctx, d, func(at time.Time) []otlp.LogEvent {
				inv, _ := d.inventory.Snapshot(name)
				var health assessments.OrgAssessments
				include := org.Signals.AssessmentDetail.LogsEnabled() && org.Collectors.AssessmentsEnabled()
				if include {
					health, _ = d.health.Snapshot(name)
				}
				return assessments.WorkspaceSnapshots(inv, health, include, at)
			})
			if err != nil {
				errs = append(errs, err)
			}
		}
		if s := d.modules[name]; s != nil {
			if err := s.send(ctx, d, nil); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// send is serialised by the outbox drainer. Never hold the replacement
// lock during a network call or retry an obsolete generation.
func (s *snapshotStream) send(ctx context.Context, d *detailLogs, build func(time.Time) []otlp.LogEvent) error {
	s.mu.Lock()
	scan := s.pending
	s.mu.Unlock()
	if scan == nil {
		return nil
	}
	if build != nil && scan.records == nil {
		scan.records = build(scan.at)
	}
	// A superseded or refused scan must not start the refresh timer.
	refresh := s.fullAt.IsZero() || scan.at.Sub(s.fullAt) >= s.interval
	current := make(map[detailKey][32]byte, len(scan.records))
	batch := make([]otlp.LogEvent, 0, outboxDrainBatchSize)
	keys := make([]detailKey, 0, outboxDrainBatchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		result, err := d.LogSink.ExportLogs(ctx, batch)
		if err != nil {
			return err
		}
		if !result.Acknowledged() {
			return fmt.Errorf("snapshot delivery: %s", result.Status)
		}
		if refresh {
			s.fullAt = scan.at
			s.accepted = make(map[detailKey][32]byte, len(scan.records))
			refresh = false
		}
		for _, key := range keys {
			s.accepted[key] = current[key]
		}
		batch = batch[:0]
		keys = keys[:0]
		return nil
	}
	for _, record := range scan.records {
		if len(batch) == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			s.mu.Lock()
			replaced := s.pending != scan
			s.mu.Unlock()
			if replaced {
				return nil
			}
		}
		ev := d.withNames(record)
		key := detailKey{ev.OrganizationID, ev.WorkspaceID, ev.Attributes[registry.AttrModule], ev.Attributes[registry.AttrModuleVersion], ev.Attributes[registry.AttrSourceType]}
		// JSON sorts the attribute keys. Ignore scan times and delivery IDs.
		content, err := json.Marshal(ev.Attributes)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(append(append(content, 0), ev.ProjectID...))
		current[key] = digest
		if !refresh && s.accepted[key] == digest {
			continue
		}
		ev.ObservedTime = scan.at
		ev.SourceTime = scan.at
		id := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%d\x00%x", ev.EventName, ev.OrganizationID, ev.WorkspaceID, scan.at.UnixNano(), digest))
		ev.EventID = fmt.Sprintf("snapshot-%x", id[:16])
		batch = append(batch, ev)
		keys = append(keys, key)
		if len(batch) == cap(batch) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	s.accepted = current
	s.mu.Lock()
	if s.pending == scan {
		s.pending = nil
	}
	s.mu.Unlock()
	return nil
}
