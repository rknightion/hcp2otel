package admin

import (
	"cmp"
	"math"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// BuildStatusReport assembles an immutable, strictly redacted StatusReport from
// the configured local runtime readers without performing any upstream calls.
func BuildStatusReport(cfg Config, now time.Time) StatusReport {
	if now.IsZero() {
		if cfg.Clock != nil {
			now = cfg.Clock().UTC()
		} else {
			now = time.Now().UTC()
		}
	} else {
		now = now.UTC()
	}

	var rt RuntimeState
	hasRuntime := cfg.RuntimeProvider != nil
	if hasRuntime {
		rt = cfg.RuntimeProvider()
	}

	var view *snapshot.ReadView
	if cfg.SnapshotReader != nil {
		view = cfg.SnapshotReader.ReadAt(now)
	}

	var schedStats scheduler.SchedulerStats
	hasSched := cfg.SchedulerReader != nil
	if hasSched {
		schedStats = cfg.SchedulerReader.Stats()
	}

	var budgetStats *scheduler.BudgetStats
	if cfg.BudgetReader != nil {
		bs := cfg.BudgetReader.Stats()
		budgetStats = &bs
	} else if schedStats.Budget != nil {
		budgetStats = schedStats.Budget
	}

	ready := true
	readyReason := ""
	if hasRuntime {
		switch {
		case !rt.Started:
			ready = false
			readyReason = "service not started"
		case rt.Stopping || rt.Stopped:
			ready = false
			readyReason = "service shutting down"
		case hasSched && !schedStats.Running:
			ready = false
			readyReason = "scheduler not running"
		}
	} else if hasSched && !schedStats.Running {
		ready = false
		readyReason = "scheduler not running"
	}

	var outboxBytes int64
	var outboxRecords int64
	var parkedBatches int64
	var streamCount int
	var outboxByStream []OutboxStreamEntry
	var cursors []CursorAgeView

	orgNameByID := make(map[string]string, len(rt.Organizations))
	orgIDByName := make(map[string]string, len(rt.Organizations))
	orgNames := make([]string, 0, len(rt.Organizations))
	for _, org := range rt.Organizations {
		name := strings.TrimSpace(org.Name)
		if name != "" {
			orgNames = append(orgNames, name)
		}
		if org.ID != "" && name != "" {
			orgNameByID[org.ID] = name
			orgIDByName[name] = org.ID
		}
	}
	slices.Sort(orgNames)

	if cfg.CheckpointReader != nil {
		storeStats, err := cfg.CheckpointReader.Stats()
		if err != nil {
			if ready {
				ready = false
				readyReason = "checkpoint store unavailable"
			}
		} else {
			outboxBytes = storeStats.TotalOutboxBytes
			streamCount = storeStats.StreamCount
			outboxByStream = make([]OutboxStreamEntry, 0, len(storeStats.Streams))
			for _, st := range storeStats.Streams {
				outboxRecords += st.OutboxCount
				parkedBatches += st.ParkedBatches
				if st.OutboxCount > 0 || st.OutboxBytes > 0 || st.ParkedBatches > 0 {
					outboxByStream = append(outboxByStream, OutboxStreamEntry{
						Product:       st.Stream.Product,
						Source:        sanitizeSourceLabel(st.Stream.Source),
						Organization:  resolveOrgDisplay(st.Stream.Organization, orgNameByID),
						Stream:        st.Stream.Stream,
						OutboxRecords: st.OutboxCount,
						OutboxBytes:   st.OutboxBytes,
						ParkedBatches: st.ParkedBatches,
					})
				}
			}
		}

		if streams, listErr := cfg.CheckpointReader.ListStreams(); listErr == nil {
			for _, sk := range streams {
				snap, snapErr := cfg.CheckpointReader.StreamSnapshot(sk)
				if snapErr != nil || !snap.HasCursor {
					continue
				}
				// NEVER copy snap.Cursor.Token or snap.Cursor.RetentionGapDetail.
				updatedAt := snap.Cursor.UpdatedAt.UTC()
				updatedAge := nonNegSeconds(now, updatedAt)
				var hwm time.Time
				var hwmAge float64
				if !snap.Cursor.HighWaterMark.IsZero() {
					hwm = snap.Cursor.HighWaterMark.UTC()
					hwmAge = nonNegSeconds(now, hwm)
				}
				cursors = append(cursors, CursorAgeView{
					Product:                 sk.Product,
					Source:                  sanitizeSourceLabel(sk.Source),
					Organization:            resolveOrgDisplay(sk.Organization, orgNameByID),
					Stream:                  sk.Stream,
					UpdatedAt:               updatedAt,
					UpdatedAgeSeconds:       updatedAge,
					HighWaterMark:           hwm,
					HighWaterMarkAgeSeconds: hwmAge,
					RetentionGap:            snap.Cursor.RetentionGap,
				})
			}
			// Sort oldest cursors first so stale streams surface immediately.
			slices.SortFunc(cursors, func(a, b CursorAgeView) int {
				if c := cmp.Compare(b.UpdatedAgeSeconds, a.UpdatedAgeSeconds); c != 0 {
					return c
				}
				if c := cmp.Compare(a.Organization, b.Organization); c != 0 {
					return c
				}
				return cmp.Compare(a.Stream, b.Stream)
			})
		}
	}

	jobClassByPartition := make(map[snapshot.PartitionKey]scheduler.ErrorKind, len(schedStats.Jobs))
	jobSummaries := make([]JobSummary, 0, len(schedStats.Jobs))
	for _, j := range schedStats.Jobs {
		errClass := normalizeErrorKind(j.LastErrorClass)
		// Join on the partition as published: a name-only organisation's job is
		// keyed by name until its ID is learned, its partitions by the ID.
		if jp := redactJobPartition(j, orgIDByName); jp.OrganizationID != "" {
			jobClassByPartition[jp] = errClass
		}
		jobSummaries = append(jobSummaries, JobSummary{
			ID:                  j.ID,
			Partition:           redactJobPartition(j, orgIDByName),
			Organization:        j.Organization,
			Principal:           j.Principal,
			Class:               j.Class,
			IntervalSeconds:     j.Interval.Seconds(),
			State:               j.State,
			NextRunAt:           j.NextRunAt,
			LastSuccessAt:       j.LastSuccessAt,
			LastCompletedAt:     j.LastCompletedAt,
			LastDurationSeconds: j.LastDuration.Seconds(),
			CurrentBacklogSec:   j.CurrentBacklog.Seconds(),
			MaxBacklogSec:       j.MaxBacklog.Seconds(),
			SuspendedUntil:      j.SuspendedUntil,
			ConsecutiveFailures: j.ConsecutiveFailures,
			TotalRuns:           j.TotalRuns,
			TotalSuccesses:      j.TotalSuccesses,
			TotalFailures:       j.TotalFailures,
			OverrunScans:        j.OverrunScans,
			AbandonedScans:      j.AbandonedScans,
			LastErrorClass:      errClass,
		})
	}

	degraded := false
	var covCounts CoverageCounts
	var partitions []PartitionStatusView
	var stalePartitions []PartitionStatusView

	type orgGroup struct {
		orgName    string
		orgID      string
		overall    snapshot.Coverage
		staleCount int
		collectors []CollectorCoverage
	}
	orgGroups := make(map[string]*orgGroup)

	if view != nil {
		partitions = make([]PartitionStatusView, 0, len(view.Partitions))
		for _, p := range view.Partitions {
			if p.Coverage != snapshot.CoverageHealthy {
				degraded = true
			}
			isStale := p.Coverage == snapshot.CoverageStale || (p.HasSuccess && p.Expired)
			threshold := staleThreshold(p)
			failClass := classifyPartitionFailure(p, jobClassByPartition[p.Key])

			covCounts.Total++
			switch p.Coverage {
			case snapshot.CoverageHealthy:
				covCounts.Healthy++
			case snapshot.CoveragePartial:
				covCounts.Partial++
			case snapshot.CoverageStale:
				covCounts.Stale++
			case snapshot.CoverageDenied:
				covCounts.Denied++
			case snapshot.CoverageUnavailable:
				covCounts.Unavailable++
			default:
				covCounts.Unknown++
			}

			orgDisplay := resolveOrgDisplay(p.Key.OrganizationID, orgNameByID)
			pv := PartitionStatusView{
				Product:               p.Key.Product,
				Host:                  sanitizeSourceLabel(p.Key.Host),
				Organization:          orgDisplay,
				OrganizationID:        p.Key.OrganizationID,
				Collector:             p.Key.Collector,
				Scope:                 p.Key.Scope,
				Coverage:              p.Coverage,
				ReportedCoverage:      p.ReportedCoverage,
				Stale:                 isStale,
				Expired:               p.Expired,
				HasSuccess:            p.HasSuccess,
				LastSuccessAt:         p.LastSuccessAt,
				LastAttemptAt:         p.LastAttemptAt,
				AgeSeconds:            p.Age.Seconds(),
				IntervalSeconds:       p.Interval.Seconds(),
				StaleThresholdSeconds: threshold.Seconds(),
				ExpiresAt:             p.ExpiresAt,
				FailureClass:          failClass,
				Generation:            p.Generation,
				ObservationCount:      p.ObservationCount,
				RetainedCount:         p.RetainedCount,
			}
			partitions = append(partitions, pv)
			if isStale {
				stalePartitions = append(stalePartitions, pv)
			}

			if p.Key.OrganizationID != "" {
				grpKey := p.Key.OrganizationID
				grp, ok := orgGroups[grpKey]
				if !ok {
					grp = &orgGroup{
						orgName: orgDisplay,
						orgID:   p.Key.OrganizationID,
						overall: p.Coverage,
					}
					orgGroups[grpKey] = grp
				} else if coverageSeverityRank(p.Coverage) > coverageSeverityRank(grp.overall) {
					grp.overall = p.Coverage
				}
				if isStale {
					grp.staleCount++
				}
				grp.collectors = append(grp.collectors, CollectorCoverage{
					Collector:             p.Key.Collector,
					Scope:                 p.Key.Scope,
					Coverage:              p.Coverage,
					ReportedCoverage:      p.ReportedCoverage,
					Stale:                 isStale,
					HasSuccess:            p.HasSuccess,
					LastSuccessAt:         p.LastSuccessAt,
					LastAttemptAt:         p.LastAttemptAt,
					AgeSeconds:            p.Age.Seconds(),
					IntervalSeconds:       p.Interval.Seconds(),
					StaleThresholdSeconds: threshold.Seconds(),
					ExpiresAt:             p.ExpiresAt,
					FailureClass:          failClass,
					Generation:            p.Generation,
					ObservationCount:      p.ObservationCount,
					RetainedCount:         p.RetainedCount,
				})
			}
		}
	}

	orgCoverage := make([]OrganizationCoverage, 0, len(orgGroups))
	for _, grp := range orgGroups {
		slices.SortFunc(grp.collectors, func(a, b CollectorCoverage) int {
			if c := cmp.Compare(a.Collector, b.Collector); c != 0 {
				return c
			}
			return cmp.Compare(a.Scope, b.Scope)
		})
		orgCoverage = append(orgCoverage, OrganizationCoverage{
			Organization:    grp.orgName,
			OrganizationID:  grp.orgID,
			OverallCoverage: grp.overall,
			CollectorCount:  len(grp.collectors),
			StaleCount:      grp.staleCount,
			Collectors:      grp.collectors,
		})
	}
	slices.SortFunc(orgCoverage, func(a, b OrganizationCoverage) int {
		if c := cmp.Compare(a.Organization, b.Organization); c != 0 {
			return c
		}
		return cmp.Compare(a.OrganizationID, b.OrganizationID)
	})

	drops, exportFailures := extractDropsAndExportFailures(view, outboxBytes, outboxRecords, parkedBatches, streamCount, outboxByStream)
	budgetSummary := buildBudgetSummary(budgetStats, now)

	var uptime float64
	if !rt.StartedAt.IsZero() {
		uptime = nonNegSeconds(now, rt.StartedAt)
	}

	return StatusReport{
		GeneratedAt:       now,
		Version:           rt.Version,
		InstanceID:        rt.InstanceID,
		ExportMode:        rt.ExportMode,
		Ready:             ready,
		ReadyReason:       readyReason,
		Degraded:          degraded,
		StartedAt:         rt.StartedAt,
		UptimeSeconds:     uptime,
		StatusPageEnabled: cfg.StatusPageEnabled,
		Listeners: ListenerSummary{
			Admin:      rt.AdminListen,
			Prometheus: rt.PrometheusListen,
		},
		Exporters: ExporterStatusSummary{
			OTLPMetrics: rt.OTLPMetricsEnabled,
			OTLPLogs:    rt.OTLPLogsEnabled,
			OTLPTraces:  rt.OTLPTracesEnabled,
			Prometheus:  rt.PrometheusEnabled,
		},
		Organizations:        orgNames,
		CoverageSummary:      covCounts,
		OrganizationCoverage: orgCoverage,
		Partitions:           partitions,
		StalePartitions:      stalePartitions,
		Budget:               budgetSummary,
		Scheduler: SchedulerSummary{
			Available:                 hasSched,
			Running:                   schedStats.Running,
			Workers:                   schedStats.Workers,
			ReservedWorkers:           schedStats.ReservedWorkers,
			ActiveWorkers:             schedStats.ActiveWorkers,
			ActiveReserved:            schedStats.ActiveReserved,
			ActiveGeneral:             schedStats.ActiveGeneral,
			ReadyJobs:                 schedStats.ReadyJobs,
			SuspendedJobs:             schedStats.SuspendedJobs,
			TotalDispatches:           schedStats.TotalDispatches,
			TotalOverrunScans:         schedStats.TotalOverrunScans,
			TotalAbandonedScans:       schedStats.TotalAbandonedScans,
			MaxCurrentBacklogSeconds:  schedStats.MaxCurrentBacklog.Seconds(),
			MaxObservedBacklogSeconds: schedStats.MaxObservedBacklog.Seconds(),
			Jobs:                      jobSummaries,
		},
		Drops:          drops,
		Cursors:        cursors,
		ExportFailures: exportFailures,
	}
}

func buildBudgetSummary(bs *scheduler.BudgetStats, now time.Time) BudgetSummary {
	if bs == nil {
		return BudgetSummary{}
	}
	summary := BudgetSummary{
		Available: true,
		Waiting:   bs.Waiting,
		Buckets:   make([]BudgetBucketView, 0, len(bs.Buckets)),
	}
	for _, b := range bs.Buckets {
		headroom := max(0, b.Limit-b.UsedInWindow)
		var util float64
		if b.Limit > 0 {
			util = math.Min(100, math.Max(0, (float64(b.UsedInWindow)/float64(b.Limit))*100))
		}
		throttled := !b.BlockedUntil.IsZero() && b.BlockedUntil.After(now)
		var cooldown float64
		if throttled {
			cooldown = b.BlockedUntil.Sub(now).Seconds()
			summary.ThrottledBuckets++
		}
		summary.TotalAcquired += b.TotalAcquired
		summary.TotalRateLimited += b.TotalRateLimited
		summary.Buckets = append(summary.Buckets, BudgetBucketView{
			ID:                       b.ID,
			Name:                     b.Name,
			Scope:                    b.Scope,
			Key:                      b.Key,
			Limit:                    b.Limit,
			WindowSeconds:            b.Window.Seconds(),
			UsedInWindow:             b.UsedInWindow,
			Headroom:                 headroom,
			UtilizationPercent:       math.Round(util*10) / 10,
			Throttled:                throttled,
			BlockedUntil:             b.BlockedUntil,
			CooldownRemainingSeconds: cooldown,
			TotalAcquired:            b.TotalAcquired,
			TotalRateLimited:         b.TotalRateLimited,
		})
	}
	return summary
}

func extractDropsAndExportFailures(
	view *snapshot.ReadView,
	outboxBytes int64,
	outboxRecords int64,
	parkedBatches int64,
	streamCount int,
	outboxByStream []OutboxStreamEntry,
) (DropsSummary, ExportFailuresSummary) {
	drops := DropsSummary{
		OutboxBytes:       outboxBytes,
		OutboxRecords:     outboxRecords,
		ParkedBatches:     parkedBatches,
		CheckpointStreams: streamCount,
		OutboxByStream:    outboxByStream,
	}
	failures := ExportFailuresSummary{
		LastFailureClass: FailureNone,
		ParkedBatches:    parkedBatches,
	}
	if view == nil {
		return drops, failures
	}

	var lastFailureAt time.Time
	for _, cp := range view.Counters {
		dropped := cp.Observation.Instrument == telemetry.MetricExportDropped
		if !dropped && cp.Observation.Instrument != telemetry.MetricExportFailed {
			continue
		}
		count := safeUint64(cp.Observation.Value)
		if count == 0 {
			continue
		}
		sig := attrValue(cp.Observation.Attributes, telemetry.AttrSignal)
		if sig == "" {
			sig = telemetry.ValueUnknown
		}
		rawReason := attrValue(cp.Observation.Attributes, telemetry.AttrReason)
		fc := classifyDropReason(rawReason)

		if dropped {
			drops.ExportDroppedTotal += count
			drops.ExportDropped = append(drops.ExportDropped, ExportDropEntry{
				Signal:         sig,
				Reason:         string(fc),
				OrganizationID: cp.Observation.OrganizationID,
				Count:          count,
			})
		}

		if fc != FailureNone && rawReason != "cardinality_limit" {
			failures.TotalFailures += count
			if failures.LastFailureClass == FailureNone ||
				cp.UpdatedAt.After(lastFailureAt) ||
				(cp.UpdatedAt.Equal(lastFailureAt) && string(fc) < string(failures.LastFailureClass)) {
				failures.LastFailureClass = fc
				lastFailureAt = cp.UpdatedAt
				failures.LastFailureAt = cp.UpdatedAt
			}
			failures.BySignal = append(failures.BySignal, ExportFailureEntry{
				Exporter:       "otlp",
				Signal:         sig,
				FailureClass:   fc,
				OrganizationID: cp.Observation.OrganizationID,
				Count:          count,
			})
		}
	}

	for _, g := range view.Gauges {
		if g.Instrument != telemetry.MetricCardinalityExcluded {
			continue
		}
		count := safeUint64(g.Value)
		if count == 0 {
			continue
		}
		entityType := attrValue(g.Attributes, telemetry.AttrEntityType)
		if entityType == "" {
			entityType = telemetry.ValueUnknown
		}
		drops.CardinalityExcludedTotal += count
		drops.CardinalityExcluded = append(drops.CardinalityExcluded, CardinalityExcludedEntry{
			OrganizationID: g.OrganizationID,
			EntityType:     entityType,
			Count:          count,
		})
	}

	return drops, failures
}

func staleThreshold(p snapshot.PartitionStatus) time.Duration {
	if p.HasSuccess && !p.ExpiresAt.IsZero() && p.ExpiresAt.After(p.LastSuccessAt) {
		return p.ExpiresAt.Sub(p.LastSuccessAt)
	}
	if p.Interval > 0 {
		return time.Duration(snapshot.DefaultStaleMultiplier) * p.Interval
	}
	return 0
}

// classifyPartitionFailure returns strictly a bounded FailureClass constant and
// never copies any text from p.LastError.
func classifyPartitionFailure(p snapshot.PartitionStatus, jobErr scheduler.ErrorKind) FailureClass {
	switch jobErr {
	case scheduler.ErrorDenied:
		return FailureDenied
	case scheduler.ErrorRateLimited:
		return FailureRateLimited
	case scheduler.ErrorCanceled:
		return FailureCanceled
	case scheduler.ErrorPermanent:
		return FailurePermanent
	case scheduler.ErrorUnavailable:
		return FailureUnavailable
	case scheduler.ErrorTransient:
		if fc := classifyErrorText(p.LastError); fc != FailureNone {
			return fc
		}
		return FailureTransient
	}

	switch p.Coverage {
	case snapshot.CoverageHealthy:
		if p.LastError != "" {
			return classifyErrorText(p.LastError)
		}
		return FailureNone
	case snapshot.CoverageDenied:
		return FailureDenied
	case snapshot.CoverageUnavailable:
		if fc := classifyErrorText(p.LastError); fc != FailureNone {
			return fc
		}
		return FailureUnavailable
	case snapshot.CoverageStale:
		if fc := classifyErrorText(p.LastError); fc != FailureNone {
			return fc
		}
		return FailureStale
	case snapshot.CoveragePartial:
		if fc := classifyErrorText(p.LastError); fc != FailureNone {
			return fc
		}
		return FailurePartial
	default:
		if p.LastError != "" {
			return classifyErrorText(p.LastError)
		}
		return FailureUnknown
	}
}

func classifyErrorText(raw string) FailureClass {
	if raw == "" {
		return FailureNone
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.Contains(lower, "timeout") || strings.Contains(lower, "deadline"):
		return FailureTimeout
	case strings.Contains(lower, "rate_limit") || strings.Contains(lower, "rate limit") || strings.Contains(lower, "429"):
		return FailureRateLimited
	case strings.Contains(lower, "denied") || strings.Contains(lower, "forbidden") || strings.Contains(lower, "unauthorized") || strings.Contains(lower, "403") || strings.Contains(lower, "401"):
		return FailureDenied
	case strings.Contains(lower, "unavailable") || strings.Contains(lower, "transport absent") || strings.Contains(lower, "502") || strings.Contains(lower, "503") || strings.Contains(lower, "504"):
		return FailureUnavailable
	default:
		return FailureTransient
	}
}

func classifyDropReason(raw string) FailureClass {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "queue_full":
		return FailureQueueFull
	case "timeout":
		return FailureTimeout
	case "unavailable":
		return FailureUnavailable
	case "rejected":
		return FailureRejected
	case "partial_rejection":
		return FailurePartialRejection
	case "outbox_full":
		return FailureOutboxFull
	case "invalid":
		return FailureInvalid
	case "shutdown":
		return FailureShutdown
	case "cardinality_limit":
		return FailureClass("cardinality_limit")
	default:
		return FailureUnknown
	}
}

func normalizeErrorKind(k scheduler.ErrorKind) scheduler.ErrorKind {
	switch k {
	case scheduler.ErrorNone, scheduler.ErrorTransient, scheduler.ErrorRateLimited, scheduler.ErrorDenied, scheduler.ErrorCanceled, scheduler.ErrorPermanent, scheduler.ErrorUnavailable:
		return k
	default:
		return scheduler.ErrorTransient
	}
}

func resolveOrgDisplay(orgKey string, orgNameByID map[string]string) string {
	if name, ok := orgNameByID[orgKey]; ok && name != "" {
		return name
	}
	return orgKey
}

func sanitizeSourceLabel(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, "://") {
		if u, err := url.Parse(trimmed); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return otlp.SanitizeErrorMessage(trimmed)
}

func coverageSeverityRank(c snapshot.Coverage) int {
	switch c {
	case snapshot.CoverageHealthy:
		return 0
	case snapshot.CoverageUnknown:
		return 1
	case snapshot.CoveragePartial:
		return 2
	case snapshot.CoverageStale:
		return 3
	case snapshot.CoverageUnavailable:
		return 4
	case snapshot.CoverageDenied:
		return 5
	default:
		return 1
	}
}

func attrValue(attrs []telemetry.Attribute, key string) string {
	for _, a := range attrs {
		if a.Key == key {
			return a.Value
		}
	}
	return ""
}

func nonNegSeconds(now, past time.Time) float64 {
	if past.IsZero() {
		return 0
	}
	d := now.Sub(past).Seconds()
	if d < 0 {
		return 0
	}
	return d
}

func safeUint64(v float64) uint64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	return uint64(math.Round(v))
}

// redactJobPartition returns the job's scheduler partition key for display.
// A job registered before the immutable organisation ID is known is keyed by
// the configured organisation name, which is scheduler routing only. The name
// is not an ID, so it is never shown as OrganizationID: the immutable ID from
// orgIDByName is shown once known, and nothing before; Organization still
// carries the name for display.
func redactJobPartition(j scheduler.JobStatus, orgIDByName map[string]string) snapshot.PartitionKey {
	p := j.Partition
	if p.OrganizationID != "" && p.OrganizationID == j.Organization {
		p.OrganizationID = orgIDByName[j.Organization]
	}
	return p
}
