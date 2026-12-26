package audit

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// Collector polls one HCP Terraform organisation's audit trail using dedicated
// audit credentials, persists allowlisted records and exclusive cursors
// atomically in checkpoint.Store, and drains them durably to an OTLP LogSink.
type Collector struct {
	orgID             string
	orgName           string
	principal         string
	client            *transport.AuditClient
	checkpoints       *checkpoint.Store
	logs              otlp.LogSink
	snapshot          snapshot.Writer
	clock             func() time.Time
	interval          time.Duration
	initialLookback   time.Duration
	overlap           time.Duration
	retentionWindow   time.Duration
	pageSize          int
	maxPages          int
	deliveryBatchSize int
	allowActorIDs     bool
	dedupRetention    *checkpoint.RetentionPolicy

	streamKey    checkpoint.StreamKey
	partitionKey snapshot.PartitionKey

	// pollMu serialises whole intervals. Only a poll takes both locks, always
	// pollMu first. Delivery needs only outboxMu and can run during pagination.
	pollMu       sync.Mutex
	outboxMu     sync.Mutex // commits, delivery through acknowledgement, and pause state
	outboxPaused bool
}

// NewCollector validates cfg and returns a ready-to-schedule audit [Collector].
func NewCollector(cfg Config) (*Collector, error) {
	if err := telemetry.ValidateSafeValue(cfg.OrganizationID); err != nil {
		return nil, fmt.Errorf("%w: organization_id: %w", ErrInvalidConfig, err)
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("%w: dedicated audit transport client is required", ErrInvalidConfig)
	}
	if cfg.Client.AuthScope() != transport.AuthScopeAudit {
		return nil, fmt.Errorf("%w: client auth scope must be %q, got %q", ErrInvalidConfig, transport.AuthScopeAudit, cfg.Client.AuthScope())
	}
	if cfg.Checkpoints == nil {
		return nil, fmt.Errorf("%w: checkpoint store is required", ErrInvalidConfig)
	}
	if cfg.Logs == nil {
		return nil, fmt.Errorf("%w: OTLP log sink is required", ErrInvalidConfig)
	}

	host, err := hostFromOrigin(cfg.Client.Origin())
	if err != nil {
		return nil, fmt.Errorf("%w: client origin: %w", ErrInvalidConfig, err)
	}

	orgName := strings.TrimSpace(cfg.OrganizationName)
	if orgName == "" {
		orgName = strings.TrimSpace(cfg.Client.Organization())
	}
	if orgName == "" {
		orgName = cfg.OrganizationID
	}

	principal := strings.TrimSpace(cfg.Principal)
	if principal == "" {
		principal = strings.TrimSpace(cfg.Client.Principal())
	}
	if principal == "" {
		principal = config.DefaultPrincipal
	}

	clk := cfg.Clock
	if clk == nil {
		clk = time.Now
	}

	interval := cfg.Interval
	if interval == 0 {
		interval = config.DefaultAuditInterval
	}
	if interval < 0 {
		return nil, fmt.Errorf("%w: interval must be positive, got %v", ErrInvalidConfig, interval)
	}

	initialLookback := cfg.InitialLookback
	if initialLookback == 0 {
		initialLookback = config.DefaultAuditInitialLookback
	}
	if initialLookback < 0 {
		return nil, fmt.Errorf("%w: initial_lookback must be positive, got %v", ErrInvalidConfig, initialLookback)
	}

	overlap := config.DefaultAuditOverlap
	if cfg.Overlap != nil {
		overlap = *cfg.Overlap
	}
	if overlap < 0 {
		return nil, fmt.Errorf("%w: overlap must be non-negative, got %v", ErrInvalidConfig, overlap)
	}

	retentionWindow := cfg.RetentionWindow
	if retentionWindow == 0 {
		retentionWindow = DefaultRetentionWindow
	}
	if retentionWindow < 0 {
		return nil, fmt.Errorf("%w: retention_window must be positive, got %v", ErrInvalidConfig, retentionWindow)
	}

	pageSize := cfg.PageSize
	if pageSize == 0 {
		pageSize = DefaultPageSize
	}
	if pageSize < 1 || pageSize > MaxPageSize {
		return nil, fmt.Errorf("%w: page_size must be in 1..%d, got %d", ErrInvalidConfig, MaxPageSize, pageSize)
	}

	if cfg.MaxPages < 0 {
		return nil, fmt.Errorf("%w: max_pages must be non-negative, got %d", ErrInvalidConfig, cfg.MaxPages)
	}

	deliveryBatchSize := cfg.DeliveryBatchSize
	if deliveryBatchSize == 0 {
		deliveryBatchSize = DefaultDeliveryBatchSize
	}
	if deliveryBatchSize < 1 {
		return nil, fmt.Errorf("%w: delivery_batch_size must be >= 1, got %d", ErrInvalidConfig, deliveryBatchSize)
	}

	streamKey := checkpoint.StreamKey{
		Product:      ProductName,
		Source:       cfg.Client.Origin(),
		Organization: cfg.OrganizationID,
		Stream:       StreamName,
	}
	if err := streamKey.Validate(); err != nil {
		return nil, fmt.Errorf("%w: stream key: %w", ErrInvalidConfig, err)
	}

	partitionKey := snapshot.PartitionKey{
		Product:        ProductName,
		Host:           host,
		OrganizationID: cfg.OrganizationID,
		Collector:      CollectorName,
		Scope:          telemetry.ScopeOrganization,
	}
	if err := partitionKey.Validate(); err != nil {
		return nil, fmt.Errorf("%w: partition key: %w", ErrInvalidConfig, err)
	}

	var dedupRetention *checkpoint.RetentionPolicy
	if cfg.DedupRetention != nil {
		cp := *cfg.DedupRetention
		dedupRetention = &cp
	} else {
		minAge := max(checkpoint.DefaultDedupRetention, 2*overlap)
		dedupRetention = &checkpoint.RetentionPolicy{
			MaxAge:     minAge,
			MaxEntries: checkpoint.DefaultMaxDedupEntries,
		}
	}

	return &Collector{
		orgID:             cfg.OrganizationID,
		orgName:           orgName,
		principal:         principal,
		client:            cfg.Client,
		checkpoints:       cfg.Checkpoints,
		logs:              cfg.Logs,
		snapshot:          cfg.Snapshot,
		clock:             clk,
		interval:          interval,
		initialLookback:   initialLookback,
		overlap:           overlap,
		retentionWindow:   retentionWindow,
		pageSize:          pageSize,
		maxPages:          cfg.MaxPages,
		deliveryBatchSize: deliveryBatchSize,
		allowActorIDs:     cfg.AllowActorIDs,
		dedupRetention:    dedupRetention,
		streamKey:         streamKey,
		partitionKey:      partitionKey,
	}, nil
}

// StreamKey returns the isolated checkpoint stream key for this audit collector.
func (c *Collector) StreamKey() checkpoint.StreamKey { return c.streamKey }

// PartitionKey returns the snapshot partition key for audit freshness and coverage.
func (c *Collector) PartitionKey() snapshot.PartitionKey { return c.partitionKey }

// OutboxPaused reports whether upstream audit polling is currently paused due to
// a full durable outbox waiting for OTLP delivery to drain.
func (c *Collector) OutboxPaused() bool {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	return c.outboxPaused
}

// Job returns a [scheduler.Job] of class [scheduler.ClassEvent] ready to
// register on [scheduler.Scheduler].
func (c *Collector) Job() scheduler.Job {
	return scheduler.Job{
		Partition:    c.partitionKey,
		Organization: c.orgName,
		Principal:    c.principal,
		Class:        scheduler.ClassEvent,
		Interval:     c.interval,
		Run: func(ctx context.Context, rc scheduler.RunContext) error {
			clk := c.clock
			if rc.Clock != nil {
				clk = rc.Clock.Now
			}
			_, err := c.collectWithClock(ctx, clk)
			return err
		},
	}
}

// Deliver drains pending audit records from the durable outbox to the OTLP log
// sink without polling upstream. It is safe to invoke during graceful shutdown.
func (c *Collector) Deliver(ctx context.Context) (DeliverResult, error) {
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	return c.deliverLocked(ctx)
}

// Collect runs one full audit cycle: drain pending outbox records, poll all
// pages from the exclusive since cursor, commit allowlisted records and cursor
// atomically, deliver newly persisted records, and publish coverage status.
func (c *Collector) Collect(ctx context.Context) (CollectResult, error) {
	return c.collectWithClock(ctx, c.clock)
}

func (c *Collector) collectWithClock(ctx context.Context, clk func() time.Time) (CollectResult, error) {
	c.pollMu.Lock()
	defer c.pollMu.Unlock()

	now := clk().UTC()
	var result CollectResult

	// Phase 1: Drain pending outbox first so crash recovery replays persisted
	// records and stalled-sink recovery frees outbox bytes before polling.
	d1, deliverErr := c.Deliver(ctx)
	result.Delivery = d1
	if deliverErr != nil {
		if errors.Is(deliverErr, context.Canceled) {
			return result, deliverErr
		}
		if c.OutboxPaused() {
			result.OutboxPaused = true
			c.recordFailure(snapshot.CoverageUnavailable, now, "audit stream paused: outbox full")
			return result, scheduler.AsTransient(fmt.Errorf("%w: %w", checkpoint.ErrOutboxFull, deliverErr))
		}
	}

	// Phase 2: Read durable cursor and compute the fixed exclusive since watermark.
	prevCursor, hasPrevCursor, err := c.checkpoints.Cursor(c.streamKey)
	if err != nil {
		c.recordFailure(snapshot.CoverageUnavailable, now, otlp.SanitizeErrorMessage(err.Error()))
		return result, err
	}

	since, retentionGap, retentionDetail := c.computeSince(now, prevCursor, hasPrevCursor)
	result.Since = since
	result.RetentionGap = retentionGap
	result.RetentionDetail = retentionDetail

	// Phase 3: Walk every page of the interval with fixed since before touching
	// the cursor or outbox. Raw payloads are immediately discarded per page.
	collected, pagesFetched, maxEventTime, pollErr := c.fetchInterval(ctx, since, now)
	result.PagesFetched = pagesFetched
	result.EventsFetched = len(collected)
	if pollErr != nil {
		if !errors.Is(pollErr, context.Canceled) && !transport.IsCanceled(pollErr) {
			cov := snapshot.CoverageUnavailable
			if transport.IsDeniedOrHidden(pollErr) {
				cov = snapshot.CoverageDenied
			}
			c.recordFailure(cov, now, otlp.SanitizeErrorMessage(pollErr.Error()))
		}
		return result, pollErr
	}

	// Sort deterministically (ascending SourceTime, tie-breaking by EventID) so
	// downstream consumers observe chronological order even across same-second events.
	slices.SortFunc(collected, func(a, b sanitizedEvent) int {
		if !a.sourceTime.Equal(b.sourceTime) {
			if a.sourceTime.Before(b.sourceTime) {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.id, b.id)
	})

	newHWM := c.computeNextHighWaterMark(now, prevCursor, hasPrevCursor, maxEventTime)

	eventRecords := make([]checkpoint.EventRecord, len(collected))
	for i, ev := range collected {
		eventRecords[i] = ev.record
	}

	nextCursor := checkpoint.Cursor{
		HighWaterMark:      newHWM,
		RetentionGap:       retentionGap,
		RetentionGapDetail: retentionDetail,
		UpdatedAt:          now,
	}

	var initialBoundary *checkpoint.Cursor
	if !hasPrevCursor || (prevCursor.HighWaterMark.IsZero() && prevCursor.Token == "") {
		initialBoundary = &checkpoint.Cursor{
			Token:     formatReplaySinceToken(since),
			UpdatedAt: now,
		}
	}

	// Phase 4: Atomically commit cursor, dedup IDs, and allowlisted outbox entries.
	// If an oversized interval exceeds the outbox byte cap while the sink is
	// healthy, persist and drain bounded durable chunks while withholding final
	// cursor advancement until the entire interval is durable.
	counts, countErr := c.pendingEventCounts(collected, now)
	if countErr != nil {
		c.recordFailure(snapshot.CoverageUnavailable, now, otlp.SanitizeErrorMessage(countErr.Error()))
		return result, countErr
	}
	c.outboxMu.Lock()
	defer c.outboxMu.Unlock()
	if err := ctx.Err(); err != nil {
		return result, err
	}
	cursorCommitted, deliverErr, commitErr := c.commitIntervalLocked(ctx, eventRecords, counts, initialBoundary, nextCursor, deliverErr, &result)
	if cursorCommitted {
		result.HighWaterMark = newHWM
	} else if hasPrevCursor {
		result.HighWaterMark = prevCursor.HighWaterMark
	}

	if commitErr != nil {
		if errors.Is(commitErr, checkpoint.ErrOutboxFull) {
			if snap, snapErr := c.checkpoints.StreamSnapshot(c.streamKey); snapErr == nil {
				result.Delivery.Remaining = snap.OutboxCount
				if snap.OutboxCount > 0 {
					c.outboxPaused = true
				}
			}
			result.OutboxPaused = true
			c.recordFailure(snapshot.CoverageUnavailable, now, "audit stream paused: outbox full")
			return result, scheduler.AsTransient(commitErr)
		}
		c.recordFailure(snapshot.CoverageUnavailable, now, otlp.SanitizeErrorMessage(commitErr.Error()))
		return result, commitErr
	}

	// Phase 5: Deliver newly persisted outbox records unless delivery already
	// observed a stalled sink on this tick.
	if deliverErr == nil && (result.EventsApplied > 0 || result.Delivery.Remaining > 0) {
		d2, err2 := c.deliverLocked(ctx)
		mergeDeliverResult(&result.Delivery, d2)
		if err2 != nil {
			deliverErr = err2
		}
	} else if deliverErr != nil {
		if snap, snapErr := c.checkpoints.StreamSnapshot(c.streamKey); snapErr == nil {
			result.Delivery.Remaining = snap.OutboxCount
		}
	}

	// Phase 6: Publish snapshot coverage and freshness.
	if deliverErr != nil {
		if !errors.Is(deliverErr, context.Canceled) {
			c.recordFailure(snapshot.CoverageUnavailable, now, otlp.SanitizeErrorMessage(deliverErr.Error()))
		}
		return result, deliverErr
	}

	if retentionGap || result.Delivery.ParkedBatches > 0 {
		detail := buildPartialDetail(retentionGap, retentionDetail, result.Delivery.ParkedBatches)
		c.publishStatus(snapshot.CoveragePartial, now, detail)
		return result, nil
	}

	c.publishStatus(snapshot.CoverageHealthy, now, "")
	return result, nil
}

// commitIntervalLocked persists eventRecords and nextCursor into checkpoint.Store.
//
// In the common case, the entire interval commits in a single atomic transaction.
// When unseen events exceed the configured outbox byte bound while the sink is
// healthy, it persists and drains bounded durable chunks while withholding final
// cursor advancement until the entire interval is durable.
func (c *Collector) commitIntervalLocked(
	ctx context.Context,
	eventRecords []checkpoint.EventRecord,
	counts map[string]telemetry.Observation,
	initialBoundary *checkpoint.Cursor,
	nextCursor checkpoint.Cursor,
	priorDeliverErr error,
	result *CollectResult,
) (cursorCommitted bool, deliverErr error, commitErr error) {
	deliverErr = priorDeliverErr

	// Fast path: commit the entire interval atomically.
	commitRes, err := c.checkpoints.CommitPage(c.streamKey, checkpoint.PageCommit{
		Cursor:    &nextCursor,
		Events:    eventRecords,
		Retention: c.dedupRetention,
	})
	if err == nil {
		result.EventsApplied += commitRes.AppliedEvents
		result.EventsDuplicate += commitRes.DuplicateEvents
		if cErr := c.applyEventCounts(eventRecords, counts); cErr != nil {
			return false, deliverErr, cErr
		}
		return true, deliverErr, nil
	}
	if !errors.Is(err, checkpoint.ErrOutboxFull) || deliverErr != nil || len(eventRecords) == 0 {
		return false, deliverErr, err
	}

	remaining := eventRecords
	chunkLimit := min(len(remaining), c.deliveryBatchSize)
	if chunkLimit == len(remaining) && chunkLimit > 1 {
		chunkLimit = max(1, chunkLimit/2)
	}
	boundaryPending := initialBoundary != nil

	for len(remaining) > 0 {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr, nil
		}

		n := min(len(remaining), chunkLimit)
		isFinal := n == len(remaining)
		var cursorPtr *checkpoint.Cursor
		switch {
		case isFinal:
			cursorPtr = &nextCursor
		case boundaryPending:
			cursorPtr = initialBoundary
		}

		res, chunkErr := c.checkpoints.CommitPage(c.streamKey, checkpoint.PageCommit{
			Cursor:    cursorPtr,
			Events:    remaining[:n],
			Retention: c.dedupRetention,
		})
		if chunkErr != nil {
			if !errors.Is(chunkErr, checkpoint.ErrOutboxFull) {
				return false, deliverErr, chunkErr
			}
			if n > 1 {
				chunkLimit = max(1, n/2)
				continue
			}
			// A single record exceeded remaining outbox space. Drain any occupied
			// outbox entries once; if already empty, the cap cannot hold even one record.
			if c.pendingOutboxCount() == 0 {
				return false, deliverErr, chunkErr
			}
			d, dErr := c.deliverLocked(ctx)
			mergeDeliverResult(&result.Delivery, d)
			if dErr != nil {
				return false, dErr, nil
			}
			res, chunkErr = c.checkpoints.CommitPage(c.streamKey, checkpoint.PageCommit{
				Cursor:    cursorPtr,
				Events:    remaining[:1],
				Retention: c.dedupRetention,
			})
			if chunkErr != nil {
				return false, deliverErr, chunkErr
			}
		}

		boundaryPending = false
		if cErr := c.applyEventCounts(remaining[:n], counts); cErr != nil {
			return false, deliverErr, cErr
		}
		result.EventsApplied += res.AppliedEvents
		result.EventsDuplicate += res.DuplicateEvents
		remaining = remaining[n:]

		if res.AppliedEvents == 0 && len(remaining) > 0 && chunkLimit < c.deliveryBatchSize {
			chunkLimit = min(c.deliveryBatchSize, chunkLimit*2)
		}

		if len(remaining) > 0 && res.AppliedEvents > 0 {
			d, dErr := c.deliverLocked(ctx)
			mergeDeliverResult(&result.Delivery, d)
			if dErr != nil {
				// Sink stalled mid-interval: cursor remains withheld while already
				// committed chunks stay durable in dedup/outbox for forward progress.
				return false, dErr, nil
			}
		}
	}

	return true, deliverErr, nil
}

// pendingEventCounts returns one counter delta per fetched event that the
// dedup set has not yet recorded, keyed by event ID. Counting only unseen IDs
// is what keeps overlap replays and restarts from double counting; the caller
// holds pollMu, so no other poll can commit between this check and the commit.
// It returns nil when no snapshot writer is wired.
func (c *Collector) pendingEventCounts(collected []sanitizedEvent, observedAt time.Time) (map[string]telemetry.Observation, error) {
	if c.snapshot == nil {
		return nil, nil
	}
	counts := make(map[string]telemetry.Observation, len(collected))
	for _, ev := range collected {
		seen, err := c.checkpoints.HasDedup(c.streamKey, ev.id)
		if err != nil {
			return nil, err
		}
		if seen {
			continue
		}
		counts[ev.id] = telemetry.NewCounter(
			MetricEventCount, telemetry.ScopeOrganization, c.orgID, 1,
			telemetry.Attribute{Key: AttrResourceType, Value: resourceTypeSpec.Normalize(ev.resourceType)},
			telemetry.Attribute{Key: AttrAction, Value: actionSpec.Normalize(ev.action)},
		).WithObservedAt(observedAt)
	}
	return counts, nil
}

// applyEventCounts adds the counter deltas for events just committed to the
// dedup set. A writer whose catalogue does not register the audit instrument
// is skipped so log delivery never depends on the opt-in metric.
func (c *Collector) applyEventCounts(committed []checkpoint.EventRecord, counts map[string]telemetry.Observation) error {
	if len(counts) == 0 {
		return nil
	}
	deltas := make([]telemetry.Observation, 0, len(committed))
	for _, rec := range committed {
		if obs, ok := counts[rec.ID]; ok {
			deltas = append(deltas, obs)
		}
	}
	if err := c.snapshot.ApplyDeltas(deltas...); err != nil && !errors.Is(err, telemetry.ErrUnknownInstrument) {
		return fmt.Errorf("audit: count events: %w", err)
	}
	return nil
}

func mergeDeliverResult(dst *DeliverResult, src DeliverResult) {
	dst.AckedRecords += src.AckedRecords
	dst.ParkedBatches += src.ParkedBatches
	dst.ParkedRecords += src.ParkedRecords
	dst.Remaining = src.Remaining
}

const replaySinceTokenPrefix = "replay_since:"

func formatReplaySinceToken(since time.Time) string {
	return replaySinceTokenPrefix + since.UTC().Format(time.RFC3339Nano)
}

func parseReplaySinceToken(token string) (time.Time, bool) {
	raw, ok := strings.CutPrefix(token, replaySinceTokenPrefix)
	if !ok || raw == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

func (c *Collector) computeSince(
	now time.Time,
	prevCursor checkpoint.Cursor,
	hasPrevCursor bool,
) (since time.Time, retentionGap bool, retentionDetail string) {
	retentionCutoff := now.Add(-c.retentionWindow).UTC()

	if !hasPrevCursor || prevCursor.HighWaterMark.IsZero() {
		if hasPrevCursor {
			if replaySince, ok := parseReplaySinceToken(prevCursor.Token); ok {
				if replaySince.Before(retentionCutoff) {
					gap := now.Sub(replaySince).Round(time.Second)
					detail := fmt.Sprintf("audit retention overrun: interrupted backfill boundary gap %s exceeded %s retention window", gap, c.retentionWindow)
					return retentionCutoff, true, detail
				}
				return replaySince, false, ""
			}
		}
		since = now.Add(-c.initialLookback).UTC()
		if since.Before(retentionCutoff) {
			since = retentionCutoff
		}
		return since, false, ""
	}

	prevHWM := prevCursor.HighWaterMark.UTC()
	if prevHWM.Before(retentionCutoff) {
		gap := now.Sub(prevHWM).Round(time.Second)
		detail := fmt.Sprintf("audit retention overrun: cursor gap %s exceeded %s retention window", gap, c.retentionWindow)
		return retentionCutoff, true, detail
	}

	since = prevHWM.Add(-c.overlap).UTC()
	// Because /organization/audit-trail treats since as strictly exclusive
	// (timestamp > since), even an explicit 0s overlap must step just before the
	// high-water mark's whole second so additional same-second events are never
	// skipped while relying on event ID deduplication.
	sameSecondFloor := prevHWM.Truncate(time.Second).Add(-time.Millisecond).UTC()
	if sameSecondFloor.Before(since) {
		since = sameSecondFloor
	}
	if since.Before(retentionCutoff) {
		since = retentionCutoff
	}
	return since, false, ""
}

func (c *Collector) computeNextHighWaterMark(
	now time.Time,
	prevCursor checkpoint.Cursor,
	hasPrevCursor bool,
	maxEventTime time.Time,
) time.Time {
	retentionCutoff := now.Add(-c.retentionWindow).UTC()
	idleFloor := now.Add(-c.initialLookback).UTC()
	if idleFloor.Before(retentionCutoff) {
		idleFloor = retentionCutoff
	}

	next := maxEventTime.UTC()
	if hasPrevCursor && !prevCursor.HighWaterMark.IsZero() && prevCursor.HighWaterMark.UTC().After(next) {
		next = prevCursor.HighWaterMark.UTC()
	}
	if idleFloor.After(next) {
		next = idleFloor
	}
	return next
}

func (c *Collector) fetchInterval(
	ctx context.Context,
	since time.Time,
	observedAt time.Time,
) ([]sanitizedEvent, int, time.Time, error) {
	var (
		collected    []sanitizedEvent
		seenInPoll   = make(map[string]struct{})
		pagesFetched int
		maxEventTime time.Time
		lastPag      transport.AuditPagination
	)

	var reqOpts []transport.RequestOption
	if c.maxPages > 0 {
		reqOpts = append(reqOpts, transport.WithMaxPages(c.maxPages))
	}

	query := transport.AuditQuery{
		Since:      since,
		PageNumber: 1,
		PageSize:   c.pageSize,
	}

	err := c.client.IterateAuditTrail(ctx, query, func(page *transport.AuditTrailPage) error {
		pagesFetched++
		lastPag = page.Pagination
		for _, rawEv := range page.Data {
			clean, err := sanitizeEvent(rawEv, c.orgID, observedAt, c.allowActorIDs)
			if err != nil {
				return err
			}
			if _, dup := seenInPoll[clean.id]; dup {
				continue
			}
			seenInPoll[clean.id] = struct{}{}
			if clean.sourceTime.After(maxEventTime) {
				maxEventTime = clean.sourceTime
			}
			collected = append(collected, clean)
		}
		return nil
	}, reqOpts...)
	if err != nil {
		return nil, pagesFetched, time.Time{}, err
	}

	if lastPag.NextPage == nil && lastPag.TotalPages != nil && *lastPag.TotalPages > 0 &&
		lastPag.CurrentPage > 0 && lastPag.CurrentPage < *lastPag.TotalPages {
		return nil, pagesFetched, time.Time{}, fmt.Errorf(
			"%w: stopped at page %d of %d",
			ErrTruncatedPagination, lastPag.CurrentPage, *lastPag.TotalPages,
		)
	}

	return collected, pagesFetched, maxEventTime, nil
}

func (c *Collector) deliverLocked(ctx context.Context) (DeliverResult, error) {
	var res DeliverResult

	for {
		if err := ctx.Err(); err != nil {
			res.Remaining = c.pendingOutboxCount()
			return res, err
		}

		records, err := c.checkpoints.PeekOutbox(c.streamKey, c.deliveryBatchSize)
		if err != nil {
			res.Remaining = c.pendingOutboxCount()
			return res, err
		}
		if len(records) == 0 {
			c.outboxPaused = false
			res.Remaining = 0
			return res, nil
		}

		events := make([]otlp.LogEvent, len(records))
		seqs := make([]uint64, len(records))
		for i, rec := range records {
			events[i] = outboxRecordToLogEvent(rec, c.orgID, c.allowActorIDs)
			seqs[i] = rec.Seq
		}

		exportRes, exportErr := c.logs.ExportLogs(ctx, events)
		switch {
		case exportErr == nil && exportRes.Acknowledged():
			acked, ackErr := c.checkpoints.AckOutbox(c.streamKey, seqs)
			if ackErr != nil {
				res.Remaining = c.pendingOutboxCount()
				return res, ackErr
			}
			res.AckedRecords += acked
			c.outboxPaused = false

		case isPartialOrInvalidRejection(exportRes, exportErr):
			reason := formatParkReason(exportRes, exportErr)
			resolved, parkErr := c.checkpoints.ResolveOutbox(c.streamKey, nil, seqs, reason)
			if parkErr != nil {
				res.Remaining = c.pendingOutboxCount()
				return res, parkErr
			}
			if resolved.ParkedBatch != nil {
				res.ParkedBatches++
				res.ParkedRecords += len(resolved.ParkedBatch.Records)
			}
			c.outboxPaused = false

		default:
			// Transport failure, timeout, or non-partial rejection: leave all
			// pending records untouched in the durable outbox for retry.
			res.Remaining = c.pendingOutboxCount()
			if exportErr == nil {
				exportErr = fmt.Errorf("audit log delivery failed with status %q", exportRes.Status)
			}
			if errors.Is(exportErr, context.Canceled) {
				return res, exportErr
			}
			return res, scheduler.AsTransient(exportErr)
		}
	}
}

func (c *Collector) pendingOutboxCount() int64 {
	snap, err := c.checkpoints.StreamSnapshot(c.streamKey)
	if err != nil {
		return 0
	}
	return snap.OutboxCount
}

func (c *Collector) publishStatus(cov snapshot.Coverage, collectedAt time.Time, errMsg string) {
	if c.snapshot == nil {
		return
	}
	_ = c.snapshot.Publish(snapshot.PartitionUpdate{
		Key:         c.partitionKey,
		Coverage:    cov,
		CollectedAt: collectedAt.UTC(),
		Interval:    c.interval,
		Complete:    true,
		Err:         otlp.SanitizeErrorMessage(errMsg),
	})
}

func (c *Collector) recordFailure(cov snapshot.Coverage, collectedAt time.Time, errMsg string) {
	if c.snapshot == nil {
		return
	}
	_ = c.snapshot.RecordFailure(
		c.partitionKey,
		cov,
		c.interval,
		collectedAt.UTC(),
		otlp.SanitizeErrorMessage(errMsg),
	)
}

func isPartialOrInvalidRejection(res otlp.LogExportResult, err error) bool {
	if res.Status == otlp.LogDeliveryPartialRejection {
		return true
	}
	var partial *otlp.PartialRejectionError
	if errors.As(err, &partial) {
		return true
	}
	return errors.Is(err, otlp.ErrInvalidEvent)
}

func formatParkReason(res otlp.LogExportResult, err error) string {
	if res.Status == otlp.LogDeliveryPartialRejection || res.RejectedCount > 0 {
		msg := otlp.SanitizeErrorMessage(res.ErrorMessage)
		if msg != "" {
			return fmt.Sprintf("partial_rejection (%d/%d rejected): %s", res.RejectedCount, res.Submitted, msg)
		}
		return fmt.Sprintf("partial_rejection (%d/%d rejected)", res.RejectedCount, res.Submitted)
	}
	if err != nil {
		return otlp.SanitizeErrorMessage(err.Error())
	}
	return "partial_rejection"
}

func buildPartialDetail(retentionGap bool, retentionDetail string, parkedBatches int) string {
	var parts []string
	if retentionGap && retentionDetail != "" {
		parts = append(parts, retentionDetail)
	}
	if parkedBatches > 0 {
		parts = append(parts, fmt.Sprintf("otlp partial rejection: parked %d batch(es)", parkedBatches))
	}
	return strings.Join(parts, "; ")
}

func hostFromOrigin(rawOrigin string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawOrigin))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid origin %q", rawOrigin)
	}
	if err := telemetry.ValidateSafeValue(u.Host); err != nil {
		return "", err
	}
	return u.Host, nil
}
