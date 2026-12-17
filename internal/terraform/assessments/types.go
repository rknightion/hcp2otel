package assessments

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"time"

	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

const (
	// DefaultOverdueThreshold is the default maximum age of a workspace health
	// assessment before it is classified as stale/overdue rather than clean.
	DefaultOverdueThreshold = 24 * time.Hour

	// DefaultBackfillBudget is the default maximum number of upstream assessment
	// fetches performed per Collect tick for an organization.
	DefaultBackfillBudget = 100

	// MetricAssessmentLastSuccessAge is an optional extra gauge instrument
	// exported by ExtraInstruments reporting the age in seconds of the most
	// recent successful health assessment.
	MetricAssessmentLastSuccessAge = "hcp.terraform.assessment.last_success.age"
)

// ExtraInstruments returns optional assessment telemetry instruments beyond the
// built-in default catalogue (MetricAssessmentCount). Callers can register
// these with telemetry.Catalogue.WithExtra before constructing snapshot stores.
func ExtraInstruments() []telemetry.Instrument {
	return []telemetry.Instrument{
		{
			Name:        MetricAssessmentLastSuccessAge,
			Description: "Age in seconds since the last successful workspace health assessment (max age for project and organization scopes).",
			Kind:        telemetry.KindGauge,
			Unit:        "s",
			AllowedScopes: []telemetry.Scope{
				telemetry.ScopeOrganization,
				telemetry.ScopeProject,
				telemetry.ScopeWorkspace,
			},
			Collector:    "assessments",
			Default:      telemetry.DefaultEnabled,
			Availability: "Standard or Premium with health assessments enabled and at least one succeeded assessment.",
			Sensitivity:  telemetry.SensitivityLow,
		},
	}
}

// Provider exposes the latest immutable assessment coverage snapshot per
// organization to downstream consumers without performing upstream HTTP calls.
type Provider interface {
	Snapshot(orgName string) (OrgAssessments, bool)
}

// Result classifies a workspace's drift and health assessment state.
type Result string

const (
	ResultClean            Result = "clean"
	ResultDrifted          Result = "drifted"
	ResultAssessmentFailed Result = "assessment_failed"
	ResultFailedChecks     Result = "failed_checks"
	ResultStale            Result = "stale"
	ResultNeverAssessed    Result = "never_assessed"
	ResultDisabled         Result = "disabled"
	ResultDenied           Result = "denied"
	ResultUnknown          Result = "unknown"
)

// TelemetryValue maps r onto a bounded telemetry.AssessmentResults value so
// every emitted MetricAssessmentCount observation passes catalogue validation.
// Disabled workspaces keep their own "disabled" value so they stay apart from
// genuinely unknown state. Denied and pending states map to "unknown" and
// never "clean".
func (r Result) TelemetryValue() string {
	switch r {
	case ResultClean, ResultDrifted, ResultAssessmentFailed, ResultFailedChecks, ResultStale, ResultNeverAssessed, ResultDisabled:
		return string(r)
	default:
		return telemetry.ValueUnknown
	}
}

// WorkspaceAssessment holds the resolved health and drift classification for one
// visible workspace at a collection timestamp.
type WorkspaceAssessment struct {
	WorkspaceID         string
	ProjectID           string
	AssessmentsEnabled  bool
	Result              Result
	TelemetryResult     string
	AssessmentID        string
	Succeeded           *bool
	Drifted             *bool
	AllChecksSucceeded  *bool
	ChecksPassed        *int
	ChecksFailed        *int
	ChecksErrored       *int
	ChecksUnknown       *int
	ResourcesDrifted    *int
	ResourcesUndrifted  *int
	AssessmentCreatedAt time.Time
	LastSuccessAt       time.Time
	LastSuccessAge      *time.Duration
	Overdue             bool
	NeverAssessed       bool
	Denied              bool
	Fetched             bool
	FetchedAt           time.Time
}

// Clone returns a deep copy of w with pointer fields copied independently.
func (w WorkspaceAssessment) Clone() WorkspaceAssessment {
	out := w
	if w.Succeeded != nil {
		v := *w.Succeeded
		out.Succeeded = &v
	}
	if w.Drifted != nil {
		v := *w.Drifted
		out.Drifted = &v
	}
	if w.AllChecksSucceeded != nil {
		v := *w.AllChecksSucceeded
		out.AllChecksSucceeded = &v
	}
	out.ChecksPassed = cloneIntPtr(w.ChecksPassed)
	out.ChecksFailed = cloneIntPtr(w.ChecksFailed)
	out.ChecksErrored = cloneIntPtr(w.ChecksErrored)
	out.ChecksUnknown = cloneIntPtr(w.ChecksUnknown)
	out.ResourcesDrifted = cloneIntPtr(w.ResourcesDrifted)
	out.ResourcesUndrifted = cloneIntPtr(w.ResourcesUndrifted)
	if w.LastSuccessAge != nil {
		v := *w.LastSuccessAge
		out.LastSuccessAge = &v
	}
	return out
}

// AssessmentDetail holds the decoded metadata from a single HCP Terraform
// assessment-results resource.
type AssessmentDetail struct {
	ID                 string
	WorkspaceID        string
	Succeeded          *bool
	AllChecksSucceeded *bool
	ChecksPassed       *int
	ChecksFailed       *int
	ChecksErrored      *int
	ChecksUnknown      *int
	Drifted            *bool
	ResourcesDrifted   *int
	ResourcesUndrifted *int
	CreatedAt          time.Time
}

// OrgAssessments is an immutable point-in-time snapshot of an organization's
// workspace drift and health assessment coverage.
type OrgAssessments struct {
	OrganizationName string
	OrganizationID   string
	Host             string
	CollectedAt      time.Time
	ExpiresAt        time.Time
	Coverage         snapshot.Coverage
	OverdueThreshold time.Duration
	BackfillBudget   int
	FetchedThisTick  int
	PendingBackfill  int
	LastSuccessAt    time.Time
	MaxSuccessAge    *time.Duration
	Workspaces       map[string]WorkspaceAssessment
	Counts           map[Result]int
}

// Clone returns a deep copy of o so callers cannot mutate internal state.
func (o OrgAssessments) Clone() OrgAssessments {
	out := o
	if o.MaxSuccessAge != nil {
		v := *o.MaxSuccessAge
		out.MaxSuccessAge = &v
	}
	if o.Workspaces != nil {
		out.Workspaces = make(map[string]WorkspaceAssessment, len(o.Workspaces))
		for id, ws := range o.Workspaces {
			out.Workspaces[id] = ws.Clone()
		}
	}
	if o.Counts != nil {
		out.Counts = maps.Clone(o.Counts)
	}
	return out
}

// DriftEvent records a workspace drift state transition.
type DriftEvent struct {
	EventID          string
	OrganizationID   string
	ProjectID        string
	WorkspaceID      string
	AssessmentID     string
	PreviousState    Result
	CurrentState     Result
	Action           string
	Drifted          bool
	DriftKnown       bool
	ResourcesDrifted *int
	SourceTime       time.Time
	ObservedTime     time.Time
}

// LogEvent converts the drift transition into a structured otlp.LogEvent
// without free-text upstream payloads or actor identifiers.
func (e DriftEvent) LogEvent() otlp.LogEvent {
	action := e.Action
	sev := otlp.SeverityWarn
	if action == "" {
		if e.Drifted {
			action = "drift_detected"
		} else if e.DriftKnown || e.CurrentState == ResultClean {
			action = "drift_resolved"
		} else {
			action = "drift_unknown"
		}
	}
	if action == "drift_resolved" {
		sev = otlp.SeverityInfo
	}
	prev := string(e.PreviousState)
	if prev == "" {
		prev = string(ResultUnknown)
	}
	attrs := map[string]string{
		"previous_state": prev,
		"current_state":  string(e.CurrentState),
	}
	if telemetry.ValidateSafeValue(e.AssessmentID) == nil {
		attrs["assessment_id"] = e.AssessmentID
	}
	putCount(attrs, "resources_drifted", e.ResourcesDrifted)
	eventID := e.EventID
	if eventID == "" {
		eventID = transitionID("drift", e.OrganizationID, e.WorkspaceID, e.AssessmentID, prev, string(e.CurrentState), e.SourceTime, e.ObservedTime)
	}
	return otlp.LogEvent{
		EventID:        eventID,
		EventName:      "hcp.terraform.assessment.drift_transition",
		SourceTime:     e.SourceTime,
		ObservedTime:   e.ObservedTime,
		OrganizationID: e.OrganizationID,
		ProjectID:      e.ProjectID,
		WorkspaceID:    e.WorkspaceID,
		Outcome:        string(e.CurrentState),
		Action:         action,
		Severity:       sev,
		Body:           fmt.Sprintf("workspace %s assessment drift state %s -> %s", e.WorkspaceID, prev, e.CurrentState),
		Attributes:     attrs,
	}
}

// An Explorer hint can change during backfill. Only compare published,
// confirmed results across consecutive readable scans.
func (w WorkspaceAssessment) healthResult() Result {
	if w.Result == ResultDenied || w.Result == ResultUnknown {
		return ""
	}
	if w.AssessmentsEnabled && (!w.Fetched || (!w.NeverAssessed && w.Succeeded == nil)) {
		return ""
	}
	return w.Result
}

func (w WorkspaceAssessment) healthEvent(orgID string, previous Result, observedAt time.Time) otlp.LogEvent {
	attrs := map[string]string{
		"previous_result": string(previous),
		"current_result":  string(w.Result),
	}
	if telemetry.ValidateSafeValue(w.AssessmentID) == nil {
		attrs["assessment_id"] = w.AssessmentID
	}
	putCount(attrs, "resources_drifted", w.ResourcesDrifted)
	putCount(attrs, "resources_undrifted", w.ResourcesUndrifted)
	severity := otlp.SeverityWarn
	if w.Result == ResultClean {
		severity = otlp.SeverityInfo
	}
	// Staleness occurs when time passes, not when the assessment ran.
	sourceTime := w.AssessmentCreatedAt
	if sourceTime.IsZero() || w.Result == ResultStale {
		sourceTime = observedAt
	}
	return otlp.LogEvent{
		EventID:        transitionID("health", orgID, w.WorkspaceID, w.AssessmentID, string(previous), string(w.Result), sourceTime, observedAt),
		EventName:      "hcp.terraform.assessment.health_transition",
		SourceTime:     sourceTime,
		ObservedTime:   observedAt,
		OrganizationID: orgID,
		ProjectID:      w.ProjectID,
		WorkspaceID:    w.WorkspaceID,
		Outcome:        string(w.Result),
		Action:         "health_transition",
		Severity:       severity,
		Attributes:     attrs,
	}
}

func transitionID(kind, orgID, wsID, asmtID, prev, curr string, sourceTime, observedTime time.Time) string {
	h := sha256.New()
	ts := sourceTime
	if ts.IsZero() {
		ts = observedTime
	}
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%s\x00%d", orgID, wsID, asmtID, prev, curr, ts.UTC().UnixNano())
	return kind + "-" + hex.EncodeToString(h.Sum(nil)[:16])
}

// DriftEventSink receives workspace drift transition events emitted when
// drift status changes across ticks.
type DriftEventSink interface {
	EmitDriftEvents(ctx context.Context, events []DriftEvent) error
}

// DriftEventSinkFunc adapts a function to DriftEventSink.
type DriftEventSinkFunc func(ctx context.Context, events []DriftEvent) error

// EmitDriftEvents calls f(ctx, events).
func (f DriftEventSinkFunc) EmitDriftEvents(ctx context.Context, events []DriftEvent) error {
	return f(ctx, events)
}

// NewLogDriftSink wraps an otlp.LogSink so DriftEvents are exported as
// structured OTLP log events.
func NewLogDriftSink(sink otlp.LogSink) DriftEventSink {
	if sink == nil {
		return nil
	}
	return DriftEventSinkFunc(func(ctx context.Context, events []DriftEvent) error {
		if len(events) == 0 {
			return nil
		}
		logs := make([]otlp.LogEvent, len(events))
		for i, ev := range events {
			logs[i] = ev.LogEvent()
		}
		res, err := sink.ExportLogs(ctx, logs)
		if err != nil {
			return err
		}
		if !res.Acknowledged() {
			return fmt.Errorf("assessments: drift log delivery %s (%d rejected)", res.Status, res.RejectedCount)
		}
		return nil
	})
}

// Config configures an assessments Collector.
type Config struct {
	// Writer receives published assessment gauge partitions and failure coverage.
	Writer snapshot.Writer
	// Inventory supplies visible organizations, workspaces, Explorer fields, and admission sets.
	Inventory inventory.Provider
	// Catalogue validates emitted telemetry observations (defaults to telemetry.DefaultCatalogue()).
	Catalogue *telemetry.Catalogue
	// Admitter optionally supplies a fallback EntityAdmitter if an inventory snapshot
	// carries an uninitialized AdmissionResult.
	Admitter *telemetry.EntityAdmitter
	// WorkspaceLimit caps admitted workspace-scoped series if Admitter is nil and
	// fallback admission is needed.
	WorkspaceLimit *int
	// DriftSink optionally receives structured drift transition events.
	DriftSink DriftEventSink
	// LogSink delivers health transitions, plus drift transitions when DriftSink is nil.
	LogSink otlp.LogSink
	// Interval is the target polling interval recorded on snapshot partitions (defaults to 15m).
	Interval time.Duration
	// OverdueThreshold is the maximum assessment age before classification becomes stale (defaults to 24h).
	OverdueThreshold time.Duration
	// BackfillBudget caps upstream assessment fetches per organization per Collect call (defaults to 100).
	BackfillBudget int
	// CapabilityRecheckInterval controls denied-read recheck interval on scheduled jobs (defaults to 1h).
	CapabilityRecheckInterval time.Duration
	// Clock supplies current UTC time when Collect is called directly (defaults to time.Now).
	Clock func() time.Time
}

// JobOption customizes the scheduler.Job returned by Collector.Job.
type JobOption func(*jobOptions)

type jobOptions struct {
	interval                  time.Duration
	timeout                   time.Duration
	maxJitter                 time.Duration
	capabilityRecheckInterval time.Duration
}

// WithJobInterval overrides the polling interval for the assessments job.
func WithJobInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.interval = d
		}
	}
}

// WithJobTimeout configures a per-run timeout on the scheduled job.
func WithJobTimeout(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.timeout = d
		}
	}
}

// WithJobMaxJitter overrides initial startup jitter on the scheduled job
// (pass scheduler.NoJitter to start immediately).
func WithJobMaxJitter(d time.Duration) JobOption {
	return func(o *jobOptions) {
		o.maxJitter = d
	}
}

// WithJobCapabilityRecheckInterval overrides the denied-read suspension interval.
func WithJobCapabilityRecheckInterval(d time.Duration) JobOption {
	return func(o *jobOptions) {
		if d > 0 {
			o.capabilityRecheckInterval = d
		}
	}
}
