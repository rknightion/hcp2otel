package audit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/checkpoint"
	"github.com/rknightion/hcp2otel/internal/otlp"
	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

const (
	maxAuditTokenLen = 64
	maxAuditIDLen    = 128

	// The IDs and the actor become fields of the log event, so these keys only
	// name them in the outbox. Changing one would lose the value in records
	// already waiting there.
	attrOrgID       = "organization_id"
	attrWorkspaceID = "workspace_id"
	attrProjectID   = "project_id"
	attrAction      = "action"
	attrActorID     = "actor_id"

	attrAuditType    = telemetry.AttrAuditType
	attrAuditVersion = telemetry.AttrAuditVersion
	attrAuthType     = telemetry.AttrAuthType
	attrResourceType = telemetry.AttrAuditedResourceType
	attrResourceID   = telemetry.AttrAuditedResourceID
)

// rawAuditAuth decodes only the narrow allowlisted metadata fields from
// AuditEvent.Auth. Sensitive fields such as description, impersonator_id,
// emails, usernames, IPs, and tokens are structurally discarded.
type rawAuditAuth struct {
	AccessorID string `json:"accessor_id"`
	ActorID    string `json:"actor_id"`
	ID         string `json:"id"`
	Type       string `json:"type"`
}

// rawAuditResource decodes only the narrow allowlisted metadata fields from
// AuditEvent.Resource. Arbitrary resource.meta payloads are structurally discarded.
type rawAuditResource struct {
	ID     string `json:"id"`
	Type   string `json:"type"`
	Action string `json:"action"`
}

type sanitizedEvent struct {
	id         string
	sourceTime time.Time
	record     checkpoint.EventRecord
	// resourceType and action are the sanitised raw tokens, normalised against
	// the metric enums when the event is counted.
	resourceType string
	action       string
}

// sanitizeEvent parses a raw transport.AuditEvent through a strict field
// allowlist and constructs a durable checkpoint.EventRecord whose outbox
// payload contains only safe, validated metadata.
//
// AuditEvent.Request, auth.description, auth.impersonator_id, resource.meta,
// and all unapproved fields are never decoded, persisted, or exported.
func sanitizeEvent(
	ev transport.AuditEvent,
	orgID string,
	observedAt time.Time,
	allowActorIDs bool,
) (sanitizedEvent, error) {
	eventID := strings.TrimSpace(ev.ID)
	if !isSafeOpaqueID(eventID) {
		return sanitizedEvent{}, fmt.Errorf("%w: invalid event id", ErrMalformedEvent)
	}

	sourceTime, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(ev.Timestamp))
	if err != nil {
		return sanitizedEvent{}, fmt.Errorf("%w: invalid timestamp", ErrMalformedEvent)
	}
	sourceTime = sourceTime.UTC()

	var auth rawAuditAuth
	if err := decodeOptionalJSONObject(ev.Auth, &auth); err != nil {
		return sanitizedEvent{}, fmt.Errorf("%w: invalid auth object", ErrMalformedEvent)
	}

	var res rawAuditResource
	if err := decodeOptionalJSONObject(ev.Resource, &res); err != nil {
		return sanitizedEvent{}, fmt.Errorf("%w: invalid resource object", ErrMalformedEvent)
	}

	// AuditEvent.Request is intentionally ignored and never decoded.

	auditType := sanitizeToken(ev.Type)
	auditVersion := sanitizeVersion(ev.Version)
	authType := sanitizeToken(auth.Type)

	resourceType := sanitizeToken(res.Type)
	if resourceType == "" {
		resourceType = telemetry.ValueUnknown
	}
	action := sanitizeToken(res.Action)
	if action == "" {
		action = telemetry.ValueUnknown
	}

	resourceID := sanitizeOpaqueID(res.ID)

	attrs := make(map[string]string, 9)
	attrs[attrOrgID] = orgID
	attrs[attrAction] = action
	attrs[attrResourceType] = resourceType
	if resourceID != "" {
		attrs[attrResourceID] = resourceID
		switch resourceType {
		case "workspace":
			attrs[attrWorkspaceID] = resourceID
		case "project":
			attrs[attrProjectID] = resourceID
		}
	}
	if auditType != "" {
		attrs[attrAuditType] = auditType
	}
	if auditVersion != "" {
		attrs[attrAuditVersion] = auditVersion
	}
	if authType != "" {
		attrs[attrAuthType] = authType
	}

	if allowActorIDs {
		actorID := firstSafeOpaqueID(auth.AccessorID, auth.ActorID, auth.ID)
		if actorID != "" {
			attrs[attrActorID] = actorID
		}
	}

	payload := &checkpoint.OutboxPayload{
		EventID:      eventID,
		Kind:         OutboxKind,
		SourceTime:   sourceTime,
		ObservedTime: observedAt.UTC(),
		Attributes:   attrs,
	}

	return sanitizedEvent{
		id:           eventID,
		sourceTime:   sourceTime,
		resourceType: resourceType,
		action:       action,
		record: checkpoint.EventRecord{
			ID:         eventID,
			SourceTime: sourceTime,
			Outbox:     payload,
		},
	}, nil
}

// outboxRecordToLogEvent projects a persisted allowlisted outbox record onto an
// otlp.LogEvent. Even if a persisted record predates a configuration change
// disabling actor IDs, actor_id is exported only when allowActorIDs is true.
func outboxRecordToLogEvent(rec checkpoint.OutboxRecord, orgID string, allowActorIDs bool) otlp.LogEvent {
	attrs := rec.Payload.Attributes

	resolvedOrgID := orgID
	if resolvedOrgID == "" {
		resolvedOrgID = sanitizeOpaqueID(attrs[attrOrgID])
	}

	resourceType := sanitizeToken(attrs[attrResourceType])
	if resourceType == "" {
		resourceType = telemetry.ValueUnknown
	}
	action := sanitizeToken(attrs[attrAction])
	if action == "" {
		action = telemetry.ValueUnknown
	}

	extra := make(map[string]string, 5)
	extra[attrResourceType] = resourceType
	if v := sanitizeOpaqueID(attrs[attrResourceID]); v != "" {
		extra[attrResourceID] = v
	}
	if v := sanitizeToken(attrs[attrAuditType]); v != "" {
		extra[attrAuditType] = v
	}
	if v := sanitizeVersion(attrs[attrAuditVersion]); v != "" {
		extra[attrAuditVersion] = v
	}
	if v := sanitizeToken(attrs[attrAuthType]); v != "" {
		extra[attrAuthType] = v
	}

	var actorID string
	if allowActorIDs {
		actorID = sanitizeOpaqueID(attrs[attrActorID])
	}

	return otlp.LogEvent{
		EventID:        rec.Payload.EventID,
		EventName:      EventName,
		SourceTime:     rec.Payload.SourceTime.UTC(),
		ObservedTime:   rec.Payload.ObservedTime.UTC(),
		OrganizationID: resolvedOrgID,
		ProjectID:      sanitizeOpaqueID(attrs[attrProjectID]),
		WorkspaceID:    sanitizeOpaqueID(attrs[attrWorkspaceID]),
		Action:         action,
		ActorID:        actorID,
		AllowActorIDs:  allowActorIDs && actorID != "",
		Severity:       otlp.SeverityInfo,
		Body:           formatAuditBody(resourceType, action),
		Attributes:     extra,
	}
}

func formatAuditBody(resourceType, action string) string {
	return "audit " + resourceType + " " + action
}

func decodeOptionalJSONObject(raw json.RawMessage, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] != '{' {
		return fmt.Errorf("expected JSON object")
	}
	return json.Unmarshal(trimmed, dst)
}

func firstSafeOpaqueID(candidates ...string) string {
	for _, cand := range candidates {
		if id := sanitizeOpaqueID(cand); id != "" {
			return id
		}
	}
	return ""
}

func sanitizeOpaqueID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if !isSafeOpaqueID(trimmed) {
		return ""
	}
	return trimmed
}

// isSafeOpaqueID accepts only opaque identifier values and rejects emails,
// URLs, IP addresses, credential/token patterns, whitespace, control
// characters, path traversal sequences, and arbitrary free text.
func isSafeOpaqueID(val string) bool {
	if val == "" || len(val) > maxAuditIDLen {
		return false
	}
	if err := telemetry.ValidateSafeValue(val); err != nil {
		return false
	}
	if strings.Contains(val, "..") {
		return false
	}
	if net.ParseIP(val) != nil {
		return false
	}
	for i := range len(val) {
		c := val[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.'
		if !ok {
			return false
		}
	}
	return otlp.ScrubSensitiveText(val) == val
}

// sanitizeToken normalizes bounded categorical audit metadata (such as
// resource.type, resource.action, event type, and auth.type) into a safe
// lowercase identifier token.
func sanitizeToken(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || len(trimmed) > maxAuditTokenLen {
		return ""
	}
	if net.ParseIP(trimmed) != nil {
		return ""
	}
	for i := range len(trimmed) {
		c := trimmed[i]
		ok := (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '-' || c == '.'
		if !ok {
			return ""
		}
	}
	if otlp.ScrubSensitiveText(trimmed) != trimmed {
		return ""
	}
	return trimmed
}

func sanitizeVersion(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 16 {
		return ""
	}
	for i := range len(trimmed) {
		c := trimmed[i]
		ok := (c >= '0' && c <= '9') || c == '.' || c == 'v' || c == 'V'
		if !ok {
			return ""
		}
	}
	return trimmed
}
