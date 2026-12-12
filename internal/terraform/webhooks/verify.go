package webhooks

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/telemetry"
)

// VerifySignature validates signatureHeader against the HMAC-SHA512 digest of
// rawBody computed with secret, using constant-time comparison.
//
// It rejects empty secrets, missing/non-hex/wrong-length signatures, and
// mismatched digests without leaking secret material or expected signatures.
func VerifySignature(secret config.Secret, rawBody []byte, signatureHeader string) bool {
	key := secret.Value()
	if key == "" || signatureHeader == "" {
		return false
	}
	trimmed := strings.TrimSpace(signatureHeader)
	if len(trimmed) != sha512.Size*2 {
		return false
	}
	gotMAC, err := hex.DecodeString(trimmed)
	if err != nil || len(gotMAC) != sha512.Size {
		return false
	}
	mac := hmac.New(sha512.New, []byte(key))
	_, _ = mac.Write(rawBody)
	expectedMAC := mac.Sum(nil)
	return hmac.Equal(gotMAC, expectedMAC)
}

type rawPayloadVersion int

func (v *rawPayloadVersion) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*v = 0
		return nil
	}
	var asInt int
	if err := json.Unmarshal(trimmed, &asInt); err == nil {
		*v = rawPayloadVersion(asInt)
		return nil
	}
	var asStr string
	if err := json.Unmarshal(trimmed, &asStr); err == nil {
		parsed, err := strconv.Atoi(strings.TrimSpace(asStr))
		if err != nil {
			return fmt.Errorf("%w: non-numeric payload version", ErrUnsupportedVersion)
		}
		*v = rawPayloadVersion(parsed)
		return nil
	}
	return fmt.Errorf("%w: invalid payload version type", ErrUnsupportedVersion)
}

// rawWebhookPayload strictly allowlists only safe metadata fields from HCP
// Terraform generic webhook notifications. Free-text messages, URLs, actor
// identities, and arbitrary properties are never unmarshaled into Go memory.
type rawWebhookPayload struct {
	PayloadVersion     rawPayloadVersion      `json:"payload_version"`
	RunID              *string                `json:"run_id"`
	WorkspaceID        *string                `json:"workspace_id"`
	OrganizationName   *string                `json:"organization_name"`
	OrganizationalName *string                `json:"organizational_name"`
	Trigger            *string                `json:"trigger"`
	Details            *rawAssessmentDetails  `json:"details"`
	Notifications      []rawNotificationEntry `json:"notifications"`
}

type rawAssessmentDetails struct {
	ID        *string `json:"id"`
	CreatedAt *string `json:"created_at"`
}

type rawNotificationEntry struct {
	Trigger      *string `json:"trigger"`
	RunStatus    *string `json:"run_status"`
	RunUpdatedAt *string `json:"run_updated_at"`
}

// ParseNotification decodes only the allowlisted structural fields of an HCP
// Terraform notification payload. Callers must verify the HMAC-SHA512 signature
// over rawBody BEFORE calling ParseNotification.
func ParseNotification(rawBody []byte) (ParsedNotification, error) {
	if len(bytes.TrimSpace(rawBody)) == 0 {
		return ParsedNotification{}, fmt.Errorf("%w: empty payload", ErrMalformedPayload)
	}

	dec := json.NewDecoder(bytes.NewReader(rawBody))
	var raw rawWebhookPayload
	if err := dec.Decode(&raw); err != nil {
		return ParsedNotification{}, fmt.Errorf("%w: invalid json", ErrMalformedPayload)
	}
	// Reject trailing tokens after the root JSON object.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return ParsedNotification{}, fmt.Errorf("%w: trailing data", ErrMalformedPayload)
	}

	version := int(raw.PayloadVersion)
	if version != 1 && version != 2 {
		return ParsedNotification{}, fmt.Errorf("%w: version %d", ErrUnsupportedVersion, version)
	}
	if len(raw.Notifications) > maxNotificationsPerPayload {
		return ParsedNotification{}, fmt.Errorf("%w: too many notification entries", ErrMalformedPayload)
	}

	out := ParsedNotification{
		PayloadVersion: version,
	}

	if raw.RunID != nil {
		id := strings.TrimSpace(*raw.RunID)
		if id != "" {
			if err := validateSafeEntityID(id); err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid run_id", ErrMalformedPayload)
			}
			out.RunID = id
		}
	}
	if raw.WorkspaceID != nil {
		id := strings.TrimSpace(*raw.WorkspaceID)
		if id != "" {
			if err := validateSafeEntityID(id); err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid workspace_id", ErrMalformedPayload)
			}
			out.WorkspaceID = id
		}
	}
	if raw.OrganizationName != nil {
		name := strings.TrimSpace(*raw.OrganizationName)
		if name != "" {
			if err := validateSafeEntityID(name); err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid organization_name", ErrMalformedPayload)
			}
			out.OrganizationName = name
		}
	} else if raw.OrganizationalName != nil {
		name := strings.TrimSpace(*raw.OrganizationalName)
		if name != "" {
			if err := validateSafeEntityID(name); err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid organization_name", ErrMalformedPayload)
			}
			out.OrganizationName = name
		}
	}

	if raw.Details != nil && raw.Details.ID != nil {
		id := strings.TrimSpace(*raw.Details.ID)
		if id != "" {
			if err := validateSafeEntityID(id); err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid assessment id", ErrMalformedPayload)
			}
			out.AssessmentID = id
		}
	}

	if len(raw.Notifications) > 0 {
		out.Notifications = make([]NotificationEntry, 0, len(raw.Notifications))
		for _, item := range raw.Notifications {
			var entry NotificationEntry
			if item.Trigger != nil {
				entry.Trigger = strings.TrimSpace(*item.Trigger)
			}
			if item.RunStatus != nil {
				entry.RunStatus = strings.TrimSpace(*item.RunStatus)
			}
			if item.RunUpdatedAt != nil && strings.TrimSpace(*item.RunUpdatedAt) != "" {
				ts, err := parseWebhookTimestamp(*item.RunUpdatedAt)
				if err != nil {
					return ParsedNotification{}, fmt.Errorf("%w: invalid run_updated_at", ErrMalformedPayload)
				}
				entry.RunUpdatedAt = ts
			}
			out.Notifications = append(out.Notifications, entry)
		}
	} else if raw.Trigger != nil && strings.TrimSpace(*raw.Trigger) != "" {
		// HCP Terraform payload_version 2 (such as assessment notifications)
		// places trigger at the top level instead of inside notifications[].
		entry := NotificationEntry{
			Trigger: strings.TrimSpace(*raw.Trigger),
		}
		if raw.Details != nil && raw.Details.CreatedAt != nil && strings.TrimSpace(*raw.Details.CreatedAt) != "" {
			ts, err := parseWebhookTimestamp(*raw.Details.CreatedAt)
			if err != nil {
				return ParsedNotification{}, fmt.Errorf("%w: invalid details.created_at", ErrMalformedPayload)
			}
			entry.RunUpdatedAt = ts
		}
		out.Notifications = []NotificationEntry{entry}
	}

	if len(out.Notifications) > 0 {
		allVerification := true
		for _, n := range out.Notifications {
			if n.Trigger != "verification" {
				allVerification = false
				break
			}
		}
		out.IsVerification = allVerification
	}

	return out, nil
}

func parseWebhookTimestamp(raw string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if ts, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return ts.UTC(), nil
	}
	ts, err := time.Parse(time.RFC3339, trimmed)
	if err != nil {
		return time.Time{}, err
	}
	return ts.UTC(), nil
}

func validateSafeEntityID(id string) error {
	if err := telemetry.ValidateSafeValue(id); err != nil {
		return err
	}
	if strings.ContainsAny(id, `/\?#`) || strings.Contains(id, "..") {
		return fmt.Errorf("entity id contains path separator or traversal sequence")
	}
	return nil
}
