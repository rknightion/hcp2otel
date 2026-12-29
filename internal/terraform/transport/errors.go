package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
)

// ErrorClass classifies upstream HTTP, payload and transport failures for
// scheduling, coverage reporting and collector decisions.
type ErrorClass string

const (
	// ClassDenied represents explicit authentication or authorization denial (401/403).
	ClassDenied ErrorClass = "denied"
	// ClassHidden represents an HTTP 404 that indicates an inaccessible or hidden
	// resource or collection (HCP Terraform often returns 404 when a token lacks
	// permission for an organisation, workspace or pool).
	ClassHidden ErrorClass = "hidden"
	// ClassAbsent represents an HTTP 404 for a resource that may genuinely not exist.
	// Callers should check MayBeHidden or reclassify with AsHidden when the parent
	// entity is known to exist.
	ClassAbsent ErrorClass = "absent"
	// ClassRateLimited represents HTTP 429 Too Many Requests.
	ClassRateLimited ErrorClass = "rate_limited"
	// ClassTransient represents retryable 5xx responses, connection resets,
	// unexpected EOFs and per-request network timeouts.
	ClassTransient ErrorClass = "transient"
	// ClassMalformed represents unexpected redirects, cross-origin links,
	// pagination cycles, oversized responses, bad Content-Types, invalid JSON,
	// unapproved paths/methods or non-retryable 4xx client errors.
	ClassMalformed ErrorClass = "malformed"
	// ClassCanceled represents caller context cancellation or deadline expiry.
	ClassCanceled ErrorClass = "canceled"
)

// APIErrorItem holds sanitized JSON:API error metadata extracted from an upstream error body.
type APIErrorItem struct {
	Status string
	Title  string
	Detail string
}

// Error is the typed error returned by transport clients.
// It never embeds credentials in Error() output or stored fields.
type Error struct {
	Class          ErrorClass
	AuthScope      AuthScope
	RouteTemplate  string
	PathTemplate   string
	StatusCode     int
	RetryAfter     time.Duration
	RateLimitReset time.Time
	MayBeHidden    bool
	Attempts       int
	Message        string
	APIErrors      []APIErrorItem
	Cause          error
}

// Error implements the error interface with a concise, credential-safe summary.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var b strings.Builder
	b.WriteString("terraform transport ")
	b.WriteString(string(e.Class))
	if e.RouteTemplate != "" {
		b.WriteString(" (route=")
		b.WriteString(e.RouteTemplate)
		if e.StatusCode > 0 {
			b.WriteString(" status=")
			b.WriteString(strconv.Itoa(e.StatusCode))
		}
		b.WriteByte(')')
	} else if e.StatusCode > 0 {
		b.WriteString(" (status=")
		b.WriteString(strconv.Itoa(e.StatusCode))
		b.WriteByte(')')
	}
	if e.Message != "" {
		b.WriteString(": ")
		b.WriteString(e.Message)
	}
	if e.Cause != nil && (e.Message == "" || !strings.Contains(e.Message, e.Cause.Error())) {
		b.WriteString(": ")
		b.WriteString(e.Cause.Error())
	}
	return b.String()
}

// Unwrap returns the underlying cause for errors.Is and errors.As.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ErrorClassOf returns the ErrorClass for err, or empty string if err is nil.
// Non-transport context errors are mapped to ClassCanceled.
func ErrorClassOf(err error) ErrorClass {
	if err == nil {
		return ""
	}
	var te *Error
	if errors.As(err, &te) {
		return te.Class
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ClassCanceled
	}
	return ""
}

// IsDenied reports whether err is classified as ClassDenied (401/403).
func IsDenied(err error) bool { return ErrorClassOf(err) == ClassDenied }

// IsHidden reports whether err is classified as ClassHidden (404 hiding access denial).
func IsHidden(err error) bool { return ErrorClassOf(err) == ClassHidden }

// IsAbsent reports whether err is classified as ClassAbsent (404 not found).
func IsAbsent(err error) bool { return ErrorClassOf(err) == ClassAbsent }

// IsDeniedOrHidden reports whether err indicates missing access (401/403 or hidden 404).
func IsDeniedOrHidden(err error) bool {
	c := ErrorClassOf(err)
	return c == ClassDenied || c == ClassHidden
}

// MayBeHidden reports whether err came from an HTTP 404 that HCP Terraform can
// return for either a missing resource or an inaccessible resource.
func MayBeHidden(err error) bool {
	var te *Error
	if errors.As(err, &te) {
		return te.MayBeHidden || te.StatusCode == http.StatusNotFound
	}
	return false
}

// IsRateLimited reports whether err is classified as ClassRateLimited (429).
func IsRateLimited(err error) bool { return ErrorClassOf(err) == ClassRateLimited }

// IsTransient reports whether err is classified as ClassTransient.
func IsTransient(err error) bool { return ErrorClassOf(err) == ClassTransient }

// IsRetryable reports whether err is transient or rate-limited.
func IsRetryable(err error) bool {
	c := ErrorClassOf(err)
	return c == ClassTransient || c == ClassRateLimited
}

// IsMalformed reports whether err is classified as ClassMalformed.
func IsMalformed(err error) bool { return ErrorClassOf(err) == ClassMalformed }

// IsCanceled reports whether err is classified as ClassCanceled.
func IsCanceled(err error) bool { return ErrorClassOf(err) == ClassCanceled }

// RetryAfterOf extracts the parsed Retry-After duration from err if present.
func RetryAfterOf(err error) (time.Duration, bool) {
	var te *Error
	if errors.As(err, &te) && te.RetryAfter > 0 {
		return te.RetryAfter, true
	}
	return 0, false
}

// AsHidden reclassifies a ClassAbsent HTTP 404 transport Error as ClassHidden.
// Collectors call this when a parent entity is known to exist (for example, an
// agent pool returned by a preceding list call) so a 404 is not misread as empty.
func AsHidden(err error) error {
	var te *Error
	if !errors.As(err, &te) {
		return err
	}
	if te.StatusCode != http.StatusNotFound || te.Class == ClassHidden {
		return err
	}
	cp := *te
	cp.Class = ClassHidden
	cp.MayBeHidden = true
	return &cp
}

// StatusClassFromHTTP maps an HTTP status code to a bounded telemetry.StatusClasses value.
func StatusClassFromHTTP(statusCode int) string {
	switch {
	case statusCode >= 200 && statusCode <= 299:
		return "2xx"
	case statusCode >= 300 && statusCode <= 399:
		return "3xx"
	case statusCode == http.StatusTooManyRequests:
		return "429"
	case statusCode >= 400 && statusCode <= 499:
		return "4xx"
	case statusCode >= 500 && statusCode <= 599:
		return "5xx"
	default:
		return "error"
	}
}

// ParseRetryAfter parses an HTTP Retry-After header as integer seconds or an
// HTTP-date relative to now. Delays are clamped to [0, math.MaxInt64].
func ParseRetryAfter(raw string, now time.Time) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs > math.MaxInt64/int64(time.Second) {
			return math.MaxInt64, true
		}
		return time.Duration(max(secs, 0)) * time.Second, true
	} else if secs > 0 && errors.Is(err, strconv.ErrRange) {
		// ParseInt can report overflow before it sees a non-digit suffix.
		if strings.TrimLeft(strings.TrimPrefix(raw, "+"), "0123456789") == "" {
			return math.MaxInt64, true
		}
	}
	if t, err := http.ParseTime(raw); err == nil {
		return max(t.Sub(now), 0), true
	}
	return 0, false
}

// ParseRateLimitReset parses an X-RateLimit-Reset header containing Unix epoch seconds.
func ParseRateLimitReset(raw string) (time.Time, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false
	}
	secs, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || secs <= 0 {
		return time.Time{}, false
	}
	return time.Unix(secs, 0).UTC(), true
}

type jsonAPIErrorEnvelope struct {
	Errors []struct {
		Status string `json:"status"`
		Title  string `json:"title"`
		Detail string `json:"detail"`
	} `json:"errors"`
}

const (
	maxAPIErrorItems = 4
	maxErrorTextLen  = 256
)

func parseJSONAPIErrors(body []byte, secret config.Secret) []APIErrorItem {
	if len(body) == 0 {
		return nil
	}
	var env jsonAPIErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil || len(env.Errors) == 0 {
		return nil
	}
	limit := min(len(env.Errors), maxAPIErrorItems)
	items := make([]APIErrorItem, 0, limit)
	for i := range limit {
		raw := env.Errors[i]
		items = append(items, APIErrorItem{
			Status: sanitizeText(raw.Status, secret),
			Title:  sanitizeText(raw.Title, secret),
			Detail: sanitizeText(raw.Detail, secret),
		})
	}
	return items
}

func apiErrorsHintHidden(items []APIErrorItem) bool {
	for _, it := range items {
		combined := strings.ToLower(it.Title + " " + it.Detail)
		if strings.Contains(combined, "unauthorized") ||
			strings.Contains(combined, "forbidden") ||
			strings.Contains(combined, "permission") ||
			strings.Contains(combined, "access denied") {
			return true
		}
	}
	return false
}

func summarizeAPIErrors(items []APIErrorItem, fallback string) string {
	if len(items) == 0 {
		return fallback
	}
	first := items[0]
	title := first.Title
	if title == "" {
		title = fallback
	}
	if strings.Contains(first.Detail, "[REDACTED]") {
		if title != "" {
			return title + ": [REDACTED]"
		}
		return "[REDACTED]"
	}
	if title != "" {
		return title
	}
	return fallback
}

func sanitizeText(s string, secret config.Secret) string {
	if s == "" {
		return ""
	}
	cleaned := s
	if tok := secret.Value(); tok != "" {
		cleaned = strings.ReplaceAll(cleaned, tok, "[REDACTED]")
	}
	cleaned = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, cleaned)
	cleaned = strings.TrimSpace(cleaned)
	if len(cleaned) > maxErrorTextLen {
		cleaned = cleaned[:maxErrorTextLen] + "..."
	}
	return cleaned
}

func sanitizeError(err error, secret config.Secret) error {
	if err == nil {
		return nil
	}
	tok := secret.Value()
	if tok == "" {
		return err
	}
	msg := err.Error()
	if !strings.Contains(msg, tok) {
		return err
	}
	return fmt.Errorf("%s", strings.ReplaceAll(msg, tok, "[REDACTED]"))
}
