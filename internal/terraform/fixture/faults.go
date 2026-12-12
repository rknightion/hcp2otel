package fixture

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FaultKind identifies an injected fault or anomaly mode on the fixture server.
type FaultKind string

const (
	FaultForbidden          FaultKind = "forbidden"
	FaultNotFound           FaultKind = "not_found"
	FaultTooManyRequests    FaultKind = "too_many_requests"
	FaultInternalError      FaultKind = "internal_error"
	FaultBadGateway         FaultKind = "bad_gateway"
	FaultServiceUnavailable FaultKind = "service_unavailable"
	// FaultConnectionReset aborts the TCP connection before writing a response.
	// Note: Go's net/http.Transport automatically retries idempotent GETs once on reused keep-alive sockets
	// that close before headers, so keep-alive clients may need DisableKeepAlives or Remaining >= 2.
	FaultConnectionReset       FaultKind = "connection_reset"
	FaultRedirect              FaultKind = "redirect"
	FaultRepeatPage            FaultKind = "repeat_page"
	FaultOverlapPage           FaultKind = "overlap_page"
	FaultMissingOptionalFields FaultKind = "missing_optional_fields"
)

// FaultRule configures a deterministic fault or pagination/payload anomaly.
type FaultRule struct {
	// Route matches either a route template (e.g. "/api/v2/organizations/{organization_name}/workspaces")
	// or a concrete request path (e.g. "/api/v2/organizations/example-org/workspaces").
	// Empty matches all routes.
	Route string

	// Page restricts matching to a specific page[number] (> 0). Zero matches any page.
	Page int

	// After skips the first N matching requests before this rule triggers.
	After int

	// Remaining caps how many times this rule fires once active. Zero means unlimited.
	Remaining int

	// Kind selects the fault or anomaly behaviour.
	Kind FaultKind

	// RetryAfter specifies the delay advertised in Retry-After for 429/503 responses.
	RetryAfter time.Duration

	// RetryAfterHTTPDate formats Retry-After as an RFC1123 HTTP-date using the server clock
	// instead of integer seconds.
	RetryAfterHTTPDate bool

	// RedirectLocation specifies the Location header for FaultRedirect (defaults to an external URL).
	RedirectLocation string

	// SourcePage specifies which page items to replay for FaultRepeatPage (defaults to 1).
	SourcePage int

	// Detail overrides the JSON:API error detail string.
	Detail string
}

type activeFault struct {
	rule  FaultRule
	seen  int
	fired int
}

type faultRegistry struct {
	mu    sync.Mutex
	rules []*activeFault
}

func (f *faultRegistry) add(rule FaultRule) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rules = append(f.rules, &activeFault{rule: rule})
}

func (f *faultRegistry) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rules = nil
}

// match finds and advances the first matching fault rule for the request.
// Response-shaping anomalies (repeat_page, overlap_page, missing_optional_fields) are
// returned separately from short-circuit HTTP/transport faults so both can compose.
func (f *faultRegistry) match(route, path string, page int) (shortCircuit *FaultRule, shaping []FaultRule) {
	f.mu.Lock()
	defer f.mu.Unlock()

	var shortCircuitEntry *activeFault
	var shapingEntries []*activeFault

	for _, entry := range f.rules {
		r := &entry.rule
		if r.Route != "" && r.Route != route && r.Route != path {
			continue
		}
		if r.Page > 0 && r.Page != page {
			continue
		}
		if r.Remaining > 0 && entry.fired >= r.Remaining {
			continue
		}
		entry.seen++
		if entry.seen <= r.After {
			continue
		}
		copied := *r
		switch r.Kind {
		case FaultRepeatPage, FaultOverlapPage, FaultMissingOptionalFields:
			shapingEntries = append(shapingEntries, entry)
			shaping = append(shaping, copied)
		default:
			if shortCircuit == nil {
				shortCircuitEntry = entry
				shortCircuit = &copied
			}
		}
	}

	if shortCircuitEntry != nil {
		shortCircuitEntry.fired++
		return shortCircuit, nil
	}
	for _, entry := range shapingEntries {
		entry.fired++
	}
	return nil, shaping
}

func applyShortCircuitFault(w http.ResponseWriter, now time.Time, rule FaultRule) int {
	switch rule.Kind {
	case FaultConnectionReset:
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return 0
			}
		}
		// Fallback when ResponseWriter is not hijackable.
		panic(http.ErrAbortHandler)
	case FaultRedirect:
		loc := rule.RedirectLocation
		if loc == "" {
			loc = "https://unexpected.example.invalid/outside"
		}
		w.Header().Set("Location", loc)
		writeJSONAPIError(w, http.StatusFound, "Found", detailOrDefault(rule.Detail, "Redirected to unexpected destination"))
		return http.StatusFound
	case FaultForbidden:
		writeJSONAPIError(w, http.StatusForbidden, "Forbidden", detailOrDefault(rule.Detail, "Access denied by fixture policy"))
		return http.StatusForbidden
	case FaultNotFound:
		writeJSONAPIError(w, http.StatusNotFound, "Not Found", detailOrDefault(rule.Detail, "Resource not found"))
		return http.StatusNotFound
	case FaultTooManyRequests:
		applyRetryAfterHeaders(w, now, rule)
		writeJSONAPIError(w, http.StatusTooManyRequests, "Too Many Requests", detailOrDefault(rule.Detail, "Rate limit exceeded"))
		return http.StatusTooManyRequests
	case FaultInternalError:
		writeJSONAPIError(w, http.StatusInternalServerError, "Internal Server Error", detailOrDefault(rule.Detail, "Synthetic upstream internal error"))
		return http.StatusInternalServerError
	case FaultBadGateway:
		writeJSONAPIError(w, http.StatusBadGateway, "Bad Gateway", detailOrDefault(rule.Detail, "Synthetic upstream bad gateway"))
		return http.StatusBadGateway
	case FaultServiceUnavailable:
		applyRetryAfterHeaders(w, now, rule)
		writeJSONAPIError(w, http.StatusServiceUnavailable, "Service Unavailable", detailOrDefault(rule.Detail, "Synthetic upstream outage"))
		return http.StatusServiceUnavailable
	default:
		writeJSONAPIError(w, http.StatusInternalServerError, "Internal Server Error", fmt.Sprintf("Unsupported fault kind %q", rule.Kind))
		return http.StatusInternalServerError
	}
}

func applyRetryAfterHeaders(w http.ResponseWriter, now time.Time, rule FaultRule) {
	delay := rule.RetryAfter
	if delay <= 0 {
		delay = 5 * time.Second
	}
	resetAt := now.Add(delay).UTC()
	w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
	if rule.RetryAfterHTTPDate {
		w.Header().Set("Retry-After", resetAt.Format(http.TimeFormat))
		return
	}
	secs := max(int(delay.Seconds()), 1)
	w.Header().Set("Retry-After", strconv.Itoa(secs))
}

func detailOrDefault(detail, fallback string) string {
	if strings.TrimSpace(detail) != "" {
		return detail
	}
	return fallback
}
