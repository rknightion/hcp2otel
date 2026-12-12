package fixture

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"sync"
	"time"
)

// RecordedRequest captures metadata for one request handled by the fixture server.
// TokenFingerprint stores a truncated SHA-256 hash rather than the raw credential.
type RecordedRequest struct {
	Method           string
	Route            string
	Path             string
	Host             string
	TokenFingerprint string
	Status           int
	Timestamp        time.Time
}

// AccountingSnapshot is a point-in-time copy of request counts.
type AccountingSnapshot struct {
	Total    int
	ByRoute  map[string]int
	ByMethod map[string]int
	ByToken  map[string]int
	ByStatus map[int]int
	History  []RecordedRequest
}

// RequestAccounting tracks per-route, per-method, per-token, and per-status request counts.
type RequestAccounting struct {
	mu       sync.Mutex
	total    int
	byRoute  map[string]int
	byMethod map[string]int
	byToken  map[string]int
	byStatus map[int]int
	history  []RecordedRequest
}

// NewRequestAccounting creates an empty RequestAccounting tracker.
func NewRequestAccounting() *RequestAccounting {
	return &RequestAccounting{
		byRoute:  make(map[string]int),
		byMethod: make(map[string]int),
		byToken:  make(map[string]int),
		byStatus: make(map[int]int),
	}
}

func (a *RequestAccounting) record(method, route, path, host, authHeader string, status int, ts time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.total++
	a.byRoute[route]++
	a.byMethod[method]++
	a.byToken[authHeader]++
	a.byStatus[status]++
	a.history = append(a.history, RecordedRequest{
		Method:           method,
		Route:            route,
		Path:             path,
		Host:             host,
		TokenFingerprint: tokenFingerprint(authHeader),
		Status:           status,
		Timestamp:        ts.UTC(),
	})
}

func tokenFingerprint(authHeader string) string {
	if authHeader == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(authHeader))
	return "sha256:" + hex.EncodeToString(sum[:6])
}

// Total returns the total number of recorded requests.
func (a *RequestAccounting) Total() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.total
}

// RouteCount returns the number of requests recorded for a route template.
func (a *RequestAccounting) RouteCount(route string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.byRoute[route]
}

// MethodCount returns the number of requests recorded for an HTTP method.
func (a *RequestAccounting) MethodCount(method string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.byMethod[method]
}

// TokenCount returns the number of requests recorded for a given Authorization header value.
func (a *RequestAccounting) TokenCount(authHeader string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.byToken[authHeader]
}

// StatusCount returns the number of responses recorded with the given HTTP status code.
func (a *RequestAccounting) StatusCount(status int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.byStatus[status]
}

// Snapshot returns a deep copy of the current accounting counters and history.
func (a *RequestAccounting) Snapshot() AccountingSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return AccountingSnapshot{
		Total:    a.total,
		ByRoute:  maps.Clone(a.byRoute),
		ByMethod: maps.Clone(a.byMethod),
		ByToken:  maps.Clone(a.byToken),
		ByStatus: maps.Clone(a.byStatus),
		History:  slices.Clone(a.history),
	}
}

// Reset clears all recorded counts and request history.
func (a *RequestAccounting) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.total = 0
	clear(a.byRoute)
	clear(a.byMethod)
	clear(a.byToken)
	clear(a.byStatus)
	a.history = nil
}
