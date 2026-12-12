package cost

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/rknightion/hcp2otel/internal/telemetry"
	"github.com/rknightion/hcp2otel/internal/terraform/transport"
)

// costEstimateAttributes defines the strictly allowlisted JSON:API attributes
// decoded from GET /api/v2/cost-estimates/{id}.
// error-message and resources are intentionally excluded so upstream free text
// and per-resource pricing breakdowns are never decoded or retained.
type costEstimateAttributes struct {
	Status                  string          `json:"status"`
	ResourcesCount          *int            `json:"resources-count"`
	MatchedResourcesCount   *int            `json:"matched-resources-count"`
	UnmatchedResourcesCount *int            `json:"unmatched-resources-count"`
	PriorMonthlyCost        json.RawMessage `json:"prior-monthly-cost"`
	ProposedMonthlyCost     json.RawMessage `json:"proposed-monthly-cost"`
	DeltaMonthlyCost        json.RawMessage `json:"delta-monthly-cost"`
	Currency                string          `json:"currency"`
}

type parsedCostEstimate struct {
	ID                      string
	RawStatus               string
	Terminal                bool
	Status                  EstimateStatus
	ResourcesCount          *int
	MatchedResourcesCount   *int
	UnmatchedResourcesCount *int
	Currency                string
	DeltaRat                *big.Rat
	PriorRat                *big.Rat
	ProposedRat             *big.Rat
	DeltaRaw                string
	PriorRaw                string
	ProposedRaw             string
	FetchedAt               time.Time
}

func (p parsedCostEstimate) clone() parsedCostEstimate {
	out := p
	out.ResourcesCount = cloneIntPtr(p.ResourcesCount)
	out.MatchedResourcesCount = cloneIntPtr(p.MatchedResourcesCount)
	out.UnmatchedResourcesCount = cloneIntPtr(p.UnmatchedResourcesCount)
	out.DeltaRat = cloneRat(p.DeltaRat)
	out.PriorRat = cloneRat(p.PriorRat)
	out.ProposedRat = cloneRat(p.ProposedRat)
	return out
}

func cloneRat(r *big.Rat) *big.Rat {
	if r == nil {
		return nil
	}
	return new(big.Rat).Set(r)
}

func decodeCostEstimateResource(
	item transport.Resource,
	currencySpec telemetry.DimensionSpec,
	includeAmounts bool,
	observedAt time.Time,
) (parsedCostEstimate, error) {
	if item.Type != "" && item.Type != "cost-estimates" {
		return parsedCostEstimate{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "unexpected resource type for cost estimate",
		}
	}

	var attrs costEstimateAttributes
	if err := item.DecodeAttributes(&attrs); err != nil {
		return parsedCostEstimate{}, &transport.Error{
			Class:   transport.ClassMalformed,
			Message: "malformed cost estimate attributes",
		}
	}

	rawStatus := strings.ToLower(strings.TrimSpace(attrs.Status))
	out := parsedCostEstimate{
		ID:                      item.ID,
		RawStatus:               rawStatus,
		ResourcesCount:          cloneIntPtr(attrs.ResourcesCount),
		MatchedResourcesCount:   cloneIntPtr(attrs.MatchedResourcesCount),
		UnmatchedResourcesCount: cloneIntPtr(attrs.UnmatchedResourcesCount),
		FetchedAt:               observedAt.UTC(),
	}

	switch rawStatus {
	case "queued", "pending":
		out.Status = StatusPending
		out.Terminal = false
		return out, nil
	case "errored", "error", "canceled", "cancelled":
		out.Status = StatusErrored
		out.Terminal = true
		return out, nil
	case "finished":
		out.Terminal = true
	default:
		out.Status = StatusUnknown
		out.Terminal = false
		return out, nil
	}

	deltaState, deltaRat, deltaRaw := parseDecimalField(attrs.DeltaMonthlyCost)
	priorState, priorRat, priorRaw := parseDecimalField(attrs.PriorMonthlyCost)
	proposedState, proposedRat, proposedRaw := parseDecimalField(attrs.ProposedMonthlyCost)

	hasNegativeCount := (attrs.ResourcesCount != nil && *attrs.ResourcesCount < 0) ||
		(attrs.MatchedResourcesCount != nil && *attrs.MatchedResourcesCount < 0) ||
		(attrs.UnmatchedResourcesCount != nil && *attrs.UnmatchedResourcesCount < 0)
	hasUnmatched := attrs.UnmatchedResourcesCount != nil && *attrs.UnmatchedResourcesCount > 0
	hasCountGap := attrs.ResourcesCount != nil && attrs.MatchedResourcesCount != nil &&
		*attrs.MatchedResourcesCount < *attrs.ResourcesCount
	hasMissingMatched := attrs.ResourcesCount != nil && *attrs.ResourcesCount > 0 && attrs.MatchedResourcesCount == nil
	zeroMatchedOfNonZero := attrs.ResourcesCount != nil && *attrs.ResourcesCount > 0 &&
		attrs.MatchedResourcesCount != nil && *attrs.MatchedResourcesCount == 0

	switch {
	case hasNegativeCount || deltaState == decimalMalformed:
		out.Status = StatusUnknown
	case hasUnmatched || hasCountGap || hasMissingMatched:
		out.Status = StatusPartial
	case deltaState == decimalAbsent:
		out.Status = StatusUnknown
	default:
		out.Status = StatusComplete
	}

	// Never store or expose monetary amounts unless financial detail is opted in
	// and the currency is a distinct known ISO code from telemetry.KnownCurrencies.
	// Never fabricate a delta when the value is absent/malformed or when zero
	// of the estimate's non-zero resources were matched.
	if !includeAmounts {
		return out, nil
	}

	normalizedCur := currencySpec.Normalize(attrs.Currency)
	currencyKnown := normalizedCur != "" && normalizedCur != telemetry.ValueUnknown
	out.Currency = normalizedCur
	if (out.Status == StatusComplete || out.Status == StatusPartial) &&
		deltaState == decimalValid && !zeroMatchedOfNonZero && currencyKnown {
		out.DeltaRat = deltaRat
		out.DeltaRaw = deltaRaw
		if priorState == decimalValid {
			out.PriorRat = priorRat
			out.PriorRaw = priorRaw
		}
		if proposedState == decimalValid {
			out.ProposedRat = proposedRat
			out.ProposedRaw = proposedRaw
		}
	}

	return out, nil
}

type decimalFieldState uint8

const (
	decimalAbsent decimalFieldState = iota
	decimalMalformed
	decimalValid
)

func parseDecimalField(raw json.RawMessage) (decimalFieldState, *big.Rat, string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return decimalAbsent, nil, ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return decimalMalformed, nil, ""
	}
	return parseDecimalString(s)
}

func parseDecimalString(raw string) (decimalFieldState, *big.Rat, string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return decimalAbsent, nil, ""
	}
	if !isStrictDecimalString(s) {
		return decimalMalformed, nil, ""
	}
	rat, ok := new(big.Rat).SetString(s)
	if !ok {
		return decimalMalformed, nil, ""
	}
	f, _ := rat.Float64()
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return decimalMalformed, nil, ""
	}
	return decimalValid, rat, s
}

func isStrictDecimalString(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return false
	}
	digits := 0
	seenDot := false
	for ; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			digits++
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			continue
		}
		return false
	}
	return digits > 0
}

func ratToFloat64(r *big.Rat) float64 {
	if r == nil {
		return 0
	}
	f, _ := r.Float64()
	if f == 0 {
		return 0
	}
	return f
}

// sanitizeTransportError strips upstream error bodies, APIErrorItems, and raw
// error strings so error messages, resource pricing details, and monetary
// amounts from upstream responses are never surfaced in errors or snapshot status.
func sanitizeTransportError(err error) error {
	if err == nil {
		return nil
	}
	var te *transport.Error
	if errors.As(err, &te) {
		msg := fmt.Sprintf("cost estimate request failed (class=%s", te.Class)
		if te.StatusCode > 0 {
			msg += fmt.Sprintf(" status=%d", te.StatusCode)
		}
		msg += ")"
		return &transport.Error{
			Class:          te.Class,
			AuthScope:      te.AuthScope,
			RouteTemplate:  te.RouteTemplate,
			PathTemplate:   te.PathTemplate,
			StatusCode:     te.StatusCode,
			RetryAfter:     te.RetryAfter,
			RateLimitReset: te.RateLimitReset,
			MayBeHidden:    te.MayBeHidden,
			Attempts:       te.Attempts,
			Message:        msg,
		}
	}
	if errors.Is(err, errContextCanceled(err)) {
		return err
	}
	return fmt.Errorf("cost: upstream request failed")
}

func errContextCanceled(err error) error {
	if transport.IsCanceled(err) {
		return err
	}
	return nil
}
