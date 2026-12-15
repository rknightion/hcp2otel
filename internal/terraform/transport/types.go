package transport

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"time"
)

// ResponseMeta captures safe metadata from a completed upstream HTTP read.
type ResponseMeta struct {
	StatusCode     int
	Date           time.Time
	RateLimitReset time.Time
	Attempts       int
}

// ResourceIdentifier identifies a related JSON:API resource by ID and type.
type ResourceIdentifier struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

// Relationship wraps a JSON:API relationship object whose data may be null,
// a single ResourceIdentifier, or an array of ResourceIdentifiers.
type Relationship struct {
	Data json.RawMessage `json:"data"`
}

// Single decodes a to-one relationship identifier. It returns false when the
// relationship data is absent, null or not a single object.
func (r Relationship) Single() (ResourceIdentifier, bool) {
	trimmed := bytes.TrimSpace(r.Data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '{' {
		return ResourceIdentifier{}, false
	}
	var id ResourceIdentifier
	if err := json.Unmarshal(trimmed, &id); err != nil || id.ID == "" {
		return ResourceIdentifier{}, false
	}
	return id, true
}

// Many decodes a to-many relationship identifier slice. It returns false when
// the relationship data is absent, null or not a JSON array.
func (r Relationship) Many() ([]ResourceIdentifier, bool) {
	trimmed := bytes.TrimSpace(r.Data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '[' {
		return nil, false
	}
	var ids []ResourceIdentifier
	if err := json.Unmarshal(trimmed, &ids); err != nil {
		return nil, false
	}
	return ids, true
}

// Resource represents one JSON:API resource object (including Explorer rows).
// Attributes is kept as json.RawMessage so downstream collectors can decode
// directly into narrow typed attribute structs without map[string]any casts.
type Resource struct {
	ID            string                  `json:"id"`
	Type          string                  `json:"type"`
	Attributes    json.RawMessage         `json:"attributes,omitempty"`
	Relationships map[string]Relationship `json:"relationships,omitempty"`
	Links         map[string]any          `json:"links,omitempty"`
}

// DecodeAttributes unmarshals the resource's attributes object into dst.
func (r Resource) DecodeAttributes(dst any) error {
	trimmed := bytes.TrimSpace(r.Attributes)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	return json.Unmarshal(trimmed, dst)
}

// RelationshipID returns the related resource ID for a to-one relationship.
func (r Resource) RelationshipID(name string) (string, bool) {
	rel, ok := r.Relationships[name]
	if !ok {
		return "", false
	}
	id, ok := rel.Single()
	if !ok {
		return "", false
	}
	return id.ID, true
}

// RelationshipIDs returns the related resource IDs for a to-many relationship.
func (r Resource) RelationshipIDs(name string) []string {
	rel, ok := r.Relationships[name]
	if !ok {
		return nil
	}
	ids, ok := rel.Many()
	if !ok || len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, ref := range ids {
		if ref.ID != "" {
			out = append(out, ref.ID)
		}
	}
	return out
}

// Pagination holds JSON:API meta.pagination fields.
// TotalPages and TotalCount are nil on endpoints that omit totals (such as
// /api/v2/organizations/{organization_name}/runs).
type Pagination struct {
	CurrentPage int  `json:"current-page"`
	PageSize    int  `json:"page-size"`
	PrevPage    *int `json:"prev-page"`
	NextPage    *int `json:"next-page"`
	TotalPages  *int `json:"total-pages,omitempty"`
	TotalCount  *int `json:"total-count,omitempty"`
}

// Links holds JSON:API top-level pagination links.
type Links struct {
	Self  string  `json:"self,omitempty"`
	First string  `json:"first,omitempty"`
	Prev  *string `json:"prev,omitempty"`
	Next  *string `json:"next,omitempty"`
	Last  *string `json:"last,omitempty"`
}

// JSONAPIPage represents a decoded paginated JSON:API or Explorer response.
type JSONAPIPage struct {
	Data       []Resource
	Included   []Resource
	Pagination Pagination
	Links      Links
	// StatusCounts holds meta.status-counts (for example the organization
	// membership totals); nil when the response carries none.
	StatusCounts map[string]int
	ResponseMeta ResponseMeta
}

// JSONAPIResource represents a decoded single-resource JSON:API response.
type JSONAPIResource struct {
	Data         Resource
	Included     []Resource
	ResponseMeta ResponseMeta
}

// ExplorerQuery configures a read-only HCP Terraform Explorer query.
type ExplorerQuery struct {
	// Type selects the Explorer entity type (defaults to "workspaces").
	Type string
	// Fields optionally restricts returned Explorer attributes (underscored per API docs).
	Fields []string
	// PageNumber sets page[number] when > 0.
	PageNumber int
	// PageSize sets page[size] when > 0.
	PageSize int
	// ExtraParams carries additional Explorer filter or sort query parameters.
	ExtraParams url.Values
}

// AuditQuery configures an /api/v2/organization/audit-trail read.
type AuditQuery struct {
	// Since is the exclusive UTC watermark passed via the since query parameter.
	// It stays fixed while walking pages.
	Since time.Time
	// PageNumber sets page[number] when > 0.
	PageNumber int
	// PageSize sets page[size] when > 0 (up to 1000 per HCP docs).
	PageSize int
}

// AuditEvent represents one /api/v2/organization/audit-trail event record.
type AuditEvent struct {
	ID        string          `json:"id"`
	Version   string          `json:"version"`
	Type      string          `json:"type"`
	Timestamp string          `json:"timestamp"`
	Auth      json.RawMessage `json:"auth,omitempty"`
	Request   json.RawMessage `json:"request,omitempty"`
	Resource  json.RawMessage `json:"resource,omitempty"`
}

// AuditPagination holds the pagination envelope returned by /api/v2/organization/audit-trail.
type AuditPagination struct {
	CurrentPage int  `json:"current_page"`
	PageSize    int  `json:"page_size"`
	PrevPage    *int `json:"prev_page"`
	NextPage    *int `json:"next_page"`
	TotalPages  *int `json:"total_pages,omitempty"`
	TotalCount  *int `json:"total_count,omitempty"`
}

// AuditTrailPage represents one decoded /api/v2/organization/audit-trail page.
type AuditTrailPage struct {
	Data         []AuditEvent
	Pagination   AuditPagination
	ResponseMeta ResponseMeta
}

// NativeMetricsResponse holds the raw Prometheus exposition payload returned by
// /telemetry/hcpt/{organization_id}/metrics.
type NativeMetricsResponse struct {
	Body         []byte
	ContentType  string
	ResponseMeta ResponseMeta
}

type rawJSONAPIPage struct {
	Data     json.RawMessage `json:"data"`
	Included []Resource      `json:"included"`
	Meta     *struct {
		Pagination   *Pagination    `json:"pagination"`
		StatusCounts map[string]int `json:"status-counts"`
	} `json:"meta"`
	Links Links `json:"links"`
}

type rawJSONAPIResource struct {
	Data     json.RawMessage `json:"data"`
	Included []Resource      `json:"included"`
}

type rawAuditTrailPage struct {
	Data       json.RawMessage `json:"data"`
	Pagination json.RawMessage `json:"pagination"`
}

func decodeJSONAPIPage(body []byte) (*JSONAPIPage, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("expected JSON:API object")
	}
	var raw rawJSONAPIPage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("decode JSON:API page: %w", err)
	}
	dataTrimmed := bytes.TrimSpace(raw.Data)
	if len(dataTrimmed) == 0 || dataTrimmed[0] != '[' {
		return nil, fmt.Errorf("JSON:API page missing data array")
	}
	var items []Resource
	if err := json.Unmarshal(dataTrimmed, &items); err != nil {
		return nil, fmt.Errorf("decode JSON:API data array: %w", err)
	}
	for i, item := range items {
		if item.ID == "" || item.Type == "" {
			return nil, fmt.Errorf("JSON:API item[%d] missing required id or type", i)
		}
	}
	for i, inc := range raw.Included {
		if inc.ID == "" || inc.Type == "" {
			return nil, fmt.Errorf("JSON:API included[%d] missing required id or type", i)
		}
	}
	page := &JSONAPIPage{
		Data:     items,
		Included: raw.Included,
		Links:    raw.Links,
	}
	if raw.Meta != nil && raw.Meta.Pagination != nil {
		page.Pagination = *raw.Meta.Pagination
	}
	if raw.Meta != nil && len(raw.Meta.StatusCounts) > 0 {
		page.StatusCounts = raw.Meta.StatusCounts
	}
	return page, nil
}

func decodeJSONAPIResource(body []byte) (*JSONAPIResource, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("expected JSON:API object")
	}
	var raw rawJSONAPIResource
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("decode JSON:API resource: %w", err)
	}
	dataTrimmed := bytes.TrimSpace(raw.Data)
	if len(dataTrimmed) == 0 || dataTrimmed[0] != '{' {
		return nil, fmt.Errorf("JSON:API response missing data object")
	}
	var item Resource
	if err := json.Unmarshal(dataTrimmed, &item); err != nil {
		return nil, fmt.Errorf("decode JSON:API data object: %w", err)
	}
	if item.ID == "" || item.Type == "" {
		return nil, fmt.Errorf("JSON:API resource missing required id or type")
	}
	for i, inc := range raw.Included {
		if inc.ID == "" || inc.Type == "" {
			return nil, fmt.Errorf("JSON:API included[%d] missing required id or type", i)
		}
	}
	return &JSONAPIResource{
		Data:     item,
		Included: raw.Included,
	}, nil
}

func decodeAuditTrailPage(body []byte) (*AuditTrailPage, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("expected audit trail JSON object")
	}
	var raw rawAuditTrailPage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, fmt.Errorf("decode audit trail page: %w", err)
	}
	dataTrimmed := bytes.TrimSpace(raw.Data)
	if len(dataTrimmed) == 0 || dataTrimmed[0] != '[' {
		return nil, fmt.Errorf("audit trail page missing data array")
	}
	var events []AuditEvent
	if err := json.Unmarshal(dataTrimmed, &events); err != nil {
		return nil, fmt.Errorf("decode audit trail events: %w", err)
	}
	for i, ev := range events {
		if ev.ID == "" || ev.Timestamp == "" {
			return nil, fmt.Errorf("audit trail event[%d] missing required id or timestamp", i)
		}
	}
	pagTrimmed := bytes.TrimSpace(raw.Pagination)
	if len(pagTrimmed) == 0 || pagTrimmed[0] != '{' {
		return nil, fmt.Errorf("audit trail page missing pagination object")
	}
	var pag AuditPagination
	if err := json.Unmarshal(pagTrimmed, &pag); err != nil {
		return nil, fmt.Errorf("decode audit trail pagination: %w", err)
	}
	return &AuditTrailPage{
		Data:       events,
		Pagination: pag,
	}, nil
}
