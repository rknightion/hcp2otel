package fixture

import (
	"embed"
	"encoding/json"
	"fmt"
)

// PinnedOpenAPIRevision is the go-tfe OpenAPI spec revision pinned in DESIGN.md and reference/reads.md.
const PinnedOpenAPIRevision = "124db3db"

//go:embed testdata
var testdataFS embed.FS

// Operation records one catalogued HCP Terraform endpoint or documented gap.
type Operation struct {
	Tag            string `json:"tag"`
	Method         string `json:"method"`
	Path           string `json:"path"`
	OperationID    string `json:"operation_id"`
	ContentType    string `json:"content_type"`
	Pagination     string `json:"pagination"`
	InSpec         bool   `json:"in_spec"`
	FixtureSurface string `json:"fixture_surface,omitempty"`
	GapReason      string `json:"gap_reason,omitempty"`
}

// Catalogue captures the pinned OpenAPI GET read inventory and documented synthetic gaps.
type Catalogue struct {
	OpenAPIRevision        string      `json:"openapi_revision"`
	SpecTitle              string      `json:"spec_title"`
	TotalSpecGETOperations int         `json:"total_spec_get_operations"`
	Operations             []Operation `json:"operations"`
	DocumentedGaps         []Operation `json:"documented_gaps"`
}

// LoadCatalogue loads the embedded operation catalogue derived from the pinned OpenAPI spec.
func LoadCatalogue() (*Catalogue, error) {
	raw, err := testdataFS.ReadFile("testdata/catalogue.json")
	if err != nil {
		return nil, fmt.Errorf("read embedded catalogue: %w", err)
	}
	var cat Catalogue
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("unmarshal catalogue: %w", err)
	}
	return &cat, nil
}
