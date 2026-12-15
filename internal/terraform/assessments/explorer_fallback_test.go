package assessments_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rknightion/hcp2otel/internal/config"
	"github.com/rknightion/hcp2otel/internal/scheduler"
	"github.com/rknightion/hcp2otel/internal/snapshot"
	"github.com/rknightion/hcp2otel/internal/terraform/assessments"
	"github.com/rknightion/hcp2otel/internal/terraform/inventory"
)

// noExplorerServer mimics an organisation whose plan has no Explorer: the
// Explorer route answers 404 while the organisation, projects, workspace list
// and assessment results stay readable. enabled maps workspace id to its
// assessments-enabled attribute.
type noExplorerServer struct {
	enabled map[string]bool

	mu   sync.Mutex
	hits map[string]int
}

func (s *noExplorerServer) count(prefix string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for p, c := range s.hits {
		if strings.HasPrefix(p, prefix) {
			n += c
		}
	}
	return n
}

func (s *noExplorerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.hits == nil {
		s.hits = map[string]int{}
	}
	s.hits[r.URL.Path]++
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/vnd.api+json")
	const notFound = `{"errors":[{"status":"404","title":"not found"}]}`
	switch r.URL.Path {
	case "/api/v2/organizations/example-org":
		fmt.Fprint(w, `{"data":{"id":"example-org","type":"organizations","attributes":{"external-id":"org-example-01"}}}`)
	case "/api/v2/organizations/example-org/projects":
		fmt.Fprint(w, `{"data":[{"id":"prj-1","type":"projects","attributes":{"name":"default"}}]}`)
	case "/api/v2/organizations/example-org/workspaces":
		var items []string
		for _, id := range []string{"ws-a-off", "ws-b-on", "ws-c-on-new", "ws-d-off"} {
			on, ok := s.enabled[id]
			if !ok {
				continue
			}
			items = append(items, fmt.Sprintf(`{"id":%q,"type":"workspaces","attributes":{"assessments-enabled":%t},"relationships":{"project":{"data":{"id":"prj-1","type":"projects"}},"current-assessment-result":{"data":{"id":"asmtres-%s","type":"assessment-results"}}}}`, id, on, id))
		}
		fmt.Fprintf(w, `{"data":[%s]}`, strings.Join(items, ","))
	case "/api/v2/workspaces/ws-b-on/current-assessment-result":
		fmt.Fprint(w, `{"data":{"id":"asmtres-ws-b-on","type":"assessment-results","attributes":{"succeeded":true,"drifted":false,"all-checks-succeeded":true,"created-at":"2026-12-12T11:30:00Z"},"relationships":{"workspace":{"data":{"id":"ws-b-on","type":"workspaces"}}}}}`)
	default:
		// Explorer and every unscripted route, including ws-c-on-new's
		// current-assessment-result (never assessed).
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, notFound)
	}
}

func collectNoExplorer(t *testing.T, enabled map[string]bool) (assessments.OrgAssessments, *noExplorerServer, *snapshot.ReadView) {
	t.Helper()
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	up := &noExplorerServer{enabled: enabled}
	ts := httptest.NewServer(up)
	t.Cleanup(ts.Close)

	store, err := snapshot.NewStore(snapshot.WithClock(clk.Now))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	invColl, err := inventory.NewCollector(inventory.Config{Writer: store, Clock: clk.Now})
	if err != nil {
		t.Fatalf("inventory.NewCollector: %v", err)
	}
	asmtColl, err := assessments.NewCollector(assessments.Config{Writer: store, Inventory: invColl, Clock: clk.Now})
	if err != nil {
		t.Fatalf("assessments.NewCollector: %v", err)
	}
	org := config.OrganizationConfig{Name: "example-org", APIURL: ts.URL}
	client := newTestClient(t, ts.URL, org.EffectiveName(), clk, 1)
	ctx := context.Background()

	if _, err := invColl.Collect(ctx, org, client); err != nil {
		t.Fatalf("inventory.Collect: %v", err)
	}
	snap, err := asmtColl.Collect(ctx, org, client)
	if err != nil {
		t.Fatalf("assessments.Collect: %v", err)
	}
	return snap, up, store.Read()
}

func assessmentsPartition(t *testing.T, view *snapshot.ReadView) snapshot.PartitionStatus {
	t.Helper()
	for _, p := range view.Partitions {
		if p.Key.Collector == "assessments" && p.Key.OrganizationID == "org-example-01" {
			return p
		}
	}
	t.Fatalf("no assessments partition for org-example-01 in %+v", view.Partitions)
	return snapshot.PartitionStatus{}
}

// Missing Explorer is a normal edition limitation: assessments must still read
// every assessments-enabled workspace and report healthy coverage.
func TestMissingExplorerMixedWorkspacesAssessedAndHealthy(t *testing.T) {
	snap, up, view := collectNoExplorer(t, map[string]bool{"ws-a-off": false, "ws-b-on": true, "ws-c-on-new": true, "ws-d-off": false})

	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %q, want healthy", snap.Coverage)
	}
	want := map[string]assessments.Result{
		"ws-a-off":    assessments.ResultDisabled,
		"ws-b-on":     assessments.ResultClean,
		"ws-c-on-new": assessments.ResultNeverAssessed,
		"ws-d-off":    assessments.ResultDisabled,
	}
	for id, res := range want {
		if got := snap.Workspaces[id].Result; got != res {
			t.Errorf("%s result = %q, want %q", id, got, res)
		}
	}
	if n := up.count("/api/v2/workspaces/ws-a-off") + up.count("/api/v2/workspaces/ws-d-off"); n != 0 {
		t.Errorf("assessment reads for disabled workspaces = %d, want 0", n)
	}
	if up.count("/api/v2/workspaces/ws-b-on/current-assessment-result") == 0 {
		t.Errorf("no assessment read for enabled workspace ws-b-on")
	}
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)
}

// Every visible workspace has assessments disabled: nothing is missing or
// failing, so coverage is healthy, no failure note is recorded and no
// workspace reads as clean.
func TestMissingExplorerAllAssessmentsDisabledIsHealthyNotFailure(t *testing.T) {
	snap, up, view := collectNoExplorer(t, map[string]bool{"ws-a-off": false, "ws-d-off": false})

	if snap.Coverage != snapshot.CoverageHealthy {
		t.Fatalf("coverage = %q, want healthy", snap.Coverage)
	}
	for id, wa := range snap.Workspaces {
		if wa.Result != assessments.ResultDisabled {
			t.Errorf("%s result = %q, want disabled", id, wa.Result)
		}
	}
	if n := up.count("/api/v2/workspaces/"); n != 0 {
		t.Errorf("assessment reads = %d, want 0 when no workspace is enabled", n)
	}
	p := assessmentsPartition(t, view)
	if p.Coverage != snapshot.CoverageHealthy || !p.HasSuccess || p.LastError != "" {
		t.Errorf("partition = coverage %q has_success %v last_error %q, want healthy, true, empty", p.Coverage, p.HasSuccess, p.LastError)
	}
	assertNoCleanAssessments(t, view, "org-example-01")
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)
}
