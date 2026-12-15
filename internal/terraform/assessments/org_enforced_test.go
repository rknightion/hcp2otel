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

// enforcedServer is a local fake upstream for an organisation whose
// assessments-enforced attribute is set by the test. Every workspace reports
// assessments-enabled=false in the workspace list, as the live API does when
// the organisation enforces health assessments, while the per-workspace
// current-assessment-result route returns the scripted result.
type enforcedServer struct {
	enforced bool
	// failProjects answers the projects route with 503, so an inventory scan
	// resolves the organisation ID and then fails before publishing a snapshot.
	failProjects bool

	mu   sync.Mutex
	hits map[string]int
}

type enforcedWorkspace struct {
	id            string
	executionMode string
	result        string // JSON attributes of the assessment result; "" answers 404
}

var enforcedWorkspaces = []enforcedWorkspace{
	{"ws-clean", "remote", `"succeeded":true,"drifted":false,"all-checks-succeeded":true,"checks-passed":4,"created-at":"2026-12-12T11:30:00Z"`},
	{"ws-drifted", "remote", `"succeeded":true,"drifted":true,"all-checks-succeeded":true,"checks-passed":4,"created-at":"2026-12-12T11:30:00Z"`},
	{"ws-failed", "agent", `"succeeded":true,"drifted":false,"all-checks-succeeded":false,"checks-failed":1,"created-at":"2026-12-12T11:30:00Z"`},
	{"ws-fresh", "remote", ""},
	{"ws-local", "local", `"succeeded":true,"drifted":false,"all-checks-succeeded":true,"created-at":"2026-12-12T11:30:00Z"`},
}

func (s *enforcedServer) count(prefix string) int {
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

func (s *enforcedServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.hits == nil {
		s.hits = map[string]int{}
	}
	s.hits[r.URL.Path]++
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/vnd.api+json")
	switch r.URL.Path {
	case "/api/v2/organizations/example-org":
		fmt.Fprintf(w, `{"data":{"id":"example-org","type":"organizations","attributes":{"external-id":"org-example-01","assessments-enforced":%t}}}`, s.enforced)
		return
	case "/api/v2/organizations/example-org/projects":
		if s.failProjects {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"errors":[{"status":"503","title":"unavailable"}]}`)
			return
		}
		fmt.Fprint(w, `{"data":[{"id":"prj-1","type":"projects","attributes":{"name":"default"}}]}`)
		return
	case "/api/v2/organizations/example-org/workspaces":
		var items []string
		for _, ws := range enforcedWorkspaces {
			items = append(items, fmt.Sprintf(`{"id":%q,"type":"workspaces","attributes":{"assessments-enabled":false,"execution-mode":%q},"relationships":{"project":{"data":{"id":"prj-1","type":"projects"}},"current-assessment-result":{"data":{"id":"asmtres-%s","type":"assessment-results"}}}}`, ws.id, ws.executionMode, ws.id))
		}
		fmt.Fprintf(w, `{"data":[%s]}`, strings.Join(items, ","))
		return
	}
	for _, ws := range enforcedWorkspaces {
		if r.URL.Path == "/api/v2/workspaces/"+ws.id+"/current-assessment-result" && ws.result != "" {
			fmt.Fprintf(w, `{"data":{"id":"asmtres-%s","type":"assessment-results","attributes":{%s},"relationships":{"workspace":{"data":{"id":%q,"type":"workspaces"}}}}}`, ws.id, ws.result, ws.id)
			return
		}
	}
	// Explorer (a plan without it) and every unscripted route.
	w.WriteHeader(http.StatusNotFound)
	fmt.Fprint(w, `{"errors":[{"status":"404","title":"not found"}]}`)
}

func collectEnforced(t *testing.T, enforced bool) (assessments.OrgAssessments, *enforcedServer, *snapshot.ReadView) {
	t.Helper()
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	up := &enforcedServer{enforced: enforced}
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

// An organisation that enforces health assessments assesses every compatible
// workspace whatever the workspace's own assessments-enabled attribute says
// (https://developer.hashicorp.com/terraform/cloud-docs/api-docs/organizations),
// so each result must be read and classified. A local-execution workspace is
// not compatible and is not read.
func TestOrganizationEnforcedAssessesWorkspacesWithFlagOff(t *testing.T) {
	snap, up, view := collectEnforced(t, true)

	want := map[string]assessments.Result{
		"ws-clean":   assessments.ResultClean,
		"ws-drifted": assessments.ResultDrifted,
		"ws-failed":  assessments.ResultFailedChecks,
		"ws-fresh":   assessments.ResultNeverAssessed,
		"ws-local":   assessments.ResultDisabled,
	}
	for id, res := range want {
		if got := snap.Workspaces[id].Result; got != res {
			t.Errorf("%s result = %q, want %q", id, got, res)
		}
	}
	for _, id := range []string{"ws-clean", "ws-drifted", "ws-failed", "ws-fresh"} {
		if up.count("/api/v2/workspaces/"+id+"/current-assessment-result") == 0 {
			t.Errorf("no assessment read for %s under an enforcing organisation", id)
		}
	}
	if n := up.count("/api/v2/workspaces/ws-local"); n != 0 {
		t.Errorf("assessment reads for local-execution workspace = %d, want 0", n)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Errorf("coverage = %q, want healthy", snap.Coverage)
	}
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)
}

// Before the inventory snapshot exists the immutable organisation ID is
// unknown for an organisation configured by name only. The failed attempt must
// not publish any series labelled with the configured name as if it were an ID.
func TestUnresolvedOrganizationNeverLabelledWithName(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts := httptest.NewServer(&enforcedServer{})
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

	if _, err := asmtColl.Collect(context.Background(), org, client); err == nil {
		t.Fatal("Collect before inventory: want an error")
	}
	view := store.Read()
	for _, p := range view.Partitions {
		if p.Key.OrganizationID == org.Name {
			t.Errorf("partition published with the organisation name as its id: %+v", p.Key)
		}
	}
	for _, obs := range view.Gauges {
		if obs.OrganizationID == org.Name {
			t.Errorf("series published with the organisation name as hcp_organization_id: %s %+v", obs.Instrument, obs.Attributes)
		}
	}
}

// When the inventory scan has resolved the organisation ID but failed before
// publishing a snapshot, the assessments failure must be recorded under that
// resolved ID, so the organisation's failure is visible rather than silent.
func TestAssessmentsFailureUsesInventoryResolvedID(t *testing.T) {
	clk := scheduler.NewFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	ts := httptest.NewServer(&enforcedServer{failProjects: true})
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

	if _, err := invColl.Collect(ctx, org, client); err == nil {
		t.Fatal("inventory.Collect with failing projects: want an error")
	}
	if _, err := asmtColl.Collect(ctx, org, client); err == nil {
		t.Fatal("assessments.Collect without an inventory snapshot: want an error")
	}

	found := false
	for _, p := range store.Read().Partitions {
		if p.Key.Collector == "assessments" && p.Key.OrganizationID == "org-example-01" && p.LastError != "" {
			found = true
		}
	}
	if !found {
		t.Errorf("no failed assessments partition under the inventory-resolved id; partitions: %+v", store.Read().Partitions)
	}
}

// Without enforcement the workspace flag decides: all disabled means no reads
// and healthy coverage, even though results exist upstream.
func TestOrganizationNotEnforcedHonoursWorkspaceFlag(t *testing.T) {
	snap, up, view := collectEnforced(t, false)

	for id, wa := range snap.Workspaces {
		if wa.Result != assessments.ResultDisabled {
			t.Errorf("%s result = %q, want disabled", id, wa.Result)
		}
	}
	if n := up.count("/api/v2/workspaces/"); n != 0 {
		t.Errorf("assessment reads = %d, want 0 when the organisation does not enforce and no workspace opts in", n)
	}
	if snap.Coverage != snapshot.CoverageHealthy {
		t.Errorf("coverage = %q, want healthy", snap.Coverage)
	}
	assertNoCleanAssessments(t, view, "org-example-01")
	assertCollectionStatus(t, view, "org-example-01", "assessments", snapshot.CoverageHealthy)
}
