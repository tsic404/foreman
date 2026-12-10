// TC-SYNC-02 同步失败保留原来源目录；归属 V2-AC13。
package acceptance

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// syncClock is the fixed instant every sync fixture stamps with.
func syncClock() time.Time { return time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC) }

// truncatedPageUpstream is the production upstream's answer shape: the project
// list carries a total, so answering fewer rows than the total is the
// truncation the adapter has to refuse. The other two lists have no total on
// the pinned API and are served whole.
type truncatedPageUpstream struct {
	mu       sync.Mutex
	projects []map[string]any
	total    int
	revoked  bool
}

func (s *truncatedPageUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	revoked := s.revoked
	projects := append([]map[string]any(nil), s.projects...)
	total := s.total
	s.mu.Unlock()
	if revoked {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"credential revoked"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/api/daemon/workspaces":
		_, _ = w.Write([]byte(`[{"id":"ws-core","name":"core"}]`))
	case "/api/projects":
		_ = json.NewEncoder(w).Encode(map[string]any{"projects": projects, "total": total})
	case "/api/agents":
		_, _ = w.Write([]byte(`[
			{"id":"agent-a","workspace_id":"ws-core","name":"a","runtime_id":"rt-foreman","runtime_bound":true},
			{"id":"agent-b","workspace_id":"ws-core","name":"b"}
		]`))
	case "/api/runtimes":
		_, _ = w.Write([]byte(`[{"id":"rt-foreman","workspace_id":"ws-core","name":"foreman","provider":"multica","status":"online"}]`))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// pagedSyncManagedRuntimes names the Foreman runtime this deployment registered.
func pagedSyncManagedRuntimes(_ catalog.Source, workspaceID string) []string {
	if workspaceID == "ws-core" {
		return []string{"rt-foreman"}
	}
	return nil
}

// registerSyncedSource registers one source through the service's own validation
// path and answers its server id.
func registerSyncedSource(t *testing.T, service *catalog.Service, serverID, serverURL string, autoSync bool) catalog.SourceView {
	t.Helper()
	period := 60
	view, err := service.Register(context.Background(), catalog.Registration{
		ServerID: serverID, URL: serverURL, CredentialRef: serverID + "-credential",
		AutoSync: &autoSync, SyncPeriodSeconds: &period,
	}, "test")
	if err != nil {
		t.Fatalf("Register %s: %v", serverID, err)
	}
	return view
}

// TestTruncatedProjectPage__KeepsEveryObjectOfThePreviousGeneration drives the
// production HTTP adapter: a page that answers fewer rows than its own total is
// a truncated read, not an empty or partial directory, so the last complete
// generation — including the object that fell off the page — stays usable.
func TestTruncatedProjectPage__KeepsEveryObjectOfThePreviousGeneration(t *testing.T) {
	ctx := context.Background()
	full := []map[string]any{
		{"id": "proj-1", "title": "one"},
		{"id": "proj-2", "title": "two"},
		{"id": "proj-3", "title": "three"},
	}
	upstream := &truncatedPageUpstream{projects: full, total: len(full)}
	server := httptest.NewServer(upstream)
	defer server.Close()

	service, err := catalog.New(catalog.Config{
		Upstream:          catalog.NewHTTPUpstream(catalogtest.Credentials{}),
		Credentials:       catalogtest.Credentials{},
		Clock:             syncClock,
		ManagedRuntimeIDs: pagedSyncManagedRuntimes,
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	registerSyncedSource(t, service, "atlas", server.URL, false)
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync (complete): %v", err)
	}

	// The next page is cut short: two of the three rows arrive.
	upstream.mu.Lock()
	upstream.projects = full[:2]
	upstream.mu.Unlock()
	report, err := service.Sync(ctx, "atlas")
	if err == nil {
		t.Fatal("Sync accepted a truncated page")
	}
	if !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("Sync error = %v, want the truncated-page verdict", err)
	}
	if report.Result != "failed" || report.KeptGeneration != 1 {
		t.Fatalf("report = %+v, want the failed generation 1 kept", report)
	}

	directory, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if directory.Generation != 1 {
		t.Fatalf("generation = %d, want the last complete one", directory.Generation)
	}
	if len(directory.Projects) != 3 {
		t.Fatalf("projects = %+v, want all three; a truncated page must not delete the missing one", directory.Projects)
	}
	seen := map[string]bool{}
	for _, project := range directory.Projects {
		seen[project.ProjectID] = true
	}
	if !seen["proj-3"] {
		t.Fatal("the object that fell off the truncated page is no longer selectable")
	}
	agents, err := service.Agents(ctx, "atlas", "ws-core", catalog.Grant{})
	if err != nil {
		t.Fatalf("Agents: %v", err)
	}
	if len(agents) != 2 {
		t.Fatalf("agents = %+v, want the kept selector rows", agents)
	}

	// A complete read replaces the snapshot and advances the generation.
	upstream.mu.Lock()
	upstream.projects = append(append([]map[string]any(nil), full...), map[string]any{"id": "proj-4", "title": "four"})
	upstream.total = len(upstream.projects)
	upstream.mu.Unlock()
	report, err = service.Sync(ctx, "atlas")
	if err != nil {
		t.Fatalf("Sync (recovered): %v", err)
	}
	if report.Generation != 2 {
		t.Fatalf("recovered generation = %d, want 2", report.Generation)
	}
	directory, err = service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory after recovery: %v", err)
	}
	if len(directory.Projects) != 4 {
		t.Fatalf("projects after recovery = %d, want the four the complete page named", len(directory.Projects))
	}
}

// seededSyncUpstream is one source with a workspace, a Foreman runtime and
// two agents: one bound to the Foreman runtime and one unbound.
func seededSyncUpstream() *catalogtest.Upstream {
	upstream := catalogtest.NewUpstream()
	upstream.RequireWorkspace = true
	// The binding scenarios drive the full read/compare/write/read-back
	// protocol, which a conditional-write-capable adapter is what makes
	// expressible.
	upstream.ConditionalWrite = true
	upstream.Workspaces = []catalog.Workspace{{ID: "ws-core", Name: "core"}}
	upstream.Catalogs["ws-core"] = catalogtest.Catalog{
		Projects: []catalog.Project{{WorkspaceID: "ws-core", ID: "proj-1", Title: "foreman"}},
		Runtimes: []catalog.Runtime{{WorkspaceID: "ws-core", ID: "rt-foreman", Name: "foreman", Provider: "multica"}},
		Agents: []catalogtest.Agent{
			{WorkspaceID: "ws-core", ID: "agent-a", Name: "a", RuntimeID: "rt-foreman", Bound: true},
			{WorkspaceID: "ws-core", ID: "agent-b", Name: "b"},
		},
	}
	for _, agent := range upstream.Catalogs["ws-core"].Agents {
		upstream.Agents[agent.ID] = agent
	}
	return upstream
}

// syncedCatalogService builds the production catalog service over the stub upstream.
func syncedCatalogService(t *testing.T, upstream *catalogtest.Upstream) *catalog.Service {
	t.Helper()
	service, err := catalog.New(catalog.Config{
		Upstream:          upstream,
		Credentials:       catalogtest.Credentials{},
		Clock:             syncClock,
		ManagedRuntimeIDs: pagedSyncManagedRuntimes,
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	return service
}

// agentRowByID finds one selector row by id.
func agentRowByID(t *testing.T, rows []catalog.AgentView, agentID string) catalog.AgentView {
	t.Helper()
	for _, row := range rows {
		if row.AgentID == agentID {
			return row
		}
	}
	t.Fatalf("agent %s is not in the directory", agentID)
	return catalog.AgentView{}
}

// TestAutoSyncOff__KeepsTheBindingsAndTheManualSync is the switch's boundary:
// turning automatic sync off stops the loop, never revokes a binding and never
// disables the manual sync.
func TestAutoSyncOff__KeepsTheBindingsAndTheManualSync(t *testing.T) {
	ctx := context.Background()
	service := syncedCatalogService(t, seededSyncUpstream())
	autoSync := true
	period := 60
	if _, err := service.Register(ctx, catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
		AutoSync: &autoSync, SyncPeriodSeconds: &period,
	}, "test"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	off := false
	if _, err := service.UpdateSettings(ctx, "atlas", catalog.Settings{AutoSync: &off}, "test"); err != nil {
		t.Fatalf("UpdateSettings: %v", err)
	}
	view, ok, err := service.Get(ctx, "atlas")
	if err != nil || !ok {
		t.Fatalf("Get: ok=%v err=%v", ok, err)
	}
	if view.AutoSync {
		t.Fatal("automatic sync is still on")
	}

	// The automatic loop now finds nothing due, but the directory and the
	// bindings it published are untouched.
	service.SyncDue(ctx)
	directory, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if directory.Generation != 1 || len(directory.Agents) != 2 {
		t.Fatalf("directory = generation %d with %d agents, want the published generation kept", directory.Generation, len(directory.Agents))
	}
	bound := agentRowByID(t, directory.Agents, "agent-a")
	if bound.RuntimeID != "rt-foreman" || bound.Management != string(catalog.ManagedForeman) || bound.Tombstoned {
		t.Fatalf("binding of agent-a = %+v, want the Foreman binding kept", bound)
	}
	if len(directory.Tombstones) != 0 {
		t.Fatalf("tombstones = %+v, want none for an untouched directory", directory.Tombstones)
	}

	// The manual sync still works and advances the generation.
	report, err := service.Sync(ctx, "atlas")
	if err != nil {
		t.Fatalf("manual Sync: %v", err)
	}
	if report.Generation != 2 {
		t.Fatalf("manual generation = %d, want 2", report.Generation)
	}
	directory, err = service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory after manual sync: %v", err)
	}
	if row := agentRowByID(t, directory.Agents, "agent-a"); row.RuntimeID != "rt-foreman" {
		t.Fatalf("agent-a after manual sync = %+v, want the binding kept", row)
	}
}

// TestRevokedCredential__ClosesTheSelectorAndTheWriteEntrance keeps the
// revocation boundary: the kept snapshot stays readable with its stale mark,
// but nothing can be selected for a write, and a claim the upstream already
// confirmed keeps its frozen decision instead of being re-read from the
// revoked directory.
func TestRevokedCredential__ClosesTheSelectorAndTheWriteEntrance(t *testing.T) {
	ctx := context.Background()
	upstream := seededSyncUpstream()
	service := syncedCatalogService(t, upstream)
	registerSyncedSource(t, service, "atlas", "https://atlas.example.test", false)
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	upstream.ListErr = &catalog.UpstreamError{Op: "list workspaces", Status: 401, Kind: catalog.UpstreamUnauthorized, Message: "revoked"}
	if _, err := service.Sync(ctx, "atlas"); err == nil {
		t.Fatal("Sync answered success for a revoked credential")
	}

	directory, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if directory.Connection != string(catalog.ConnectionUnauthorized) || !directory.Stale {
		t.Fatalf("directory = %+v, want the revoked source marked unauthorized and stale", directory)
	}
	if len(directory.Agents) != 2 {
		t.Fatalf("directory rows = %d, want the kept snapshot", len(directory.Agents))
	}
	for _, row := range directory.Agents {
		if row.WriteBack.Enabled {
			t.Fatalf("agent %s still offers a binding write after revocation", row.AgentID)
		}
		if !strings.Contains(row.WriteBack.Reason, "revoked") {
			t.Fatalf("agent %s write-back reason = %q, want the revoked reason", row.AgentID, row.WriteBack.Reason)
		}
	}
	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-b", RuntimeID: "rt-foreman",
	}, "test")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingUnsupported {
		t.Fatalf("binding outcome = %+v, want unsupported after revocation", outcome)
	}

	// The dispatch gate answers from the C3 request's frozen runtime set, the
	// confirmation boundary the upstream made before the claim existed. A
	// revocation closes new selection, not an already confirmed in-flight
	// attempt (V2-C02).
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-a", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("confirmed claim = owned %v, known %v; want it kept", owned, known)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-a", "rt-other", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("unconfirmed runtime = owned %v, known %v; want it refused", owned, known)
	}
}

// TestConfirmedDeletion__ReadsBackAsATombstone is the tombstone's direct
// read-back: a complete sync that no longer names an object publishes the
// removal as a tombstone, the selector flags the row, new bindings are closed,
// and a later sync that names it again drops the tombstone.
func TestConfirmedDeletion__ReadsBackAsATombstone(t *testing.T) {
	ctx := context.Background()
	upstream := seededSyncUpstream()
	service := syncedCatalogService(t, upstream)
	registerSyncedSource(t, service, "atlas", "https://atlas.example.test", false)
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// The upstream now names only agent-a: the complete read confirms agent-b
	// is gone.
	catalogRow := upstream.Catalogs["ws-core"]
	catalogRow.Agents = []catalogtest.Agent{catalogRow.Agents[0]}
	upstream.Catalogs["ws-core"] = catalogRow
	delete(upstream.Agents, "agent-b")
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync after deletion: %v", err)
	}

	directory, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	var tombstone *catalog.TombstoneView
	for i := range directory.Tombstones {
		if directory.Tombstones[i].Kind == string(catalog.TombstoneAgent) && directory.Tombstones[i].ID == "agent-b" {
			tombstone = &directory.Tombstones[i]
		}
	}
	if tombstone == nil {
		t.Fatalf("tombstones = %+v, want the confirmed agent deletion", directory.Tombstones)
	}
	if tombstone.Generation != 2 || tombstone.RemovedAt == "" || tombstone.WorkspaceID != "ws-core" {
		t.Fatalf("tombstone = %+v, want the generation and removal instant of the confirmed deletion", tombstone)
	}
	// The confirmed deletion leaves the selector's current rows; only the
	// tombstone remembers the object, so it cannot be offered for selection.
	if len(directory.Agents) != 1 {
		t.Fatalf("agents = %+v, want the confirmed deletion removed from the current rows", directory.Agents)
	}
	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-b", RuntimeID: "rt-foreman",
	}, "test")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingUnsupported || !strings.Contains(outcome.Detail, "removed upstream") {
		t.Fatalf("binding outcome = %+v, want the tombstone to close it", outcome)
	}

	// The object reappears: the tombstone is dropped, not kept forever.
	catalogRow.Agents = append(catalogRow.Agents, catalogtest.Agent{WorkspaceID: "ws-core", ID: "agent-b", Name: "b"})
	upstream.Catalogs["ws-core"] = catalogRow
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync after reappearance: %v", err)
	}
	directory, err = service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory after reappearance: %v", err)
	}
	for _, tombstone := range directory.Tombstones {
		if tombstone.ID == "agent-b" {
			t.Fatalf("tombstone survived the reappearance: %+v", tombstone)
		}
	}
	if agentRowByID(t, directory.Agents, "agent-b").Tombstoned {
		t.Fatal("reappeared agent is still flagged as tombstoned")
	}
}
