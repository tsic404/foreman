package catalog_test

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// TestAdminSurfaceAnswersRegistrationAndSettings drives the routes the console
// uses to keep the source registry: each success answer carries the stored
// projection, each refusal its own status.
func TestAdminSurface__AnswersRegistrationAndSettings(t *testing.T) {
	upstream := seededUpstream()
	service, _ := newService(t, upstream, true)
	surface := newAdminSurface(t, service)

	code, body := surface.do(t, http.MethodGet, "/admin/servers", nil)
	if code != http.StatusOK {
		t.Fatalf("list servers = %d (%s)", code, body)
	}
	var views []catalog.SourceView
	if err := json.Unmarshal(body, &views); err != nil {
		t.Fatalf("decode sources: %v", err)
	}
	if len(views) != 1 || views[0].ServerID != "atlas" {
		t.Fatalf("sources = %+v, want the atlas registration", views)
	}

	// The same id cannot be registered twice.
	code, _ = surface.do(t, http.MethodPost, "/admin/servers", map[string]any{
		"server_id": "atlas", "url": "https://other.example.test", "credential_ref": "other",
	})
	if code != http.StatusConflict {
		t.Fatalf("duplicate id = %d, want 409", code)
	}
	// One canonical URL cannot be claimed by a second id, even spelled with a
	// trailing slash.
	code, body = surface.do(t, http.MethodPost, "/admin/servers", map[string]any{
		"server_id": "mirror", "url": "https://atlas.example.test/", "credential_ref": "mirror",
	})
	if code != http.StatusConflict {
		t.Fatalf("duplicate url = %d (%s), want 409", code, body)
	}
	// A registration that fails validation and one with an unknown field are
	// both the caller's error, not a stored source.
	if code, _ = surface.do(t, http.MethodPost, "/admin/servers", map[string]any{
		"server_id": "bad", "url": "ftp://bad.example.test", "credential_ref": "bad",
	}); code != http.StatusBadRequest {
		t.Fatalf("invalid registration = %d, want 400", code)
	}
	if code, _ = surface.do(t, http.MethodPost, "/admin/servers", map[string]any{
		"server_id": "new", "url": "https://new.example.test", "credential_ref": "new", "typo": 1,
	}); code != http.StatusBadRequest {
		t.Fatalf("unknown field = %d, want 400", code)
	}
	code, body = surface.do(t, http.MethodPost, "/admin/servers", map[string]any{
		"server_id": "new", "url": "https://new.example.test", "credential_ref": "new",
	})
	if code != http.StatusCreated {
		t.Fatalf("register = %d (%s), want 201", code, body)
	}
	var registered catalog.SourceView
	if err := json.Unmarshal(body, &registered); err != nil {
		t.Fatalf("decode registration: %v", err)
	}
	if registered.ServerID != "new" || registered.Connection != string(catalog.ConnectionOK) {
		t.Fatalf("registered = %+v, want a connected source", registered)
	}

	// Settings replace only the fields the body names.
	code, body = surface.do(t, http.MethodPatch, "/admin/servers/atlas", map[string]any{
		"auto_sync": false, "sync_period_s": 30, "retry_budget": 2,
	})
	if code != http.StatusOK {
		t.Fatalf("update settings = %d (%s)", code, body)
	}
	var updated catalog.SourceView
	if err := json.Unmarshal(body, &updated); err != nil {
		t.Fatalf("decode settings: %v", err)
	}
	if updated.AutoSync || updated.SyncPeriodSeconds != 30 || updated.RetryBudget != 2 {
		t.Fatalf("updated = %+v, want the requested settings", updated)
	}
	if code, _ = surface.do(t, http.MethodPatch, "/admin/servers/absent", map[string]any{"auto_sync": true}); code != http.StatusNotFound {
		t.Fatalf("unknown source settings = %d, want 404", code)
	}
	if code, _ = surface.do(t, http.MethodPatch, "/admin/servers/atlas", map[string]any{"sync_period_s": int(catalog.MinSyncPeriod.Seconds()) - 1}); code != http.StatusBadRequest {
		t.Fatalf("short period = %d, want 400", code)
	}
	if code, _ = surface.do(t, http.MethodPatch, "/admin/servers/atlas", map[string]any{"retry_budget": 0}); code != http.StatusBadRequest {
		t.Fatalf("retry budget = %d, want 400", code)
	}
	if code, _ = surface.do(t, http.MethodPatch, "/admin/servers/atlas", map[string]any{"retry_budget": catalog.MaxRetryBudget + 1}); code != http.StatusBadRequest {
		t.Fatalf("large retry budget = %d, want 400", code)
	}
}

// TestAdminSurfaceAnswersSyncAndDirectory drives the read and sync routes,
// including the failure answer that still carries the kept generation.
func TestAdminSurface__AnswersSyncAndDirectory(t *testing.T) {
	upstream := seededUpstream()
	service, _ := newService(t, upstream, true)
	surface := newAdminSurface(t, service)

	code, body := surface.do(t, http.MethodPost, "/admin/servers/atlas/sync", nil)
	if code != http.StatusOK {
		t.Fatalf("sync = %d (%s)", code, body)
	}
	var report catalog.SyncReport
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatalf("decode sync report: %v", err)
	}
	if report.Result != "ok" || report.Generation != 1 {
		t.Fatalf("report = %+v, want the first generation", report)
	}
	if code, _ = surface.do(t, http.MethodPost, "/admin/servers/absent/sync", nil); code != http.StatusNotFound {
		t.Fatalf("unknown sync = %d, want 404", code)
	}

	upstream.CatalogErr["ws-dev"] = &catalog.UpstreamError{Op: "list agents", Kind: catalog.UpstreamTransient, Message: "connection reset"}
	code, body = surface.do(t, http.MethodPost, "/admin/servers/atlas/sync", nil)
	if code != http.StatusBadGateway {
		t.Fatalf("failed sync = %d (%s), want 502", code, body)
	}
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatalf("decode failure report: %v", err)
	}
	if report.Result != "failed" || report.KeptGeneration != 1 {
		t.Fatalf("failure report = %+v, want the kept generation", report)
	}
	delete(upstream.CatalogErr, "ws-dev")

	code, body = surface.do(t, http.MethodGet, "/admin/servers/atlas/directory?workspace_id=ws-core", nil)
	if code != http.StatusOK {
		t.Fatalf("directory = %d (%s)", code, body)
	}
	var directory catalog.DirectoryView
	if err := json.Unmarshal(body, &directory); err != nil {
		t.Fatalf("decode directory: %v", err)
	}
	if len(directory.Workspaces) != 1 || directory.Workspaces[0].WorkspaceID != "ws-core" {
		t.Fatalf("filtered directory = %+v, want only ws-core", directory.Workspaces)
	}
	if len(directory.Agents) != 3 {
		t.Fatalf("filtered agents = %d, want the three ws-core agents", len(directory.Agents))
	}
	if code, _ = surface.do(t, http.MethodGet, "/admin/servers/absent/directory", nil); code != http.StatusNotFound {
		t.Fatalf("unknown directory = %d, want 404", code)
	}
}

// TestAdminSurface__CropsAgentRowsToTheGrant keeps the query parameters from
// widening the caller's scope, while a deployment credential may filter by
// source and workspace.
func TestAdminSurface__CropsAgentRowsToTheGrant(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	surface := newAdminSurface(t, service)

	surface.grant = catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}}}
	if code, _ := surface.do(t, http.MethodGet, "/admin/servers/atlas/directory?workspace_id=ws-dev", nil); code != http.StatusNotFound {
		t.Fatalf("out-of-scope directory = %d, want 404", code)
	}
	if code, _ := surface.do(t, http.MethodGet, "/admin/agents?workspace_id=ws-dev", nil); code != http.StatusNotFound {
		t.Fatalf("out-of-scope agents = %d, want 404", code)
	}
	if code, _ := surface.do(t, http.MethodGet, "/admin/agents?server_id=absent", nil); code != http.StatusNotFound {
		t.Fatalf("invisible server agents = %d, want 404", code)
	}
	if code, _ := surface.do(t, http.MethodPut,
		"/admin/servers/atlas/workspaces/ws-dev/agents/agent-managed-dev/binding",
		map[string]string{"runtime_id": "rt-foreman-dev"}); code != http.StatusNotFound {
		t.Fatalf("out-of-scope binding = %d, want 404", code)
	}
	for _, request := range []struct {
		method string
		target string
		body   any
	}{
		{http.MethodPost, "/admin/servers", map[string]any{"server_id": "x", "url": "https://x.example.test", "credential_ref": "x"}},
		{http.MethodPatch, "/admin/servers/atlas", map[string]any{"auto_sync": true}},
		{http.MethodPost, "/admin/servers/atlas/sync", nil},
	} {
		if code, _ := surface.do(t, request.method, request.target, request.body); code != http.StatusForbidden {
			t.Fatalf("%s %s = %d, want 403 for a workspace-bound credential", request.method, request.target, code)
		}
	}

	// The deployment credential may narrow the row set.
	surface.grant = catalog.Grant{}
	code, body := surface.do(t, http.MethodGet, "/admin/agents?server_id=atlas&workspace_id=ws-core", nil)
	if code != http.StatusOK {
		t.Fatalf("agents = %d (%s)", code, body)
	}
	var rows []catalog.AgentView
	if err := json.Unmarshal(body, &rows); err != nil {
		t.Fatalf("decode agents: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want the three ws-core agents", len(rows))
	}
	for _, row := range rows {
		if row.ServerID != "atlas" || row.WorkspaceID != "ws-core" {
			t.Fatalf("row = %+v, outside the requested filter", row)
		}
	}
	if code, _ = surface.do(t, http.MethodPut,
		"/admin/servers/absent/workspaces/ws-core/agents/agent-managed/binding",
		map[string]string{"runtime_id": "rt-foreman"}); code != http.StatusNotFound {
		t.Fatalf("unknown source binding = %d, want 404", code)
	}
	if code, _ = surface.do(t, http.MethodPut,
		"/admin/servers/atlas/workspaces/ws-core/agents/agent-managed/binding",
		map[string]any{"runtime_id": "rt-foreman", "surprise": 1}); code != http.StatusBadRequest {
		t.Fatalf("malformed binding body = %d, want 400", code)
	}
}

// TestAdminSurfaceAnswersTheOverviewAndAudit proves the two read-model routes
// answer from the service and crop the audit rows to a source.
func TestAdminSurface__AnswersTheOverviewAndAudit(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	surface := newAdminSurface(t, service)

	code, body := surface.do(t, http.MethodGet, "/admin/overview", nil)
	if code != http.StatusOK {
		t.Fatalf("overview = %d (%s)", code, body)
	}
	var overview catalog.OverviewView
	if err := json.Unmarshal(body, &overview); err != nil {
		t.Fatalf("decode overview: %v", err)
	}
	if overview.Counts.Servers != 1 {
		t.Fatalf("overview = %+v, want one connected source", overview.Counts)
	}

	code, body = surface.do(t, http.MethodGet, "/admin/audit?server_id=atlas", nil)
	if code != http.StatusOK {
		t.Fatalf("audit = %d (%s)", code, body)
	}
	var audit catalog.AuditView
	if err := json.Unmarshal(body, &audit); err != nil {
		t.Fatalf("decode audit: %v", err)
	}
	if len(audit.Entries) == 0 {
		t.Fatalf("audit = %+v, want the registration and sync rows", audit)
	}
	for _, entry := range audit.Entries {
		if entry.ServerID != "atlas" {
			t.Fatalf("audit row = %+v, outside the requested source", entry)
		}
	}
	code, body = surface.do(t, http.MethodGet, "/admin/audit?server_id=absent", nil)
	if code != http.StatusOK {
		t.Fatalf("empty audit = %d (%s)", code, body)
	}
	if err := json.Unmarshal(body, &audit); err != nil {
		t.Fatalf("decode empty audit: %v", err)
	}
	if len(audit.Entries) != 0 {
		t.Fatalf("audit for an unknown source = %+v, want none", audit.Entries)
	}
}

// TestAdminSurfaceAnswersEmptyCollectionsAsArrays keeps an empty registry from
// answering null where the console expects a list.
func TestAdminSurface__AnswersEmptyCollectionsAsArrays(t *testing.T) {
	service, err := catalog.New(catalog.Config{
		Upstream:    catalogtest.NewUpstream(),
		Credentials: catalogtest.Credentials{},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	surface := newAdminSurface(t, service)

	for _, request := range []struct {
		target string
		key    string
	}{
		{"/admin/servers", "sources"},
		{"/admin/agents", "agents"},
		{"/admin/audit", "audit"},
	} {
		code, body := surface.do(t, http.MethodGet, request.target, nil)
		if code != http.StatusOK {
			t.Fatalf("%s = %d (%s)", request.target, code, body)
		}
		var decoded map[string]json.RawMessage
		if request.key == "sources" || request.key == "agents" {
			var list []json.RawMessage
			if err := json.Unmarshal(body, &list); err != nil {
				t.Fatalf("%s is not a JSON array: %v (%s)", request.target, err, body)
			}
			if len(list) != 0 {
				t.Fatalf("%s = %+v, want an empty array", request.target, list)
			}
			continue
		}
		if err := json.Unmarshal(body, &decoded); err != nil {
			t.Fatalf("%s is not an object: %v", request.target, err)
		}
		var entries []json.RawMessage
		if err := json.Unmarshal(decoded["entries"], &entries); err != nil {
			t.Fatalf("%s entries is not an array: %v", request.target, err)
		}
		if len(entries) != 0 {
			t.Fatalf("%s entries = %+v, want an empty array", request.target, entries)
		}
	}
}
