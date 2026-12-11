package rules

import (
	"net/http"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
)

// testAdminWithGrant builds the rules surface with a caller-chosen grant.
func testAdminWithGrant(t *testing.T, service *Service, grant catalog.Grant) *AdminHandler {
	t.Helper()
	handler, err := NewAdminHandler(AdminConfig{
		Service: service,
		Grant:   func(*http.Request) (catalog.Grant, bool) { return grant, true },
		Actor:   func(*http.Request) string { return "ops-credential" },
	})
	if err != nil {
		t.Fatalf("NewAdminHandler: %v", err)
	}
	return handler
}

// TestAdminHandler__NeedsItsCollaborators pins the construction refusals.
func TestAdminHandler__NeedsItsCollaborators(t *testing.T) {
	if _, err := NewAdminHandler(AdminConfig{
		Grant: func(*http.Request) (catalog.Grant, bool) { return catalog.Grant{}, true },
		Actor: func(*http.Request) string { return "ops" },
	}); err == nil {
		t.Fatal("NewAdminHandler accepted a config without the service")
	}
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	if _, err := NewAdminHandler(AdminConfig{Service: service}); err == nil {
		t.Fatal("NewAdminHandler accepted a config without a grant and actor resolver")
	}
}

// TestAdminRulesRoutes__AnswerEachDocumentState drives the state, draft, publish,
// preview, readiness and rollback routes through their success and refusal
// statuses.
func TestAdminRulesRoutes__AnswerEachDocumentState(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	service := newTestService(t, envs, testDirectory())
	handler := testAdminWithGrant(t, service, catalog.Grant{})

	if recorder := request(t, handler, http.MethodGet, "/admin/rules", nil); recorder.Code != http.StatusOK {
		t.Fatalf("state = %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := request(t, handler, http.MethodPut, "/admin/rules/draft", map[string]any{
		"base_revision": 0, "rules": "not a list",
	}); recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed draft = %d, want 400", recorder.Code)
	}
	if recorder := request(t, handler, http.MethodPut, "/admin/rules/draft", draftRequest{
		BaseRevision: 0, Rules: []Rule{combinedRule()},
	}); recorder.Code != http.StatusOK {
		t.Fatalf("draft = %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/publish", publishRequest{BaseRevision: 0}); recorder.Code != http.StatusOK {
		t.Fatalf("publish = %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/publish", publishRequest{BaseRevision: 0}); recorder.Code != http.StatusConflict {
		t.Fatalf("stale publish = %d, want 409", recorder.Code)
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/preview", map[string]any{
		"server_id": 1,
	}); recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed preview = %d, want 400", recorder.Code)
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/preview", Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}); recorder.Code != http.StatusOK {
		t.Fatalf("preview = %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/readiness", map[string]any{
		"server_id": 1,
	}); recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed readiness = %d, want 400", recorder.Code)
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/readiness", Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}); recorder.Code != http.StatusOK {
		t.Fatalf("readiness = %d: %s", recorder.Code, recorder.Body.String())
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/rollback", map[string]any{
		"revision": 99, "base_revision": 1,
	}); recorder.Code != http.StatusNotFound {
		t.Fatalf("unknown rollback = %d, want 404", recorder.Code)
	}
	if recorder := request(t, handler, http.MethodPost, "/admin/rules/rollback", map[string]any{
		"revision": 1, "base_revision": "stale",
	}); recorder.Code != http.StatusBadRequest {
		t.Fatalf("malformed rollback = %d, want 400", recorder.Code)
	}

	// The historical environment has been retired, so restoring it is a
	// validation refusal with every finding.
	envs.views = nil
	recorder := request(t, handler, http.MethodPost, "/admin/rules/rollback", rollbackRequest{Revision: 1, BaseRevision: 1})
	if recorder.Code != http.StatusConflict {
		t.Fatalf("invalid rollback = %d, want 409: %s", recorder.Code, recorder.Body.String())
	}
}

// TestAdminRulesMutations__RequireTheDeploymentCredential keeps a workspace-bound
// caller from rewriting a rule set that spans sources.
func TestAdminRulesMutations__RequireTheDeploymentCredential(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	scoped := testAdminWithGrant(t, service, catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "core"}}})

	if recorder := request(t, scoped, http.MethodGet, "/admin/rules", nil); recorder.Code != http.StatusOK {
		t.Fatalf("scoped state = %d, want 200", recorder.Code)
	}
	for _, call := range []struct {
		method string
		target string
		body   any
	}{
		{http.MethodPut, "/admin/rules/draft", draftRequest{BaseRevision: 0, Rules: []Rule{combinedRule()}}},
		{http.MethodPost, "/admin/rules/publish", publishRequest{BaseRevision: 0}},
		{http.MethodPost, "/admin/rules/rollback", rollbackRequest{Revision: 1, BaseRevision: 0}},
	} {
		if recorder := request(t, scoped, call.method, call.target, call.body); recorder.Code != http.StatusForbidden {
			t.Fatalf("%s %s = %d, want 403", call.method, call.target, recorder.Code)
		}
	}

	// A preview outside the grant is the service's authorization refusal.
	if recorder := request(t, scoped, http.MethodPost, "/admin/rules/preview", Request{
		ServerID: "atlas", WorkspaceID: "other", AgentID: "dev", IssueID: "issue-1",
	}); recorder.Code != http.StatusForbidden {
		t.Fatalf("out-of-scope preview = %d, want 403", recorder.Code)
	}
	if recorder := request(t, scoped, http.MethodPost, "/admin/readiness", Request{
		ServerID: "atlas", WorkspaceID: "other", AgentID: "dev", IssueID: "issue-1",
	}); recorder.Code != http.StatusForbidden {
		t.Fatalf("out-of-scope readiness = %d, want 403", recorder.Code)
	}
}

// TestAdminRulesReportsAnUnreadableDocument keeps a store failure a server
// error rather than an empty rule set.
func TestAdminRules__ReportsAnUnreadableDocument(t *testing.T) {
	store := &toggleStore{}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	store.failLoad = true
	handler := testAdminWithGrant(t, service, catalog.Grant{})
	if recorder := request(t, handler, http.MethodGet, "/admin/rules", nil); recorder.Code != http.StatusInternalServerError {
		t.Fatalf("unreadable state = %d, want 500", recorder.Code)
	}
}
