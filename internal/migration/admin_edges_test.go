package migration

import (
	"net/http"
	"strings"
	"testing"
)

// TestAdminImportAndGet__AnswerTheDraftAndItsMissingId covers the create/read
// pair an operator uses to inspect one import.
func TestAdminImportAndGet__AnswerTheDraftAndItsMissingId(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)

	status, drafts := serveJSON[[]Record](t, handler, http.MethodGet, "/admin/migration/imports", nil)
	if status != http.StatusOK || drafts == nil || len(drafts) != 0 {
		t.Fatalf("empty list = %d %+v, want an empty array", status, drafts)
	}
	status, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	if status != http.StatusCreated || record.ID == "" || record.Status != StatusDraft {
		t.Fatalf("import = %d %+v", status, record)
	}
	status, got := serveJSON[Record](t, handler, http.MethodGet, "/admin/migration/imports/"+record.ID, nil)
	if status != http.StatusOK || got.ID != record.ID || got.Status != StatusDraft {
		t.Fatalf("get = %d %+v", status, got)
	}
	status, body := serveJSON[map[string]string](t, handler, http.MethodGet, "/admin/migration/imports/mig-missing", nil)
	if status != http.StatusNotFound || body["error"] != ErrNotFound.Error() {
		t.Fatalf("missing get = %d %+v", status, body)
	}
	status, listed := serveJSON[[]Record](t, handler, http.MethodGet, "/admin/migration/imports", nil)
	if status != http.StatusOK || len(listed) != 1 || listed[0].ID != record.ID {
		t.Fatalf("list = %d %+v", status, listed)
	}
}

// TestAdminImport__RefusesEmptyAndMalformedBodies keeps a misspelled body from
// becoming a silently narrowed import.
func TestAdminImport__RefusesEmptyAndMalformedBodies(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	for _, tc := range []struct {
		name string
		body any
		want string
	}{
		{name: "empty", body: nil, want: "empty body"},
		{name: "wrong shape", body: "not-an-object", want: "request body is not the expected JSON"},
		{name: "unknown field", body: map[string]any{"items": []any{}, "extra": 1}, want: "request body is not the expected JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := serveJSON[map[string]string](t, handler, http.MethodPost, "/admin/migration/imports", tc.body)
			if status != http.StatusBadRequest || body["error"] != tc.want {
				t.Fatalf("status = %d body = %+v, want 400 %q", status, body, tc.want)
			}
		})
	}
	status, body := serveJSON[map[string]string](t, handler, http.MethodPost, "/admin/migration/imports",
		Inventory{Items: []Item{}})
	if status != http.StatusBadRequest || body["error"] != ErrEmptyInventory.Error() {
		t.Fatalf("empty inventory = %d %+v", status, body)
	}
}

// TestAdminRollback__RefusesUnknownInactiveAndInterruptedDrafts maps every
// rollback refusal onto the status an operator can act on.
func TestAdminRollback__RefusesUnknownInactiveAndInterruptedDrafts(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	status, body := serveJSON[map[string]string](t, handler, http.MethodPost,
		"/admin/migration/imports/mig-missing/rollback", nil)
	if status != http.StatusNotFound {
		t.Fatalf("unknown rollback = %d %+v", status, body)
	}
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	status, refusal := serveJSON[failureBody](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/rollback", nil)
	if status != http.StatusConflict || refusal.Draft.ID != record.ID {
		t.Fatalf("draft rollback = %d %+v", status, refusal)
	}
	if refusal.Error == "" || refusal.Draft.Status != StatusDraft {
		t.Fatalf("refusal = %+v, want the inactive-status reason", refusal)
	}

	surface.service.cutoverID = "mig-running"
	t.Cleanup(func() { surface.service.cutoverID = "" })
	status, refusal = serveJSON[failureBody](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/rollback", nil)
	if status != http.StatusConflict || refusal.Draft.ID != record.ID {
		t.Fatalf("running rollback = %d %+v, want the running refusal", status, refusal)
	}
}

// TestAdminCutoverAndResume__RefuseInvalidOptions keeps a bad drain budget and
// a reasonless resume from being accepted.
func TestAdminCutoverAndResume__RefuseInvalidOptions(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	status, body := serveJSON[map[string]string](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/cutover", CutoverOptions{DrainTimeoutSeconds: -1})
	if status != http.StatusBadRequest || body["error"] != ErrInvalidDrainTimeout.Error() {
		t.Fatalf("invalid timeout = %d %+v", status, body)
	}
	status, body = serveJSON[map[string]string](t, handler, http.MethodPost,
		"/admin/migration/claims/resume", map[string]string{"reason": "  "})
	if status != http.StatusBadRequest || body["error"] != ErrReasonRequired.Error() {
		t.Fatalf("reasonless resume = %d %+v", status, body)
	}
	surface.service.cutoverID = "mig-running"
	t.Cleanup(func() { surface.service.cutoverID = "" })
	status, body = serveJSON[map[string]string](t, handler, http.MethodPost,
		"/admin/migration/claims/resume", map[string]string{"reason": "checked"})
	if status != http.StatusConflict || !strings.Contains(body["error"], "is running") {
		t.Fatalf("resume during cutover = %d %+v", status, body)
	}
}
