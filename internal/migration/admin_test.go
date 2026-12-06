package migration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestAdmin(t *testing.T, surface *testSurface, wide, admitted bool) *AdminHandler {
	t.Helper()
	handler, err := NewAdminHandler(AdminConfig{
		Service: surface.service,
		Authorize: func(*http.Request) (bool, bool) {
			return wide, admitted
		},
		Actor: func(*http.Request) string { return "ops" },
	})
	if err != nil {
		t.Fatalf("NewAdminHandler: %v", err)
	}
	return handler
}

func serveJSON[T any](t *testing.T, handler http.Handler, method, path string, body any) (int, T) {
	t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
	}
	request := httptest.NewRequest(method, path, bytes.NewReader(payload))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var decoded T
	if recorder.Body.Len() > 0 {
		if err := json.Unmarshal(recorder.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("%s %s answered %q: %v", method, path, recorder.Body.String(), err)
		}
	}
	return recorder.Code, decoded
}

func TestAdminImport__ReportsUnmappedWithA422AndDraft(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	status, body := serveJSON[failureBody](t, handler, http.MethodPost, "/admin/migration/imports",
		Inventory{Items: []Item{{Class: "carrier", Image: "foreman-job:latest"}}})
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", status)
	}
	if len(body.Draft.Unmapped) != 1 || body.Error == "" {
		t.Fatalf("body = %+v, want the explicit refusal", body)
	}
	if _, ok := surface.store.records[body.Draft.ID]; !ok {
		t.Fatal("the blocked draft was not kept for review")
	}
}

func TestAdminImport__CreatesADraft(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	status, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	if status != http.StatusCreated || record.Status != StatusDraft {
		t.Fatalf("status = %d record = %+v", status, record)
	}
	status, read := serveJSON[Record](t, handler, http.MethodGet, "/admin/migration/imports/"+record.ID, nil)
	if status != http.StatusOK || read.ID != record.ID {
		t.Fatalf("get status = %d record = %+v", status, read)
	}
	status, list := serveJSON[[]Record](t, handler, http.MethodGet, "/admin/migration/imports", nil)
	if status != http.StatusOK || len(list) != 1 {
		t.Fatalf("list status = %d records = %+v", status, list)
	}
}

func TestAdmin__RequiresTheDeploymentCredential(t *testing.T) {
	surface := newTestSurface(t)
	for _, tc := range []struct {
		name     string
		wide     bool
		admitted bool
		want     int
	}{
		{name: "unauthenticated", wide: false, admitted: false, want: http.StatusUnauthorized},
		{name: "workspace bound", wide: false, admitted: true, want: http.StatusForbidden},
	} {
		handler := newTestAdmin(t, surface, tc.wide, tc.admitted)
		status, _ := serveJSON[map[string]string](t, handler, http.MethodGet, "/admin/migration/claims", nil)
		if status != tc.want {
			t.Errorf("%s status = %d, want %d", tc.name, status, tc.want)
		}
	}
}

func TestAdminCutover__RollbackAndResume(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())

	status, cut := serveJSON[Record](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/cutover", CutoverOptions{})
	if status != http.StatusOK || cut.Status != StatusCutover {
		t.Fatalf("cutover status = %d record = %+v", status, cut)
	}
	status, rolled := serveJSON[Record](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/rollback", nil)
	if status != http.StatusOK || rolled.Status != StatusRolledBack {
		t.Fatalf("rollback status = %d record = %+v", status, rolled)
	}
	status, claims := serveJSON[ClaimsView](t, handler, http.MethodGet, "/admin/migration/claims", nil)
	if status != http.StatusOK || !claims.Paused {
		t.Fatalf("claims status = %d view = %+v", status, claims)
	}
	status, resumed := serveJSON[ClaimsView](t, handler, http.MethodPost, "/admin/migration/claims/resume",
		map[string]string{"reason": "rollback checked"})
	if status != http.StatusOK || resumed.Paused {
		t.Fatalf("resume status = %d view = %+v", status, resumed)
	}
	status, _ = serveJSON[ClaimsView](t, handler, http.MethodPost, "/admin/migration/claims/resume",
		map[string]string{"reason": "again"})
	if status != http.StatusConflict {
		t.Fatalf("resume while running = %d, want 409", status)
	}
}

func TestAdminCutoverFailure__AnswersTheChecksAndThePausedGate(t *testing.T) {
	surface := newTestSurface(t)
	surface.capabilities.trusted["omp"] = false
	surface.service.cfg.Capabilities = surface.capabilities
	handler := newTestAdmin(t, surface, true, true)
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	status, body := serveJSON[failureBody](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/cutover", CutoverOptions{})
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", status)
	}
	if !body.Draft.ClaimsPaused || body.Draft.Status != StatusFailed {
		t.Fatalf("draft = status %s paused %t", body.Draft.Status, body.Draft.ClaimsPaused)
	}
	found := false
	for _, verification := range body.Draft.Verifications {
		if verification.Check == "capability" && !verification.OK {
			found = true
		}
	}
	if !found {
		t.Fatalf("verifications = %+v, want the capability refusal", body.Draft.Verifications)
	}
}

func TestAdminCutover__RefusesAnotherInstanceWithA409(t *testing.T) {
	surface := newTestSurface(t)
	surface.service.cfg.Instances = func(context.Context) (int, error) { return 2, nil }
	handler := newTestAdmin(t, surface, true, true)
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	status, body := serveJSON[failureBody](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/cutover", CutoverOptions{})
	if status != http.StatusConflict {
		t.Fatalf("status = %d, want 409", status)
	}
	if body.Draft.ClaimsPaused {
		t.Fatal("the refused cutover paused dispatch")
	}
}

func TestAdminCutover__AcceptsAnEmptyBody(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())
	status, cut := serveJSON[Record](t, handler, http.MethodPost,
		"/admin/migration/imports/"+record.ID+"/cutover", nil)
	if status != http.StatusOK || cut.Status != StatusCutover {
		t.Fatalf("status = %d record = %+v", status, cut)
	}
}

// TestAdminImport__RefusesCrossClassFields drives the real JSON request: a
// key another class would read is not ignored for this class, it is an
// explicit unmapped refusal (V2-C27).
func TestAdminImport__RefusesCrossClassFields(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	raw := `{"items":[
		{"class":"carrier","image":"` + testCarrier + `","environment_id":"build-a"},
		{"class":"secret","server_id":"atlas","workspace_id":"ws-core","backend":"omp","secret_ref":"omp-config","version":"0.13.0"}
	]}`
	request := httptest.NewRequest(http.MethodPost, "/admin/migration/imports", strings.NewReader(raw))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d (%s), want 422", recorder.Code, recorder.Body.String())
	}
	var body failureBody
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode answer: %v", err)
	}
	if len(body.Draft.Items) != 0 {
		t.Fatalf("mapped items = %+v, want none", body.Draft.Items)
	}
	if len(body.Draft.Unmapped) != 2 {
		t.Fatalf("unmapped = %+v, want two refusals", body.Draft.Unmapped)
	}
	reasons := make([]string, 0, 2)
	for _, unmapped := range body.Draft.Unmapped {
		reasons = append(reasons, unmapped.Reason)
	}
	joined := strings.Join(reasons, "\n")
	for _, want := range []string{
		"unmapped field(s) for class carrier: environment_id",
		"unmapped field(s) for class secret: version",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("reasons %q do not mention %q", joined, want)
		}
	}
	for _, allowed := range []string{"image", "secret_ref", "server_id"} {
		if strings.Contains(joined, allowed) {
			t.Errorf("an allowed field %q was refused: %q", allowed, joined)
		}
	}
}

// TestAdminResume__DuringACutoverIsRefusedWith409 pins the handler mapping: a
// resume while a cutover is draining/verifying is a conflict, not a server
// failure, so the operator never sees 500 for a correctly refused interrupt.
func TestAdminResume__DuringACutoverIsRefusedWith409(t *testing.T) {
	surface := newTestSurface(t)
	handler := newTestAdmin(t, surface, true, true)
	gate := &gateInflight{value: 1, reached: make(chan struct{})}
	surface.service.cfg.Inflight = gate.next
	surface.service.cfg.DrainTimeout = 10 * time.Second
	surface.service.cfg.DrainPoll = 2 * time.Millisecond
	surface.service.cfg.DrainQuiet = time.Millisecond
	_, record := serveJSON[Record](t, handler, http.MethodPost, "/admin/migration/imports", validInventory())

	done := make(chan error, 1)
	go func() {
		_, err := surface.service.Cutover(context.Background(), record.ID, "ops", CutoverOptions{})
		done <- err
	}()
	select {
	case <-gate.reached:
	case <-time.After(2 * time.Second):
		t.Fatal("the cutover never paused and started draining")
	}

	status, body := serveJSON[map[string]string](t, handler, http.MethodPost,
		"/admin/migration/claims/resume", map[string]string{"reason": "operator retry"})
	if status != http.StatusConflict {
		t.Fatalf("resume during a cutover = %d (%+v), want 409", status, body)
	}
	if !strings.Contains(body["error"], "running") {
		t.Fatalf("resume refusal = %+v, want the running cutover named", body)
	}

	gate.set(0)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Cutover: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cutover did not finish")
	}
}
