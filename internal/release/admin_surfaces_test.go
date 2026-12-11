package release

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// TestNewAdminHandler__RequiresTheServiceAndResolvers keeps a half-wired
// surface from mounting routes it cannot answer.
func TestNewAdminHandler__RequiresTheServiceAndResolvers(t *testing.T) {
	if _, err := NewAdminHandler(AdminConfig{}); err == nil {
		t.Fatal("an admin surface without a service was accepted")
	}
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	if _, err := NewAdminHandler(AdminConfig{Service: service}); err == nil {
		t.Fatal("an admin surface without authorize/actor resolvers was accepted")
	}
	if _, err := NewAdminHandler(AdminConfig{
		Service:   service,
		Authorize: func(*http.Request) (bool, bool) { return true, true },
	}); err == nil {
		t.Fatal("an admin surface without an actor resolver was accepted")
	}
}

// TestReleaseAdminListAndGet__AnswerRegisteredDefinitions covers the two read
// surfaces and their not-found answer.
func TestReleaseAdminListAndGet__AnswerRegisteredDefinitions(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}],
		"auto_check":false,"auto_release":false
	}`)
	if register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}

	list := serveAdmin(handler, http.MethodGet, "/admin/cli", "")
	if list.Code != http.StatusOK {
		t.Fatalf("list = %d %s", list.Code, list.Body.String())
	}
	var views []DefinitionView
	if err := json.Unmarshal(list.Body.Bytes(), &views); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(views) != 1 || views[0].CLIID != "omp" || views[0].Kind != string(KindAgent) {
		t.Fatalf("list = %+v, want the registered definition", views)
	}

	get := serveAdmin(handler, http.MethodGet, "/admin/cli/omp", "")
	if get.Code != http.StatusOK {
		t.Fatalf("get = %d %s", get.Code, get.Body.String())
	}
	var view DefinitionView
	if err := json.Unmarshal(get.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode get: %v", err)
	}
	if view.CLIID != "omp" || view.ServerID != "atlas" || len(view.RequiredPlatforms) != 1 {
		t.Fatalf("get = %+v", view)
	}

	missing := serveAdmin(handler, http.MethodGet, "/admin/cli/missing", "")
	if missing.Code != http.StatusNotFound || !strings.Contains(missing.Body.String(), ErrNotFound.Error()) {
		t.Fatalf("missing = %d %s, want 404", missing.Code, missing.Body.String())
	}
}

// TestReleaseAdminSettings__UpdatesTheSwitchesAndExplainsBadInput covers the
// settings surface: an accepted change, an unknown definition, a period below
// the minimum and a body that is not the expected shape.
func TestReleaseAdminSettings__UpdatesTheSwitchesAndExplainsBadInput(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`)
	if register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}

	updated := serveAdmin(handler, http.MethodPatch, "/admin/cli/omp/settings",
		`{"auto_check":true,"check_period_s":60,"auto_release":true}`)
	if updated.Code != http.StatusOK {
		t.Fatalf("settings = %d %s", updated.Code, updated.Body.String())
	}
	var view DefinitionView
	if err := json.Unmarshal(updated.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode settings: %v", err)
	}
	if !view.AutoCheck || !view.AutoRelease || view.CheckPeriodSeconds != 60 || view.NextCheckAt == "" {
		t.Fatalf("settings view = %+v, want the switches applied", view)
	}

	unknown := serveAdmin(handler, http.MethodPatch, "/admin/cli/missing/settings", `{"auto_check":false}`)
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown settings = %d %s, want 404", unknown.Code, unknown.Body.String())
	}
	short := serveAdmin(handler, http.MethodPatch, "/admin/cli/omp/settings", `{"check_period_s":5}`)
	if short.Code != http.StatusBadRequest || !strings.Contains(short.Body.String(), "at least") {
		t.Fatalf("short period = %d %s, want 400", short.Code, short.Body.String())
	}
	malformed := serveAdmin(handler, http.MethodPatch, "/admin/cli/omp/settings", `{"auto_check":`)
	if malformed.Code != http.StatusBadRequest {
		t.Fatalf("malformed settings = %d %s, want 400", malformed.Code, malformed.Body.String())
	}
}

// TestReleaseAdminCheck__AnswersAReportAndUnknownDefinition covers the manual
// check route's two outcomes.
func TestReleaseAdminCheck__AnswersAReportAndUnknownDefinition(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	if register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`); register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}
	checked := serveAdmin(handler, http.MethodPost, "/admin/cli/omp/check", "")
	if checked.Code != http.StatusOK {
		t.Fatalf("check = %d %s", checked.Code, checked.Body.String())
	}
	var report CheckReport
	if err := json.Unmarshal(checked.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.CLIID != "omp" || report.Result != "no_source" {
		t.Fatalf("report = %+v, want the no-source answer", report)
	}
	missing := serveAdmin(handler, http.MethodPost, "/admin/cli/missing/check", "")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("unknown check = %d %s, want 404", missing.Code, missing.Body.String())
	}
}

// TestReleaseAdminRegister__RejectsMalformedAndInvalidBodies covers the write
// surface's refusal paths, including both optional booleans.
func TestReleaseAdminRegister__RejectsMalformedAndInvalidBodies(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	malformed := serveAdmin(handler, http.MethodPost, "/admin/cli", `{"cli_id":`)
	if malformed.Code != http.StatusBadRequest {
		t.Fatalf("malformed register = %d %s, want 400", malformed.Code, malformed.Body.String())
	}
	invalid := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"bogus","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`)
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid kind = %d %s, want 400", invalid.Code, invalid.Body.String())
	}
	created := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}],
		"auto_check":true,"auto_release":true,"check_period_s":120
	}`)
	if created.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", created.Code, created.Body.String())
	}
	var view DefinitionView
	if err := json.Unmarshal(created.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode register: %v", err)
	}
	if !view.AutoCheck || !view.AutoRelease || view.CheckPeriodSeconds != 120 {
		t.Fatalf("view = %+v, want both switches and the declared period", view)
	}
	duplicate := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`)
	if duplicate.Code != http.StatusBadRequest {
		t.Fatalf("duplicate register = %d %s, want 400", duplicate.Code, duplicate.Body.String())
	}
}

// TestReleaseAdminVersion__RejectsBadBodiesAndUnknownDefinitions covers the
// candidate route's refused requests.
func TestReleaseAdminVersion__RejectsBadBodiesAndUnknownDefinitions(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	if register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`); register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}
	malformed := serveAdmin(handler, http.MethodPost, "/admin/cli/omp/versions", `[`)
	if malformed.Code != http.StatusBadRequest {
		t.Fatalf("malformed version = %d %s, want 400", malformed.Code, malformed.Body.String())
	}
	unknown := serveAdmin(handler, http.MethodPost, "/admin/cli/missing/versions", `{
		"version":"1.0.0","artifacts":[
			{"platform":{"os":"linux","arch":"amd64"},"url":"https://mirror.test/a","sha256":"`+strings.Repeat("a", 64)+`"}
		]}`)
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown version = %d %s, want 404", unknown.Code, unknown.Body.String())
	}
	invalid := serveAdmin(handler, http.MethodPost, "/admin/cli/omp/versions", `{
		"version":"1.0.0","artifacts":[
			{"platform":{"os":"linux","arch":"amd64"},"url":"https://mirror.test/a","sha256":"nope"}
		]}`)
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid artifact = %d %s, want 400", invalid.Code, invalid.Body.String())
	}
}

// TestReleaseAdminPublish__MapsUnknownTargetsAndStoreFailures covers the
// publish route's refused requests and the internal-error branch.
func TestReleaseAdminPublish__MapsUnknownTargetsAndStoreFailures(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	if register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`); register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}
	malformed := serveAdmin(handler, http.MethodPost, "/admin/cli/omp/release", `{"version":`)
	if malformed.Code != http.StatusBadRequest {
		t.Fatalf("malformed release = %d %s, want 400", malformed.Code, malformed.Body.String())
	}
	unknownCLI := serveAdmin(handler, http.MethodPost, "/admin/cli/missing/release", `{"version":"1.0.0"}`)
	if unknownCLI.Code != http.StatusNotFound {
		t.Fatalf("unknown release cli = %d %s, want 404", unknownCLI.Code, unknownCLI.Body.String())
	}
	unknownVersion := serveAdmin(handler, http.MethodPost, "/admin/cli/omp/release", `{"version":"9.9.9"}`)
	if unknownVersion.Code != http.StatusNotFound || !strings.Contains(unknownVersion.Body.String(), ErrVersionNotFound.Error()) {
		t.Fatalf("unknown version = %d %s, want 404", unknownVersion.Code, unknownVersion.Body.String())
	}

	store := &erroringStore{Store: NewMemoryStore(), getErrOnCall: 1, getErr: errStoreUnavailable}
	failing := testAdmin(t, newServiceWithStore(t, store, &fakeFetcher{}, syncedDirectory()), true, true)
	broken := serveAdmin(failing, http.MethodPost, "/admin/cli/omp/release", `{"version":"1.0.0"}`)
	if broken.Code != http.StatusInternalServerError {
		t.Fatalf("store failure = %d %s, want 500", broken.Code, broken.Body.String())
	}
}

// TestReleaseAdminImpact__MapsUnknownAndStaleRequests covers the preview
// route's refusals.
func TestReleaseAdminImpact__MapsUnknownAndStaleRequests(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	if register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`); register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}
	missing := serveAdmin(handler, http.MethodGet, "/admin/cli/missing/impact", "")
	if missing.Code != http.StatusNotFound {
		t.Fatalf("unknown impact = %d %s, want 404", missing.Code, missing.Body.String())
	}
	stale := serveAdmin(handler, http.MethodGet, "/admin/cli/omp/impact?generation=99", "")
	if stale.Code != http.StatusConflict {
		t.Fatalf("stale impact = %d %s, want 409", stale.Code, stale.Body.String())
	}
	ok := serveAdmin(handler, http.MethodGet, "/admin/cli/omp/impact?version=1.0.0", "")
	if ok.Code != http.StatusOK {
		t.Fatalf("impact = %d %s, want 200", ok.Code, ok.Body.String())
	}
	var view ImpactView
	if err := json.Unmarshal(ok.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode impact: %v", err)
	}
	if !view.Known || view.CLIID != "omp" {
		t.Fatalf("impact = %+v", view)
	}
}

// TestReleaseAdminAudit__AnswersEveryRow covers the empty audit answer and the
// recorded action.
func TestReleaseAdminAudit__AnswersEveryRow(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	handler := testAdmin(t, service, true, true)
	empty := serveAdmin(handler, http.MethodGet, "/admin/cli-audit", "")
	if empty.Code != http.StatusOK || strings.TrimSpace(empty.Body.String()) != "[]" {
		t.Fatalf("empty audit = %d %q, want an empty array", empty.Code, empty.Body.String())
	}
	if register := serveAdmin(handler, http.MethodPost, "/admin/cli", `{
		"cli_id":"omp","kind":"agent","adapter":"omp","server_id":"atlas",
		"required_platforms":[{"os":"linux","arch":"amd64"}]
	}`); register.Code != http.StatusCreated {
		t.Fatalf("register = %d %s", register.Code, register.Body.String())
	}
	rec := serveAdmin(handler, http.MethodGet, "/admin/cli-audit", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("audit = %d %s", rec.Code, rec.Body.String())
	}
	var entries []AuditEntry
	if err := json.Unmarshal(rec.Body.Bytes(), &entries); err != nil {
		t.Fatalf("decode audit: %v", err)
	}
	if len(entries) != 1 || entries[0].Action != AuditRegisterDefinition || entries[0].CLIID != "omp" {
		t.Fatalf("audit = %+v, want the registration row", entries)
	}
}
