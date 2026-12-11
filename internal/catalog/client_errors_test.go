package catalog_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// scriptedServer answers one fixed answer per path, so one adapter call can be
// given a malformed page without a live upstream.
type scriptedServer struct {
	answers map[string]struct {
		status int
		body   string
	}
	requests int
	lastBody map[string]string
}

func (s *scriptedServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests++
	if r.Body != nil && r.Method == http.MethodPut {
		s.lastBody = map[string]string{}
		_ = json.NewDecoder(r.Body).Decode(&s.lastBody)
	}
	answer, ok := s.answers[r.URL.Path]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if answer.status != 0 {
		w.WriteHeader(answer.status)
	}
	_, _ = w.Write([]byte(answer.body))
}

func newScriptedServer(t *testing.T, answers map[string]struct {
	status int
	body   string
}) (*scriptedServer, *httptest.Server, catalog.Source) {
	t.Helper()
	fixture := &scriptedServer{answers: answers}
	server := httptest.NewServer(fixture)
	t.Cleanup(server.Close)
	return fixture, server, catalog.Source{ID: "atlas", URL: server.URL, CredentialRef: "atlas"}
}

// TestHTTPUpstreamRefusesMalformedDirectoryAnswers keeps a truncated page and
// a row naming another workspace from becoming catalog rows.
func TestHTTPUpstream__RefusesMalformedDirectoryAnswers(t *testing.T) {
	upstream := catalog.NewHTTPUpstream(catalogtest.Credentials{})

	cases := []struct {
		name    string
		answers map[string]struct {
			status int
			body   string
		}
	}{
		{
			"truncated projects",
			map[string]struct {
				status int
				body   string
			}{"/api/projects": {200, `{"projects":[{"id":"p1"}],"total":2}`}},
		},
		{
			"project without id",
			map[string]struct {
				status int
				body   string
			}{
				"/api/projects": {200, `{"projects":[{"id":""}]}`},
				"/api/agents":   {200, `[]`},
				"/api/runtimes": {200, `[]`},
			},
		},
		{
			"agent without id",
			map[string]struct {
				status int
				body   string
			}{
				"/api/projects": {200, `{"projects":[]}`},
				"/api/agents":   {200, `[{"id":""}]`},
				"/api/runtimes": {200, `[]`},
			},
		},
		{
			"agent from another workspace",
			map[string]struct {
				status int
				body   string
			}{
				"/api/projects": {200, `{"projects":[]}`},
				"/api/agents":   {200, `[{"id":"a1","workspace_id":"ws-other"}]`},
				"/api/runtimes": {200, `[]`},
			},
		},
		{
			"runtime without id",
			map[string]struct {
				status int
				body   string
			}{
				"/api/projects": {200, `{"projects":[]}`},
				"/api/agents":   {200, `[]`},
				"/api/runtimes": {200, `[{"id":""}]`},
			},
		},
		{
			"runtime from another workspace",
			map[string]struct {
				status int
				body   string
			}{
				"/api/projects": {200, `{"projects":[]}`},
				"/api/agents":   {200, `[]`},
				"/api/runtimes": {200, `[{"id":"rt-1","workspace_id":"ws-other"}]`},
			},
		},
		{
			"workspace without id",
			map[string]struct {
				status int
				body   string
			}{"/api/daemon/workspaces": {200, `[{"id":""}]`}},
		},
	}
	for _, tc := range cases {
		_, server, src := newScriptedServer(t, tc.answers)
		var err error
		if tc.name == "workspace without id" {
			_, err = upstream.ListWorkspaces(context.Background(), src)
		} else {
			_, err = upstream.WorkspaceCatalog(context.Background(), src, "ws-core")
		}
		if err == nil {
			t.Fatalf("%s: the adapter accepted the malformed answer from %s", tc.name, server.URL)
		}
		var upstreamErr *catalog.UpstreamError
		if !strings.Contains(err.Error(), "invalid_answer") && !isInvalidAnswer(err, &upstreamErr) {
			t.Fatalf("%s: err = %v, want the invalid-answer class", tc.name, err)
		}
	}
}

func isInvalidAnswer(err error, target **catalog.UpstreamError) bool {
	typed, ok := err.(*catalog.UpstreamError)
	if !ok {
		return false
	}
	*target = typed
	return typed.Kind == catalog.UpstreamInvalid
}

// TestHTTPUpstreamReadsAValidDirectoryAnswer proves the happy path maps the
// workspace id and the optional bound flag.
func TestHTTPUpstream__ReadsAValidDirectoryAnswer(t *testing.T) {
	_, _, src := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{
		"/api/projects": {200, `{"projects":[{"id":"p1","title":"core"}],"total":1}`},
		"/api/agents":   {200, `[{"id":"a1","name":"dev","runtime_id":"rt-1"},{"id":"a2","runtime_id":"rt-2","runtime_bound":false}]`},
		"/api/runtimes": {200, `[{"id":"rt-1","name":"foreman","provider":"codex","status":"online"}]`},
	})
	upstream := catalog.NewHTTPUpstream(catalogtest.Credentials{})
	answer, err := upstream.WorkspaceCatalog(context.Background(), src, "ws-core")
	if err != nil {
		t.Fatalf("WorkspaceCatalog: %v", err)
	}
	if len(answer.Projects) != 1 || answer.Projects[0].ID != "p1" || answer.Projects[0].WorkspaceID != "ws-core" {
		t.Fatalf("projects = %+v", answer.Projects)
	}
	if len(answer.Agents) != 2 {
		t.Fatalf("agents = %+v", answer.Agents)
	}
	if !answer.Agents[0].RuntimeBound {
		t.Fatalf("agent with a runtime id and no bound field = %+v, want bound", answer.Agents[0])
	}
	if answer.Agents[1].RuntimeBound {
		t.Fatalf("agent with runtime_bound=false = %+v, want unbound", answer.Agents[1])
	}
	if len(answer.Runtimes) != 1 || answer.Runtimes[0].Provider != "codex" || answer.Runtimes[0].Status != "online" {
		t.Fatalf("runtimes = %+v", answer.Runtimes)
	}
}

// TestHTTPUpstream__ClassifiesRefusals maps the upstream's status answers onto
// the error classes the caller branches on.
func TestHTTPUpstream__ClassifiesRefusals(t *testing.T) {
	cases := []struct {
		status  int
		kind    catalog.UpstreamErrorKind
		checker func(error) bool
	}{
		{http.StatusUnauthorized, catalog.UpstreamUnauthorized, catalog.IsUnauthorized},
		{http.StatusForbidden, catalog.UpstreamUnauthorized, catalog.IsUnauthorized},
		{http.StatusNotFound, catalog.UpstreamNotFound, catalog.IsNotFound},
		{http.StatusConflict, catalog.UpstreamConflict, catalog.IsConflict},
		{http.StatusPreconditionFailed, catalog.UpstreamConflict, catalog.IsConflict},
		{http.StatusTooManyRequests, catalog.UpstreamTransient, catalog.IsTransient},
		{http.StatusInternalServerError, catalog.UpstreamTransient, catalog.IsTransient},
		{http.StatusUnprocessableEntity, catalog.UpstreamRejected, nil},
	}
	upstream := catalog.NewHTTPUpstream(catalogtest.Credentials{})
	for _, tc := range cases {
		_, _, src := newScriptedServer(t, map[string]struct {
			status int
			body   string
		}{"/api/daemon/workspaces": {tc.status, `{"error":"refused"}`}})
		_, err := upstream.ListWorkspaces(context.Background(), src)
		if err == nil {
			t.Fatalf("status %d answered success", tc.status)
		}
		typed, ok := err.(*catalog.UpstreamError)
		if !ok || typed.Status != tc.status || typed.Kind != tc.kind {
			t.Fatalf("status %d err = %#v, want %s", tc.status, err, tc.kind)
		}
		if tc.checker != nil && !tc.checker(err) {
			t.Fatalf("status %d failed its class checker: %v", tc.status, err)
		}
	}
}

// TestHTTPUpstreamReadsOneAgent covers the single-agent read: a 404 is an
// absent agent, a mismatched identity is refused, and a valid row is mapped.
func TestHTTPUpstream__ReadsOneAgent(t *testing.T) {
	upstream := catalog.NewHTTPUpstream(catalogtest.Credentials{})

	_, _, src := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/agents/a1": {http.StatusNotFound, `{"error":"gone"}`}})
	agent, found, err := upstream.ReadAgent(context.Background(), src, "ws-core", "a1")
	if err != nil || found || agent.ID != "" {
		t.Fatalf("not found = %+v/%v/%v, want an absent agent without error", agent, found, err)
	}

	for _, body := range []string{
		`{"id":"a2","workspace_id":"ws-core"}`,
		`{"id":"a1","workspace_id":"ws-other"}`,
	} {
		_, _, mismatched := newScriptedServer(t, map[string]struct {
			status int
			body   string
		}{"/api/agents/a1": {200, body}})
		if _, _, err := upstream.ReadAgent(context.Background(), mismatched, "ws-core", "a1"); err == nil {
			t.Fatalf("ReadAgent accepted %s", body)
		}
	}

	_, _, valid := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/agents/a1": {200, `{"id":"a1","workspace_id":"ws-core","name":"dev","runtime_id":"rt-1","runtime_bound":true}`}})
	agent, found, err = upstream.ReadAgent(context.Background(), valid, "ws-core", "a1")
	if err != nil || !found {
		t.Fatalf("ReadAgent = %+v/%v/%v", agent, found, err)
	}
	if agent.ID != "a1" || agent.WorkspaceID != "ws-core" || agent.RuntimeID != "rt-1" || !agent.RuntimeBound {
		t.Fatalf("agent = %+v", agent)
	}
}

// TestHTTPUpstreamWritesTheRuntimeAssociationOnly proves the write body names
// only the runtime and a refusal is the rejected class.
func TestHTTPUpstream__WritesTheRuntimeAssociationOnly(t *testing.T) {
	fixture, _, src := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/agents/a1": {200, `{}`}})
	upstream := catalog.NewHTTPUpstream(catalogtest.Credentials{})
	if err := upstream.SetAgentRuntime(context.Background(), src, "ws-core", "a1", "rt-old", "rt-new"); err != nil {
		t.Fatalf("SetAgentRuntime: %v", err)
	}
	if len(fixture.lastBody) != 1 || fixture.lastBody["runtime_id"] != "rt-new" {
		t.Fatalf("write body = %v, want only runtime_id", fixture.lastBody)
	}

	_, _, refused := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/agents/a1": {http.StatusUnprocessableEntity, `{"error":"runtime belongs to another workspace"}`}})
	if err := upstream.SetAgentRuntime(context.Background(), refused, "ws-core", "a1", "rt-old", "rt-new"); err == nil {
		t.Fatal("SetAgentRuntime answered success for a refusal")
	}
}

// TestHTTPUpstreamReportsUnreachableAndUnreadableInputs keeps transport,
// credential and decode failures in their classes.
func TestHTTPUpstream__ReportsUnreachableAndUnreadableInputs(t *testing.T) {
	unreachable := catalog.NewHTTPUpstream(catalogtest.Credentials{})
	server := httptest.NewServer(http.NotFoundHandler())
	src := catalog.Source{ID: "atlas", URL: server.URL, CredentialRef: "atlas"}
	server.Close()
	if _, err := unreachable.ListWorkspaces(context.Background(), src); !catalog.IsTransient(err) {
		t.Fatalf("transport failure = %v, want transient", err)
	}

	noCredential := catalog.NewHTTPUpstream(catalogtest.Credentials{Err: os.ErrNotExist})
	if _, err := noCredential.ListWorkspaces(context.Background(), src); !catalog.IsUnauthorized(err) {
		t.Fatalf("unreadable credential = %v, want unauthorized", err)
	}

	_, _, notJSON := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/daemon/workspaces": {200, `not json`}})
	if _, err := unreachable.ListWorkspaces(context.Background(), notJSON); err == nil {
		t.Fatal("the adapter decoded a non-JSON answer")
	}

	longBody := strings.Repeat("x", 400)
	_, _, long := newScriptedServer(t, map[string]struct {
		status int
		body   string
	}{"/api/daemon/workspaces": {http.StatusBadRequest, longBody}})
	_, err := unreachable.ListWorkspaces(context.Background(), long)
	if err == nil || !strings.Contains(err.Error(), "…") {
		t.Fatalf("long refusal = %v, want a clipped snippet", err)
	}
}

// TestFileCredentialsReadsBareReferences keeps a credential reference a bare
// file name and refuses an unreadable or empty file.
func TestFileCredentials__ReadsBareReferences(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "atlas"), []byte("  tok-atlas \n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	creds := catalog.FileCredentials{Dir: dir}
	token, err := creds.Token("atlas")
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if token != "tok-atlas" {
		t.Fatalf("token = %q, want the trimmed value", token)
	}
	if _, err := creds.Token("../atlas"); err == nil {
		t.Fatal("Token accepted a path-like reference")
	}
	if _, err := creds.Token("missing"); err == nil {
		t.Fatal("Token accepted a missing file")
	}
	if err := os.WriteFile(filepath.Join(dir, "empty"), []byte("  \n"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := creds.Token("empty"); err == nil {
		t.Fatal("Token accepted an empty credential")
	}
}
