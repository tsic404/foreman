package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/daemonauth"
	"github.com/tsic404/foreman/internal/dispatch"
	"github.com/tsic404/foreman/internal/registry"
)

type captured struct {
	Method string
	Path   string
	Header http.Header
	Body   []byte
}

type fakeUpstream struct {
	mu                   sync.Mutex
	calls                []captured
	handler              func(w http.ResponseWriter, r *http.Request)
	failPath             string
	failStatus           int
	heartbeatPending     string
	heartbeatUpdate      string
	heartbeatLocalSkills string
}

func (f *fakeUpstream) setFailure(path string, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failPath, f.failStatus = path, status
}

func (f *fakeUpstream) setHeartbeatPending(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeatPending = id
}

// setHeartbeatUpdate makes the next heartbeat answer carry a CLI update the
// way the server pops one: only the first caller sees it.
func (f *fakeUpstream) setHeartbeatUpdate(payload string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeatUpdate = payload
}

func (f *fakeUpstream) takeHeartbeatUpdate() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.heartbeatUpdate
	f.heartbeatUpdate = ""
	return out
}

// setHeartbeatLocalSkills makes the next heartbeat answer carry a local-skill
// inventory request the way the server pops one: only the first caller sees it.
func (f *fakeUpstream) setHeartbeatLocalSkills(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeatLocalSkills = id
}

func (f *fakeUpstream) takeHeartbeatLocalSkills() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.heartbeatLocalSkills
	f.heartbeatLocalSkills = ""
	return out
}

func (f *fakeUpstream) pendingHeartbeat() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.heartbeatPending
}

func (f *fakeUpstream) callsWithPath(path string) []captured {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]captured, 0, len(f.calls))
	for _, call := range f.calls {
		if call.Path == path {
			out = append(out, call)
		}
	}
	return out
}

func (f *fakeUpstream) failureFor(path string) (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPath == path && f.failStatus != 0 {
		return f.failStatus, true
	}
	return 0, false
}

func (f *fakeUpstream) record(r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	f.mu.Lock()
	f.calls = append(f.calls, captured{
		Method: r.Method, Path: r.URL.Path, Header: r.Header.Clone(), Body: body,
	})
	f.mu.Unlock()
}

func (f *fakeUpstream) last(t *testing.T) captured {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		t.Fatal("upstream received no request")
	}
	return f.calls[len(f.calls)-1]
}

func (f *fakeUpstream) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type nopLease struct{}

func (nopLease) PrepareLease(context.Context, string, string, string) (bool, error) {
	return true, nil
}

func (nopLease) FailTask(context.Context, string, string, string) error { return nil }

func (nopLease) ConfirmCleanup(context.Context, string, string) error { return nil }

// recordingLease is nopLease plus the upstream verdicts the dispatcher owes.
type recordingLease struct {
	mu        sync.Mutex
	failed    []string
	confirmed []string
}

func (l *recordingLease) PrepareLease(context.Context, string, string, string) (bool, error) {
	return true, nil
}

func (l *recordingLease) FailTask(_ context.Context, _, taskID, _ string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failed = append(l.failed, taskID)
	return nil
}

func (l *recordingLease) ConfirmCleanup(_ context.Context, _, taskID string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.confirmed = append(l.confirmed, taskID)
	return nil
}

func (l *recordingLease) confirmedTasks() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.confirmed...)
}

func (l *recordingLease) failedTasks() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.failed...)
}

type gatewayRig struct {
	server   *Server
	reg      *registry.Registry
	disp     *dispatch.Dispatcher
	lease    *recordingLease
	upstream *fakeUpstream
	http     *httptest.Server
}

func newGatewayRig(t *testing.T) *gatewayRig {
	t.Helper()
	fake := &fakeUpstream{}
	fake.handler = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/daemon/register" {
			var req struct {
				WorkspaceID string `json:"workspace_id"`
			}
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &req)
			id, name := "rt-1", "node-a"
			if req.WorkspaceID == "ws-2" {
				id, name = "rt-2", "node-b"
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"runtimes":[{"id":%q,"name":%q,"provider":"omp","status":"online","profile_id":null}],"repos":[],"repos_version":""}`, id, name)
			return
		}
		if r.URL.Path == "/api/daemon/heartbeat" {
			w.Header().Set("Content-Type", "application/json")
			if pending := fake.pendingHeartbeat(); pending != "" {
				_, _ = fmt.Fprintf(w, `{"status":"ok","pending_model_list":{"id":%q}}`, pending)
				return
			}
			if update := fake.takeHeartbeatUpdate(); update != "" {
				_, _ = fmt.Fprintf(w, `{"status":"ok","pending_update":%s}`, update)
				return
			}
			if id := fake.takeHeartbeatLocalSkills(); id != "" {
				_, _ = fmt.Fprintf(w, `{"status":"ok","pending_local_skills":{"id":%q}}`, id)
				return
			}
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fake.record(r)
		if status, fail := fake.failureFor(r.URL.Path); fail {
			w.WriteHeader(status)
			return
		}
		fake.handler(w, r)
	}))
	t.Cleanup(up.Close)

	creds, err := daemonauth.Load(func(key string) string {
		switch key {
		case daemonauth.EnvDaemonTokens:
			return "worker-a=daemon-token,worker-b=daemon-token-b,worker-m=daemon-token-m"
		case daemonauth.EnvDaemonTokenWorkspaces:
			return "worker-a=ws-1,worker-b=ws-1,worker-m=ws-1|ws-2"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("daemonauth.Load: %v", err)
	}
	reg := registry.New()
	lease := &recordingLease{}
	disp := dispatch.New(dispatch.Config{}, reg, lease, nil)
	client := NewUpstream(up.URL, "test")
	server := New(Options{
		Credentials: creds,
		Upstream:    client,
		Identities: map[string]Identity{
			"ws-1": {WorkspaceID: "ws-1", Token: "upstream-token", DaemonID: "foreman-ws-1"},
			"ws-2": {WorkspaceID: "ws-2", Token: "upstream-token-2", DaemonID: "foreman-ws-2"},
		},
		WorkspaceNames: map[string]string{
			"ws-1": "coding",
			"ws-2": "uniontech",
		},
		DeviceName: "foreman",
		Registry:   reg,
		Dispatcher: disp,
	})
	return &gatewayRig{server: server, reg: reg, disp: disp, lease: lease, upstream: fake, http: up}
}

func (g *gatewayRig) do(t *testing.T, method, path, token string, header http.Header, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader = http.NoBody
	if body != "" {
		reader = bytes.NewReader([]byte(body))
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, vv := range header {
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	rec := httptest.NewRecorder()
	g.server.ServeHTTP(rec, req)
	return rec
}

func registerBody() string {
	return `{"workspace_id":"ws-1","daemon_id":"node-a","legacy_daemon_ids":["old-a"],` +
		`"device_name":"host-a","cli_version":"1.2.3",` +
		`"runtimes":[{"name":"omp (host-a)","type":"omp","version":"1.0.0","status":"online","profile_id":""}],` +
		`"failed_profiles":[]}`
}

func TestRegisterIsForwardedWithForemanIdentity(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{
		"Content-Type":          {"application/json"},
		"X-Daemon-Id":           {"node-a"},
		"X-Client-Capabilities": {"skill-bundles-v1,new-cap-v1"},
	}
	rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody())
	if rec.Code != http.StatusOK {
		t.Fatalf("register status = %d, body %s", rec.Code, rec.Body.String())
	}
	got := g.upstream.last(t)
	if got.Header.Get("Authorization") != "Bearer upstream-token" {
		t.Fatalf("upstream Authorization = %q", got.Header.Get("Authorization"))
	}
	if got.Header.Get("X-Daemon-Id") != "foreman-ws-1" {
		t.Fatalf("upstream X-Daemon-Id = %q", got.Header.Get("X-Daemon-Id"))
	}
	var body map[string]any
	if err := json.Unmarshal(got.Body, &body); err != nil {
		t.Fatalf("upstream body: %v", err)
	}
	if body["daemon_id"] != "foreman-ws-1" {
		t.Fatalf("upstream daemon_id = %v, want foreman-ws-1", body["daemon_id"])
	}
	legacy, _ := body["legacy_daemon_ids"].([]any)
	if len(legacy) != 1 || legacy[0] != "old-a" {
		t.Fatalf("upstream legacy_daemon_ids = %v, want the daemon's own [old-a]", legacy)
	}
	if body["workspace_id"] != "ws-1" {
		t.Fatalf("workspace_id must pass verbatim, got %v", body["workspace_id"])
	}
	if body["device_name"] != "foreman" {
		t.Fatalf("device_name = %v, want the base Foreman device", body["device_name"])
	}
	upstreamRuntimes, _ := body["runtimes"].([]any)
	if len(upstreamRuntimes) != 1 {
		t.Fatalf("upstream runtimes = %v", body["runtimes"])
	}
	runtime, _ := upstreamRuntimes[0].(map[string]any)
	if runtime["name"] != "omp (foreman)" {
		t.Fatalf("upstream runtime name = %v, want the base device in the display name", runtime["name"])
	}

	daemon, ok := g.reg.Daemon(daemonKey("worker-a", "ws-1"))
	if !ok || !daemon.Online || daemon.DeclaredID != "node-a" || daemon.DeviceName != "host-a" {
		t.Fatalf("daemon row = %+v", daemon)
	}
	if len(daemon.Runtimes) != 1 || daemon.Runtimes[0] != "rt-1" {
		t.Fatalf("daemon runtimes = %v, want [rt-1]", daemon.Runtimes)
	}
	maxTasks, runtimes := g.disp.ClaimPlan("ws-1")
	if maxTasks != 1 || len(runtimes) != 1 || runtimes[0] != "rt-1" {
		t.Fatalf("ClaimPlan = %d %v, want 1 [rt-1]", maxTasks, runtimes)
	}
}

func TestClaimIsLocalAndReportsAreForwardedVerbatim(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	payload := []byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"issue-1","agent_id":"agent-1","runtime_id":"rt-1"}`)
	if err := g.disp.OnClaim(context.Background(), "ws-1", payload); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	before := g.upstream.count()

	claim := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`)
	if claim.Code != http.StatusOK {
		t.Fatalf("claim status = %d, body %s", claim.Code, claim.Body.String())
	}
	if g.upstream.count() != before {
		t.Fatal("claim must not be forwarded")
	}
	var answer struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(claim.Body.Bytes(), &answer); err != nil {
		t.Fatalf("claim answer: %v", err)
	}
	if len(answer.Tasks) != 1 || answer.Tasks[0].ID != "t1" {
		t.Fatalf("claim tasks = %+v", answer.Tasks)
	}

	start := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`)
	if start.Code != http.StatusOK {
		t.Fatalf("start status = %d", start.Code)
	}
	if e, _ := g.reg.Get("t1"); e.State != registry.StateRunning {
		t.Fatalf("task state = %s, want running", e.State)
	}

	completeBody := `{"session_id":"s-1","output":"done"}`
	complete := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/complete", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, completeBody)
	if complete.Code != http.StatusOK {
		t.Fatalf("complete status = %d", complete.Code)
	}
	got := g.upstream.last(t)
	if got.Path != "/api/daemon/tasks/t1/complete" {
		t.Fatalf("upstream path = %q", got.Path)
	}
	if string(got.Body) != completeBody {
		t.Fatalf("upstream body = %q, want verbatim %q", got.Body, completeBody)
	}
	if _, ok := g.reg.Get("t1"); ok {
		t.Fatal("complete must release the task")
	}
	if !g.reg.IsDone("ws-1", "t1") {
		t.Fatal("complete must settle the task")
	}
}

func TestWorkspaceListIsLocalAndScoped(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodGet, "/api/daemon/workspaces", "daemon-token", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("workspaces status = %d", rec.Code)
	}
	var list []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("workspaces body: %v", err)
	}
	if len(list) != 1 || list[0].ID != "ws-1" {
		t.Fatalf("workspaces = %+v, want the credential's ws-1 only", list)
	}
	if g.upstream.count() != 0 {
		t.Fatal("workspace discovery must not reach the upstream")
	}
}

func TestTokenRenewIsForwardedUnderForemanCredential(t *testing.T) {
	g := newGatewayRig(t)
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/tokens/current/renew", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("renew status = %d", rec.Code)
	}
	if g.upstream.count() != before+1 {
		t.Fatal("token renew must be forwarded")
	}
	got := g.upstream.last(t)
	if got.Path != "/api/tokens/current/renew" {
		t.Fatalf("upstream path = %q", got.Path)
	}
	if got.Header.Get("Authorization") != "Bearer upstream-token" {
		t.Fatalf("upstream Authorization = %q", got.Header.Get("Authorization"))
	}
}

func TestMissingDaemonHeaderIsNotInvented(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-9","supports_batch_import":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("heartbeat status = %d", rec.Code)
	}
	got := g.upstream.last(t)
	if got.Header.Get("X-Daemon-Id") != "" {
		t.Fatalf("X-Daemon-Id = %q, want absent", got.Header.Get("X-Daemon-Id"))
	}
	if d, _ := g.reg.Daemon(daemonKey("worker-a", "ws-1")); len(d.Runtimes) != 1 || d.Runtimes[0] != "rt-9" {
		t.Fatalf("heartbeat runtime not learned: %v", d.Runtimes)
	}
}

func TestMissingCredentialIsRejectedLocally(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodGet, "/api/daemon/workspaces", "", nil, "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if g.upstream.count() != 0 {
		t.Fatal("a request without a credential must not reach the upstream")
	}
}

func TestTaskScopedTokenIsForwardedVerbatim(t *testing.T) {
	g := newGatewayRig(t)
	body := `{"daemon_id":"agent-owned","issue_id":"i-1"}`
	rec := g.do(t, http.MethodPost, "/api/issues/i-1/comments", "mat_abcdef123456",
		http.Header{"Content-Type": {"application/json"}}, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	got := g.upstream.last(t)
	if got.Header.Get("Authorization") != "Bearer mat_abcdef123456" {
		t.Fatalf("upstream Authorization = %q, want the task token verbatim", got.Header.Get("Authorization"))
	}
	if string(got.Body) != body {
		t.Fatalf("upstream body = %q, want verbatim %q", got.Body, body)
	}
}

func TestTaskScopedTokenBypassesLocalAnswers(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodGet, "/api/daemon/workspaces", "mat_abcdef123456", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	got := g.upstream.last(t)
	if got.Path != "/api/daemon/workspaces" {
		t.Fatalf("upstream path = %q, want the forwarded request", got.Path)
	}
	if string(rec.Body.Bytes()) == `[{"id":"ws-1","name":""}]` {
		t.Fatal("a task token must not receive the local workspace answer")
	}
}

func TestDeregisterMarksDaemonOffline(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/deregister", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_ids":["rt-1"]}`); rec.Code != http.StatusOK {
		t.Fatalf("deregister status = %d", rec.Code)
	}
	if d, _ := g.reg.Daemon(daemonKey("worker-a", "ws-1")); d.Online {
		t.Fatalf("daemon = %+v, want offline", d)
	}
}

func TestDeregisterOfOneRuntimeKeepsTheDaemon(t *testing.T) {
	g := newGatewayRig(t)
	g.reg.PutDaemon(registry.Daemon{
		ID: daemonKey("worker-a", "ws-1"), DeclaredID: "node-a", WorkspaceID: "ws-1",
		Runtimes: []string{"rt-1", "rt-2"},
	})
	rec := g.do(t, http.MethodPost, "/api/daemon/deregister", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_ids":["rt-1"]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("deregister status = %d", rec.Code)
	}
	d, ok := g.reg.Daemon(daemonKey("worker-a", "ws-1"))
	if !ok || !d.Online {
		t.Fatalf("daemon = %+v, want online with one runtime left", d)
	}
	if len(d.Runtimes) != 1 || d.Runtimes[0] != "rt-2" {
		t.Fatalf("runtimes = %v, want [rt-2]", d.Runtimes)
	}
}

func TestBatchClaimAliasIsLocal(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-1",
		[]byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/daemon/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if g.upstream.count() != before {
		t.Fatal("the claim alias must not be forwarded")
	}
}

func TestClaimOfAnUnknownRuntimeDoesNotBindItToTheFirstWorkspace(t *testing.T) {
	g := newGatewayRig(t)
	// worker-m serves two workspaces, so an unknown runtime has no obvious
	// home and must not be guessed.
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}},
		`{"daemon_id":"node-m","runtime_ids":["rt-unknown"],"max_tasks":1}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("claim status = %d, want 404 for a runtime no workspace serves", rec.Code)
	}
	if got := g.upstream.count(); got != 0 {
		t.Fatalf("unknown-runtime claim reached upstream (%d calls)", got)
	}
	if daemons := g.reg.DaemonsInWorkspace("ws-1"); len(daemons) != 0 {
		t.Fatalf("unknown runtime was bound to ws-1: %+v", daemons)
	}
	if ws, ok := g.reg.RuntimeWorkspace("rt-unknown"); ok {
		t.Fatalf("unknown runtime resolved to workspace %q", ws)
	}
}

func TestLegacyRuntimeClaimAnswersTaskShape(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-1",
		[]byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if g.upstream.count() != before {
		t.Fatal("the per-runtime claim must not be forwarded")
	}
	var answer struct {
		Task *struct {
			ID string `json:"id"`
		} `json:"task"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil {
		t.Fatalf("claim answer: %v", err)
	}
	if answer.Task == nil || answer.Task.ID != "t1" {
		t.Fatalf("claim task = %+v", answer.Task)
	}
}

// A daemon that restarts faster than the heartbeat timeout re-registers, so
// nothing expires its row. It announces the restart with recover-orphans, and
// that is the only moment Foreman can settle the run it left behind.
func TestRestartedDaemonSettlesItsOwnStrandedTask(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-1",
		[]byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`); rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d", rec.Code)
	}
	before := g.upstream.count()

	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/recover-orphans", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("recover-orphans status = %d", rec.Code)
	}
	if _, ok := g.reg.Get("t1"); ok {
		t.Fatal("the restarted daemon's stranded task is still held")
	}
	if failed := g.lease.failedTasks(); len(failed) != 1 || failed[0] != "t1" {
		t.Fatalf("fail reports = %v, want [t1]", failed)
	}
	// The daemon that would confirm the cleanup is gone; the debt must be
	// cleared here or the agent's next start claim answers 409 forever.
	if confirmed := g.lease.confirmedTasks(); len(confirmed) != 1 || confirmed[0] != "t1" {
		t.Fatalf("cleanup confirmations = %v, want [t1]", confirmed)
	}
	if got := g.upstream.count(); got != before {
		t.Fatalf("recover-orphans reached upstream (%d extra calls)", got-before)
	}
}

// The runtime row is shared, so one daemon's restart must not touch the work
// another daemon is running on the same runtime.
func TestRestartedDaemonLeavesSiblingWorkAlone(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-b"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token-b", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-1",
		[]byte(`{"id":"t9","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	// worker-a holds the run; worker-b is the daemon that restarts.
	g.reg.PutDaemon(registry.Daemon{
		ID: daemonKey("worker-a", "ws-1"), WorkspaceID: "ws-1", Runtimes: []string{"rt-1"},
	})
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`); rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t9/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d", rec.Code)
	}

	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/recover-orphans", "daemon-token-b",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("recover-orphans status = %d", rec.Code)
	}
	e, ok := g.reg.Get("t9")
	if !ok || e.State != registry.StateRunning {
		t.Fatalf("sibling task = %+v, want still running", e)
	}
}

// The answer daemons read for their own restart must count what was released,
// and a repeat announcement has nothing left to release.
func TestRecoverOrphansCountsReleasesAndIsIdempotent(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-1",
		[]byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`); rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d", rec.Code)
	}

	first := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/recover-orphans", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if first.Code != http.StatusOK {
		t.Fatalf("recover-orphans status = %d", first.Code)
	}
	var answer struct {
		Orphaned int `json:"orphaned"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &answer); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if answer.Orphaned != 1 {
		t.Fatalf("orphaned = %d, want 1", answer.Orphaned)
	}

	again := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/recover-orphans", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if err := json.Unmarshal(again.Body.Bytes(), &answer); err != nil {
		t.Fatalf("second answer: %v", err)
	}
	if answer.Orphaned != 0 {
		t.Fatalf("second announcement reported %d orphans, want 0", answer.Orphaned)
	}
	if failed := g.lease.failedTasks(); len(failed) != 1 {
		t.Fatalf("fail reports = %v, want exactly one", failed)
	}

	// A runtime this Foreman does not know has nothing of the caller's to
	// release, and must not be answered with a fabricated count.
	unknown := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-nope/recover-orphans", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if unknown.Code != http.StatusOK {
		t.Fatalf("unknown-runtime status = %d", unknown.Code)
	}
	if err := json.Unmarshal(unknown.Body.Bytes(), &answer); err != nil {
		t.Fatalf("unknown-runtime answer: %v", err)
	}
	if answer.Orphaned != 0 {
		t.Fatalf("unknown runtime orphaned = %d, want 0", answer.Orphaned)
	}
}

// A claim may name an id Foreman has never seen. Recording it from the claim
// would make a typo resolve to the claim's workspace forever; only a
// registration may establish that mapping.
// The register body carries the daemon identity Foreman rewrites. A body past
// the inspection window cannot be rewritten, so it must be refused rather than
// forwarded with the caller's own daemon_id.
// A task-addressed report filed under a workspace the credential cannot serve
// must not reach the task: the path is checked before the report moves state.
func TestReportFromAnUnauthorisedWorkspaceIsRefused(t *testing.T) {
	g := newGatewayRig(t)
	if err := g.reg.PutClaim(registry.TaskEntry{
		TaskID: "t-1", WorkspaceID: "ws-2", AgentID: "a-1", RuntimeID: "rt-2",
	}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	// worker-a is bound to ws-1 only; the task lives in ws-2.
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t-1/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	e, _ := g.reg.Get("t-1")
	if e.State != registry.StatePending || e.DaemonID != "" {
		t.Fatalf("entry = %+v, the refused report must not move it", e)
	}
}

// A heartbeat naming a runtime another workspace owns must answer 404, the
// only shape the pinned daemon re-registers from; 403 leaves it beating a row
// it can never reclaim.
func TestHeartbeatForAForeignRuntimeAnswersRuntimeNotFound(t *testing.T) {
	g := newGatewayRig(t)
	// ws-2 holds rt-2; the credential below is bound to ws-1 only.
	g.reg.PutDaemon(registry.Daemon{ID: "other@ws-2", WorkspaceID: "ws-2", Runtimes: []string{"rt-2"}, Online: true})
	rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-b",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-2"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("heartbeat status = %d, want 404", rec.Code)
	}
	if got := rec.Body.String(); !strings.Contains(got, "runtime not found") {
		t.Fatalf("heartbeat body = %q, want the runtime-gone shape", got)
	}
}

// A claim body past the inspection limit is a size fault, not a syntax one.
func TestOversizedClaimBodyIsRefusedWith413(t *testing.T) {
	g := newGatewayRig(t)
	pad := strings.Repeat("x", 1<<20)
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"max_tasks":1,"pad":"`+pad+`"}`)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("claim status = %d, want 413", rec.Code)
	}
}

// The WebSocket-only hint must not reach the union Foreman presents on its
// own HTTP claim: the pinned daemon sends it only on the WS handshake.
func TestWebSocketOnlyCapabilityDoesNotLeakIntoTheClaim(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token",
		http.Header{
			"Content-Type":          {"application/json"},
			"X-Client-Capabilities": {"claim-poll-hints-v1,skill-bundles-v1"},
		},
		`{"daemon_id":"node-a","runtime_ids":["rt-1"],"max_tasks":1}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	got := g.reg.CapabilitiesInWorkspace("ws-1")
	if strings.Contains(strings.Join(got, ","), "claim-poll-hints-v1") {
		t.Fatalf("capabilities = %v, the WS-only hint must be dropped", got)
	}
	if !strings.Contains(strings.Join(got, ","), "skill-bundles-v1") {
		t.Fatalf("capabilities = %v, the HTTP capability must be kept", got)
	}
}

func TestOversizedRegisterBodyIsRefused(t *testing.T) {
	g := newGatewayRig(t)
	huge := strings.Repeat("x", maxInspectBody+1)
	body := `{"workspace_id":"ws-1","daemon_id":"node-a","pad":"` + huge + `"}`
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}, body)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("register status = %d, want 413", rec.Code)
	}
	if got := g.upstream.count(); got != before {
		t.Fatalf("oversized register reached upstream (%d calls)", got-before)
	}
}

func TestClaimDoesNotAdoptAnUnknownRuntime(t *testing.T) {
	g := newGatewayRig(t)
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-m"}}, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}},
		`{"daemon_id":"node-m","runtime_ids":["rt-1","rt-typo"],"max_tasks":1}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d", rec.Code)
	}
	if ws, ok := g.reg.RuntimeWorkspace("rt-typo"); ok {
		t.Fatalf("rt-typo resolved to %q after a claim", ws)
	}
	if ws, _ := g.reg.RuntimeWorkspace("rt-1"); ws != "ws-1" {
		t.Fatalf("rt-1 resolved to %q, want ws-1", ws)
	}
}

func TestClaimServesAQueueFiledUnderAnotherWorkspaceId(t *testing.T) {
	g := newGatewayRig(t)
	// worker-m serves two workspaces. Registering under one creates the
	// runtime row the claim resolves to.
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-m"}}, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	// The queue, however, holds the task under the other id.
	if err := g.disp.OnClaim(context.Background(), "ws-2",
		[]byte(`{"id":"t1","workspace_id":"ws-2","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}},
		`{"daemon_id":"node-m","runtime_ids":["rt-1"],"max_tasks":1}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status = %d, body %s", rec.Code, rec.Body.String())
	}
	var answer struct {
		Tasks []struct {
			ID string `json:"id"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil {
		t.Fatalf("claim answer: %v", err)
	}
	if len(answer.Tasks) != 1 || answer.Tasks[0].ID != "t1" {
		t.Fatalf("claim tasks = %+v, want t1 from the alias workspace", answer.Tasks)
	}
}

func TestModelListResultIsObserved(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	body := `{"status":"completed","models":[{"id":"kimi","label":"Kimi","provider":"omp"}],"fallback":false}`
	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/models/req-1/result",
		"daemon-token", http.Header{"Content-Type": {"application/json"}}, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("model result status = %d", rec.Code)
	}
	if got := g.upstream.last(t); got.Path != "/api/daemon/runtimes/rt-1/models/req-1/result" {
		t.Fatalf("upstream path = %q", got.Path)
	}
	d, _ := g.reg.Daemon(daemonKey("worker-a", "ws-1"))
	models := d.Models["rt-1"]
	if len(models) != 1 || models[0].ID != "kimi" || !models[0].Authoritative {
		t.Fatalf("models = %+v, want authoritative kimi", models)
	}
	if supported, known := g.reg.DaemonSupportsModel(daemonKey("worker-a", "ws-1"), "rt-1", "kimi"); !supported || !known {
		t.Fatalf("supports kimi = %v/%v", supported, known)
	}
}

func TestLegacyWorkspaceListIsLocalForDaemonCredential(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodGet, "/api/workspaces", "daemon-token", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var list []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("body: %v", err)
	}
	if len(list) != 1 || list[0].ID != "ws-1" {
		t.Fatalf("workspaces = %+v, want the credential's ws-1", list)
	}
	if g.upstream.count() != 0 {
		t.Fatal("the legacy workspace list must not reach the upstream")
	}
}

func TestRecoverOrphansIsLocal(t *testing.T) {
	g := newGatewayRig(t)
	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/recover-orphans",
		"daemon-token", http.Header{"Content-Type": {"application/json"}}, `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	var answer struct {
		Orphaned int `json:"orphaned"`
		Retried  int `json:"retried"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil {
		t.Fatalf("body: %v", err)
	}
	if answer.Orphaned != 0 || answer.Retried != 0 {
		t.Fatalf("recover answer = %+v, want zeros", answer)
	}
	if g.upstream.count() != 0 {
		t.Fatal("recover-orphans must not reach the upstream for a daemon credential")
	}
}

func TestRejectedTerminalReportReleasesWithoutSettling(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	payload := []byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)
	if err := g.disp.OnClaim(context.Background(), "ws-1", payload); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := g.disp.Deliver(context.Background(), "ws-1", daemonKey("worker-a", "ws-1"), []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	g.upstream.setFailure("/api/daemon/tasks/t1/complete", http.StatusInternalServerError)
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/complete", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"output":"x"}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("complete status = %d, want the upstream 500", rec.Code)
	}
	if _, ok := g.reg.Get("t1"); ok {
		t.Fatal("a rejected terminal report must release the daemon slot")
	}
	if g.reg.IsDone("ws-1", "t1") {
		t.Fatal("a rejected terminal report must not settle the id")
	}
	// The server may re-dispatch the same id; it must be admissible again.
	if err := g.disp.OnClaim(context.Background(), "ws-1", payload); err != nil {
		t.Fatalf("re-claim: %v", err)
	}
	if _, ok := g.reg.Get("t1"); !ok {
		t.Fatal("the re-claimed task must be live again")
	}
}

func TestRejectedStartReleasesWithoutSettling(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	payload := []byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)
	if err := g.disp.OnClaim(context.Background(), "ws-1", payload); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := g.disp.Deliver(context.Background(), "ws-1", daemonKey("worker-a", "ws-1"), []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	g.upstream.setFailure("/api/daemon/tasks/t1/start", http.StatusConflict)
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/start", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("start status = %d, want the upstream 409", rec.Code)
	}
	if _, ok := g.reg.Get("t1"); ok {
		t.Fatal("a refused start must release the daemon slot")
	}
	if g.reg.IsDone("ws-1", "t1") {
		t.Fatal("a refused start must not settle the id")
	}
}

func TestModelListFansOutAndMerges(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	g.reg.PutDaemon(registry.Daemon{
		ID: daemonKey("worker-b", "ws-1"), DeclaredID: "node-b", WorkspaceID: "ws-1",
		Runtimes: []string{"rt-1"},
	})
	g.server.modelRoundTimeout = 5 * time.Second
	g.upstream.setHeartbeatPending("req-1")

	hbA := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-1","supports_batch_import":true}`)
	if !strings.Contains(hbA.Body.String(), `"pending_model_list":{"id":"req-1"}`) {
		t.Fatalf("triggering heartbeat = %s, want the server's pending list", hbA.Body.String())
	}
	g.upstream.setHeartbeatPending("")
	hbB := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-b",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-1","supports_batch_import":true}`)
	if !strings.Contains(hbB.Body.String(), `"pending_model_list":{"id":"req-1"}`) {
		t.Fatalf("other daemon heartbeat = %s, want the injected pending list", hbB.Body.String())
	}

	resA := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/models/req-1/result",
		"daemon-token", http.Header{"Content-Type": {"application/json"}},
		`{"status":"completed","models":[{"id":"kimi","label":"Kimi","provider":"omp"}],"supported":true,"fallback":false}`)
	if resA.Code != http.StatusOK {
		t.Fatalf("worker-a model result = %d", resA.Code)
	}
	resB := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/models/req-1/result",
		"daemon-token-b", http.Header{"Content-Type": {"application/json"}},
		`{"status":"completed","models":[{"id":"other","label":"Other","provider":"omp"}],"supported":true,"fallback":false}`)
	if resB.Code != http.StatusOK {
		t.Fatalf("worker-b model result = %d", resB.Code)
	}

	path := "/api/daemon/runtimes/rt-1/models/req-1/result"
	deadline := time.Now().Add(3 * time.Second)
	var merged []captured
	for time.Now().Before(deadline) {
		merged = g.upstream.callsWithPath(path)
		if len(merged) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(merged) != 1 {
		t.Fatalf("upstream merged model results = %d, want exactly 1", len(merged))
	}
	if got := merged[0].Header.Get("Authorization"); got != "Bearer upstream-token" {
		t.Fatalf("merged result Authorization = %q", got)
	}
	if got := merged[0].Header.Get("X-Daemon-Id"); got != "foreman-ws-1" {
		t.Fatalf("merged result X-Daemon-Id = %q", got)
	}
	var body struct {
		Status    string `json:"status"`
		Supported bool   `json:"supported"`
		Fallback  bool   `json:"fallback"`
		Models    []struct {
			ID string `json:"id"`
		} `json:"models"`
	}
	if err := json.Unmarshal(merged[0].Body, &body); err != nil {
		t.Fatalf("merged body: %v (%s)", err, merged[0].Body)
	}
	ids := map[string]bool{}
	for _, m := range body.Models {
		ids[m.ID] = true
	}
	if body.Status != "completed" || !body.Supported || body.Fallback || !ids["kimi"] || !ids["other"] {
		t.Fatalf("merged body = %+v, want completed union of both daemons", body)
	}
}

func TestSharedRuntimeDeregisterAggregates(t *testing.T) {
	g := newGatewayRig(t)
	g.reg.PutDaemon(registry.Daemon{ID: daemonKey("worker-a", "ws-1"), WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}})
	g.reg.PutDaemon(registry.Daemon{ID: daemonKey("worker-b", "ws-1"), WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}})

	rec := g.do(t, http.MethodPost, "/api/daemon/deregister", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_ids":["rt-1"],"offline_reasons":{"rt-1":{"reason":"cli_broken"}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("first deregister = %d", rec.Code)
	}
	if calls := g.upstream.callsWithPath("/api/daemon/deregister"); len(calls) != 0 {
		t.Fatalf("deregister forwarded while worker-b still backs rt-1: %d", len(calls))
	}
	groups := g.reg.RuntimeGroups("ws-1")
	if len(groups) != 1 || !groups[0].Online || len(groups[0].Daemons) != 1 || groups[0].Daemons[0] != daemonKey("worker-b", "ws-1") {
		t.Fatalf("aggregate = %+v, want rt-1 online backed by worker-b", groups)
	}

	rec = g.do(t, http.MethodPost, "/api/daemon/deregister", "daemon-token-b",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_ids":["rt-1"],"offline_reasons":{"rt-1":{"reason":"shutdown"}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("last deregister = %d", rec.Code)
	}
	calls := g.upstream.callsWithPath("/api/daemon/deregister")
	if len(calls) != 1 {
		t.Fatalf("last deregister forwarded %d times, want 1", len(calls))
	}
	var body struct {
		RuntimeIDs     []string                   `json:"runtime_ids"`
		OfflineReasons map[string]json.RawMessage `json:"offline_reasons"`
	}
	if err := json.Unmarshal(calls[0].Body, &body); err != nil {
		t.Fatalf("deregister body: %v", err)
	}
	if len(body.RuntimeIDs) != 1 || body.RuntimeIDs[0] != "rt-1" {
		t.Fatalf("forwarded runtime_ids = %v", body.RuntimeIDs)
	}
	if len(body.OfflineReasons) != 1 || !strings.Contains(string(body.OfflineReasons["rt-1"]), "shutdown") {
		t.Fatalf("forwarded offline_reasons = %v", body.OfflineReasons)
	}
}

func TestWebSocketIsNotProxied(t *testing.T) {
	g := newGatewayRig(t)
	upgrade := http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}}
	if rec := g.do(t, http.MethodGet, "/api/daemon/ws", "daemon-token", upgrade, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("daemon ws status = %d, want 404", rec.Code)
	}
	if rec := g.do(t, http.MethodGet, "/ws", "", upgrade, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("agent ws status = %d, want 404", rec.Code)
	}
	if g.upstream.count() != 0 {
		t.Fatal("a websocket request must not reach the upstream")
	}
}

func TestCancelAckIsForwardedAndSettles(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	payload := []byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i","agent_id":"a","runtime_id":"rt-1"}`)
	if err := g.disp.OnClaim(context.Background(), "ws-1", payload); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := g.disp.Deliver(context.Background(), "ws-1", daemonKey("worker-a", "ws-1"), []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	ack := `{"reason":"user_cancel"}`
	rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/cancel-ack", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, ack)
	if rec.Code != http.StatusOK {
		t.Fatalf("cancel-ack status = %d", rec.Code)
	}
	got := g.upstream.last(t)
	if got.Path != "/api/daemon/tasks/t1/cancel-ack" || string(got.Body) != ack {
		t.Fatalf("upstream cancel-ack = %q %q", got.Path, got.Body)
	}
	if _, ok := g.reg.Get("t1"); ok {
		t.Fatal("cancel-ack must release the task")
	}
	if !g.reg.IsDone("ws-1", "t1") {
		t.Fatal("cancel-ack must settle the task")
	}
}

func TestNewModelRequestSupersedesRunningRound(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	g.reg.PutDaemon(registry.Daemon{
		ID: daemonKey("worker-b", "ws-1"), DeclaredID: "node-b", WorkspaceID: "ws-1",
		Runtimes: []string{"rt-1"},
	})
	g.server.modelRoundTimeout = 5 * time.Second
	g.upstream.setHeartbeatPending("req-1")
	if rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("first heartbeat = %d", rec.Code)
	}
	g.upstream.setHeartbeatPending("req-2")
	if rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-b",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("second heartbeat = %d", rec.Code)
	}

	// The superseded round is answered with what it has (nothing), not
	// silently dropped: its server-side request is already running.
	firstPath := "/api/daemon/runtimes/rt-1/models/req-1/result"
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(g.upstream.callsWithPath(firstPath)) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	first := g.upstream.callsWithPath(firstPath)
	if len(first) != 1 {
		t.Fatalf("superseded round upstream results = %d, want 1", len(first))
	}
	var firstBody struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(first[0].Body, &firstBody); err != nil || firstBody.Status != "failed" {
		t.Fatalf("superseded result = %s (%v), want a failed report", first[0].Body, err)
	}

	// The new round is injected into the other backer's next heartbeat.
	g.upstream.setHeartbeatPending("")
	hbA := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token",
		http.Header{"Content-Type": {"application/json"}},
		`{"runtime_id":"rt-1"}`)
	if !strings.Contains(hbA.Body.String(), `"pending_model_list":{"id":"req-2"}`) {
		t.Fatalf("other backer heartbeat = %s, want req-2", hbA.Body.String())
	}
	for _, daemon := range []struct {
		token string
		id    string
	}{{"daemon-token", "kimi"}, {"daemon-token-b", "other"}} {
		rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/models/req-2/result",
			daemon.token, http.Header{"Content-Type": {"application/json"}},
			`{"status":"completed","models":[{"id":"`+daemon.id+`","provider":"omp"}],"supported":true}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s result = %d", daemon.id, rec.Code)
		}
	}
	secondPath := "/api/daemon/runtimes/rt-1/models/req-2/result"
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(g.upstream.callsWithPath(secondPath)) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := g.upstream.callsWithPath(secondPath); len(got) != 1 {
		t.Fatalf("new round upstream results = %d, want 1", len(got))
	}
}

func TestModelResultAfterDeregisterDoesNotResurrectRuntime(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-a"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token", header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/deregister", "daemon-token",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_ids":["rt-1"]}`); rec.Code != http.StatusOK {
		t.Fatalf("deregister status = %d", rec.Code)
	}
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/models/req-late/result",
		"daemon-token", http.Header{"Content-Type": {"application/json"}},
		`{"status":"completed","models":[{"id":"kimi","provider":"omp"}],"supported":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("late model result status = %d", rec.Code)
	}
	if g.upstream.count() != before+1 {
		t.Fatal("a model result outside a round is still forwarded to the server")
	}
	d, _ := g.reg.Daemon(daemonKey("worker-a", "ws-1"))
	if len(d.Runtimes) != 0 || len(d.Models) != 0 {
		t.Fatalf("daemon = %+v, want no runtime/models resurrected", d)
	}
}

func TestMultiWorkspaceDaemonRegistersClaimsAndReports(t *testing.T) {
	g := newGatewayRig(t)
	token := "daemon-token-m"
	wsList := g.do(t, http.MethodGet, "/api/daemon/workspaces", token, nil, "")
	if wsList.Code != http.StatusOK {
		t.Fatalf("workspace list = %d", wsList.Code)
	}
	var workspaces []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(wsList.Body.Bytes(), &workspaces); err != nil {
		t.Fatalf("workspace list body: %v", err)
	}
	if len(workspaces) != 2 || workspaces[0].ID != "ws-1" || workspaces[1].ID != "ws-2" ||
		workspaces[0].Name != "coding" || workspaces[1].Name != "uniontech" {
		t.Fatalf("workspaces = %+v", workspaces)
	}

	header := http.Header{"Content-Type": {"application/json"}, "X-Daemon-Id": {"node-m"}}
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", token, header, registerBody()); rec.Code != http.StatusOK {
		t.Fatalf("register ws-1 = %d", rec.Code)
	}
	ws2Body := strings.Replace(registerBody(), `"workspace_id":"ws-1"`, `"workspace_id":"ws-2"`, 1)
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", token, header, ws2Body); rec.Code != http.StatusOK {
		t.Fatalf("register ws-2 = %d", rec.Code)
	}
	d1, ok1 := g.reg.Daemon(daemonKey("worker-m", "ws-1"))
	d2, ok2 := g.reg.Daemon(daemonKey("worker-m", "ws-2"))
	if !ok1 || !ok2 || d1.Runtimes[0] != "rt-1" || d2.Runtimes[0] != "rt-2" {
		t.Fatalf("daemon rows = %+v %+v", d1, d2)
	}

	t1 := []byte(`{"id":"t1","workspace_id":"ws-1","issue_id":"i1","agent_id":"a1","runtime_id":"rt-1"}`)
	t2 := []byte(`{"id":"t2","workspace_id":"ws-2","issue_id":"i2","agent_id":"a2","runtime_id":"rt-2"}`)
	if err := g.disp.OnClaim(context.Background(), "ws-1", t1); err != nil {
		t.Fatalf("claim t1: %v", err)
	}
	if err := g.disp.OnClaim(context.Background(), "ws-2", t2); err != nil {
		t.Fatalf("claim t2: %v", err)
	}

	claim := func() string {
		rec := g.do(t, http.MethodPost, "/api/daemon/tasks/claim", token,
			http.Header{"Content-Type": {"application/json"}},
			`{"daemon_id":"node-m","runtime_ids":["rt-1","rt-2"],"max_tasks":1}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("claim = %d", rec.Code)
		}
		var answer struct {
			Tasks []struct {
				ID          string `json:"id"`
				WorkspaceID string `json:"workspace_id"`
			} `json:"tasks"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &answer); err != nil {
			t.Fatalf("claim body: %v", err)
		}
		if len(answer.Tasks) != 1 {
			t.Fatalf("claim tasks = %+v, want one", answer.Tasks)
		}
		return answer.Tasks[0].ID
	}
	if got := claim(); got != "t1" {
		t.Fatalf("first claim = %q, want t1 from ws-1", got)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t1/start", token,
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("start t1 = %d", rec.Code)
	}
	if got := g.upstream.last(t); got.Path != "/api/daemon/tasks/t1/start" ||
		got.Header.Get("Authorization") != "Bearer "+g.server.identities["ws-1"].Token {
		t.Fatalf("t1 start upstream = %q auth=%q", got.Path, got.Header.Get("Authorization"))
	}
	if got := claim(); got != "t2" {
		t.Fatalf("second claim = %q, want t2 from ws-2", got)
	}
	if rec := g.do(t, http.MethodPost, "/api/daemon/tasks/t2/complete", token,
		http.Header{"Content-Type": {"application/json"}}, `{"output":"done"}`); rec.Code != http.StatusOK {
		t.Fatalf("complete t2 = %d", rec.Code)
	}
	if got := g.upstream.last(t); got.Path != "/api/daemon/tasks/t2/complete" ||
		got.Header.Get("Authorization") != "Bearer "+g.server.identities["ws-2"].Token {
		t.Fatalf("t2 complete upstream = %q auth=%q", got.Path, got.Header.Get("Authorization"))
	}
	if _, ok := g.reg.Get("t2"); ok {
		t.Fatal("complete must release t2")
	}
}

func TestHeartbeatForUnknownRuntimeAsksTheDaemonToReregister(t *testing.T) {
	g := newGatewayRig(t)
	before := g.upstream.count()
	rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-lost"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("heartbeat status = %d, want 404", rec.Code)
	}
	if !strings.Contains(strings.ToLower(rec.Body.String()), "runtime not found") {
		t.Fatalf("heartbeat body = %q, want the daemon's runtime-not-found shape", rec.Body.String())
	}
	if g.upstream.count() != before {
		t.Fatal("an unknown-runtime heartbeat must not reach the upstream")
	}
	register := `{"workspace_id":"ws-1","daemon_id":"node-m","device_name":"host-m",` +
		`"runtimes":[{"name":"omp","type":"omp","version":"1","status":"online","profile_id":""}]}`
	if rec := g.do(t, http.MethodPost, "/api/daemon/register", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}}, register); rec.Code != http.StatusOK {
		t.Fatalf("register status = %d", rec.Code)
	}
	// The register answer taught the registry rt-1 for worker-m/ws-1; the same
	// beat must now be forwarded instead of asking for another registration.
	if rec := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-m",
		http.Header{"Content-Type": {"application/json"}}, `{"runtime_id":"rt-1"}`); rec.Code != http.StatusOK {
		t.Fatalf("known-runtime heartbeat = %d, want 200", rec.Code)
	}
}

func TestRegisterWithUnknownContentLengthKeepsItsWorkspace(t *testing.T) {
	g := newGatewayRig(t)
	body := `{"workspace_id":"ws-2","daemon_id":"node-a","device_name":"host-a",` +
		`"runtimes":[{"name":"omp","type":"omp","version":"1","status":"online","profile_id":""}]}`
	req := httptest.NewRequest(http.MethodPost, "/api/daemon/register", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer daemon-token-m")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	g.server.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("register status = %d, body %s", rec.Code, rec.Body.String())
	}
	var forwarded map[string]any
	if err := json.Unmarshal(g.upstream.last(t).Body, &forwarded); err != nil {
		t.Fatalf("upstream body: %v", err)
	}
	if forwarded["workspace_id"] != "ws-2" {
		t.Fatalf("forwarded workspace_id = %v, want ws-2", forwarded["workspace_id"])
	}
	d, ok := g.reg.Daemon(daemonKey("worker-m", "ws-2"))
	if !ok || len(d.Runtimes) != 1 || d.Runtimes[0] != "rt-2" {
		t.Fatalf("daemon row = %+v, want rt-2 under ws-2", d)
	}
}

// The server pops a CLI update per heartbeat, so on a shared runtime row only
// the first backer would see it. Foreman replays the payload to the rest and
// stops once every backer has had it.
func TestPendingUpdateIsReplayedToEveryBacker(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}}
	for _, token := range []string{"daemon-token", "daemon-token-b"} {
		if rec := g.do(t, http.MethodPost, "/api/daemon/register", token, header, registerBody()); rec.Code != http.StatusOK {
			t.Fatalf("register %s status = %d", token, rec.Code)
		}
	}
	g.upstream.setHeartbeatUpdate(`{"version":"9.9.9","url":"https://example.test/cli"}`)

	first := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token", header, `{"runtime_id":"rt-1"}`)
	if !strings.Contains(first.Body.String(), "pending_update") {
		t.Fatalf("first answer = %s, want the server's update", first.Body.String())
	}
	second := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-b", header, `{"runtime_id":"rt-1"}`)
	if !strings.Contains(second.Body.String(), "9.9.9") {
		t.Fatalf("second answer = %s, want the replayed update", second.Body.String())
	}
	third := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token", header, `{"runtime_id":"rt-1"}`)
	if strings.Contains(third.Body.String(), "pending_update") {
		t.Fatalf("third answer = %s, a served daemon must not be replayed to", third.Body.String())
	}
}

// The server pops one local-skill inventory request per heartbeat; Foreman
// asks every backer of the shared runtime row and posts one merged union.
func TestLocalSkillInventoryIsFannedOutAndMerged(t *testing.T) {
	g := newGatewayRig(t)
	header := http.Header{"Content-Type": {"application/json"}}
	for _, token := range []string{"daemon-token", "daemon-token-b"} {
		if rec := g.do(t, http.MethodPost, "/api/daemon/register", token, header, registerBody()); rec.Code != http.StatusOK {
			t.Fatalf("register %s status = %d", token, rec.Code)
		}
	}
	g.upstream.setHeartbeatLocalSkills("sk-1")

	first := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token", header, `{"runtime_id":"rt-1"}`)
	if !strings.Contains(first.Body.String(), "pending_local_skills") {
		t.Fatalf("first answer = %s, want the server's request", first.Body.String())
	}
	second := g.do(t, http.MethodPost, "/api/daemon/heartbeat", "daemon-token-b", header, `{"runtime_id":"rt-1"}`)
	if !strings.Contains(second.Body.String(), "sk-1") {
		t.Fatalf("second answer = %s, want the injected request", second.Body.String())
	}

	reportA := `{"status":"completed","supported":true,"mcp_supported":true,` +
		`"skills":[{"key":"k1","name":"one","source_path":"/a","provider":"omp","file_count":1}],` +
		`"mcp_servers":[{"name":"m1","transport":"stdio","enabled":true}]}`
	reportB := `{"status":"completed","supported":true,"mcp_supported":true,` +
		`"skills":[{"key":"k1","name":"one","source_path":"/a","provider":"omp","file_count":1},` +
		`{"key":"k2","name":"two","source_path":"/b","provider":"omp","file_count":2}],` +
		`"mcp_servers":[{"name":"m2","transport":"http","enabled":false}]}`
	for token, body := range map[string]string{"daemon-token": reportA, "daemon-token-b": reportB} {
		rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/local-skills/sk-1/result", token, header, body)
		if rec.Code != http.StatusOK {
			t.Fatalf("report %s status = %d", token, rec.Code)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	var posts []captured
	for {
		posts = g.upstream.callsWithPath("/api/daemon/runtimes/rt-1/local-skills/sk-1/result")
		if len(posts) > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(posts) != 1 {
		t.Fatalf("merged posts = %d, want exactly one", len(posts))
	}
	var merged struct {
		Status string `json:"status"`
		Skills []struct {
			Key string `json:"key"`
		} `json:"skills"`
		McpServers []struct {
			Name string `json:"name"`
		} `json:"mcp_servers"`
		Supported    *bool `json:"supported"`
		McpSupported *bool `json:"mcp_supported"`
	}
	if err := json.Unmarshal(posts[0].Body, &merged); err != nil {
		t.Fatalf("merged body: %v (%s)", err, posts[0].Body)
	}
	if merged.Status != "completed" || len(merged.Skills) != 2 || len(merged.McpServers) != 2 {
		t.Fatalf("merged = %+v, want 2 skills and 2 mcp servers", merged)
	}
	if merged.Skills[0].Key != "k1" || merged.Skills[1].Key != "k2" {
		t.Fatalf("skills = %+v, want k1,k2 deduplicated", merged.Skills)
	}
	if merged.Supported == nil || !*merged.Supported || merged.McpSupported == nil || !*merged.McpSupported {
		t.Fatalf("capability flags = %v/%v, want true/true", merged.Supported, merged.McpSupported)
	}

	// A late duplicate report must not post again.
	if rec := g.do(t, http.MethodPost, "/api/daemon/runtimes/rt-1/local-skills/sk-1/result", "daemon-token", header, reportA); rec.Code != http.StatusOK {
		t.Fatalf("duplicate report status = %d", rec.Code)
	}
	if got := len(g.upstream.callsWithPath("/api/daemon/runtimes/rt-1/local-skills/sk-1/result")); got != 1 {
		t.Fatalf("posts after duplicate = %d, want 1", got)
	}
}
