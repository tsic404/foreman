// TC12 CLI 下载限流不阻断控制通信；归属 V2-AC23。
package acceptance

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/auth"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/scheduler"
)

var tc12Key = bytes.Repeat([]byte{0x5a}, 32)

// tc12Releases is the published release face the download handler reads. It
// blocks the first artifact read until the test releases it, which holds the
// single download slot without sleeping or racing.
type tc12Releases struct {
	server string
	digest string
	body   []byte
	err    error

	started chan struct{}
	release chan struct{}
	once    sync.Once
	reads   int
}

func (r *tc12Releases) VerifiedRelease(_ context.Context, serverID string, kind release.Kind, adapter, version, platform string) (string, bool) {
	if serverID != r.server || kind != release.KindMultica || version != "0.11.1" || platform != "linux/amd64" {
		return "", false
	}
	return r.digest, true
}

func (r *tc12Releases) VerifiedArtifactByDomain(_ context.Context, serverID, digest string) ([]byte, error) {
	r.reads++
	r.once.Do(func() { close(r.started) })
	<-r.release
	if serverID != r.server || digest != r.digest {
		return nil, errors.New("unknown artifact")
	}
	if r.err != nil {
		return nil, r.err
	}
	return r.body, nil
}

type tc12Bindings struct {
	binding attempt.Binding
}

func (b tc12Bindings) FrozenAttempt(sourceID, workspaceID, taskID string) (attempt.Binding, bool) {
	if b.binding.SourceID != sourceID || b.binding.WorkspaceID != workspaceID || b.binding.TaskID != taskID {
		return attempt.Binding{}, false
	}
	return b.binding, true
}

// tc12Scheduler satisfies the daemon face's scheduler port. A legal terminal
// report is acknowledged with 200 and no side effect, which is the only fact
// this isolation test needs from the upstream.
type tc12Scheduler struct{}

func (tc12Scheduler) Deliver(context.Context, string, string, string, int) (scheduler.Delivery, error) {
	return scheduler.Delivery{}, nil
}

func (tc12Scheduler) OnReport(context.Context, scheduler.Endpoint, registry.TaskEntry, []byte, string) (int, []byte, error) {
	return http.StatusOK, []byte(`{"status":"ok"}`), nil
}

func (tc12Scheduler) OnTaskVanished(context.Context, string) error { return nil }

func (tc12Scheduler) OnTaskVanishedInSource(context.Context, string, string, string) error {
	return nil
}

func (tc12Scheduler) FailJob(context.Context, string, string, string) error { return nil }

func tc12Token(t *testing.T, issuer *auth.Issuer) string {
	t.Helper()
	token, err := issuer.IssueInSource("fm-task-1", "task-1", "source-1", "ws-1", time.Hour)
	if err != nil {
		t.Fatalf("IssueInSource: %v", err)
	}
	return token
}

func tc12Call(t *testing.T, client *http.Client, token, method, url, body string) *http.Response {
	t.Helper()
	request, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest %s: %v", url, err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return response
}

// TestSaturatedCLIDownload__LeavesControlPlaneUntouched holds the only CLI
// download slot with a blocking artifact read, then sends the real daemon
// face's heartbeat, prepare-lease and terminal report through the same
// listener. Each must answer on its own gate while the download is still
// active; the second download is the only request answered 429.
func TestSaturatedCLIDownload__LeavesControlPlaneUntouched(t *testing.T) {
	reg := registry.New(time.Now)
	if err := reg.Put(registry.TaskEntry{
		TaskID: "task-1", SourceID: "source-1", WorkspaceID: "ws-1",
		JobName: "fm-task-1", DaemonID: "fm-task-1", JobRuntimeID: "rid-job-1",
		State: registry.StateRunning,
	}); err != nil {
		t.Fatalf("registry.Put: %v", err)
	}
	issuer, err := proxy.JobTokenIssuer(tc12Key, reg, nil, time.Hour, nil)
	if err != nil {
		t.Fatalf("JobTokenIssuer: %v", err)
	}
	control := proxy.NewFakeServer(issuer, reg, tc12Scheduler{}, nil, nil, nil,
		proxy.WithSkillBundles(proxy.NewSkillCache(proxy.Config{}, nil, nil)))

	digest := strings.Repeat("d", 64)
	source := &tc12Releases{
		server: "source-1", digest: digest, body: []byte("verified-cli-bytes"),
		started: make(chan struct{}), release: make(chan struct{}),
	}
	distribution := &proxy.CLIDistribution{
		Verifier: issuer,
		Releases: source,
		Attempts: tc12Bindings{binding: attempt.Binding{
			TaskID: "task-1", SourceID: "source-1", WorkspaceID: "ws-1",
			CLIs: []attempt.CLI{{
				Kind: attempt.KindMultica, Version: "0.11.1",
				Platform: "linux/amd64", Digest: "sha256:" + digest,
			}},
		}},
		Limiter: proxy.NewDownloadLimiter(1),
	}

	mux := http.NewServeMux()
	mux.Handle("/api/", control)
	mux.Handle("/cli/{kind}/{version}/{os}/{arch}", distribution)
	server := httptest.NewServer(mux)
	defer server.Close()

	token := tc12Token(t, issuer)
	client := &http.Client{Timeout: 2 * time.Second}
	downloadURL := server.URL + "/cli/multica/0.11.1/linux/amd64?digest=sha256:" + digest

	type result struct {
		status int
		body   string
		err    error
	}
	first := make(chan result, 1)
	go func() {
		request, err := http.NewRequest(http.MethodGet, downloadURL, nil)
		if err != nil {
			first <- result{err: err}
			return
		}
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := client.Do(request)
		if err != nil {
			first <- result{err: err}
			return
		}
		defer response.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(response.Body)
		first <- result{status: response.StatusCode, body: buf.String()}
	}()

	select {
	case <-source.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the download never reached the artifact read")
	}

	// The slot is now held: a second download is refused on the download
	// budget, never on the control-plane budget.
	second := tc12Call(t, client, token, http.MethodGet, downloadURL, "")
	if second.StatusCode != http.StatusTooManyRequests {
		second.Body.Close()
		t.Fatalf("saturated download status = %d, want 429", second.StatusCode)
	}
	if retry := second.Header.Get("Retry-After"); retry == "" {
		t.Fatal("a saturated download carries no Retry-After")
	}
	second.Body.Close()

	type controlCase struct {
		name   string
		method string
		path   string
		body   string
		status int
	}
	cases := []controlCase{
		{name: "heartbeat", method: http.MethodPost, path: "/api/daemon/heartbeat", body: `{"runtime_id":"rid-job-1"}`, status: http.StatusOK},
		{name: "lease", method: http.MethodPost, path: "/api/daemon/runtimes/rid-job-1/tasks/task-1/prepare-lease", body: `{}`, status: http.StatusOK},
		{name: "result", method: http.MethodPost, path: "/api/daemon/tasks/task-1/complete", body: `{"status":"ok"}`, status: http.StatusOK},
	}
	for _, tc := range cases {
		began := time.Now()
		response := tc12Call(t, client, token, tc.method, server.URL+tc.path, tc.body)
		elapsed := time.Since(began)
		status := response.StatusCode
		response.Body.Close()
		if status != tc.status {
			t.Fatalf("%s during a saturated download = %d, want %d", tc.name, status, tc.status)
		}
		if elapsed >= time.Second {
			t.Fatalf("%s waited %s during a saturated download; control must not queue behind the download budget", tc.name, elapsed)
		}
	}

	// A control request that breaks its own authorization gate is still
	// refused there, not silently answered by the download limiter.
	began := time.Now()
	unauthorized := tc12Call(t, client, token, http.MethodPost, server.URL+"/api/daemon/tasks/task-2/complete", `{"status":"ok"}`)
	elapsed := time.Since(began)
	status := unauthorized.StatusCode
	unauthorized.Body.Close()
	if status != http.StatusForbidden {
		t.Fatalf("cross-task result = %d, want 403", status)
	}
	if elapsed >= time.Second {
		t.Fatalf("the authorization refusal waited %s behind the download", elapsed)
	}

	close(source.release)
	select {
	case got := <-first:
		if got.err != nil {
			t.Fatalf("held download: %v", got.err)
		}
		if got.status != http.StatusOK || got.body != "verified-cli-bytes" {
			t.Fatalf("held download = %d %q, want the verified bytes", got.status, got.body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the held download never finished")
	}

	// A failing download releases its slot and leaves control untouched.
	source.err = errors.New("artifact source is gone")
	failed := tc12Call(t, client, token, http.MethodGet, downloadURL, "")
	if failed.StatusCode != http.StatusNotFound {
		failed.Body.Close()
		t.Fatalf("failed download status = %d, want 404", failed.StatusCode)
	}
	failed.Body.Close()
	heartbeat := tc12Call(t, client, token, http.MethodPost, server.URL+"/api/daemon/heartbeat", `{"runtime_id":"rid-job-1"}`)
	if heartbeat.StatusCode != http.StatusOK {
		heartbeat.Body.Close()
		t.Fatalf("heartbeat after a download failure = %d, want 200", heartbeat.StatusCode)
	}
	heartbeat.Body.Close()
}
