// TC12 CLI 下载限流不阻断控制通信；归属 V2-AC23。
package acceptance

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
)

// heldDownload is the one CLI download slot held by a blocking artifact
// read, together with the production daemon face and the Job token that may
// fetch its frozen artifact. finish releases and joins it exactly once.
type heldDownload struct {
	server      *httptest.Server
	token       string
	downloadURL string
	source      *tc12Releases
	// finished closes once the download goroutine stored err. The result is
	// consumed exactly once, so an early end cannot leave the cleanup waiting
	// on a channel nobody writes again.
	finished chan struct{}
	err      error
	reported bool
}

// heldDownloadFixture builds the production daemon face beside the download
// route and parks one download inside the artifact read.
func heldDownloadFixture(t *testing.T) *heldDownload {
	t.Helper()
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
	holder := &heldDownload{
		server:      server,
		token:       tc12Token(t, issuer),
		downloadURL: server.URL + "/cli/multica/0.11.1/linux/amd64?digest=sha256:" + digest,
		source:      source,
		finished:    make(chan struct{}),
	}
	go func() {
		holder.err = holder.request()
		close(holder.finished)
	}()
	t.Cleanup(func() {
		close(holder.source.release)
		holder.server.Close()
		<-holder.finished
		if holder.err != nil && !holder.reported {
			t.Errorf("held download: %v", holder.err)
		}
	})
	select {
	case <-source.started:
	case <-time.After(2 * time.Second):
		t.Fatal("the download never reached the artifact read")
	}
	return holder
}

// request performs the held download and answers its outcome.
func (h *heldDownload) request() error {
	request, err := http.NewRequest(http.MethodGet, h.downloadURL, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+h.token)
	response, err := (&http.Client{Timeout: 5 * time.Second}).Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(response.Body)
	if response.StatusCode != http.StatusOK || buf.String() != "verified-cli-bytes" {
		return fmt.Errorf("held download = %d %q", response.StatusCode, buf.String())
	}
	return nil
}

// TestControlRequestsAcrossTheDownloadWindow__KeepTheirOwnBudget keeps the
// download slot held across many control requests, each bounded only by its
// own request timeout. The window is the configured request deadline, not "the
// download finished first": every heartbeat answers while the slot is still
// occupied and the artifact is read exactly once.
func TestControlRequestsAcrossTheDownloadWindow__KeepTheirOwnBudget(t *testing.T) {
	holder := heldDownloadFixture(t)

	const window = 250 * time.Millisecond
	deadlineClient := &http.Client{Timeout: window}
	const requests = 25
	for i := range requests {
		began := time.Now()
		response := tc12Call(t, deadlineClient, holder.token, http.MethodPost,
			holder.server.URL+"/api/daemon/heartbeat", `{"runtime_id":"rid-job-1"}`)
		status := response.StatusCode
		response.Body.Close()
		if status != http.StatusOK {
			t.Fatalf("heartbeat %d during the download window = %d, want 200", i, status)
		}
		if elapsed := time.Since(began); elapsed >= window {
			t.Fatalf("heartbeat %d took %s, past its own %s deadline, while the download was still held", i, elapsed, window)
		}
	}
	// The control traffic never reached the artifact source, and the slot is
	// still held: the answers above came before the download ended.
	if holder.source.reads != 1 {
		t.Fatalf("artifact reads = %d, want only the held download", holder.source.reads)
	}
	select {
	case <-holder.finished:
		holder.reported = true
		t.Fatalf("the download ended before the control window closed: %v", holder.err)
	default:
	}
	second := tc12Call(t, deadlineClient, holder.token, http.MethodGet, holder.downloadURL, "")
	status := second.StatusCode
	second.Body.Close()
	if status != http.StatusTooManyRequests {
		t.Fatalf("second download during the window = %d, want 429 on the download budget only", status)
	}
}
