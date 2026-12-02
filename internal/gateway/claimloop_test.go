package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/dispatch"
	"github.com/tsic404/foreman/internal/registry"
)

// recordingClaimErrors captures the codes a failed claim cycle reports.
type recordingClaimErrors struct {
	mu    sync.Mutex
	codes []string
}

func (r *recordingClaimErrors) ClaimError(code string) {
	r.mu.Lock()
	r.codes = append(r.codes, code)
	r.mu.Unlock()
}

func (r *recordingClaimErrors) has(code string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, got := range r.codes {
		if got == code {
			return true
		}
	}
	return false
}

// A failed claim cycle must reach the metric set with its status, not leave
// the series at zero while the loop backs off.
func TestClaimLoopRecordsTheFailedClaimStatus(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tokens/current/renew":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"expires_at":"2030-01-01T00:00:00Z","renewed":true}`))
		case "/api/daemon/tasks/claim":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "worker-a", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}, Online: true})
	reg.ObserveDaemonCapacity("worker-a", 1)
	disp := dispatch.New(dispatch.Config{ReconcileInterval: time.Second}, reg, nopLease{}, nil)
	rec := &recordingClaimErrors{}
	loop := NewClaimLoop(Config{
		ClaimInterval:     5 * time.Millisecond,
		ClaimIntervalIdle: 5 * time.Millisecond,
	}, "ws-1", Identity{WorkspaceID: "ws-1", Token: "mul_x", DaemonID: "foreman-ws-1"}, NewUpstream(upstream.URL, "test"), disp)
	loop.Metrics = rec

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = loop.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for !rec.has("503") {
		if time.Now().After(deadline) {
			t.Fatalf("claim errors recorded = %v, want 503", rec.codes)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A claim that never reaches the server is a transport failure.
func TestClaimLoopRecordsATransportFailure(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := dead.URL
	dead.Close()

	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "worker-a", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}, Online: true})
	reg.ObserveDaemonCapacity("worker-a", 1)
	disp := dispatch.New(dispatch.Config{ReconcileInterval: time.Second}, reg, nopLease{}, nil)
	rec := &recordingClaimErrors{}
	loop := NewClaimLoop(Config{
		ClaimInterval:     5 * time.Millisecond,
		ClaimIntervalIdle: 5 * time.Millisecond,
	}, "ws-1", Identity{WorkspaceID: "ws-1", Token: "mul_x", DaemonID: "foreman-ws-1"}, NewUpstream(url, "test"), disp)
	loop.Metrics = rec

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = loop.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for !rec.has("transport") {
		if time.Now().After(deadline) {
			t.Fatalf("claim errors recorded = %v, want transport", rec.codes)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClaimLoopQueuesClaimedTasksUnderForemanIdentity(t *testing.T) {
	var (
		mu       sync.Mutex
		claimed  bool
		bodies   []map[string]any
		lastCaps string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tokens/current/renew":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"expires_at":"2030-01-01T00:00:00Z","renewed":true}`))
		case "/api/daemon/tasks/claim":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			bodies = append(bodies, body)
			lastCaps = r.Header.Get("X-Client-Capabilities")
			first := !claimed
			claimed = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if !first {
				_, _ = w.Write([]byte(`{"tasks":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"tasks":[{"id":"t1","workspace_id":"ws-1","issue_id":"i-1","agent_id":"a-1","runtime_id":"rt-1"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer upstream.Close()

	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "worker-a", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}})
	reg.SetDaemonCapabilities("worker-a", []string{"skill-bundles-v1", "new-cap-v1"})
	disp := dispatch.New(dispatch.Config{ReconcileInterval: time.Second}, reg, nopLease{}, nil)
	up := NewUpstream(upstream.URL, "test")
	loop := NewClaimLoop(Config{
		ClaimInterval:     10 * time.Millisecond,
		ClaimIntervalIdle: 10 * time.Millisecond,
	}, "ws-1", Identity{WorkspaceID: "ws-1", Token: "upstream-token", DaemonID: "foreman-ws-1"}, up, disp)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = loop.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, ok := reg.Get("t1"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("claim loop did not queue the claimed task")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) == 0 {
		t.Fatal("no claim request reached the upstream")
	}
	if bodies[0]["daemon_id"] != "foreman-ws-1" {
		t.Fatalf("claim daemon_id = %v, want foreman-ws-1", bodies[0]["daemon_id"])
	}
	ids, _ := bodies[0]["runtime_ids"].([]any)
	if len(ids) != 1 || ids[0] != "rt-1" {
		t.Fatalf("claim runtime_ids = %v, want [rt-1]", ids)
	}
	if !strings.Contains(lastCaps, "new-cap-v1") {
		t.Fatalf("claim capabilities = %q, want the daemon's observed set", lastCaps)
	}
}
