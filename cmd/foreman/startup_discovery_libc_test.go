package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/proxy"
)

// TestControlPlaneDiscoveryProbesTheLibcKeyedPublishedArtifact: an Agent CLI
// published only as a libc-qualified artifact must still bind on startup. The
// bound probe has to run the exact payload the deployment's carrier provides,
// so trust and the declared runtime come from the glibc entry rather than a
// bare os/arch entry the release never published (V2-C20).
func TestControlPlaneDiscoveryProbesTheLibcKeyedPublishedArtifact(t *testing.T) {
	const payload = "glibc-keyed-omp-payload"

	var registrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/daemon/register" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		registrations.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"runtimes": []map[string]any{{
				"id": "rid-omp", "name": "omp", "provider": "omp",
				"status": "online", "profile_id": "primary",
			}},
		})
	}))
	defer server.Close()

	client := startupTestClient(t, server.URL)
	clientSet, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	catalogService, err := startupTestCatalog(t, server.URL)
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	releaseService := verifiedLibcReleaseService(t, "atlas", "omp", "1.0.0", "glibc", []byte(payload))
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	if _, err := configService.Write(context.Background(), agentconfig.Scope{
		ServerID: "atlas", WorkspaceID: "ws-a", Backend: "omp", Profile: "primary",
	}, agentconfig.WriteRequest{
		SecretRef: "omp-primary", FileName: "config.json",
		Config: json.RawMessage(`{"provider":"omp"}`),
	}, "ops"); err != nil {
		t.Fatalf("config Write: %v", err)
	}
	adapter := &boundTrustedAdapter{trustedAdapter: trustedAdapter{name: "omp"}, payload: payload}
	discoveryService, err := startupTestDiscovery(t,
		discovery.AdapterRegistration{Adapter: adapter},
	)
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	if _, err := discoveryService.VerifyAdapter(context.Background(), "omp"); err != nil {
		t.Fatalf("VerifyAdapter: %v", err)
	}
	discoverer := newControlPlaneDiscovery(
		catalogService, releaseService, discoveryService, configService, clientSet,
		slog.New(slog.NewTextHandler(io.Discard, nil)), nil,
	)
	out, err := discoverer.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if string(adapter.probed) != payload {
		t.Fatalf("bound probe bytes = %q, want the glibc artifact's payload %q", adapter.probed, payload)
	}
	if status := startupAdapterStatus(t, discoveryService, "omp"); !status.Trusted {
		t.Fatalf("adapter = %+v, want trusted from the libc-keyed published payload", status)
	}
	if got := registrations.Load(); got != 1 {
		t.Fatalf("registrations = %d, want 1", got)
	}
	declaration, ok := out["ws-a"]
	if !ok || len(declaration.Runtimes) != 1 || declaration.Runtimes[0].Name != "omp" ||
		declaration.Runtimes[0].Version != "1.0.0" {
		t.Fatalf("discoveries = %+v, want the verified omp runtime", out)
	}
}
