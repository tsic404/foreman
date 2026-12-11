package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
)

// surfaceCLIGetenv answers the CLI, configuration and discovery state keys
// with documents under one test directory.
func surfaceCLIGetenv(dir string) func(string) string {
	return surfaceGetenv(map[string]string{
		EnvCLIStateFile:         filepath.Join(dir, "cli-releases.json"),
		EnvCLIArtifactCacheDir:  filepath.Join(dir, "cli-cache"),
		EnvAgentConfigStateFile: filepath.Join(dir, "agent-configs.json"),
		EnvDiscoveryStateFile:   filepath.Join(dir, "discovery.json"),
		EnvOMPBinary:            "/nonexistent/foreman-omp",
	})
}

func TestCLISurface__BuildsTheManagementRouterOverTheThreeServices(t *testing.T) {
	dir := t.TempDir()
	getenv := surfaceCLIGetenv(dir)
	catalogService := surfaceCatalogService(t, catalog.NewMemoryStore())
	catalogAdmin := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("catalog"))
	})
	clientSet, err := proxy.NewClientSet(startupTestClient(t, "https://atlas.example.test"))
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	reg := registry.New(func() time.Time { return time.Now() })
	root, releaseService, discoveryService, configService, err := newCLISurface(
		getenv, catalogService, catalogAdmin, clientSet, reg, nil, quietLogger())
	if err != nil {
		t.Fatalf("newCLISurface: %v", err)
	}
	if root == nil || releaseService == nil || discoveryService == nil || configService == nil {
		t.Fatal("newCLISurface returned a nil router or service")
	}

	rec := httptest.NewRecorder()
	root.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/servers", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "catalog" {
		t.Fatalf("GET /admin/servers = %d %q, want the catalog admin", rec.Code, rec.Body.String())
	}
	// The release surface keeps its own credential check: a request without
	// the ops credential never reaches it.
	rec = httptest.NewRecorder()
	root.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/cli/releases", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /admin/cli/releases without a credential = %d, want 401", rec.Code)
	}

	for _, name := range []string{"omp", "codex", "claude"} {
		status := startupAdapterStatus(t, discoveryService, name)
		if name != "omp" && status.Trusted {
			t.Errorf("adapter %q is trusted, want a declared-unsupported adapter", name)
		}
	}
	if defs, err := releaseService.List(context.Background()); err != nil || len(defs) != 0 {
		t.Fatalf("release List = (%+v, %v), want an empty registry", defs, err)
	}
	if views, err := configService.List(context.Background(), "", ""); err != nil || len(views) != 0 {
		t.Fatalf("config List = (%+v, %v), want an empty registry", views, err)
	}
}

func TestCLISurface__RefusesAnUnreadableStateDocument(t *testing.T) {
	catalogService := surfaceCatalogService(t, catalog.NewMemoryStore())
	clientSet, err := proxy.NewClientSet(startupTestClient(t, "https://atlas.example.test"))
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	reg := registry.New(func() time.Time { return time.Now() })

	for name, key := range map[string]string{
		"release registry":   EnvCLIStateFile,
		"config registry":    EnvAgentConfigStateFile,
		"discovery registry": EnvDiscoveryStateFile,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			values := map[string]string{
				EnvCLIStateFile:         filepath.Join(dir, "cli-releases.json"),
				EnvCLIArtifactCacheDir:  filepath.Join(dir, "cli-cache"),
				EnvAgentConfigStateFile: filepath.Join(dir, "agent-configs.json"),
				EnvDiscoveryStateFile:   filepath.Join(dir, "discovery.json"),
			}
			// A directory is not a state document.
			values[key] = dir
			root, releaseService, discoveryService, configService, err := newCLISurface(
				surfaceGetenv(values), catalogService, nil, clientSet, reg, nil, quietLogger())
			if err == nil {
				t.Fatalf("%s: a directory was accepted as the state document", name)
			}
			if root != nil || releaseService != nil || discoveryService != nil || configService != nil {
				t.Fatalf("%s: a refused construction returned a surface", name)
			}
		})
	}
}

func TestStatePath__PrefersTheConfiguredDocumentOverTheFallback(t *testing.T) {
	if got := statePath(surfaceGetenv(map[string]string{"KEY": " /tmp/state.json "}), "KEY", "/fallback.json"); got != "/tmp/state.json" {
		t.Fatalf("statePath = %q, want the trimmed configured path", got)
	}
	if got := statePath(func(string) string { return "  " }, "KEY", "/fallback.json"); got != "/fallback.json" {
		t.Fatalf("statePath = %q, want the fallback for an empty key", got)
	}
}

func TestManagementRoot__DispatchesEachPrefixToItsOwningSurface(t *testing.T) {
	marker := func(name string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(name))
		})
	}
	root := newManagementRoot(marker("catalog"), marker("release"), marker("config"), marker("discovery"))
	for _, tc := range []struct{ path, want string }{
		{path: "/admin/servers", want: "catalog"},
		{path: "/admin/servers/atlas", want: "catalog"},
		{path: "/admin/agents", want: "catalog"},
		{path: "/admin/overview", want: "catalog"},
		{path: "/admin/audit", want: "catalog"},
		{path: "/admin/cli/releases", want: "release"},
		{path: "/admin/cli-audit", want: "release"},
		{path: "/admin/agent-configs", want: "config"},
		{path: "/admin/agent-configs/atlas", want: "config"},
		{path: "/admin/discovery/requests", want: "discovery"},
	} {
		rec := httptest.NewRecorder()
		root.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != http.StatusOK || rec.Body.String() != tc.want {
			t.Errorf("GET %s = %d %q, want %q", tc.path, rec.Code, rec.Body.String(), tc.want)
		}
	}

	// A missing surface must leave its paths unmounted rather than panic.
	bare := newManagementRoot(nil, nil, nil, nil)
	rec := httptest.NewRecorder()
	bare.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/servers", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /admin/servers without a catalog surface = %d, want 404", rec.Code)
	}
}

func TestReleaseDirectory__ProjectsTheSyncedCatalogWithAdapterBindings(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemoryStore()
	service := surfaceCatalogService(t, store, "rt-managed")
	if err := store.PutSource(ctx, catalog.Source{
		ID: "atlas", URL: "https://atlas.example.test",
		Sync: catalog.SyncOK, Connection: catalog.ConnectionOK, Generation: 2,
	}); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	if err := store.PutSnapshot(ctx, catalog.Snapshot{
		ServerID: "atlas", Generation: 2, SyncedAt: time.Now(),
		Workspaces: []catalog.Workspace{{ID: "ws-a", Name: "Alpha"}},
		Runtimes:   []catalog.Runtime{{WorkspaceID: "ws-a", ID: "rt-managed", Provider: "omp"}},
		Agents: []catalog.Agent{{
			WorkspaceID: "ws-a", ID: "ag-1", Name: "dev",
			RuntimeID: "rt-managed", RuntimeBound: true, Management: catalog.ManagedForeman,
		}},
	}); err != nil {
		t.Fatalf("PutSnapshot: %v", err)
	}
	directory := releaseDirectory{catalog: service}

	source, ok := directory.ReadSource(ctx, "atlas")
	if !ok {
		t.Fatal("ReadSource(atlas) = not found, want the synced source")
	}
	if source.ServerID != "atlas" || !source.Synced || source.Stale {
		t.Fatalf("source = %+v, want a synced, non-stale directory", source)
	}
	if len(source.Workspaces) != 1 || source.Workspaces[0].ID != "ws-a" || source.Workspaces[0].Name != "Alpha" {
		t.Fatalf("workspaces = %+v, want ws-a/Alpha", source.Workspaces)
	}
	if len(source.Agents) != 1 {
		t.Fatalf("agents = %+v, want one agent", source.Agents)
	}
	agent := source.Agents[0]
	if agent.AgentID != "ag-1" || agent.AgentName != "dev" || agent.RuntimeID != "rt-managed" ||
		agent.Adapter != "omp" || !agent.Managed {
		t.Fatalf("agent = %+v, want the runtime's provider and managed class", agent)
	}

	// An unsynced source is handed to the preview as stale with its detail.
	if err := store.PutSource(ctx, catalog.Source{
		ID: "harbor", URL: "https://harbor.example.test",
		Sync: catalog.SyncFailed, Connection: catalog.ConnectionFailed, LastError: "upstream refused",
	}); err != nil {
		t.Fatalf("PutSource(harbor): %v", err)
	}
	stale, ok := directory.ReadSource(ctx, "harbor")
	if !ok {
		t.Fatal("ReadSource(harbor) = not found, want the registered source")
	}
	if stale.Synced || !stale.Stale || stale.Detail != "upstream refused" {
		t.Fatalf("stale source = %+v, want unsynced with the detail", stale)
	}

	if _, ok := directory.ReadSource(ctx, "nowhere"); ok {
		t.Fatal("ReadSource(nowhere) = found, want an unknown source refused")
	}
}

func TestDiscoveryCatalogSource__AnswersAModelListFromTheCachedResult(t *testing.T) {
	ctx := context.Background()
	server, stub := newScopedRuntimeUpstream(t)
	declaration := registry.Discovery{
		CLIVersion: "1.0.0",
		Runtimes: []registry.DiscoveredRuntime{{
			Name: "omp-primary", Type: "omp", Version: "1.0.0", ProfileID: "primary",
		}},
	}
	stub.on("POST", "/api/daemon/register", func(w http.ResponseWriter, _ []byte) {
		writeScopedJSON(w, http.StatusOK, map[string]any{
			"runtimes": []map[string]any{{
				"id": "rid-1", "name": "omp-primary", "provider": "omp",
				"status": "online", "profile_id": "primary",
			}},
			"repos": []map[string]string{}, "repos_version": "abc123", "settings": nil,
		})
	})
	client := proxy.NewClient(proxy.Config{
		ServerURL: server.URL, WorkspaceID: "ws-a", DaemonID: "foreman-ws-a", Version: "test",
	}, "mdt_ws-a")
	client.Declare(declaration)
	if err := client.RegisterWithDiscovery(ctx, declaration); err != nil {
		t.Fatalf("RegisterWithDiscovery: %v", err)
	}

	catalogStore := catalog.NewMemoryStore()
	if err := catalogStore.PutSource(ctx, catalog.Source{ID: "atlas", URL: server.URL}); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	catalogService := surfaceCatalogService(t, catalogStore)
	releaseService := verifiedReleaseServiceVersion(t, "atlas", "omp", "1.0.0", []byte("omp-binary"), true)
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	discoveryService, err := startupTestDiscovery(t,
		discovery.AdapterRegistration{Adapter: trustedAdapter{name: "omp"}})
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	if _, err := discoveryService.VerifyAdapter(ctx, "omp"); err != nil {
		t.Fatalf("VerifyAdapter: %v", err)
	}

	source := newDiscoveryCatalogSource(discoveryService, catalogService, releaseService, configService, client)
	answer, err := source.Catalog(ctx, proxy.CatalogRequest{RuntimeID: "rid-1", RequestID: "req-1"})
	if err != nil {
		t.Fatalf("Catalog: %v", err)
	}
	var body struct {
		Provider string            `json:"provider"`
		Models   []discovery.Model `json:"models"`
	}
	if err := json.Unmarshal(answer.Body, &body); err != nil {
		t.Fatalf("answer body is not JSON: %v (%s)", err, answer.Body)
	}
	if len(body.Models) != 1 || body.Models[0].ID != "m1" {
		t.Fatalf("answer = %s, want the discovered model list", answer.Body)
	}
	if budget := source.MinimumBudget(30 * time.Second); budget != 0 {
		t.Fatalf("MinimumBudget = %v, want zero for a cached answer", budget)
	}
	if _, ok := source.runtimeRef("rid-missing"); ok {
		t.Fatal("runtimeRef(rid-missing) = found, want an undeclared runtime refused")
	}
	if digest := source.cliDigest(ctx, "atlas", "codex", runtime.GOOS+"/"+runtime.GOARCH); digest != "" {
		t.Fatalf("cliDigest for an unregistered adapter = %q, want empty", digest)
	}

	if _, err := source.Catalog(ctx, proxy.CatalogRequest{RuntimeID: "rid-missing"}); err == nil {
		t.Fatal("Catalog with an undeclared runtime = success, want an error")
	}

	otherClient := proxy.NewClient(proxy.Config{
		ServerURL: "https://other.example.test", WorkspaceID: "ws-a",
		DaemonID: "foreman-ws-a", Version: "test",
	}, "mdt_ws-a")
	other := newDiscoveryCatalogSource(discoveryService, catalogService, releaseService, configService, otherClient)
	if _, err := other.Catalog(ctx, proxy.CatalogRequest{RuntimeID: "rid-1"}); err == nil {
		t.Fatal("Catalog for an unregistered source = success, want an error")
	}
}

func TestNoMaterializedConfig__NeverProjectsAContentBody(t *testing.T) {
	path, revision, found, err := (noMaterializedConfig{}).ProjectFile(
		context.Background(), "atlas", "ws-a", "omp", "primary", "attempt-1", t.TempDir())
	if err != nil || found || revision != 0 || path != "" {
		t.Fatalf("ProjectFile = (%q, %d, %v, %v), want no materialized config", path, revision, found, err)
	}
}

func TestRuntimeBindings__ResolvesTheDeclaredAdapterOfOneRuntime(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemoryStore()
	service := surfaceCatalogService(t, store)
	if err := store.PutSource(ctx, catalog.Source{
		ID: "atlas", URL: "https://atlas.example.test",
		Sync: catalog.SyncOK, Connection: catalog.ConnectionOK, Generation: 2,
	}); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	if err := store.PutSnapshot(ctx, catalog.Snapshot{
		ServerID: "atlas", Generation: 2, SyncedAt: time.Now(),
		Workspaces: []catalog.Workspace{{ID: "ws-a", Name: "Alpha"}},
		Runtimes: []catalog.Runtime{
			{WorkspaceID: "ws-a", ID: "rt-managed", Provider: "omp"},
			{WorkspaceID: "ws-a", ID: "rt-unknown-provider"},
		},
	}); err != nil {
		t.Fatalf("PutSnapshot: %v", err)
	}
	bindings := runtimeBindings{catalog: service}

	binding, ok := bindings.RuntimeBinding(ctx, "atlas", "ws-a", "rt-managed")
	if !ok {
		t.Fatal("RuntimeBinding = not found, want the declared runtime")
	}
	if binding.Adapter != "omp" || binding.Platform != runtime.GOOS+"/"+runtime.GOARCH {
		t.Fatalf("binding = %+v, want the omp adapter on the control-plane platform", binding)
	}

	for _, tc := range []struct{ server, workspace, runtime string }{
		{server: "", workspace: "ws-a", runtime: "rt-managed"},
		{server: "atlas", workspace: "", runtime: "rt-managed"},
		{server: "atlas", workspace: "ws-a", runtime: ""},
		{server: "atlas", workspace: "ws-b", runtime: "rt-managed"},
		{server: "atlas", workspace: "ws-a", runtime: "rt-missing"},
		{server: "atlas", workspace: "ws-a", runtime: "rt-unknown-provider"},
	} {
		if _, ok := bindings.RuntimeBinding(ctx, tc.server, tc.workspace, tc.runtime); ok {
			t.Errorf("RuntimeBinding(%q, %q, %q) = found, want refused", tc.server, tc.workspace, tc.runtime)
		}
	}
	if _, ok := (runtimeBindings{}).RuntimeBinding(ctx, "atlas", "ws-a", "rt-managed"); ok {
		t.Fatal("RuntimeBinding without a catalog = found, want refused")
	}
}
