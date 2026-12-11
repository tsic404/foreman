package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/environment/environmenttest"
	"github.com/tsic404/foreman/internal/migration"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/scheduler"
)

// surfaceGetenv answers the state-document keys a surface reads.
func surfaceGetenv(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// surfaceEnvironmentService builds a real registry over the in-memory ledger
// with a probe that reports a healthy rsbx target.
func surfaceEnvironmentService(t *testing.T) *environment.Service {
	t.Helper()
	probe := environmenttest.NewProbe()
	probe.Result = environment.ProbeResult{
		TreeID: "tree-1", Identity: "sha256:tree-1",
		Capabilities: []string{"nix"}, Capacity: 2, Version: "rsbxd-test",
	}
	service, err := environment.New(environment.Config{
		Probe: probe, AllowedTrustDomains: []string{"build"}, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("environment.New: %v", err)
	}
	return service
}

// surfaceCatalogService builds a catalog over the given store. The managed
// runtime ids answer every workspace, which is what the migration and release
// projections read as "Foreman registered this runtime".
func surfaceCatalogService(t *testing.T, store *catalog.MemoryStore, managed ...string) *catalog.Service {
	t.Helper()
	ids := append([]string(nil), managed...)
	service, err := catalog.New(catalog.Config{
		Store: store, Upstream: catalogUpstreamStub{},
		ManagedRuntimeIDs: func(catalog.Source, string) []string { return ids },
		Logger:            quietLogger(),
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	return service
}

// surfaceReleaseService builds the release registry over the given store.
func surfaceReleaseService(t *testing.T, store *release.MemoryStore) *release.Service {
	t.Helper()
	service, err := release.New(release.Config{
		Store: store, Verifier: release.Verifier{Fetcher: release.NewHTTPFetcher()},
		Artifacts: release.NewMemoryArtifactCache(), TickInterval: time.Hour,
		Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("release.New: %v", err)
	}
	return service
}

// surfaceAgentDefinition is one Agent CLI release line with two published
// versions, so the migration projection has versions to enumerate.
func surfaceAgentDefinition(serverID, adapter string) release.Definition {
	platform := release.Platform{OS: "linux", Arch: "amd64"}
	artifact := func(version string) release.Artifact {
		return release.Artifact{Platform: platform, Digest: "SHA256:" + version, Size: 1}
	}
	return release.Definition{
		ID: "omp", Kind: release.KindAgent, Adapter: adapter, ServerID: serverID,
		RequiredPlatforms: []release.Platform{platform},
		Current:           &release.Release{Version: "2.0.0", Generation: 2},
		Releases: []release.Release{
			{Version: "1.0.0", Generation: 1, Artifacts: []release.Artifact{artifact("1.0.0")}},
			{Version: "2.0.0", Generation: 2, Artifacts: []release.Artifact{artifact("2.0.0")}},
		},
	}
}

func TestMigrationEnvironments__ForwardsTheRegistryFacts(t *testing.T) {
	ctx := context.Background()
	service := surfaceEnvironmentService(t)
	if _, err := service.Register(ctx, cmdEnvironmentRegistration("build-a"), "test"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	projection := migrationEnvironments{service: service}

	fact, ok, err := projection.Get(ctx, "build-a")
	if err != nil || !ok {
		t.Fatalf("Get = (%+v, %v, %v), want the registered environment", fact, ok, err)
	}
	if fact.ID != "build-a" || !fact.Registered || !fact.Verified || fact.Phase != string(environment.PhaseActive) {
		t.Fatalf("fact = %+v, want build-a active and verified", fact)
	}

	missing, ok, err := projection.Get(ctx, "build-missing")
	if err != nil || ok || missing != (migration.EnvFact{}) {
		t.Fatalf("Get(missing) = (%+v, %v, %v), want an absent fact", missing, ok, err)
	}

	list, err := projection.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 || list[0].ID != "build-a" {
		t.Fatalf("List = %+v, want the registered environment", list)
	}
}

func TestMigrationCLIs__ForwardsDefinitionsAndVerifiesExactReleases(t *testing.T) {
	ctx := context.Background()
	store := release.NewMemoryStore()
	service := surfaceReleaseService(t, store)
	if err := store.PutDefinition(ctx, surfaceAgentDefinition("atlas", "omp")); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}
	projection := migrationCLIs{service: service}

	fact, ok, err := projection.Get(ctx, "omp")
	if err != nil || !ok {
		t.Fatalf("Get = (%+v, %v, %v), want the definition", fact, ok, err)
	}
	if fact.CLIID != "omp" || fact.ServerID != "atlas" || fact.Kind != string(release.KindAgent) ||
		fact.Adapter != "omp" || fact.CurrentVersion != "2.0.0" {
		t.Fatalf("fact = %+v, want the omp definition's identity", fact)
	}
	if len(fact.Platforms) != 1 || fact.Platforms[0] != "linux/amd64" {
		t.Fatalf("platforms = %v, want linux/amd64", fact.Platforms)
	}
	if len(fact.Versions) != 2 || fact.Versions[0] != "1.0.0" || fact.Versions[1] != "2.0.0" {
		t.Fatalf("versions = %v, want the two published versions", fact.Versions)
	}

	missing, ok, err := projection.Get(ctx, "codex")
	if err != nil || ok || missing.CLIID != "" || len(missing.Versions) != 0 {
		t.Fatalf("Get(codex) = (%+v, %v, %v), want an absent fact", missing, ok, err)
	}

	list, err := projection.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 || list[0].CLIID != "omp" {
		t.Fatalf("List = %+v, want the omp definition", list)
	}

	digest, found, err := projection.Verified(ctx, "omp", "1.0.0", "linux/amd64")
	if err != nil || !found {
		t.Fatalf("Verified = (%q, %v, %v), want the published digest", digest, found, err)
	}
	if digest != "sha256:1.0.0" {
		t.Fatalf("digest = %q, want the lowercased published digest", digest)
	}

	if digest, found, err := projection.Verified(ctx, "omp", "9.9.9", "linux/amd64"); err != nil || found || digest != "" {
		t.Fatalf("Verified(unpublished) = (%q, %v, %v), want no digest", digest, found, err)
	}
	if digest, found, err := projection.Verified(ctx, "codex", "1.0.0", "linux/amd64"); err != nil || found || digest != "" {
		t.Fatalf("Verified(unknown CLI) = (%q, %v, %v), want no digest", digest, found, err)
	}
}

func TestMigrationSecrets__ForwardsTheReferenceAndRevisionOnly(t *testing.T) {
	ctx := context.Background()
	service, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	scope := agentconfig.Scope{ServerID: "atlas", WorkspaceID: "ws-a", Backend: "omp", Profile: "primary"}
	if _, err := service.Write(ctx, scope, agentconfig.WriteRequest{
		SecretRef: "agent-config-secret", FileName: "config.json",
		Config: json.RawMessage(`{"provider":"omp"}`),
	}, "ops"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	projection := migrationSecrets{service: service}

	fact, ok, err := projection.Current(ctx, "atlas", "ws-a", "omp", "primary")
	if err != nil || !ok {
		t.Fatalf("Current = (%+v, %v, %v), want the revision", fact, ok, err)
	}
	if fact.SecretRef != "agent-config-secret" || fact.Revision != 1 {
		t.Fatalf("fact = %+v, want the reference and revision 1", fact)
	}

	if _, ok, err := projection.Current(ctx, "atlas", "ws-a", "omp", "other"); err != nil || ok {
		t.Fatalf("Current(other profile) ok=%v err=%v, want absent", ok, err)
	}

	selections, err := projection.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(selections) != 1 {
		t.Fatalf("List = %+v, want one selection", selections)
	}
	got := selections[0]
	if got.ServerID != "atlas" || got.WorkspaceID != "ws-a" || got.Backend != "omp" ||
		got.Profile != "primary" || got.SecretRef != "agent-config-secret" || got.Revision != 1 {
		t.Fatalf("selection = %+v, want the written scope", got)
	}
}

func TestMigrationCapabilities__AnswersTheTrustTableCaseInsensitively(t *testing.T) {
	ctx := context.Background()
	service, err := startupTestDiscovery(t,
		discovery.AdapterRegistration{Adapter: trustedAdapter{name: "omp"}},
		discovery.AdapterRegistration{
			Adapter: discovery.NewUnsupportedAdapter("codex", "codex app-server protocol is not verified"),
			Reason:  "codex app-server protocol is not verified",
		},
	)
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	if _, err := service.VerifyAdapter(ctx, "omp"); err != nil {
		t.Fatalf("VerifyAdapter: %v", err)
	}
	projection := migrationCapabilities{service: service}

	trusted, reason, err := projection.Trusted(ctx, "OMP")
	if err != nil || !trusted || reason != "" {
		t.Fatalf("Trusted(OMP) = (%v, %q, %v), want a trusted adapter", trusted, reason, err)
	}

	trusted, reason, err = projection.Trusted(ctx, "codex")
	if err != nil || trusted {
		t.Fatalf("Trusted(codex) = (%v, %q, %v), want an untrusted adapter", trusted, reason, err)
	}
	if reason != "codex app-server protocol is not verified" {
		t.Fatalf("reason = %q, want the registration reason", reason)
	}

	trusted, reason, err = projection.Trusted(ctx, "claude")
	if err != nil || trusted || reason != "no adapter with this name is registered" {
		t.Fatalf("Trusted(claude) = (%v, %q, %v), want the unknown-adapter answer", trusted, reason, err)
	}
}

func TestMigrationRegistration__ProvesOnlySyncedManagedFacts(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemoryStore()
	service := surfaceCatalogService(t, store, "rt-managed")
	if err := store.PutSource(ctx, catalog.Source{
		ID: "atlas", URL: "https://atlas.example.test",
		Sync: catalog.SyncOK, Connection: catalog.ConnectionOK, Generation: 3,
	}); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	if err := store.PutSnapshot(ctx, catalog.Snapshot{
		ServerID: "atlas", Generation: 3, SyncedAt: time.Now(),
		Workspaces: []catalog.Workspace{{ID: "ws-a", Name: "Alpha"}},
		Runtimes: []catalog.Runtime{
			{WorkspaceID: "ws-a", ID: "rt-managed", Provider: "omp"},
			{WorkspaceID: "ws-a", ID: "rt-foreign", Provider: "codex"},
		},
		Agents: []catalog.Agent{
			{WorkspaceID: "ws-a", ID: "ag-1", Name: "dev", RuntimeID: "rt-managed", RuntimeBound: true, Management: catalog.ManagedForeman},
			{WorkspaceID: "ws-a", ID: "ag-2", Name: "gone", RuntimeID: "rt-managed", RuntimeBound: true, Management: catalog.ManagedForeman},
		},
		// A tombstoned agent is deleted upstream; it must not count as bound.
		Tombstones: []catalog.Tombstone{{
			Kind: catalog.TombstoneAgent, WorkspaceID: "ws-a", ID: "ag-2", Generation: 3,
		}},
	}); err != nil {
		t.Fatalf("PutSnapshot: %v", err)
	}

	projection := migrationRegistration{service: service}
	fact, err := projection.Registration(ctx, "atlas")
	if err != nil {
		t.Fatalf("Registration: %v", err)
	}
	if !fact.Synced || fact.Generation != 3 {
		t.Fatalf("fact = %+v, want the synced generation 3", fact)
	}
	if fact.Runtimes != 1 || fact.ManagedAgents != 1 {
		t.Fatalf("fact = %+v, want one managed runtime and one live managed agent", fact)
	}

	if err := store.PutSource(ctx, catalog.Source{
		ID: "harbor", URL: "https://harbor.example.test",
		Sync: catalog.SyncFailed, Connection: catalog.ConnectionFailed, LastError: "upstream refused",
	}); err != nil {
		t.Fatalf("PutSource(harbor): %v", err)
	}
	failed, err := projection.Registration(ctx, "harbor")
	if err != nil {
		t.Fatalf("Registration(harbor): %v", err)
	}
	if failed.Synced || failed.Detail != "upstream refused" {
		t.Fatalf("failed fact = %+v, want unsynced with the sanitized detail", failed)
	}

	absent, err := projection.Registration(ctx, "nowhere")
	if err != nil {
		t.Fatalf("Registration(nowhere): %v", err)
	}
	if absent.Detail != "the source is not registered" {
		t.Fatalf("absent fact = %+v, want the unregistered detail", absent)
	}
}

func TestMigrationSurface__BuildsTheServiceAndGatedAdminRoutes(t *testing.T) {
	dir := t.TempDir()
	getenv := surfaceGetenv(map[string]string{
		EnvMigrationStateFile:    filepath.Join(dir, "migrations.json"),
		EnvMigrationDrainTimeout: "45s",
	})
	reg := registry.New(func() time.Time { return time.Now() })
	sched := &scheduler.Scheduler{}
	service, admin, err := newMigrationSurface(
		getenv,
		surfaceCatalogService(t, catalog.NewMemoryStore()),
		surfaceEnvironmentService(t),
		surfaceReleaseService(t, release.NewMemoryStore()),
		func() *agentconfig.Service {
			config, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
			if err != nil {
				t.Fatalf("agentconfig.New: %v", err)
			}
			return config
		}(),
		func() *discovery.Service {
			disc, err := startupTestDiscovery(t, discovery.AdapterRegistration{Adapter: trustedAdapter{name: "omp"}})
			if err != nil {
				t.Fatalf("discovery.New: %v", err)
			}
			return disc
		}(),
		reg, sched, "rsbx@sha256:0000000000000000000000000000000000000000000000000000000000000000",
		func(context.Context) (int, error) { return 1, nil },
		quietLogger(),
	)
	if err != nil {
		t.Fatalf("newMigrationSurface: %v", err)
	}
	if service == nil || admin == nil {
		t.Fatal("newMigrationSurface returned no service or no admin surface")
	}

	rec := httptest.NewRecorder()
	admin.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/migration/claims", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /admin/migration/claims without a credential = %d, want 401", rec.Code)
	}
}

func TestMigrationSurface__RefusesHalfWiredOrInvalidConfiguration(t *testing.T) {
	dir := t.TempDir()
	validEnv := func() map[string]string {
		return map[string]string{EnvMigrationStateFile: filepath.Join(dir, "migrations.json")}
	}
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	discoveryService, err := startupTestDiscovery(t)
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	reg := registry.New(func() time.Time { return time.Now() })
	sched := &scheduler.Scheduler{}
	catalogService := surfaceCatalogService(t, catalog.NewMemoryStore())
	environmentService := surfaceEnvironmentService(t)
	releaseService := surfaceReleaseService(t, release.NewMemoryStore())
	carrier := "rsbx@sha256:0000000000000000000000000000000000000000000000000000000000000000"
	instances := func(context.Context) (int, error) { return 1, nil }

	type args struct {
		getenv      func(string) string
		catalog     *catalog.Service
		environment *environment.Service
		release     *release.Service
		config      *agentconfig.Service
		discovery   *discovery.Service
		registry    *registry.Registry
		scheduler   *scheduler.Scheduler
	}
	base := args{
		getenv: surfaceGetenv(validEnv()), catalog: catalogService, environment: environmentService,
		release: releaseService, config: configService, discovery: discoveryService,
		registry: reg, scheduler: sched,
	}
	call := func(a args) error {
		_, _, err := newMigrationSurface(a.getenv, a.catalog, a.environment, a.release,
			a.config, a.discovery, a.registry, a.scheduler, carrier, instances, quietLogger())
		return err
	}

	for name, mutate := range map[string]func(*args){
		"no getenv":      func(a *args) { a.getenv = nil },
		"no catalog":     func(a *args) { a.catalog = nil },
		"no environment": func(a *args) { a.environment = nil },
		"no release":     func(a *args) { a.release = nil },
		"no config":      func(a *args) { a.config = nil },
		"no discovery":   func(a *args) { a.discovery = nil },
		"no registry":    func(a *args) { a.registry = nil },
		"no scheduler":   func(a *args) { a.scheduler = nil },
	} {
		a := base
		mutate(&a)
		err := call(a)
		if err == nil || err.Error() != "migration: the surface needs the catalog, environment, CLI, configuration, discovery, registry and scheduler faces" {
			t.Errorf("%s: err = %v, want the missing-face refusal", name, err)
		}
	}

	a := base
	a.getenv = surfaceGetenv(map[string]string{
		EnvMigrationStateFile:    filepath.Join(dir, "migrations.json"),
		EnvMigrationDrainTimeout: "0s",
	})
	if err := call(a); err == nil || err.Error() != EnvMigrationDrainTimeout+" must be a positive duration" {
		t.Errorf("zero drain timeout: err = %v, want the positive-duration refusal", err)
	}
	a = base
	a.getenv = surfaceGetenv(map[string]string{EnvMigrationStateFile: dir})
	if err := call(a); err == nil {
		t.Error("a directory as the state document was accepted")
	}
}
