package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/observability"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
)

func TestCatalogSurface__BuildsTheServiceAndItsGatedAdminRoutes(t *testing.T) {
	dir := t.TempDir()
	credentialsDir := filepath.Join(dir, "credentials")
	if err := os.MkdirAll(credentialsDir, 0o700); err != nil {
		t.Fatalf("mkdir credentials: %v", err)
	}
	if err := os.WriteFile(filepath.Join(credentialsDir, "atlas"), []byte("fmc_atlas"), 0o600); err != nil {
		t.Fatalf("write credential: %v", err)
	}
	stateFile := filepath.Join(dir, "catalog-sources.json")
	getenv := surfaceGetenv(map[string]string{
		EnvCatalogCredentialsDir: credentialsDir,
		EnvCatalogStateFile:      stateFile,
	})
	client := startupTestClient(t, "https://atlas.example.test")
	clientSet, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	reg := registry.New(func() time.Time { return time.Now() })
	service, admin, err := newCatalogService(getenv, clientSet, reg, quietLogger(),
		func(context.Context, catalog.Grant) int { return 4 })
	if err != nil {
		t.Fatalf("newCatalogService: %v", err)
	}
	if service == nil || admin == nil {
		t.Fatal("newCatalogService returned no service or no admin surface")
	}

	ctx := context.Background()
	if _, err := service.Register(ctx, catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas",
	}, "test"); err != nil {
		t.Fatalf("Register through the returned service: %v", err)
	}
	view, ok, err := service.Get(ctx, "atlas")
	if err != nil || !ok || view.URL != "https://atlas.example.test" {
		t.Fatalf("Get = (%+v, %v, %v), want the registered source", view, ok, err)
	}

	rec := httptest.NewRecorder()
	admin.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/servers", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /admin/servers without a credential = %d, want 401", rec.Code)
	}

	gate := observability.NewCredentialGate([]observability.OpsCredential{
		{Token: "wide-token"},
		{Token: "scope-token", Scopes: []observability.Scope{{ServerID: "atlas", WorkspaceID: "ws-a"}}},
	})
	for _, token := range []string{"wide-token", "scope-token"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/admin/servers", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		gate.Wrap(admin).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /admin/servers with %s = %d, want 200", token, rec.Code)
		}
	}
}

func TestCatalogSurface__BuildsWithoutAMountedCredentialDirectory(t *testing.T) {
	dir := t.TempDir()
	getenv := surfaceGetenv(map[string]string{
		EnvCatalogCredentialsDir: filepath.Join(dir, "absent"),
		EnvCatalogStateFile:      filepath.Join(dir, "catalog-sources.json"),
	})
	reg := registry.New(func() time.Time { return time.Now() })
	service, admin, err := newCatalogService(getenv, nil, reg, quietLogger(), nil)
	if err != nil {
		t.Fatalf("newCatalogService without a credential directory: %v", err)
	}
	if service == nil || admin == nil {
		t.Fatal("newCatalogService returned no service or no admin surface")
	}
}

func TestCatalogSurface__RefusesAnUnreadableStateDocument(t *testing.T) {
	dir := t.TempDir()
	getenv := surfaceGetenv(map[string]string{
		EnvCatalogCredentialsDir: filepath.Join(dir, "credentials"),
		// A directory is not a registry document.
		EnvCatalogStateFile: dir,
	})
	reg := registry.New(func() time.Time { return time.Now() })
	service, admin, err := newCatalogService(getenv, nil, reg, quietLogger(), nil)
	if err == nil {
		t.Fatal("a directory as the state document was accepted")
	}
	if service != nil || admin != nil {
		t.Fatal("a refused construction returned a service or an admin surface")
	}
}

func TestOwnRuntimeIDs__MatchesOnlyTheSameServerAndWorkspace(t *testing.T) {
	ctx := context.Background()
	server, stub := newScopedRuntimeUpstream(t)
	registerTwoRuntimes(stub, [2]string{"rid-b1", "rid-b2"})
	client := proxy.NewClient(proxy.Config{
		ServerURL: server.URL, WorkspaceID: "ws-a", DaemonID: "foreman-ws-a", Version: "test",
	}, "mdt_ws-a")
	declaration := twoRuntimeDiscovery()
	client.Declare(declaration)
	if err := client.RegisterWithDiscovery(ctx, declaration); err != nil {
		t.Fatalf("RegisterWithDiscovery: %v", err)
	}
	clientSet, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("NewClientSet: %v", err)
	}
	own := ownRuntimeIDs(clientSet)

	ids := own(catalog.Source{URL: server.URL + "/"}, "ws-a")
	if len(ids) != 2 || ids[0] != "rid-b1" || ids[1] != "rid-b2" {
		t.Fatalf("own runtime ids = %v, want [rid-b1 rid-b2]", ids)
	}
	if ids := own(catalog.Source{URL: server.URL}, "ws-other"); ids != nil {
		t.Fatalf("own runtime ids for another workspace = %v, want none", ids)
	}
	if ids := own(catalog.Source{URL: "https://harbor.example.test"}, "ws-a"); ids != nil {
		t.Fatalf("own runtime ids for another server = %v, want none", ids)
	}
	if ids := ownRuntimeIDs(nil)(catalog.Source{URL: server.URL}, "ws-a"); ids != nil {
		t.Fatalf("own runtime ids without a client set = %v, want none", ids)
	}
}
