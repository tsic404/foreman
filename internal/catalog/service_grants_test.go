package catalog_test

import (
	"context"
	"errors"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// TestRegisterRequiresResolvableCredentials keeps a registration that cannot
// resolve its credential reference out of the registry, and records a probe
// failure on the source that is stored.
func TestRegister__RequiresResolvableCredentials(t *testing.T) {
	if _, err := catalog.New(catalog.Config{}); err == nil {
		t.Fatal("New accepted a config without an upstream adapter")
	}

	upstream := seededUpstream()
	noCredentials, err := catalog.New(catalog.Config{Upstream: upstream})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := noCredentials.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
	}, "test"); err == nil {
		t.Fatal("Register accepted a deployment without a credential resolver")
	}

	unresolvable, err := catalog.New(catalog.Config{
		Upstream:    upstream,
		Credentials: catalogtest.Credentials{Err: errors.New("missing secret")},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := unresolvable.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
	}, "test"); err == nil {
		t.Fatal("Register stored a source whose credential reference is unreadable")
	}
	if sources, err := unresolvable.List(context.Background()); err != nil || len(sources) != 0 {
		t.Fatalf("refused registration left sources %+v (err %v)", sources, err)
	}

	// A probe that is refused is still registered, with the refusal on its
	// face: the operator can repair the credential and retry.
	probe := seededUpstream()
	probe.ListErr = &catalog.UpstreamError{Op: "list workspaces", Status: 401, Kind: catalog.UpstreamUnauthorized, Message: "revoked"}
	refused, err := catalog.New(catalog.Config{Upstream: probe, Credentials: catalogtest.Credentials{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	view, err := refused.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://atlas.example.test", CredentialRef: "atlas-credential",
	}, "test")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if view.Connection != string(catalog.ConnectionUnauthorized) || view.LastError == "" {
		t.Fatalf("refused probe = %+v, want unauthorized with a reason", view)
	}
	if view.Stale != true {
		t.Fatal("an unverified source does not read as stale")
	}

	probe.ListErr = &catalog.UpstreamError{Op: "list workspaces", Kind: catalog.UpstreamTransient, Message: "connection refused"}
	second, err := refused.Register(context.Background(), catalog.Registration{
		ServerID: "harbor", URL: "https://harbor.example.test", CredentialRef: "harbor-credential",
	}, "test")
	if err != nil {
		t.Fatalf("Register harbor: %v", err)
	}
	if second.Connection != string(catalog.ConnectionFailed) || second.LastError == "" {
		t.Fatalf("transient probe = %+v, want failed with a reason", second)
	}
}

// TestRegisterRefusesOneSourceURLTwice pins the canonical URL comparison: a
// trailing slash or whitespace is the same upstream, so a second id cannot
// claim a run's attribution.
func TestRegister__RefusesOneSourceURLTwice(t *testing.T) {
	service, _ := newService(t, seededUpstream(), false)
	_, err := service.Register(context.Background(), catalog.Registration{
		ServerID: "mirror", URL: "  https://atlas.example.test/  ", CredentialRef: "mirror-credential",
	}, "test")
	if !errors.Is(err, catalog.ErrSourceURLExists) {
		t.Fatalf("Register err = %v, want ErrSourceURLExists", err)
	}
	if _, err := service.Register(context.Background(), catalog.Registration{
		ServerID: "atlas", URL: "https://other.example.test", CredentialRef: "atlas-credential",
	}, "test"); !errors.Is(err, catalog.ErrSourceExists) {
		t.Fatalf("duplicate id err = %v, want ErrSourceExists", err)
	}
}

// TestSourceIDForURLFailsClosedOnAmbiguity resolves one exact upstream URL and
// answers unknown when two records claim it.
func TestSourceIDForURL__FailsClosedOnAmbiguity(t *testing.T) {
	service, _ := newService(t, seededUpstream(), false)
	ctx := context.Background()

	if id, ok := service.SourceIDForURL(ctx, "https://atlas.example.test/"); !ok || id != "atlas" {
		t.Fatalf("SourceIDForURL = %q/%v, want atlas", id, ok)
	}
	if _, ok := service.SourceIDForURL(ctx, "https://elsewhere.example.test"); ok {
		t.Fatal("an unregistered URL resolved to a source")
	}
	if _, ok := service.SourceIDForURL(ctx, ""); ok {
		t.Fatal("an empty URL resolved to a source")
	}

	store := catalog.NewMemoryStore()
	for _, id := range []catalog.ServerID{"a", "b"} {
		if err := store.PutSource(ctx, catalog.Source{ID: id, URL: "https://same.example.test"}); err != nil {
			t.Fatalf("PutSource: %v", err)
		}
	}
	ambiguous, err := catalog.New(catalog.Config{Store: store, Upstream: catalogtest.NewUpstream()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if id, ok := ambiguous.SourceIDForURL(ctx, "https://same.example.test/"); ok {
		t.Fatalf("ambiguous URL resolved to %q", id)
	}
}

// TestGrantForScopesBindsAWorkspaceToItsSingleHolder resolves workspace-only
// scopes against the synced directories and refuses the ambiguous case.
func TestGrantForScopes__BindsAWorkspaceToItsSingleHolder(t *testing.T) {
	service, _ := newService(t, seededUpstream(), false)
	ctx := context.Background()
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	if grant := service.GrantForScopes(ctx, nil); !grant.IsDeploymentWide() {
		t.Fatalf("nil scopes = %+v, want the deployment-wide grant", grant)
	}
	explicit := service.GrantForScopes(ctx, []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}})
	if len(explicit.Scopes) != 1 || explicit.Scopes[0].ServerID != "atlas" {
		t.Fatalf("explicit scope = %+v", explicit.Scopes)
	}
	resolved := service.GrantForScopes(ctx, []catalog.Scope{
		{WorkspaceID: "ws-core"},
		{WorkspaceID: "ws-core"},
		{WorkspaceID: ""},
		{WorkspaceID: "not-a-workspace"},
	})
	if len(resolved.Scopes) != 1 || resolved.Scopes[0].ServerID != "atlas" || resolved.Scopes[0].WorkspaceID != "ws-core" {
		t.Fatalf("workspace-only scope = %+v, want one deduplicated atlas/ws-core pair", resolved.Scopes)
	}

	// A second source holding the same workspace id makes the shorthand
	// ambiguous: silently granting both would cross the server boundary.
	register(t, service, "harbor", false)
	if _, err := service.Sync(ctx, "harbor"); err != nil {
		t.Fatalf("harbor Sync: %v", err)
	}
	ambiguous := service.GrantForScopes(ctx, []catalog.Scope{{WorkspaceID: "ws-core"}})
	if len(ambiguous.Scopes) != 0 {
		t.Fatalf("ambiguous scope = %+v, want no grant", ambiguous.Scopes)
	}
	// An explicit pair still resolves under ambiguity.
	still := service.GrantForScopes(ctx, []catalog.Scope{{ServerID: "harbor", WorkspaceID: "ws-core"}})
	if len(still.Scopes) != 1 || still.Scopes[0].ServerID != "harbor" {
		t.Fatalf("explicit pair under ambiguity = %+v", still.Scopes)
	}
}

// TestGrantHelpers__CropToServerAndWorkspace pins the two pre-filter helpers.
func TestGrantHelpers__CropToServerAndWorkspace(t *testing.T) {
	wide := catalog.Grant{}
	if !wide.AllowsServer("atlas") || !wide.AllowsWorkspace("ws-core") {
		t.Fatal("the deployment-wide grant does not allow every server and workspace")
	}
	narrow := catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}}}
	if !narrow.AllowsServer("atlas") {
		t.Fatal("AllowsServer missed the granted server")
	}
	if narrow.AllowsServer("harbor") {
		t.Fatal("AllowsServer reached an ungranted server")
	}
	if !narrow.AllowsWorkspace("ws-core") || narrow.AllowsWorkspace("ws-dev") {
		t.Fatal("AllowsWorkspace did not crop to the granted workspace")
	}
}
