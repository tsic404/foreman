package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/observability"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/rules"
	"github.com/tsic404/foreman/internal/scheduler"
)

// surfaceLifecycleEnvironments records the slot transitions the rules binder
// drives. The remaining environment face answers empty reads.
type surfaceLifecycleEnvironments struct {
	released  []string
	isolated  []string
	podClosed []string
	err       error
}

func (e *surfaceLifecycleEnvironments) List(context.Context, environment.Filter, environment.Grant) ([]environment.EnvironmentView, error) {
	return nil, nil
}

func (e *surfaceLifecycleEnvironments) AcquireSlot(_ context.Context, _ environment.ID, slotID string) (environment.Slot, error) {
	return environment.Slot{ID: slotID}, nil
}

func (e *surfaceLifecycleEnvironments) ReleaseSlot(_ context.Context, id environment.ID, slotID string, cleanupConfirmed bool) (environment.Slot, error) {
	e.released = append(e.released, fmt.Sprintf("%s/%s/%v", id, slotID, cleanupConfirmed))
	if e.err != nil {
		return environment.Slot{}, e.err
	}
	return environment.Slot{ID: slotID}, nil
}

func (e *surfaceLifecycleEnvironments) ReleaseSlotOnPodClosed(_ context.Context, id environment.ID, slotID string) (environment.Slot, error) {
	e.podClosed = append(e.podClosed, fmt.Sprintf("%s/%s", id, slotID))
	if e.err != nil {
		return environment.Slot{}, e.err
	}
	return environment.Slot{ID: slotID}, nil
}

func (e *surfaceLifecycleEnvironments) IsolateSlot(_ context.Context, id environment.ID, slotID string) (environment.Slot, error) {
	e.isolated = append(e.isolated, fmt.Sprintf("%s/%s", id, slotID))
	if e.err != nil {
		return environment.Slot{}, e.err
	}
	return environment.Slot{ID: slotID, State: environment.SlotIsolated}, nil
}

func TestRulesSurface__BuildsTheServiceAndItsGatedAdminRoutes(t *testing.T) {
	dir := t.TempDir()
	getenv := surfaceGetenv(map[string]string{EnvRulesStateFile: filepath.Join(dir, "rules.json")})
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	service, admin, err := newRulesSurface(
		getenv,
		surfaceEnvironmentService(t),
		surfaceCatalogService(t, catalog.NewMemoryStore()),
		surfaceReleaseService(t, release.NewMemoryStore()),
		configService,
		nil,
		func(runtimeID string) (string, bool) {
			return registry.RuntimeIdentityKey("omp", "primary"), runtimeID != ""
		},
		func(context.Context, string) (string, bool) { return "atlas", true },
		"foreman", nil, quietLogger(),
	)
	if err != nil {
		t.Fatalf("newRulesSurface: %v", err)
	}
	if service == nil || admin == nil {
		t.Fatal("newRulesSurface returned no service or no admin surface")
	}

	rec := httptest.NewRecorder()
	admin.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/rules", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /admin/rules without a credential = %d, want 401", rec.Code)
	}

	gate := observability.NewCredentialGate([]observability.OpsCredential{
		{Token: "wide-token"},
		{Token: "scope-token", Scopes: []observability.Scope{{ServerID: "atlas", WorkspaceID: "ws-a"}}},
	})
	for token, want := range map[string]int{"wide-token": http.StatusOK, "scope-token": http.StatusOK} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/admin/rules", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		gate.Wrap(admin).ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("GET /admin/rules with %s = %d, want %d", token, rec.Code, want)
		}
	}
}

func TestRulesSurface__RefusesAnUnreadableStateDocument(t *testing.T) {
	dir := t.TempDir()
	configService, err := agentconfig.New(agentconfig.Config{Store: agentconfig.NewMemoryStore(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("agentconfig.New: %v", err)
	}
	service, admin, err := newRulesSurface(
		surfaceGetenv(map[string]string{EnvRulesStateFile: dir}),
		surfaceEnvironmentService(t),
		surfaceCatalogService(t, catalog.NewMemoryStore()),
		surfaceReleaseService(t, release.NewMemoryStore()),
		configService,
		nil,
		func(string) (string, bool) { return "", false },
		func(context.Context, string) (string, bool) { return "", false },
		"foreman", nil, quietLogger(),
	)
	if err == nil {
		t.Fatal("a directory as the rule document was accepted")
	}
	if service != nil || admin != nil {
		t.Fatal("a refused construction returned a service or an admin surface")
	}
}

func TestRulesBinder__ForwardsEachSlotTransitionToTheRuleService(t *testing.T) {
	ctx := context.Background()
	environments := &surfaceLifecycleEnvironments{}
	service, err := rules.New(rules.Config{
		Environments: environments, Catalog: twoSourceCatalog{}, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("rules.New: %v", err)
	}
	binder := rulesBinder{service: service}
	binding := scheduler.EnvironmentBinding{EnvironmentID: "build-a", SlotID: "slot-1", RuleID: "rule-1"}

	if err := binder.Release(ctx, binding); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if len(environments.released) != 1 || environments.released[0] != "build-a/slot-1/false" {
		t.Fatalf("released = %v, want one unconfirmed release", environments.released)
	}

	if err := binder.Isolate(ctx, binding); err != nil {
		t.Fatalf("Isolate: %v", err)
	}
	if len(environments.isolated) != 1 || environments.isolated[0] != "build-a/slot-1" {
		t.Fatalf("isolated = %v, want one isolation", environments.isolated)
	}

	if err := binder.ReleaseAfterPodClosed(ctx, binding); err != nil {
		t.Fatalf("ReleaseAfterPodClosed: %v", err)
	}
	if len(environments.podClosed) != 1 || environments.podClosed[0] != "build-a/slot-1" {
		t.Fatalf("pod closed = %v, want one completed release", environments.podClosed)
	}

	// A binding with no environment or slot is a no-op, not a ledger write.
	if err := binder.Release(ctx, scheduler.EnvironmentBinding{}); err != nil {
		t.Fatalf("Release(empty): %v", err)
	}
	if len(environments.released) != 1 {
		t.Fatalf("released after an empty binding = %v, want no extra call", environments.released)
	}
}

func TestRulesBinder__ReturnsTheRegistryFailureUnchanged(t *testing.T) {
	ctx := context.Background()
	sentinel := errors.New("environment ledger is unavailable")
	environments := &surfaceLifecycleEnvironments{err: sentinel}
	service, err := rules.New(rules.Config{
		Environments: environments, Catalog: twoSourceCatalog{}, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("rules.New: %v", err)
	}
	binder := rulesBinder{service: service}
	binding := scheduler.EnvironmentBinding{EnvironmentID: "build-a", SlotID: "slot-1", RuleID: "rule-1"}

	if err := binder.Release(ctx, binding); !errors.Is(err, sentinel) {
		t.Fatalf("Release err = %v, want the registry failure", err)
	}
	if err := binder.Isolate(ctx, binding); !errors.Is(err, sentinel) {
		t.Fatalf("Isolate err = %v, want the registry failure", err)
	}
	if err := binder.ReleaseAfterPodClosed(ctx, binding); !errors.Is(err, sentinel) {
		t.Fatalf("ReleaseAfterPodClosed err = %v, want the registry failure", err)
	}
}
