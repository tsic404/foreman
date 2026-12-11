package catalog_test

import (
	"context"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
)

// TestDirectory__CropsRowsToWorkspaceAndGrant pins the read model's filtering:
// one workspace filter narrows every row family, and a scoped grant hides the
// rows of another workspace without leaking their counts.
func TestDirectory__CropsRowsToWorkspaceAndGrant(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	ctx := context.Background()

	full, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	if len(full.Workspaces) != 2 || len(full.Projects) != 1 || len(full.Agents) != 4 || len(full.Runtimes) != 3 {
		t.Fatalf("directory rows = %d/%d/%d/%d, want 2/1/4/3",
			len(full.Workspaces), len(full.Projects), len(full.Agents), len(full.Runtimes))
	}

	core, err := service.Directory(ctx, "atlas", "ws-core", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory ws-core: %v", err)
	}
	if len(core.Workspaces) != 1 || core.Workspaces[0].WorkspaceID != "ws-core" {
		t.Fatalf("workspace filter = %+v, want only ws-core", core.Workspaces)
	}
	if len(core.Projects) != 1 || len(core.Agents) != 3 || len(core.Runtimes) != 2 {
		t.Fatalf("workspace rows = %d/%d/%d, want the ws-core families", len(core.Projects), len(core.Agents), len(core.Runtimes))
	}

	dev, err := service.Directory(ctx, "atlas", "", catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-dev"}}})
	if err != nil {
		t.Fatalf("Directory ws-dev grant: %v", err)
	}
	if len(dev.Workspaces) != 1 || dev.Workspaces[0].WorkspaceID != "ws-dev" {
		t.Fatalf("grant filter = %+v, want only ws-dev", dev.Workspaces)
	}
	if len(dev.Projects) != 0 || len(dev.Agents) != 1 || len(dev.Runtimes) != 1 {
		t.Fatalf("grant rows = %d/%d/%d, want the ws-dev families", len(dev.Projects), len(dev.Agents), len(dev.Runtimes))
	}

	// The agent rows state the actual binding and split the runtime candidates
	// by this deployment's set.
	managed := agentRow(t, full, "ws-core", "agent-managed")
	if !managed.RuntimeBound || managed.Management != string(catalog.ManagedForeman) {
		t.Fatalf("managed agent = %+v", managed)
	}
	if len(managed.ForemanRuntimes) != 1 || managed.ForemanRuntimes[0].RuntimeID != "rt-foreman" {
		t.Fatalf("foreman candidates = %+v", managed.ForemanRuntimes)
	}
	if len(managed.UnmanagedRuntimes) != 1 || managed.UnmanagedRuntimes[0].RuntimeID != "rt-outside" {
		t.Fatalf("unmanaged candidates = %+v", managed.UnmanagedRuntimes)
	}
	unbound := agentRow(t, full, "ws-core", "agent-unbound")
	if unbound.RuntimeBound || unbound.Management != string(catalog.ManagedUnbound) {
		t.Fatalf("unbound agent = %+v", unbound)
	}
	if !unbound.WriteBack.Enabled {
		t.Fatalf("unbound agent editor = %+v, want it enabled", unbound.WriteBack)
	}
}

// TestDirectoryClosesBindingOnAConfirmedDeletion proves a removed agent stays
// visible as a tombstone row and that its binding editor is closed with a
// reason, while the tombstone is cropped to the grant.
func TestDirectory__ClosesBindingOnAConfirmedDeletion(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	ctx := context.Background()

	catalogCore := upstream.Catalogs["ws-core"]
	kept := catalogCore.Agents[:0]
	for _, agent := range catalogCore.Agents {
		if agent.ID != "agent-outside" {
			kept = append(kept, agent)
		}
	}
	catalogCore.Agents = kept
	upstream.Catalogs["ws-core"] = catalogCore
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("second Sync: %v", err)
	}

	directory, err := service.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	for _, row := range directory.Agents {
		if row.WorkspaceID == "ws-core" && row.AgentID == "agent-outside" {
			t.Fatalf("a removed agent still has a directory row: %+v", row)
		}
	}
	found := false
	for _, tombstone := range directory.Tombstones {
		if tombstone.Kind == string(catalog.TombstoneAgent) && tombstone.ID == "agent-outside" {
			found = true
			if tombstone.WorkspaceID != "ws-core" || tombstone.Generation != directory.Generation {
				t.Fatalf("tombstone = %+v, want the ws-core row at generation %d", tombstone, directory.Generation)
			}
		}
	}
	if !found {
		t.Fatalf("tombstones = %+v, want the removed agent", directory.Tombstones)
	}

	dev, err := service.Directory(ctx, "atlas", "", catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-dev"}}})
	if err != nil {
		t.Fatalf("Directory ws-dev: %v", err)
	}
	if len(dev.Tombstones) != 0 {
		t.Fatalf("ws-dev grant saw another workspace's tombstones: %+v", dev.Tombstones)
	}

	// The other state the console renders is a row that still exists while a
	// tombstone confirms its deletion: visible, with its editor closed.
	store := catalog.NewMemoryStore()
	ctx = context.Background()
	if err := store.PutSource(ctx, catalog.Source{
		ID: "atlas", URL: "https://atlas.example.test",
		Connection: catalog.ConnectionOK, Sync: catalog.SyncOK, Generation: 1,
	}); err != nil {
		t.Fatalf("PutSource: %v", err)
	}
	if err := store.PutSnapshot(ctx, catalog.Snapshot{
		ServerID: "atlas", SyncedAt: timeAt(), Generation: 1,
		Workspaces: []catalog.Workspace{{ID: "ws-core", Name: "core"}},
		Agents:     []catalog.Agent{{WorkspaceID: "ws-core", ID: "agent-gone", Name: "dev", RuntimeID: "rt-foreman", RuntimeBound: true}},
		Tombstones: []catalog.Tombstone{{Kind: catalog.TombstoneAgent, WorkspaceID: "ws-core", ID: "agent-gone", RemovedAt: timeAt(), Generation: 1}},
	}); err != nil {
		t.Fatalf("PutSnapshot: %v", err)
	}
	tombstonedService, err := catalog.New(catalog.Config{Store: store, Upstream: upstream})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	tombstoned, err := tombstonedService.Directory(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	gone := agentRow(t, tombstoned, "ws-core", "agent-gone")
	if !gone.Tombstoned {
		t.Fatalf("agent row = %+v, want the tombstone flag", gone)
	}
	if gone.WriteBack.Enabled || gone.WriteBack.Reason == "" {
		t.Fatalf("tombstoned agent editor = %+v, want closed with a reason", gone.WriteBack)
	}
}

// TestAgentsListsAcrossSourcesAndFilters covers the cross-source Agent read:
// every visible source contributes, and the source and workspace parameters
// narrow the answer without widening the grant.
func TestAgents__ListsAcrossSourcesAndFilters(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	ctx := context.Background()
	register(t, service, "harbor", false)
	if _, err := service.Sync(ctx, "harbor"); err != nil {
		t.Fatalf("harbor Sync: %v", err)
	}
	register(t, service, "empty", false)

	all, err := service.Agents(ctx, "", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Agents: %v", err)
	}
	if len(all) != 8 {
		t.Fatalf("agents = %d, want the two synced sources' rows", len(all))
	}
	for _, row := range all {
		if row.ServerID == "empty" {
			t.Fatalf("an unsynced source contributed an agent row: %+v", row)
		}
	}
	one, err := service.Agents(ctx, "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Agents atlas: %v", err)
	}
	if len(one) != 4 {
		t.Fatalf("atlas agents = %d, want 4", len(one))
	}
	workspace, err := service.Agents(ctx, "", "ws-core", catalog.Grant{})
	if err != nil {
		t.Fatalf("Agents ws-core: %v", err)
	}
	if len(workspace) != 6 {
		t.Fatalf("ws-core agents = %d, want the three rows of each source", len(workspace))
	}
	cropped, err := service.Agents(ctx, "", "", catalog.Grant{Scopes: []catalog.Scope{{ServerID: "harbor", WorkspaceID: "ws-dev"}}})
	if err != nil {
		t.Fatalf("Agents cropped: %v", err)
	}
	if len(cropped) != 1 || cropped[0].ServerID != "harbor" || cropped[0].WorkspaceID != "ws-dev" {
		t.Fatalf("cropped agents = %+v, want the single harbor/ws-dev row", cropped)
	}
}

// TestAudit__CropsSourceLevelRowsToTheGrant pins the audit read: the deployment
// credential sees source-level actions, a workspace-bound one sees only its
// own workspace rows, and the newest row leads.
func TestAudit__CropsSourceLevelRowsToTheGrant(t *testing.T) {
	upstream := seededUpstream()
	service := bindingService(t, upstream)
	ctx := context.Background()
	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
		ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
	}, "ops-credential")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingApplied {
		t.Fatalf("binding = %+v, want applied", outcome)
	}

	all, err := service.Audit(ctx, "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if len(all) < 3 {
		t.Fatalf("audit rows = %d, want register, sync and binding", len(all))
	}
	if all[0].Action != catalog.AuditBindingWrite || all[0].OldRuntimeID != "rt-outside" || all[0].NewRuntimeID != "rt-foreman" {
		t.Fatalf("newest row = %+v, want the binding write", all[0])
	}

	scoped, err := service.Audit(ctx, "", catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}}})
	if err != nil {
		t.Fatalf("Audit scoped: %v", err)
	}
	if len(scoped) != 1 || scoped[0].Action != catalog.AuditBindingWrite {
		t.Fatalf("scoped audit = %+v, want only the workspace binding row", scoped)
	}
	if scoped[0].WorkspaceID != "ws-core" || scoped[0].Actor != "ops-credential" {
		t.Fatalf("scoped row = %+v", scoped[0])
	}

	none, err := service.Audit(ctx, "harbor", catalog.Grant{})
	if err != nil {
		t.Fatalf("Audit harbor: %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("harbor audit = %+v, want none", none)
	}
}
