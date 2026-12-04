// TC-BIND-03 runtime 编辑以上游回读为准；归属 V2-AC14。
package acceptance

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

func tcbind03Clock() time.Time {
	return time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
}

// tcbind03Upstream is the scripted upstream: two workspaces, one Foreman
// runtime each, and agents on managed, outside and unbound runtimes. The
// conditional-write capability is on because the scenario drives the full
// read/compare/write/read-back protocol.
func tcbind03Upstream() *catalogtest.Upstream {
	upstream := catalogtest.NewUpstream()
	upstream.ConditionalWrite = true
	upstream.RequireWorkspace = true
	upstream.Workspaces = []catalog.Workspace{
		{ID: "ws-core", Name: "core"},
		{ID: "ws-dev", Name: "dev"},
	}
	upstream.Catalogs["ws-core"] = catalogtest.Catalog{
		Projects: []catalog.Project{{WorkspaceID: "ws-core", ID: "proj-1", Title: "foreman"}},
		Runtimes: []catalog.Runtime{
			{WorkspaceID: "ws-core", ID: "rt-foreman", Name: "foreman", Provider: "multica"},
			{WorkspaceID: "ws-core", ID: "rt-outside", Name: "outside", Provider: "multica"},
		},
		Agents: []catalogtest.Agent{
			{WorkspaceID: "ws-core", ID: "agent-managed", Name: "dev", RuntimeID: "rt-foreman", Bound: true},
			{WorkspaceID: "ws-core", ID: "agent-outside", Name: "dev", RuntimeID: "rt-outside", Bound: true},
			{WorkspaceID: "ws-core", ID: "agent-unbound", Name: "dev"},
		},
	}
	upstream.Catalogs["ws-dev"] = catalogtest.Catalog{
		Runtimes: []catalog.Runtime{{WorkspaceID: "ws-dev", ID: "rt-foreman-dev", Name: "foreman", Provider: "multica"}},
		Agents: []catalogtest.Agent{
			{WorkspaceID: "ws-dev", ID: "agent-managed-dev", Name: "dev", RuntimeID: "rt-foreman-dev", Bound: true},
		},
	}
	for _, entry := range upstream.Catalogs {
		for _, agent := range entry.Agents {
			upstream.Agents[agent.ID] = agent
		}
	}
	return upstream
}

// tcbind03ManagedRuntimes declares the Foreman runtimes per workspace. It is
// the management-classification seam, not a local intention.
func tcbind03ManagedRuntimes(_ catalog.Source, workspaceID string) []string {
	switch workspaceID {
	case "ws-core":
		return []string{"rt-foreman"}
	case "ws-dev":
		return []string{"rt-foreman-dev"}
	}
	return nil
}

// tcbind03Service builds the production catalog service over a fresh memory
// store, registers one source through the service's own validation path and
// syncs it.
func tcbind03Service(t *testing.T, upstream *catalogtest.Upstream) *catalog.Service {
	t.Helper()
	service, err := catalog.New(catalog.Config{
		Upstream:          upstream,
		Credentials:       catalogtest.Credentials{},
		Clock:             tcbind03Clock,
		ManagedRuntimeIDs: tcbind03ManagedRuntimes,
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	autoSync := false
	period := 60
	if _, err := service.Register(context.Background(), catalog.Registration{
		ServerID:          "atlas",
		URL:               "https://atlas.example.test",
		CredentialRef:     "atlas-credential",
		AutoSync:          &autoSync,
		SyncPeriodSeconds: &period,
	}, "test"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, err := service.Sync(context.Background(), "atlas"); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	return service
}

func tcbind03ManagedCount(t *testing.T, service *catalog.Service) int {
	t.Helper()
	view, err := service.Overview(context.Background(), catalog.Grant{})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	return view.Counts.Agents
}

func tcbind03Directory(t *testing.T, service *catalog.Service) catalog.DirectoryView {
	t.Helper()
	dir, err := service.Directory(context.Background(), "atlas", "", catalog.Grant{})
	if err != nil {
		t.Fatalf("Directory: %v", err)
	}
	return dir
}

func tcbind03AgentRow(t *testing.T, dir catalog.DirectoryView, workspaceID, agentID string) catalog.AgentView {
	t.Helper()
	for _, row := range dir.Agents {
		if row.WorkspaceID == workspaceID && row.AgentID == agentID {
			return row
		}
	}
	t.Fatalf("agent %s/%s not found in %+v", workspaceID, agentID, dir.Agents)
	return catalog.AgentView{}
}

func tcbind03RuntimeIDs(dir catalog.DirectoryView) map[string]bool {
	ids := map[string]bool{}
	for _, runtime := range dir.Runtimes {
		ids[runtime.RuntimeID] = true
	}
	return ids
}

func tcbind03AgentIDs(dir catalog.DirectoryView) map[string]bool {
	ids := map[string]bool{}
	for _, agent := range dir.Agents {
		ids[agent.WorkspaceID+"/"+agent.AgentID] = true
	}
	return ids
}

func tcbind03AssertNoLocalSuccess(t *testing.T, service *catalog.Service, outcome catalog.BindingOutcome, want catalog.BindingResult) {
	t.Helper()
	if outcome.Result != want {
		t.Fatalf("result = %q (%s), want %q", outcome.Result, outcome.Detail, want)
	}
	if code := catalog.BindingStatusCode(outcome.Result); code == 200 {
		t.Fatalf("%q answered 200", outcome.Result)
	}
	if got := tcbind03ManagedCount(t, service); got != 2 {
		t.Fatalf("managed agents = %d, want the count unchanged", got)
	}
}

// Success is only the value the upstream read-back shows. A 2xx write whose
// read-back still reports the previous runtime is not_applied, not success.
func TestBindingWrite__SucceedsOnlyAfterUpstreamReadBack(t *testing.T) {
	ctx := context.Background()

	t.Run("read-back confirms the requested runtime", func(t *testing.T) {
		upstream := tcbind03Upstream()
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		if outcome.Result != catalog.BindingApplied || catalog.BindingStatusCode(outcome.Result) != 200 {
			t.Fatalf("outcome = %+v, want applied/200", outcome)
		}
		if outcome.PreviousRuntimeID != "rt-outside" || outcome.ObservedRuntimeID != "rt-foreman" {
			t.Fatalf("outcome runtimes = %q -> %q, want rt-outside -> rt-foreman", outcome.PreviousRuntimeID, outcome.ObservedRuntimeID)
		}
		if outcome.Management != catalog.ManagedForeman {
			t.Fatalf("management = %q, want the read-back's managed class", outcome.Management)
		}
		if upstream.Writes != 1 {
			t.Fatalf("writes = %d, want exactly one conditional write", upstream.Writes)
		}
		if got := tcbind03ManagedCount(t, service); got != 3 {
			t.Fatalf("managed agents = %d, want the confirmed value counted", got)
		}
		row := tcbind03AgentRow(t, tcbind03Directory(t, service), "ws-core", "agent-outside")
		if row.RuntimeID != "rt-foreman" || row.Management != string(catalog.ManagedForeman) {
			t.Fatalf("local row = %+v, want the confirmed runtime", row)
		}
	})

	t.Run("accepted but not applied", func(t *testing.T) {
		upstream := tcbind03Upstream()
		upstream.WriteApplies = func(string, string) bool { return false }
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		tcbind03AssertNoLocalSuccess(t, service, outcome, catalog.BindingNotApplied)
		if outcome.ObservedRuntimeID != "rt-outside" {
			t.Fatalf("observed runtime = %q, want the unchanged upstream value", outcome.ObservedRuntimeID)
		}
		row := tcbind03AgentRow(t, tcbind03Directory(t, service), "ws-core", "agent-outside")
		if row.RuntimeID != "rt-outside" {
			t.Fatalf("local row = %+v, want the unchanged upstream value", row)
		}
	})
}

// Refusal, timeout and competing edits never answer success. A timeout is
// settled by exactly one read-back and never by a blind second write.
func TestBindingRefusalTimeoutOrCompetingEdit__NeverShowsSuccess(t *testing.T) {
	ctx := context.Background()

	t.Run("upstream refusal", func(t *testing.T) {
		upstream := tcbind03Upstream()
		upstream.WriteErr = &catalog.UpstreamError{Op: "put agent", Status: 422, Kind: catalog.UpstreamRejected, Message: "runtime not in workspace"}
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		tcbind03AssertNoLocalSuccess(t, service, outcome, catalog.BindingRejected)
		if outcome.UpstreamStatus != 422 {
			t.Fatalf("upstream status = %d, want 422", outcome.UpstreamStatus)
		}
		if upstream.Writes != 1 {
			t.Fatalf("writes = %d, want one attempt and no blind retry", upstream.Writes)
		}
	})

	t.Run("timeout is reconciled once", func(t *testing.T) {
		upstream := tcbind03Upstream()
		upstream.WriteErr = &catalog.UpstreamError{Op: "put agent", Kind: catalog.UpstreamTransient, Message: "request failed"}
		upstream.ReadErr = &catalog.UpstreamError{Op: "get agent", Kind: catalog.UpstreamTransient, Message: "request failed"}
		upstream.ReadErrAfter = 1
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		tcbind03AssertNoLocalSuccess(t, service, outcome, catalog.BindingUnknown)
		if upstream.Writes != 1 {
			t.Fatalf("writes = %d, want exactly one: a timeout is never repeated blindly", upstream.Writes)
		}
		if upstream.Reads != 2 {
			t.Fatalf("reads = %d, want the comparison read plus one reconcile read", upstream.Reads)
		}
	})

	t.Run("timeout then read-back confirms", func(t *testing.T) {
		upstream := tcbind03Upstream()
		upstream.WriteErr = &catalog.UpstreamError{Op: "put agent", Kind: catalog.UpstreamTransient, Message: "request failed"}
		upstream.WriteLandsThenFails = true
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		if outcome.Result != catalog.BindingApplied || catalog.BindingStatusCode(outcome.Result) != 200 {
			t.Fatalf("outcome = %+v, want applied through the read-back", outcome)
		}
		if upstream.Writes != 1 || upstream.Reads != 2 {
			t.Fatalf("writes/reads = %d/%d, want 1/2: one write and one reconcile read", upstream.Writes, upstream.Reads)
		}
		if got := tcbind03ManagedCount(t, service); got != 3 {
			t.Fatalf("managed agents = %d, want the read-back value counted", got)
		}
	})

	t.Run("competing edit before the write", func(t *testing.T) {
		upstream := tcbind03Upstream()
		service := tcbind03Service(t, upstream)
		upstream.SetBinding("agent-outside", "rt-racer")
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		tcbind03AssertNoLocalSuccess(t, service, outcome, catalog.BindingConflict)
		if upstream.WriteHappened || upstream.Writes != 0 {
			t.Fatalf("a competing edit was overwritten: writes=%d", upstream.Writes)
		}
		if outcome.ObservedRuntimeID != "rt-racer" {
			t.Fatalf("observed runtime = %q, want the competing value", outcome.ObservedRuntimeID)
		}
	})

	t.Run("competing edit inside the write window", func(t *testing.T) {
		upstream := tcbind03Upstream()
		upstream.CompetingEditBeforeWrite = "rt-racer"
		service := tcbind03Service(t, upstream)
		outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
			ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
			ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
		}, "operator")
		if err != nil {
			t.Fatalf("SetBinding: %v", err)
		}
		tcbind03AssertNoLocalSuccess(t, service, outcome, catalog.BindingConflict)
		if upstream.Writes != 1 {
			t.Fatalf("writes = %d, want the one conditional attempt", upstream.Writes)
		}
		if got := upstream.Agents["agent-outside"].RuntimeID; got != "rt-racer" {
			t.Fatalf("upstream runtime = %q, want the competing value untouched", got)
		}
	})
}

// A cross-workspace agent id cannot borrow an authorized workspace path: the
// request is rejected before the upstream is read or written.
func TestCrossWorkspaceBinding__CannotBeSmuggled(t *testing.T) {
	ctx := context.Background()
	upstream := tcbind03Upstream()
	service := tcbind03Service(t, upstream)

	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-managed-dev",
		ExpectedRuntimeID: "rt-foreman-dev", RuntimeID: "rt-foreman",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingRejected {
		t.Fatalf("result = %q (%s), want rejected", outcome.Result, outcome.Detail)
	}
	if !strings.Contains(outcome.Detail, "workspace") {
		t.Fatalf("detail = %q, want the workspace mismatch named", outcome.Detail)
	}
	if upstream.Reads != 0 || upstream.Writes != 0 {
		t.Fatalf("reads/writes = %d/%d, want 0/0 for a rejected cross-workspace request", upstream.Reads, upstream.Writes)
	}
	if got := tcbind03ManagedCount(t, service); got != 2 {
		t.Fatalf("managed agents = %d, want the count unchanged", got)
	}
	dir := tcbind03Directory(t, service)
	for _, row := range dir.Agents {
		if row.WorkspaceID == "ws-core" && row.AgentID == "agent-managed-dev" {
			t.Fatalf("the foreign agent was projected into ws-core: %+v", row)
		}
	}
	if upstream.Agents["agent-managed-dev"].RuntimeID != "rt-foreman-dev" {
		t.Fatalf("the foreign agent's upstream binding changed: %+v", upstream.Agents["agent-managed-dev"])
	}
}

// Switching to an unmanaged runtime keeps the exact upstream id, stops the
// agent counting as Foreman-managed, and creates no synthetic runtime or agent.
func TestUnmanagedBindingSwitch__KeepsUpstreamIDAndCreatesNothing(t *testing.T) {
	ctx := context.Background()
	upstream := tcbind03Upstream()
	service := tcbind03Service(t, upstream)

	before := tcbind03Directory(t, service)
	runtimesBefore := tcbind03RuntimeIDs(before)
	agentsBefore := tcbind03AgentIDs(before)
	if got := tcbind03ManagedCount(t, service); got != 2 {
		t.Fatalf("managed agents before the switch = %d, want 2", got)
	}

	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-managed",
		ExpectedRuntimeID: "rt-foreman", RuntimeID: "rt-outside",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingApplied || catalog.BindingStatusCode(outcome.Result) != 200 {
		t.Fatalf("switch outcome = %+v, want applied/200", outcome)
	}
	if outcome.ObservedRuntimeID != "rt-outside" {
		t.Fatalf("observed runtime = %q, want the exact upstream id", outcome.ObservedRuntimeID)
	}
	if outcome.Management != catalog.ManagedUnmanaged {
		t.Fatalf("management = %q, want unmanaged", outcome.Management)
	}
	if got := upstream.Agents["agent-managed"].RuntimeID; got != "rt-outside" {
		t.Fatalf("upstream runtime = %q, want the exact requested id", got)
	}

	for _, other := range []struct{ id, runtime string }{
		{"agent-outside", "rt-outside"},
		{"agent-unbound", ""},
		{"agent-managed-dev", "rt-foreman-dev"},
	} {
		if got := upstream.Agents[other.id].RuntimeID; got != other.runtime {
			t.Fatalf("non-target agent %s runtime = %q, want %q untouched", other.id, got, other.runtime)
		}
	}

	after := tcbind03Directory(t, service)
	row := tcbind03AgentRow(t, after, "ws-core", "agent-managed")
	if row.RuntimeID != "rt-outside" || !row.RuntimeBound || row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("local row after the switch = %+v, want rt-outside/unmanaged", row)
	}
	if got := tcbind03ManagedCount(t, service); got != 1 {
		t.Fatalf("managed agents after the switch = %d, want 1", got)
	}

	// Nothing was synthesized: the runtime and agent sets are exactly what the
	// upstream declared.
	runtimesAfter := tcbind03RuntimeIDs(after)
	if len(runtimesAfter) != len(runtimesBefore) {
		t.Fatalf("runtimes %v -> %v, want no synthetic runtime", runtimesBefore, runtimesAfter)
	}
	for id := range runtimesBefore {
		if !runtimesAfter[id] {
			t.Fatalf("runtime %q disappeared across the switch", id)
		}
	}
	agentsAfter := tcbind03AgentIDs(after)
	if len(agentsAfter) != len(agentsBefore) {
		t.Fatalf("agents %v -> %v, want no synthetic agent", agentsBefore, agentsAfter)
	}
	for id := range agentsBefore {
		if !agentsAfter[id] {
			t.Fatalf("agent %q disappeared across the switch", id)
		}
	}
	for id := range runtimesAfter {
		if strings.Contains(strings.ToLower(id), "unmanaged") {
			t.Fatalf("a synthetic unmanaged runtime was created: %q", id)
		}
	}

	// The upstream now serves the applied value: a later directory read sees
	// the same exact runtime id the read-back confirmed.
	entry := upstream.Catalogs["ws-core"]
	for i := range entry.Agents {
		if entry.Agents[i].ID == "agent-managed" {
			entry.Agents[i].RuntimeID = "rt-outside"
			entry.Agents[i].Bound = true
		}
	}
	upstream.Catalogs["ws-core"] = entry

	// A later sync keeps the read-back value and the unmanaged classification.
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync after the switch: %v", err)
	}
	row = tcbind03AgentRow(t, tcbind03Directory(t, service), "ws-core", "agent-managed")
	if row.RuntimeID != "rt-outside" || row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("published row = %+v, want the confirmed unmanaged binding", row)
	}
	if got := tcbind03ManagedCount(t, service); got != 1 {
		t.Fatalf("managed agents after the sync = %d, want 1", got)
	}

	// The in-flight attempt that the upstream confirmed to rt-foreman keeps
	// its owner; the edited runtime cannot pick it up from the binding.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(original runtime) = %v, %v, want true, true", owned, known)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-outside", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("ClaimOwned(edited runtime) = %v, %v, want false, true", owned, known)
	}
}

// The production HTTP adapter cannot submit a conditional write, so the edit
// surface must stay closed with a reason instead of sending an unconditional
// body that could clobber another administrator's change.
func TestBindingWithoutConditionalWrite__SendsNoWrite(t *testing.T) {
	upstream := tcbind03Upstream()
	upstream.ConditionalWrite = false
	service := tcbind03Service(t, upstream)

	outcome, err := service.SetBinding(context.Background(), catalog.BindingRequest{
		ServerID: "atlas", WorkspaceID: "ws-core", AgentID: "agent-outside",
		ExpectedRuntimeID: "rt-outside", RuntimeID: "rt-foreman",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingUnsupported || outcome.Detail == "" {
		t.Fatalf("outcome = %+v, want unsupported with the capability reason", outcome)
	}
	if upstream.Reads != 0 || upstream.Writes != 0 {
		t.Fatalf("reads/writes = %d/%d, want 0/0 without a conditional write", upstream.Reads, upstream.Writes)
	}
	if got := tcbind03ManagedCount(t, service); got != 2 {
		t.Fatalf("managed agents = %d, want the count unchanged", got)
	}
	if row := tcbind03AgentRow(t, tcbind03Directory(t, service), "ws-core", "agent-outside"); row.RuntimeID != "rt-outside" {
		t.Fatalf("local row after the closed surface = %+v, want the unchanged upstream value", row)
	}
}
