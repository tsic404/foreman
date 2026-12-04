// TC02 runtime 交接只沿确认链；归属 V2-AC02。
package acceptance

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/auth"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/catalog/catalogtest"
)

// tc02Upstream is the scripted upstream the catalog's own suite uses: two
// workspaces, one Foreman runtime each, and agents on managed, outside and
// unbound runtimes. The conditional-write capability is on because the
// scenario drives the full read/compare/write/read-back protocol.
func tc02Upstream() *catalogtest.Upstream {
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

// tc02ManagedRuntimes declares the Foreman runtimes per workspace. The
// closure is the management-classification seam: changing what it returns
// models a registration generation moving.
func tc02ManagedRuntimes(_ catalog.Source, workspaceID string) []string {
	switch workspaceID {
	case "ws-core":
		return []string{"rt-foreman"}
	case "ws-dev":
		return []string{"rt-foreman-dev"}
	}
	return nil
}

// tc02Service builds the production catalog service over a fresh memory store,
// registers one source through the service's own validation path and syncs it.
func tc02Service(t *testing.T, upstream *catalogtest.Upstream) *catalog.Service {
	t.Helper()
	service, err := catalog.New(catalog.Config{
		Upstream:          upstream,
		Credentials:       catalogtest.Credentials{},
		Clock:             func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		ManagedRuntimeIDs: tc02ManagedRuntimes,
	})
	if err != nil {
		t.Fatalf("catalog.New: %v", err)
	}
	period := 60
	autoSync := false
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

// tc02AgentRow reads one agent's management row from the production list face.
func tc02AgentRow(t *testing.T, service *catalog.Service, workspaceID, agentID string) catalog.AgentView {
	t.Helper()
	rows, err := service.Agents(context.Background(), "atlas", workspaceID, catalog.Grant{})
	if err != nil {
		t.Fatalf("Agents: %v", err)
	}
	for _, row := range rows {
		if row.AgentID == agentID && row.WorkspaceID == workspaceID {
			return row
		}
	}
	t.Fatalf("agent %s/%s not found in %+v", workspaceID, agentID, rows)
	return catalog.AgentView{}
}

// tc02PublishDirectoryBinding makes the scripted directory answer agree with
// an already-applied binding write. The stub keeps the read-back face and the
// directory face separately; a real upstream publishes both.
func tc02PublishDirectoryBinding(upstream *catalogtest.Upstream, workspaceID, agentID, runtimeID string) {
	entry := upstream.Catalogs[workspaceID]
	for i := range entry.Agents {
		if entry.Agents[i].ID != agentID {
			continue
		}
		entry.Agents[i].RuntimeID = runtimeID
		entry.Agents[i].Bound = runtimeID != ""
	}
	upstream.Catalogs[workspaceID] = entry
}

// TestBindingSwitchBeforeClaim__FollowsUpstreamConfirmation is the forward
// handoff: the approval that admits a claim is the upstream read-back, so a
// switch confirmed before the claim makes the new runtime the one the request
// carries, and the superseded runtime is refused rather than silently owned.
func TestBindingSwitchBeforeClaim__FollowsUpstreamConfirmation(t *testing.T) {
	upstream := tc02Upstream()
	service := tc02Service(t, upstream)
	ctx := context.Background()

	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID:          "atlas",
		WorkspaceID:       "ws-core",
		AgentID:           "agent-outside",
		ExpectedRuntimeID: "rt-outside",
		RuntimeID:         "rt-foreman",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingApplied {
		t.Fatalf("result = %q (%s), want applied", outcome.Result, outcome.Detail)
	}
	if outcome.ObservedRuntimeID != "rt-foreman" || outcome.Management != catalog.ManagedForeman {
		t.Fatalf("outcome = %+v, want the read-back runtime and the managed class", outcome)
	}
	row := tc02AgentRow(t, service, "ws-core", "agent-outside")
	if row.RuntimeID != "rt-foreman" || row.Management != string(catalog.ManagedForeman) {
		t.Fatalf("management row = %+v, want the confirmed managed binding", row)
	}

	// The claim that arrives after the confirmation carries the request's
	// frozen runtime, which is the runtime the read-back just confirmed.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-outside", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(confirmed runtime) = %v, %v, want true, true", owned, known)
	}
	// The superseded runtime is not part of the later request and is a
	// refusing answer, not a second owner.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-outside", "rt-outside", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("ClaimOwned(superseded runtime) = %v, %v, want false, true", owned, known)
	}
}

// TestUnconfirmedBindingSwitch__KeepsThePriorUpstreamBinding is the negative half of
// the same rule: a write the read-back did not apply is not a confirmation, so
// the request still carries the prior runtime and the requested-but-absent
// runtime is refused.
func TestUnconfirmedBindingSwitch__KeepsThePriorUpstreamBinding(t *testing.T) {
	upstream := tc02Upstream()
	upstream.WriteApplies = func(string, string) bool { return false }
	service := tc02Service(t, upstream)
	ctx := context.Background()

	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID:          "atlas",
		WorkspaceID:       "ws-core",
		AgentID:           "agent-outside",
		ExpectedRuntimeID: "rt-outside",
		RuntimeID:         "rt-foreman",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding: %v", err)
	}
	if outcome.Result != catalog.BindingNotApplied {
		t.Fatalf("result = %q (%s), want not_applied", outcome.Result, outcome.Detail)
	}
	if outcome.ObservedRuntimeID != "rt-outside" || outcome.Management != catalog.ManagedUnmanaged {
		t.Fatalf("outcome = %+v, want the unchanged upstream value", outcome)
	}
	row := tc02AgentRow(t, service, "ws-core", "agent-outside")
	if row.RuntimeID != "rt-outside" || row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("management row moved before the read-back: %+v", row)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-outside", "rt-outside", []string{"rt-outside"}); !owned || !known {
		t.Fatalf("ClaimOwned(prior runtime) = %v, %v, want true, true", owned, known)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-outside", "rt-foreman", []string{"rt-outside"}); owned || !known {
		t.Fatalf("ClaimOwned(requested but unobserved runtime) = %v, %v, want false, true", owned, known)
	}
}

// TestConfirmedClaim__KeepsOriginalOwnerAfterUiShowsUnmanaged is the frozen
// in-flight binding: a claim already confirmed to the original runtime keeps
// that owner even after the operator switches the agent to an unmanaged
// runtime and the directory publishes it. No other runtime or workspace may
// pick the task up from the edited binding.
func TestConfirmedClaim__KeepsOriginalOwnerAfterUiShowsUnmanaged(t *testing.T) {
	upstream := tc02Upstream()
	service := tc02Service(t, upstream)
	ctx := context.Background()

	// The upstream confirmed this task to rt-foreman before the edit.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(before the edit) = %v, %v, want true, true", owned, known)
	}

	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID:          "atlas",
		WorkspaceID:       "ws-core",
		AgentID:           "agent-managed",
		ExpectedRuntimeID: "rt-foreman",
		RuntimeID:         "rt-outside",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding to unmanaged: %v", err)
	}
	if outcome.Result != catalog.BindingApplied || outcome.Management != catalog.ManagedUnmanaged {
		t.Fatalf("switch outcome = %+v, want applied to the unmanaged class", outcome)
	}
	row := tc02AgentRow(t, service, "ws-core", "agent-managed")
	if row.RuntimeID != "rt-outside" || row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("management row after the switch = %+v, want unmanaged", row)
	}
	tc02PublishDirectoryBinding(upstream, "ws-core", "agent-managed", "rt-outside")

	// Re-sync so the published directory generation reflects the new binding;
	// the confirmation still predates it.
	if _, err := service.Sync(ctx, "atlas"); err != nil {
		t.Fatalf("Sync after the switch: %v", err)
	}
	row = tc02AgentRow(t, service, "ws-core", "agent-managed")
	if row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("published management row = %+v, want unmanaged", row)
	}

	// The original attempt continues: the gate answers on the request's own
	// confirmation, never on the edited binding.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(original owner after the edit) = %v, %v, want true, true", owned, known)
	}
	// The edited runtime cannot start the task: the confirmation never named
	// it, so the refusing answer is visible rather than a silent drop.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-outside", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("ClaimOwned(edited runtime) = %v, %v, want false, true", owned, known)
	}
	// A runtime registered only by another workspace is outside this
	// request's frozen set and owns nothing here.
	if owned, known := service.ClaimOwned(ctx, "ws-dev", "agent-managed", "rt-foreman-dev", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("ClaimOwned(foreign runtime) = %v, %v, want false, true", owned, known)
	}
}

// TestLostClaimResponse__StaysPendingReconciliation pins the only claim
// semantics the catalog surface exposes: the gate is a pure predicate, so a
// lost claim/create/start response can be re-read without a second dispatch,
// and a caller without the frozen request evidence gets unknown rather than a
// fabricated "safe rerun" ownership.
func TestLostClaimResponse__StaysPendingReconciliation(t *testing.T) {
	upstream := tc02Upstream()
	service := tc02Service(t, upstream)
	ctx := context.Background()
	readsBefore, writesBefore := upstream.Reads, upstream.Writes

	claimed := []string{"rt-foreman"}
	for attempt := 1; attempt <= 3; attempt++ {
		owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", claimed)
		if !owned || !known {
			t.Fatalf("reconciliation read %d = %v, %v, want true, true", attempt, owned, known)
		}
	}
	if upstream.Reads != readsBefore || upstream.Writes != writesBefore {
		t.Fatalf("claim reads caused upstream traffic: reads %d->%d writes %d->%d",
			readsBefore, upstream.Reads, writesBefore, upstream.Writes)
	}

	// The evidence is gone (a direct claim outside the loop): the answer is
	// unknown, not "not owned", so the caller reconciles instead of rerunning
	// or dropping the claim.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", nil); owned || known {
		t.Fatalf("ClaimOwned(no request evidence) = %v, %v, want false, false", owned, known)
	}
	// A rebuilt claim that names a runtime the request never carried is a
	// refusal and still stable across reconciliation reads.
	for attempt := 1; attempt <= 2; attempt++ {
		if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-elsewhere", claimed); owned || !known {
			t.Fatalf("refusing read %d = %v, %v, want false, true", attempt, owned, known)
		}
	}
	if upstream.Reads != readsBefore || upstream.Writes != writesBefore {
		t.Fatalf("reconciliation reads mutated the upstream: reads %d->%d writes %d->%d",
			readsBefore, upstream.Reads, writesBefore, upstream.Writes)
	}
}

// tccfg07-style auth seam reuse would collide across files; these are the
// TC02 file's own read-only seams for the issuer.
type tc02JobRegistry map[string]auth.JobEntry

func (r tc02JobRegistry) ByDaemonInWorkspace(workspaceID, daemonID string) (auth.JobEntry, bool) {
	entry, ok := r[daemonID]
	return entry, ok
}

type tc02DoneIndex map[string]bool

func (d tc02DoneIndex) IsDone(workspaceID, taskID string) bool { return d[taskID] }

// TestTerminalOrRevokedUpstream__SettlesInTheOriginalDomain checks both
// settlement faces stay partitioned: a revoked source cannot open a binding,
// the already-confirmed claim remains in its own workspace, and a revoked
// terminal token replays only its own task in its own domain.
func TestTerminalOrRevokedUpstream__SettlesInTheOriginalDomain(t *testing.T) {
	upstream := tc02Upstream()
	service := tc02Service(t, upstream)
	ctx := context.Background()

	// A claim was confirmed to rt-foreman in ws-core.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(before revocation) = %v, %v, want true, true", owned, known)
	}

	// The source credential is revoked: the upstream answers 401. A binding
	// write cannot be planned or confirmed, and the source's face moves to
	// unauthorized without the pre-existing confirmation migrating anywhere.
	upstream.ReadErr = &catalog.UpstreamError{
		Op: "get agent", Status: 401, Kind: catalog.UpstreamUnauthorized, Message: "credential revoked",
	}
	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID:          "atlas",
		WorkspaceID:       "ws-core",
		AgentID:           "agent-managed",
		ExpectedRuntimeID: "rt-foreman",
		RuntimeID:         "rt-outside",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding on a revoked source: %v", err)
	}
	if outcome.Result != catalog.BindingUnsupported || outcome.Detail == "" {
		t.Fatalf("outcome = %+v, want unsupported with the revocation reason", outcome)
	}
	source, found, err := service.Get(ctx, "atlas")
	if err != nil || !found {
		t.Fatalf("Get source = found=%v err=%v", found, err)
	}
	if source.Connection != string(catalog.ConnectionUnauthorized) {
		t.Fatalf("source connection = %q, want unauthorized", source.Connection)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", []string{"rt-foreman"}); !owned || !known {
		t.Fatalf("ClaimOwned(original domain after revocation) = %v, %v, want true, true", owned, known)
	}
	if owned, known := service.ClaimOwned(ctx, "ws-dev", "agent-managed", "rt-foreman-dev", []string{"rt-foreman"}); owned || !known {
		t.Fatalf("ClaimOwned(foreign domain after revocation) = %v, %v, want false, true", owned, known)
	}

	// Terminal settlement is the same partition on the token face: a revoked
	// token may replay only its own settled task, and a foreign task is a
	// scope mismatch even on a terminal endpoint.
	now := time.Unix(1_700_000_000, 0)
	issuer, err := auth.NewIssuer(
		bytes.Repeat([]byte{0x42}, auth.MinKeyBytes),
		tc02JobRegistry{"fm-tc02-task": {JobRuntimeID: "rt-foreman", WorkspaceID: "ws-core", Terminal: true}},
		tc02DoneIndex{},
		time.Hour,
		auth.WithClock(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	token, err := issuer.Issue("fm-tc02-task", "tc02-task", "ws-core", time.Hour)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	issuer.Revoke(issuer.Hash(token), "ws-core")

	claims, err := issuer.Verify(token, auth.RequestScope{
		TaskID: "tc02-task", RuntimeID: "rt-foreman", IsTerminalEndpoint: true,
	})
	if err != nil {
		t.Fatalf("Verify(own terminal replay): %v", err)
	}
	if !claims.IsLateReplay {
		t.Fatal("the own terminal replay was not marked idempotent")
	}
	if _, err := issuer.Verify(token, auth.RequestScope{
		TaskID: "tc02-other", RuntimeID: "rt-foreman", IsTerminalEndpoint: true,
	}); !errors.Is(err, auth.ErrScopeMismatch) {
		t.Fatalf("Verify(foreign terminal replay) = %v, want ErrScopeMismatch", err)
	}
	if _, err := issuer.Verify(token, auth.RequestScope{TaskID: "tc02-task", RuntimeID: "rt-foreman"}); !errors.Is(err, auth.ErrRevoked) {
		t.Fatalf("Verify(non-terminal after revocation) = %v, want ErrRevoked", err)
	}
}

// TestNonManagedBinding__NeverDispatches pins the management gate: an agent
// bound outside this deployment's runtime set is classified unmanaged, is not
// counted as adopted, and a claim naming that runtime under the Foreman
// request's advertised set is refused.
func TestNonManagedBinding__NeverDispatches(t *testing.T) {
	upstream := tc02Upstream()
	service := tc02Service(t, upstream)
	ctx := context.Background()

	// agent-outside starts on rt-outside, which this deployment does not run.
	row := tc02AgentRow(t, service, "ws-core", "agent-outside")
	if row.RuntimeID != "rt-outside" || row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("management row = %+v, want the unmanaged classification", row)
	}
	overview, err := service.Overview(ctx, catalog.Grant{})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	// Only the two Foreman-bound agents count: agent-managed (ws-core) and
	// agent-managed-dev (ws-dev).
	if overview.Counts.Agents != 2 {
		t.Fatalf("managed agents = %d, want 2 (the unmanaged binding is excluded)", overview.Counts.Agents)
	}

	// A switch that lands on an outside runtime stays unmanaged even though
	// the write was applied: the class follows the read-back runtime, not the
	// request's success code.
	outcome, err := service.SetBinding(ctx, catalog.BindingRequest{
		ServerID:          "atlas",
		WorkspaceID:       "ws-core",
		AgentID:           "agent-managed",
		ExpectedRuntimeID: "rt-foreman",
		RuntimeID:         "rt-outside",
	}, "operator")
	if err != nil {
		t.Fatalf("SetBinding to unmanaged: %v", err)
	}
	if outcome.Result != catalog.BindingApplied || outcome.Management != catalog.ManagedUnmanaged {
		t.Fatalf("switch outcome = %+v, want applied to the unmanaged class", outcome)
	}
	row = tc02AgentRow(t, service, "ws-core", "agent-managed")
	if row.Management != string(catalog.ManagedUnmanaged) {
		t.Fatalf("management row after the switch = %+v, want unmanaged", row)
	}
	overview, err = service.Overview(ctx, catalog.Grant{})
	if err != nil {
		t.Fatalf("Overview after the switch: %v", err)
	}
	if overview.Counts.Agents != 1 {
		t.Fatalf("managed agents after the switch = %d, want 1 (both unmanaged bindings excluded)", overview.Counts.Agents)
	}

	// The Foreman request advertises only this deployment's runtimes. The
	// upstream cannot have confirmed the task to the unmanaged binding under
	// that request, so the claim is refused and no Job may follow.
	advertised := []string{"rt-foreman", "rt-foreman-dev"}
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-outside", advertised); owned || !known {
		t.Fatalf("ClaimOwned(non-managed binding) = %v, %v, want false, true", owned, known)
	}
	// A managed runtime that the request did advertise remains ownable, so the
	// assertion above is about the runtime, not a blanket refusal.
	if owned, known := service.ClaimOwned(ctx, "ws-core", "agent-managed", "rt-foreman", advertised); !owned || !known {
		t.Fatalf("ClaimOwned(advertised runtime) = %v, %v, want true, true", owned, known)
	}
}
