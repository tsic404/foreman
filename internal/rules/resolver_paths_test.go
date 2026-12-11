package rules

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/environment"
)

// listErrorEnvironments fails the environment registry read.
type listErrorEnvironments struct {
	*fakeEnvironments
	err error
}

func (e listErrorEnvironments) List(context.Context, environment.Filter, environment.Grant) ([]environment.EnvironmentView, error) {
	return nil, e.err
}

// acquireErrorEnvironments answers the reservation with one chosen error.
type acquireErrorEnvironments struct {
	*fakeEnvironments
	err error
}

func (e acquireErrorEnvironments) AcquireSlot(context.Context, environment.ID, string) (environment.Slot, error) {
	return environment.Slot{}, e.err
}

// slotErrorEnvironments answers the release gate with one chosen error.
type slotErrorEnvironments struct {
	*fakeEnvironments
	err error
}

func (e slotErrorEnvironments) ReleaseSlot(context.Context, environment.ID, string, bool) (environment.Slot, error) {
	return environment.Slot{}, e.err
}

func (e slotErrorEnvironments) ReleaseSlotOnPodClosed(context.Context, environment.ID, string) (environment.Slot, error) {
	return environment.Slot{}, e.err
}

func (e slotErrorEnvironments) IsolateSlot(context.Context, environment.ID, string) (environment.Slot, error) {
	return environment.Slot{}, e.err
}

// errorIssues fails the Issue project lookup.
type errorIssues struct{ err error }

func (e errorIssues) ByIssue(context.Context, string, string) (string, error) {
	return "", e.err
}

// TestResolveResolvesTheSourceFromTheWorkspace proves a claim that names only
// its workspace is resolved through the source seam, and an unresolvable
// workspace is an incomplete request.
func TestResolve__ResolvesTheSourceFromTheWorkspace(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	cfg := readinessConfig(envs, testDirectory())
	cfg.SourceID = func(_ context.Context, workspaceID string) (string, bool) {
		return "atlas", workspaceID == "core"
	}
	service := newTestServiceWithConfig(t, cfg)
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)

	resolution, err := service.Preview(context.Background(), Request{
		WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if resolution.ServerID != "atlas" || resolution.Outcome != OutcomeReady || resolution.RuleID != "a5" {
		t.Fatalf("resolution = %+v, want the resolved atlas placement", resolution)
	}

	incomplete, err := service.Preview(context.Background(), Request{
		WorkspaceID: "unknown", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if incomplete.Outcome != OutcomeConfigBlocked || !hasFinding(incomplete, "request_incomplete") {
		t.Fatalf("unresolvable workspace = %+v, want request_incomplete", incomplete)
	}
}

// TestPreviewRefusesAGrantOutsideTheRequest keeps a workspace-bound credential
// from previewing another workspace.
func TestPreview__RefusesAGrantOutsideTheRequest(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	_, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "other"}}})
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("Preview err = %v, want ErrUnauthorized", err)
	}
}

// TestPreviewReportsUnsyncedAndUnboundSources keeps an unreadable or unbound
// directory from producing a placement.
func TestPreview__ReportsUnsyncedAndUnboundSources(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))

	unsynced := testDirectory()
	unsynced.SyncedAt = ""
	unsyncedService := newTestService(t, envs, unsynced)
	preview, err := unsyncedService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeUnknown || !hasFinding(preview, "source_unsynced") {
		t.Fatalf("unsynced preview = %+v, want source_unsynced", preview)
	}

	unbound := testDirectory()
	unbound.Agents[0].RuntimeBound = false
	unboundService := newTestService(t, envs, unbound)
	draftAndPublish(t, unboundService, []Rule{combinedRule()}, 0)
	preview, err = unboundService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "runtime_unbound") {
		t.Fatalf("unbound preview = %+v, want runtime_unbound", preview)
	}
}

// TestPreviewReportsAnUnknownProjectIdentity proves an unknown Issue project
// is not "no project": the rule can still be shown, but no placement is
// decided.
func TestPreview__ReportsAnUnknownProjectIdentity(t *testing.T) {
	directory := testDirectory()
	directory.Projects = nil
	envs := newFakeEnvironments(envView("build-b", 1))

	unwired := readinessConfig(envs, directory)
	unwired.Issues = nil
	unwiredService := newTestServiceWithConfig(t, unwired)
	draftAndPublish(t, unwiredService, []Rule{agentRule()}, 0)
	preview, err := unwiredService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeUnknown || preview.RuleID != "a3" || !hasFinding(preview, "project_unknown") {
		t.Fatalf("unwired lookup preview = %+v", preview)
	}

	broken := readinessConfig(envs, directory)
	broken.Issues = errorIssues{err: errors.New("platform unreadable")}
	brokenService := newTestServiceWithConfig(t, broken)
	draftAndPublish(t, brokenService, []Rule{agentRule()}, 0)
	preview, err = brokenService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeUnknown || !hasFinding(preview, "project_unknown") {
		t.Fatalf("broken lookup preview = %+v", preview)
	}
}

// TestPreviewReturnsAStoreFailure keeps a broken rule document an error for
// preview and dispatch alike.
func TestPreview__ReturnsAStoreFailure(t *testing.T) {
	store := &toggleStore{}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	store.failLoad = true
	request := Request{ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1"}
	if _, err := service.Preview(context.Background(), request, catalog.Grant{}); err == nil {
		t.Fatal("Preview answered success for an unreadable rule document")
	}
	request.AttemptID = "attempt-1"
	if _, err := service.Bind(context.Background(), request); err == nil {
		t.Fatal("Bind answered success for an unreadable rule document")
	}
}

// TestPreview__ExplainsEveryNonMatchingRule pins the decision list for a rule
// set that matches nothing: each rule names why it lost.
func TestPreview__ExplainsEveryNonMatchingRule(t *testing.T) {
	store := NewMemoryStore()
	if err := store.Save(context.Background(), Snapshot{Revision: 1, Published: []Rule{
		{ID: "disabled", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: false},
		{ID: "other-scope", ServerID: "atlas", WorkspaceID: "other", EnvironmentID: "build-a", Enabled: true},
		{ID: "project", ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile", EnvironmentID: "build-a", Enabled: true},
	}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "no_matching_rule") {
		t.Fatalf("preview = %+v, want no_matching_rule", preview)
	}
	if len(preview.RuleDecisions) != 3 {
		t.Fatalf("decisions = %+v, want one per rule", preview.RuleDecisions)
	}
	reasons := map[string]string{}
	for _, decision := range preview.RuleDecisions {
		reasons[decision.RuleID] = decision.Reason
	}
	if reasons["disabled"] != "disabled" ||
		reasons["other-scope"] != "the rule's conditions do not match this issue" ||
		reasons["project"] != "the project identity is unknown" {
		t.Fatalf("reasons = %+v", reasons)
	}
}

// TestPreviewReportsAPublishedConflict keeps a conflict that bypassed the
// publisher from being resolved as a coin toss.
func TestPreview__ReportsAPublishedConflict(t *testing.T) {
	store := NewMemoryStore()
	if err := store.Save(context.Background(), Snapshot{Revision: 1, Published: []Rule{agentRule(), projectRule()}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-b", 1), envView("build-c", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
	})
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "rule_conflict") {
		t.Fatalf("preview = %+v, want rule_conflict", preview)
	}
	if preview.Environment != nil || preview.RuleID != "" {
		t.Fatalf("a conflict selected %q/%+v", preview.RuleID, preview.Environment)
	}
	for _, decision := range preview.RuleDecisions {
		if !decision.Matched || decision.Reason != "same-level rule with a different effect" {
			t.Fatalf("decision = %+v, want a matched conflicting rule", decision)
		}
	}
}

// TestPreview__SelectsTheLowestIDAmongIdenticalEffects keeps a same-level tie
// deterministic and explains the losing rule.
func TestPreview__SelectsTheLowestIDAmongIdenticalEffects(t *testing.T) {
	store := NewMemoryStore()
	if err := store.Save(context.Background(), Snapshot{Revision: 1, Published: []Rule{
		{ID: "b", ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-a", Enabled: true},
		{ID: "a", ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-a", Enabled: true},
	}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
	})
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeReady || preview.RuleID != "a" {
		t.Fatalf("preview = %+v, want rule a selected", preview)
	}
	reasons := map[string]RuleDecision{}
	for _, decision := range preview.RuleDecisions {
		reasons[decision.RuleID] = decision
	}
	if !reasons["a"].Selected || reasons["b"].Selected {
		t.Fatalf("decisions = %+v, want only a selected", preview.RuleDecisions)
	}
	if reasons["b"].Reason != "same-level rule with an identical effect" {
		t.Fatalf("losing rule reason = %q", reasons["b"].Reason)
	}
}

// TestPreviewReportsEnvironmentFailures keeps an unreadable registry, a
// missing rule environment and a lost continuation from becoming a placement.
func TestPreview__ReportsEnvironmentFailures(t *testing.T) {
	unreadableStore := NewMemoryStore()
	if err := unreadableStore.Save(context.Background(), Snapshot{Revision: 1, Published: []Rule{combinedRule()}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	unreadable := newTestServiceWithConfig(t, Config{
		Store:        unreadableStore,
		Environments: listErrorEnvironments{fakeEnvironments: newFakeEnvironments(envView("build-a", 1)), err: errors.New("registry down")},
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
	})
	preview, err := unreadable.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeUnknown || !hasFinding(preview, "environment_registry_unreadable") {
		t.Fatalf("unreadable registry preview = %+v", preview)
	}

	store := NewMemoryStore()
	if err := store.Save(context.Background(), Snapshot{Revision: 1, Published: []Rule{{
		ID: "gone", ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-gone", Enabled: true,
	}}}); err != nil {
		t.Fatalf("Save: %v", err)
	}
	missing := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
	})
	preview, err = missing.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "environment_missing") {
		t.Fatalf("missing environment preview = %+v", preview)
	}

	continuationEnvs := newFakeEnvironments(envView("build-a", 1), envView("build-b", 1))
	continuation := newTestServiceWithConfig(t, Config{
		Store:        NewMemoryStore(),
		Environments: continuationEnvs,
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
		Sessions:     NewMemorySessionIndex(8),
	})
	draftAndPublish(t, continuation, []Rule{{
		ID: "workspace", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true,
	}}, 0)
	continuation.cfg.Sessions.RecordSession(context.Background(), "core", "session-1", "build-b")
	preview, err = continuation.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1", PriorSessionID: "session-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "continuation_environment_mismatch") {
		t.Fatalf("continuation preview = %+v", preview)
	}
}

// TestPreview__ExplainsIneligibleEnvironments pins the per-environment reasons
// and the preference ordering.
func TestPreview__ExplainsIneligibleEnvironments(t *testing.T) {
	wrongDomain := envView("wrong-domain", 1, "nix")
	wrongDomain.TrustDomain = "other"
	notSchedulable := envView("not-schedulable", 1, "nix")
	notSchedulable.Schedulable = false
	noCapabilities := envView("no-caps", 1)
	full := envView("full", 0, "nix")
	chosen := envView("chosen", 2, "nix")
	envs := newFakeEnvironments(wrongDomain, notSchedulable, noCapabilities, full, chosen)
	service := newTestServiceWithConfig(t, Config{
		Store:        NewMemoryStore(),
		Environments: envs,
		Catalog:      &fakeCatalog{view: testDirectory()},
		Issues:       fakeIssues{},
	})
	draftAndPublish(t, service, []Rule{{
		ID: "workspace", ServerID: "atlas", WorkspaceID: "core",
		TrustDomain: "build", RequiredCapabilities: []string{"nix"}, Enabled: true,
	}}, 0)
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeReady || preview.Environment == nil || preview.Environment.ID != "chosen" {
		t.Fatalf("preview = %+v, want chosen", preview)
	}
	reasons := map[string]string{}
	for _, decision := range preview.EnvironmentDecisions {
		reasons[decision.ID] = decision.Reason
	}
	if !strings.Contains(reasons["not-schedulable"], "not schedulable") {
		t.Fatalf("not-schedulable reason = %q", reasons["not-schedulable"])
	}
	if !strings.Contains(reasons["wrong-domain"], "trust domain") {
		t.Fatalf("wrong-domain reason = %q", reasons["wrong-domain"])
	}
	if !strings.Contains(reasons["no-caps"], "missing capabilities") {
		t.Fatalf("no-caps reason = %q", reasons["no-caps"])
	}
	if reasons["full"] != "no free slot" {
		t.Fatalf("full reason = %q", reasons["full"])
	}
	if reasons["chosen"] != "selected" {
		t.Fatalf("chosen reason = %q", reasons["chosen"])
	}
}

// TestPreviewReportsNoEligibleEnvironment separates an empty pool from a
// saturated one.
func TestPreview__ReportsNoEligibleEnvironment(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	draftAndPublish(t, service, []Rule{{
		ID: "workspace", ServerID: "atlas", WorkspaceID: "core",
		RequiredCapabilities: []string{"gpu"}, Enabled: true,
	}}, 0)
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "no_environment") {
		t.Fatalf("preview = %+v, want no_environment", preview)
	}
}

// TestPreviewOrdersEnvironmentsByFreeSlotsThenID keeps the choice stable.
func TestPreview__OrdersEnvironmentsByFreeSlotsThenID(t *testing.T) {
	tie := newFakeEnvironments(envView("b", 2), envView("a", 2), envView("c", 1))
	tieService := newTestService(t, tie, testDirectory())
	draftAndPublish(t, tieService, []Rule{{
		ID: "workspace", ServerID: "atlas", WorkspaceID: "core", Enabled: true,
	}}, 0)
	preview, err := tieService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Environment == nil || preview.Environment.ID != "a" {
		t.Fatalf("tie environment = %+v, want the lowest id", preview.Environment)
	}

	roomy := newFakeEnvironments(envView("d", 3), envView("e", 1))
	roomyService := newTestService(t, roomy, testDirectory())
	draftAndPublish(t, roomyService, []Rule{{
		ID: "workspace", ServerID: "atlas", WorkspaceID: "core", Enabled: true,
	}}, 0)
	preview, err = roomyService.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Environment == nil || preview.Environment.ID != "d" {
		t.Fatalf("roomy environment = %+v, want the most free slots", preview.Environment)
	}
}

// TestBindRequiresAnAttemptID keeps a reservation from being made without the
// identity the ledger keys it by.
func TestBind__RequiresAnAttemptID(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	_, err := service.Bind(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	})
	if err == nil || !strings.Contains(err.Error(), "attempt id") {
		t.Fatalf("Bind err = %v, want the missing attempt id", err)
	}
}

// TestBindMapsReservationRefusals keeps the ledger's refusal classes on the
// outcome the dispatch seam branches on.
func TestBind__MapsReservationRefusals(t *testing.T) {
	base := func(envs EnvironmentSource) *Service {
		return newTestServiceWithConfig(t, Config{
			Store:        NewMemoryStore(),
			Environments: envs,
			Catalog:      &fakeCatalog{view: testDirectory()},
			Issues:       fakeIssues{},
		})
	}
	request := Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1", AttemptID: "attempt-1",
	}

	full := base(acquireErrorEnvironments{fakeEnvironments: newFakeEnvironments(envView("build-a", 1)), err: environment.ErrFull})
	draftAndPublish(t, full, []Rule{combinedRule()}, 0)
	binding, err := full.Bind(context.Background(), request)
	if !errors.Is(err, ErrEnvironmentSaturated) {
		t.Fatalf("full err = %v, want ErrEnvironmentSaturated", err)
	}
	if binding.Resolution.Outcome != OutcomeTemporarilySaturated {
		t.Fatalf("full outcome = %q", binding.Resolution.Outcome)
	}

	gone := base(acquireErrorEnvironments{fakeEnvironments: newFakeEnvironments(envView("build-a", 1)), err: environment.ErrNotFound})
	draftAndPublish(t, gone, []Rule{combinedRule()}, 0)
	if _, err := gone.Bind(context.Background(), request); !errors.Is(err, ErrEnvironmentBlocked) {
		t.Fatalf("gone err = %v, want ErrEnvironmentBlocked", err)
	}

	broken := base(acquireErrorEnvironments{fakeEnvironments: newFakeEnvironments(envView("build-a", 1)), err: errors.New("ledger down")})
	draftAndPublish(t, broken, []Rule{combinedRule()}, 0)
	if _, err := broken.Bind(context.Background(), request); err == nil || errors.Is(err, ErrEnvironmentBlocked) {
		t.Fatalf("ledger failure = %v, want the raw error", err)
	}
}

// TestReleaseAndIsolate__IgnoreAMissingReservation keeps a lost reservation from
// failing the attempt teardown, while a real ledger error still surfaces.
func TestReleaseAndIsolate__IgnoreAMissingReservation(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	for _, call := range []func(context.Context, Binding) error{service.Release, service.Isolate, service.ReleaseAfterPodClosed} {
		if err := call(context.Background(), Binding{}); err != nil {
			t.Fatalf("empty binding returned %v", err)
		}
	}

	missing := newTestServiceWithConfig(t, Config{
		Store:        NewMemoryStore(),
		Environments: slotErrorEnvironments{fakeEnvironments: newFakeEnvironments(), err: environment.ErrSlotNotFound},
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	binding := Binding{EnvironmentID: "build-a", SlotID: "slot-1"}
	for _, call := range []func(context.Context, Binding) error{missing.Release, missing.Isolate, missing.ReleaseAfterPodClosed} {
		if err := call(context.Background(), binding); err != nil {
			t.Fatalf("missing slot returned %v", err)
		}
	}

	broken := newTestServiceWithConfig(t, Config{
		Store:        NewMemoryStore(),
		Environments: slotErrorEnvironments{fakeEnvironments: newFakeEnvironments(), err: errors.New("ledger down")},
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	for _, call := range []func(context.Context, Binding) error{broken.Release, broken.Isolate, broken.ReleaseAfterPodClosed} {
		if err := call(context.Background(), binding); err == nil {
			t.Fatal("a real ledger error was swallowed")
		}
	}
}

// TestPrimaryMessageNamesTheFirstFinding.
func TestPrimaryMessage__NamesTheFirstFinding(t *testing.T) {
	if got := primaryMessage(nil); got != "no finding was recorded" {
		t.Fatalf("empty message = %q", got)
	}
	if got := primaryMessage([]Finding{{Message: "first"}, {Message: "second"}}); got != "first" {
		t.Fatalf("primary message = %q", got)
	}
}

// TestMissingCLINamesTheRuntimeFamilies keeps a platform gap distinct from a
// missing release.
func TestMissingCLI__NamesTheRuntimeFamilies(t *testing.T) {
	cfg := readinessConfig(newFakeEnvironments(envView("build-a", 1)), testDirectory())
	cfg.ClientLibcs = []string{"glibc"}
	cfg.Releases = fakeReleases{digests: map[string]string{"linux/arm64": "sha256:cli"}}
	service := newTestServiceWithConfig(t, cfg)
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != OutcomeConfigBlocked || !hasFinding(preview, "multica_cli_missing") {
		t.Fatalf("preview = %+v, want multica_cli_missing", preview)
	}
	message := firstFindingMessage(preview, "multica_cli_missing")
	if !strings.Contains(message, "runtime this deployment provides (glibc)") {
		t.Fatalf("missing CLI message = %q, want the provided runtime family", message)
	}
}

// TestPreviewReportsAMissingRuntimeProvider keeps a directory that does not
// name the bound runtime from producing a placement.
func TestPreview__ReportsAMissingRuntimeProvider(t *testing.T) {
	directory := testDirectory()
	directory.Runtimes = nil
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), directory)
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	preview, err := service.Preview(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Provider != "" || !hasFinding(preview, "provider_unknown") {
		t.Fatalf("preview = %+v, want provider_unknown", preview)
	}
}

// TestReadinessReportsAConfigReadError keeps an unreadable configuration
// source an unknown fact rather than a missing one.
func TestReadiness__ReportsAConfigReadError(t *testing.T) {
	cfg := readinessConfig(newFakeEnvironments(envView("build-a", 1)), testDirectory())
	cfg.Configs = fakeConfigs{err: errors.New("config store down")}
	service := newTestServiceWithConfig(t, cfg)
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	report, err := service.Readiness(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Readiness: %v", err)
	}
	if report.Outcome != OutcomeUnknown {
		t.Fatalf("outcome = %q, want unknown", report.Outcome)
	}
	if check := checkByKey(t, report, "config"); check.Status != OutcomeUnknown {
		t.Fatalf("config check = %q, want unknown", check.Status)
	}
	if report.Primary == nil || report.Primary.Code != "config_unknown" {
		t.Fatalf("primary = %+v, want config_unknown", report.Primary)
	}
}

// TestReadiness__AddsConfigUnknownWithoutASource keeps an unwired configuration
// source visible as an unknown fact.
func TestReadiness__AddsConfigUnknownWithoutASource(t *testing.T) {
	cfg := readinessConfig(newFakeEnvironments(envView("build-a", 1)), testDirectory())
	cfg.Configs = nil
	service := newTestServiceWithConfig(t, cfg)
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	report, err := service.Readiness(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Readiness: %v", err)
	}
	if !hasFinding(report.Resolution, "config_unknown") {
		t.Fatalf("findings = %+v, want config_unknown", report.Findings)
	}
	if check := checkByKey(t, report, "config"); check.Status != OutcomeUnknown {
		t.Fatalf("config check = %q, want unknown", check.Status)
	}
}

// TestReadinessReturnsTheAuthorizationError keeps a grant refusal an error,
// not a report.
func TestReadiness__ReturnsTheAuthorizationError(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	_, err := service.Readiness(context.Background(), Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "other"}}})
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("Readiness err = %v, want ErrUnauthorized", err)
	}
}
