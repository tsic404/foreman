// TC-RULE-05 规则只决定授权远端环境；归属 V2-AC16。
package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/environment/environmenttest"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/rules"
)

// tcr05Catalog is the directory source. It answers the same generation for
// every source so a test can prove the rule's own source condition is what
// scopes the decision.
type tcr05Catalog struct {
	view catalog.DirectoryView
	err  error
}

func (f *tcr05Catalog) Directory(context.Context, catalog.ServerID, string, catalog.Grant) (catalog.DirectoryView, error) {
	return f.view, f.err
}

// tcr05Environments is the registered-environment registry. The slot methods
// are counted so a preview is observable as the absence of a reservation.
type tcr05Environments struct {
	mu         sync.Mutex
	views      []environment.EnvironmentView
	acquires   int
	releases   int
	isolates   int
	acquireErr error
	listErr    error
}

func (f *tcr05Environments) List(context.Context, environment.Filter, environment.Grant) ([]environment.EnvironmentView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]environment.EnvironmentView{}, f.views...), nil
}

func (f *tcr05Environments) AcquireSlot(_ context.Context, _ environment.ID, slotID string) (environment.Slot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquires++
	if f.acquireErr != nil {
		return environment.Slot{}, f.acquireErr
	}
	return environment.Slot{ID: slotID, State: environment.SlotActive}, nil
}

func (f *tcr05Environments) ReleaseSlot(context.Context, environment.ID, string, bool) (environment.Slot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases++
	return environment.Slot{}, nil
}

func (f *tcr05Environments) ReleaseSlotOnPodClosed(context.Context, environment.ID, string) (environment.Slot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases++
	return environment.Slot{}, nil
}

func (f *tcr05Environments) IsolateSlot(context.Context, environment.ID, string) (environment.Slot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isolates++
	return environment.Slot{}, nil
}

func (f *tcr05Environments) snapshot() (acquires, releases, isolates int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acquires, f.releases, f.isolates
}

type tcr05Sessions struct {
	records  int
	affinity map[string]string
}

func (s *tcr05Sessions) EnvironmentForSession(_ context.Context, _ string, sessionID string) (string, bool) {
	environmentID, ok := s.affinity[sessionID]
	return environmentID, ok
}

func (s *tcr05Sessions) RecordSession(context.Context, string, string, string) {
	s.records++
}

type tcr05Issues struct {
	project string
	err     error
}

func (f *tcr05Issues) ByIssue(context.Context, string, string) (string, error) {
	return f.project, f.err
}

type tcr05Releases struct {
	version string
	digests map[string]string
	ok      bool
}

func (f *tcr05Releases) CurrentRelease(context.Context, string, release.Kind, string) (string, map[string]string, bool) {
	return f.version, f.digests, f.ok
}

type tcr05Configs struct {
	revision agentconfig.Revision
	found    bool
	err      error
}

func (f *tcr05Configs) Resolve(context.Context, agentconfig.Scope) (agentconfig.Revision, bool, error) {
	return f.revision, f.found, f.err
}

// tcr05FailingStore commits only while fail is unset, so an atomic publish can
// be observed as the old revision surviving a rejected commit.
type tcr05FailingStore struct {
	mu    sync.Mutex
	inner *rules.MemoryStore
	fail  bool
}

func (s *tcr05FailingStore) setFail(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
}

func (s *tcr05FailingStore) Load(ctx context.Context) (rules.Snapshot, error) {
	return s.inner.Load(ctx)
}

func (s *tcr05FailingStore) Save(ctx context.Context, snapshot rules.Snapshot) error {
	s.mu.Lock()
	fail := s.fail
	s.mu.Unlock()
	if fail {
		return errors.New("durable rule store unavailable")
	}
	return s.inner.Save(ctx, snapshot)
}

type tcr05Fixture struct {
	catalog  *tcr05Catalog
	envs     *tcr05Environments
	issues   *tcr05Issues
	releases *tcr05Releases
	configs  *tcr05Configs
	sessions *tcr05Sessions
}

func tcr05EnvView(id string, free int, capabilities ...string) environment.EnvironmentView {
	return environment.EnvironmentView{
		ID: id, Endpoint: "rsbxd://" + id, TLSRef: "ref/" + id, StateRoot: "/srv/rsbx/" + id,
		TrustDomain: "build", Capabilities: capabilities,
		Concurrency: free + 1, FreeSlots: free,
		Phase: string(environment.PhaseActive), Schedulable: true,
		Verification: environment.VerificationView{State: string(environment.VerificationOK)},
	}
}

func tcr05NewFixture() *tcr05Fixture {
	return &tcr05Fixture{
		catalog: &tcr05Catalog{view: catalog.DirectoryView{
			ServerID: "atlas", Generation: 11, SyncedAt: "2026-01-01T00:00:00Z",
			Sync: string(catalog.SyncOK), Connection: string(catalog.ConnectionOK),
			Projects: []catalog.ProjectView{
				{ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile", Title: "mobile"},
				{ServerID: "atlas", WorkspaceID: "core", ProjectID: "web", Title: "web"},
			},
			Agents: []catalog.AgentView{{
				ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", Name: "dev",
				RuntimeID: "rt-1", RuntimeBound: true, Management: string(catalog.ManagedForeman),
			}},
			Runtimes: []catalog.RuntimeView{{
				ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt-1", Provider: "codex",
			}},
		}},
		envs: &tcr05Environments{views: []environment.EnvironmentView{
			tcr05EnvView("build-a", 2, "nix"),
			tcr05EnvView("build-b", 2, "nix"),
			tcr05EnvView("build-c", 2, "nix"),
		}},
		issues:   &tcr05Issues{project: "mobile"},
		releases: &tcr05Releases{version: "1.0.0", digests: map[string]string{"linux/amd64": "sha256:cli"}, ok: true},
		configs:  &tcr05Configs{},
		sessions: &tcr05Sessions{affinity: map[string]string{}},
	}
}

func (f *tcr05Fixture) config(envs rules.EnvironmentSource, store rules.Store) rules.Config {
	cfg := rules.Config{
		Store:        store,
		Environments: envs,
		Catalog:      f.catalog,
		Releases:     f.releases,
		Configs:      f.configs,
		Sessions:     f.sessions,
		Platform:     "linux/amd64",
		JobNamespace: "foreman",
	}
	// A nil concrete pointer wrapped in the interface is not "not wired":
	// leave the field unset so the resolver reports the lookup as missing.
	if f.issues != nil {
		cfg.Issues = f.issues
	}
	return cfg
}

func tcr05NewService(t *testing.T, cfg rules.Config) *rules.Service {
	t.Helper()
	service, err := rules.New(cfg)
	if err != nil {
		t.Fatalf("rules.New: %v", err)
	}
	return service
}

func (f *tcr05Fixture) service(t *testing.T) *rules.Service {
	t.Helper()
	return tcr05NewService(t, f.config(f.envs, nil))
}

var tcr05IssueRequest = rules.Request{
	ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
}

func tcr05CombinedRule() rules.Rule {
	return rules.Rule{
		ID: "r-combined", ServerID: "atlas", WorkspaceID: "core",
		AgentID: "dev", ProjectID: "mobile", EnvironmentID: "build-a", Enabled: true,
	}
}

func tcr05AgentRule() rules.Rule {
	return rules.Rule{
		ID: "r-agent", ServerID: "atlas", WorkspaceID: "core",
		AgentID: "dev", EnvironmentID: "build-b", Enabled: true,
	}
}

func tcr05AgentRuleTo(environmentID string) rules.Rule {
	rule := tcr05AgentRule()
	rule.EnvironmentID = environmentID
	return rule
}

func tcr05ProjectRule() rules.Rule {
	return rules.Rule{
		ID: "r-project", ServerID: "atlas", WorkspaceID: "core",
		ProjectID: "mobile", EnvironmentID: "build-c", Enabled: true,
	}
}

func tcr05GlobalRule() rules.Rule {
	return rules.Rule{ID: "r-global", EnvironmentID: "build-b", Enabled: true}
}

func tcr05EnvRule(id, environmentID string) rules.Rule {
	return rules.Rule{
		ID: id, ServerID: "atlas", WorkspaceID: "core", AgentID: "dev",
		EnvironmentID: environmentID, Enabled: true,
	}
}

func tcr05Draft(t *testing.T, service *rules.Service, base uint64, published ...rules.Rule) rules.StateView {
	t.Helper()
	view, err := service.Draft(context.Background(), base, published, catalog.Grant{}, "tcr05")
	if err != nil {
		t.Fatalf("Draft: %v", err)
	}
	return view
}

func tcr05Publish(t *testing.T, service *rules.Service, base uint64) rules.Revision {
	t.Helper()
	revision, err := service.Publish(context.Background(), base, catalog.Grant{}, "tcr05")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return revision
}

func tcr05State(t *testing.T, service *rules.Service) rules.StateView {
	t.Helper()
	state, err := service.State(context.Background())
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	return state
}

func tcr05FindingsContain(findings []rules.Finding, code string) (rules.Finding, bool) {
	for _, finding := range findings {
		if finding.Code == code {
			return finding, true
		}
	}
	return rules.Finding{}, false
}

func tcr05ValidationError(t *testing.T, err error, code string) *rules.ValidationError {
	t.Helper()
	var validation *rules.ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("err = %v, want a validation refusal", err)
	}
	if _, ok := tcr05FindingsContain(validation.Findings, code); !ok {
		t.Fatalf("findings = %+v, want a %q finding", validation.Findings, code)
	}
	return validation
}

func tcr05AssertNoReservation(t *testing.T, f *tcr05Fixture) {
	t.Helper()
	acquires, releases, isolates := f.envs.snapshot()
	if acquires != 0 || releases != 0 || isolates != 0 {
		t.Fatalf("a read-only path touched the slot ledger: acquire=%d release=%d isolate=%d",
			acquires, releases, isolates)
	}
}

// TestSameLevelRuleConflict__RefusesPublishWhileTheOldRevisionResolves proves
// the conflict rules and the rollback-free guarantee together: an enabled
// combined rule masks the single-dimension pair, disabling it surfaces the
// conflict in the draft, and both the masked and the unmasked refusal leave
// the published revision resolving unchanged.
func TestSameLevelRuleConflict__RefusesPublishWhileTheOldRevisionResolves(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	service := fixture.service(t)

	tcr05Draft(t, service, 0, tcr05CombinedRule(), tcr05AgentRule(), tcr05ProjectRule())
	first := tcr05Publish(t, service, 0)
	if first.Revision != 1 {
		t.Fatalf("first revision = %d, want 1", first.Revision)
	}

	preview, err := service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != rules.OutcomeReady || preview.Environment == nil ||
		preview.Environment.ID != "build-a" || preview.RuleID != "r-combined" {
		t.Fatalf("preview = %+v, want ready on r-combined/build-a", preview)
	}

	// Disabling the masking combined rule makes the single-dimension pair
	// ambiguous; the draft explains that and publish refuses it.
	disabledCombined := tcr05CombinedRule()
	disabledCombined.Enabled = false
	draftView := tcr05Draft(t, service, 1, disabledCombined, tcr05AgentRule(), tcr05ProjectRule())
	conflict, ok := tcr05FindingsContain(draftView.Findings, "rule_conflict")
	if !ok {
		t.Fatalf("draft findings = %+v, want rule_conflict", draftView.Findings)
	}
	if !strings.Contains(conflict.Message, "r-agent") || !strings.Contains(conflict.Message, "r-project") {
		t.Fatalf("conflict message = %q, want it to name both rules", conflict.Message)
	}
	if _, err := service.Publish(ctx, 1, catalog.Grant{}, "tcr05"); err == nil {
		t.Fatal("Publish accepted the disabled-combined conflict")
	} else {
		tcr05ValidationError(t, err, "rule_conflict")
	}

	state := tcr05State(t, service)
	if state.Revision != 1 || len(state.Published) != 3 {
		t.Fatalf("a refused publish moved the set: revision=%d rules=%d", state.Revision, len(state.Published))
	}
	preview, err = service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview after refusal: %v", err)
	}
	if preview.Outcome != rules.OutcomeReady || preview.Environment == nil || preview.Environment.ID != "build-a" {
		t.Fatalf("old revision stopped resolving: %+v", preview)
	}

	// The equal-level agent/project pair alone is also refused.
	equalLevel := tcr05Draft(t, service, 1, tcr05AgentRule(), tcr05ProjectRule())
	if _, ok := tcr05FindingsContain(equalLevel.Findings, "rule_conflict"); !ok {
		t.Fatalf("equal-level draft findings = %+v, want rule_conflict", equalLevel.Findings)
	}
	if _, err := service.Publish(ctx, 1, catalog.Grant{}, "tcr05"); err == nil {
		t.Fatal("Publish accepted the equal-level agent/project conflict")
	} else {
		tcr05ValidationError(t, err, "rule_conflict")
	}
	state = tcr05State(t, service)
	if state.Revision != 1 || len(state.Published) != 3 {
		t.Fatalf("the second refusal moved the set: revision=%d rules=%d", state.Revision, len(state.Published))
	}
	tcr05AssertNoReservation(t, fixture)
}

// TestUnknownProjectContext__BlocksInsteadOfFallingBack asserts an unknown
// project identity is never treated as "no project": the resolver refuses to
// place the task instead of falling back to the global default rule, for a
// lookup error, an identity absent from the directory, and an unwired lookup.
func TestUnknownProjectContext__BlocksInsteadOfFallingBack(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(*tcr05Fixture)
	}{
		{name: "lookup error", prepare: func(f *tcr05Fixture) {
			f.issues.err = errors.New("project directory unavailable")
		}},
		{name: "identity absent from the directory", prepare: func(f *tcr05Fixture) {
			f.issues.project = "ghost-project"
		}},
		{name: "lookup not wired", prepare: func(f *tcr05Fixture) {
			f.issues = nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fixture := tcr05NewFixture()
			fixture.configs.found = true
			fixture.configs.revision = agentconfig.Revision{Revision: 1, SecretRef: "secret/cfg"}
			tc.prepare(fixture)
			service := fixture.service(t)
			// The global default would place the task if the unknown identity
			// were allowed to fall back; the agent rule is the would-be winner.
			tcr05Draft(t, service, 0, tcr05GlobalRule(), tcr05AgentRule())
			tcr05Publish(t, service, 0)

			resolution, err := service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
			if err != nil {
				t.Fatalf("Preview: %v", err)
			}
			if resolution.Outcome != rules.OutcomeUnknown {
				t.Fatalf("outcome = %q, want unknown", resolution.Outcome)
			}
			if resolution.Environment != nil {
				t.Fatalf("unknown project still selected environment %+v", resolution.Environment)
			}
			if _, ok := tcr05FindingsContain(resolution.Findings, "project_unknown"); !ok {
				t.Fatalf("findings = %+v, want project_unknown", resolution.Findings)
			}
			tcr05AssertNoReservation(t, fixture)
		})
	}
}

// TestAbsentProjectContext__UsesOnlyProjectlessRules distinguishes "no project"
// from "unknown project": a known absence lets a projectless rule apply and
// keeps the project-specific rule from matching.
func TestAbsentProjectContext__UsesOnlyProjectlessRules(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	fixture.issues.project = ""
	service := fixture.service(t)
	tcr05Draft(t, service, 0, tcr05GlobalRule(), tcr05ProjectRule())
	tcr05Publish(t, service, 0)

	resolution, err := service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if resolution.Outcome != rules.OutcomeReady || resolution.Environment == nil {
		t.Fatalf("resolution = %+v, want a ready placement", resolution)
	}
	if resolution.RuleID != "r-global" || resolution.Environment.ID != "build-b" {
		t.Fatalf("resolution = rule %q / environment %q, want r-global/build-b",
			resolution.RuleID, resolution.Environment.ID)
	}
	if resolution.Environment.ID == "build-c" {
		t.Fatal("the project-specific rule matched an Issue with no project")
	}
	tcr05AssertNoReservation(t, fixture)
}

// TestRuleEnvironmentSelection__RefusesUnregisteredOrMismatchedEnvironment asserts the
// environment a rule names must still exist and agree with the rule's declared
// trust domain and capabilities at publish time.
func TestRuleEnvironmentSelection__RefusesUnregisteredOrMismatchedEnvironment(t *testing.T) {
	cases := []struct {
		name  string
		rule  rules.Rule
		code  string
		envID string
	}{
		{
			name: "unregistered", code: "dangling_environment", envID: "ghost",
			rule: tcr05EnvRule("r-ghost", "ghost"),
		},
		{
			name: "retired trust domain", code: "environment_domain_mismatch", envID: "build-a",
			rule: func() rules.Rule {
				rule := tcr05EnvRule("r-domain", "build-a")
				rule.TrustDomain = "prod"
				return rule
			}(),
		},
		{
			name: "capability gap", code: "environment_capability_gap", envID: "build-a",
			rule: func() rules.Rule {
				rule := tcr05EnvRule("r-cap", "build-a")
				rule.RequiredCapabilities = []string{"gpu"}
				return rule
			}(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fixture := tcr05NewFixture()
			service := fixture.service(t)
			tcr05Draft(t, service, 0, tc.rule)

			_, err := service.Publish(ctx, 0, catalog.Grant{}, "tcr05")
			validation := tcr05ValidationError(t, err, tc.code)
			if validation.Findings[0].EnvironmentID != tc.envID {
				t.Fatalf("finding environment = %q, want %q", validation.Findings[0].EnvironmentID, tc.envID)
			}
			state := tcr05State(t, service)
			if state.Revision != 0 || len(state.Published) != 0 {
				t.Fatalf("a refused publish moved the set: revision=%d rules=%d", state.Revision, len(state.Published))
			}
			tcr05AssertNoReservation(t, fixture)
		})
	}
}

// TestRulePreview__IsReadOnlyAndNeverChangesTheRuntime asserts preview never
// reserves and that changing which environment a rule selects changes only the
// environment: the runtime, provider and fixed Job template stay put.
func TestRulePreview__IsReadOnlyAndNeverChangesTheRuntime(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	fixture.sessions.affinity["sess-1"] = "build-a"
	service := fixture.service(t)
	tcr05Draft(t, service, 0, tcr05EnvRule("r-a", "build-a"))
	tcr05Publish(t, service, 0)

	request := tcr05IssueRequest
	request.PriorSessionID = "sess-1"
	first, err := service.Preview(ctx, request, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if first.Outcome != rules.OutcomeReady || first.Environment == nil || first.Environment.ID != "build-a" {
		t.Fatalf("preview = %+v, want ready on build-a", first)
	}
	if fixture.sessions.records != 0 {
		t.Fatalf("preview recorded %d sessions", fixture.sessions.records)
	}
	tcr05AssertNoReservation(t, fixture)

	// Re-point the rule at another environment; every non-environment fact is
	// unchanged because a rule only votes on the environment.
	tcr05Draft(t, service, 1, tcr05EnvRule("r-b", "build-b"))
	tcr05Publish(t, service, 1)
	second, err := service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview after repoint: %v", err)
	}
	if second.Outcome != rules.OutcomeReady || second.Environment == nil || second.Environment.ID != "build-b" {
		t.Fatalf("preview = %+v, want ready on build-b", second)
	}
	if second.RuntimeID != first.RuntimeID || second.Provider != first.Provider {
		t.Fatalf("a rule changed the runtime: %q/%q -> %q/%q",
			first.RuntimeID, first.Provider, second.RuntimeID, second.Provider)
	}
	if second.RuntimeID != "rt-1" || second.Provider != "codex" {
		t.Fatalf("runtime = %q/%q, want rt-1/codex", second.RuntimeID, second.Provider)
	}
	if second.Template != first.Template || second.Template.Name != "foreman-job" {
		t.Fatalf("a rule changed the Job template: %+v -> %+v", first.Template, second.Template)
	}
	tcr05AssertNoReservation(t, fixture)
}

// TestRuleRollback__RevalidatesAndNeverResurrectsRetiredTargets asserts a
// rollback is a new publication of re-validated content: a retired environment
// or one whose identity no longer matches is refused, and the current revision
// keeps resolving.
func TestRuleRollback__RevalidatesAndNeverResurrectsRetiredTargets(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	service := fixture.service(t)

	firstRule := tcr05EnvRule("r-a", "build-a")
	firstRule.TrustDomain = "build"
	tcr05Draft(t, service, 0, firstRule)
	tcr05Publish(t, service, 0)
	tcr05Draft(t, service, 1, tcr05EnvRule("r-b", "build-b"))
	second := tcr05Publish(t, service, 1)
	if second.Revision != 2 {
		t.Fatalf("second revision = %d, want 2", second.Revision)
	}

	// The old target is retired (absent from the registry is how a retired
	// environment is exposed, never softened into "still there").
	retired := fixture.envs.views[0]
	fixture.envs.views = fixture.envs.views[1:]
	if _, err := service.Rollback(ctx, 1, 2, catalog.Grant{}, "tcr05"); err == nil {
		t.Fatal("Rollback restored a rule naming a retired environment")
	} else {
		tcr05ValidationError(t, err, "dangling_environment")
	}
	state := tcr05State(t, service)
	if state.Revision != 2 || len(state.Published) != 1 || state.Published[0].EnvironmentID != "build-b" {
		t.Fatalf("a refused rollback moved the set: %+v", state.Published)
	}
	if len(state.History) < 2 {
		t.Fatalf("history = %d revisions, want the rollback source retained", len(state.History))
	}

	// The target returns under a different trust domain: the old revision's
	// identity no longer matches, so the rollback is refused again.
	retired.TrustDomain = "prod"
	fixture.envs.views = append(fixture.envs.views, retired)
	if _, err := service.Rollback(ctx, 1, 2, catalog.Grant{}, "tcr05"); err == nil {
		t.Fatal("Rollback restored a rule whose identity no longer matches the target")
	} else {
		tcr05ValidationError(t, err, "environment_domain_mismatch")
	}

	state = tcr05State(t, service)
	if state.Revision != 2 || len(state.Published) != 1 || state.Published[0].EnvironmentID != "build-b" {
		t.Fatalf("the second refused rollback moved the set: %+v", state.Published)
	}
	for _, rule := range state.Published {
		if rule.EnvironmentID == "build-a" {
			t.Fatalf("published rule %q still points at the retired environment", rule.ID)
		}
	}
	preview, err := service.Preview(ctx, tcr05IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != rules.OutcomeReady || preview.Environment == nil || preview.Environment.ID != "build-b" {
		t.Fatalf("the current revision stopped resolving: %+v", preview)
	}
	tcr05AssertNoReservation(t, fixture)
}

// TestRulePublish__IsAtomicWhenTheStoreRejectsTheCommit asserts the failed
// commit leaves the previously published revision in force and the draft
// intact, so a retry publishes exactly one new revision.
func TestRulePublish__IsAtomicWhenTheStoreRejectsTheCommit(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	store := &tcr05FailingStore{inner: rules.NewMemoryStore()}
	service := tcr05NewService(t, fixture.config(fixture.envs, store))
	tcr05Draft(t, service, 0, tcr05EnvRule("r-a", "build-a"))

	store.setFail(true)
	if _, err := service.Publish(ctx, 0, catalog.Grant{}, "tcr05"); err == nil {
		t.Fatal("Publish reported success while the store rejected the commit")
	}
	state := tcr05State(t, service)
	if state.Revision != 0 || len(state.Published) != 0 || len(state.History) != 0 {
		t.Fatalf("a failed commit left a partial revision: revision=%d published=%d history=%d",
			state.Revision, len(state.Published), len(state.History))
	}
	if len(state.Draft) != 1 || state.Draft[0].ID != "r-a" {
		t.Fatalf("a failed commit lost the draft: %+v", state.Draft)
	}

	store.setFail(false)
	if revision := tcr05Publish(t, service, 0); revision.Revision != 1 {
		t.Fatalf("retried revision = %d, want 1", revision.Revision)
	}
	state = tcr05State(t, service)
	if state.Revision != 1 || len(state.Published) != 1 || state.Published[0].EnvironmentID != "build-a" {
		t.Fatalf("retried publish = %+v, want exactly build-a at revision 1", state)
	}
}

// TestRuleSelection__IsScopedToItsSource asserts a rule published for one source
// never decides a task from another source.
func TestRuleSelection__IsScopedToItsSource(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	service := fixture.service(t)
	tcr05Draft(t, service, 0, tcr05EnvRule("r-atlas", "build-a"))
	tcr05Publish(t, service, 0)

	resolution, err := service.Preview(ctx, rules.Request{
		ServerID: "harbor", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	}, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if resolution.Outcome != rules.OutcomeConfigBlocked {
		t.Fatalf("outcome = %q, want config_blocked", resolution.Outcome)
	}
	if resolution.Environment != nil {
		t.Fatalf("a rule from another source selected %+v", resolution.Environment)
	}
	if _, ok := tcr05FindingsContain(resolution.Findings, "no_matching_rule"); !ok {
		t.Fatalf("findings = %+v, want no_matching_rule", resolution.Findings)
	}
	tcr05AssertNoReservation(t, fixture)
}

// TestRuleContinuation__NeverSwitchesEnvironment asserts a resuming session
// whose owning environment is no longer selected by the published rule is
// blocked rather than silently moved to another environment.
func TestRuleContinuation__NeverSwitchesEnvironment(t *testing.T) {
	ctx := context.Background()
	fixture := tcr05NewFixture()
	fixture.sessions.affinity["sess-1"] = "build-b"
	service := fixture.service(t)
	tcr05Draft(t, service, 0, tcr05EnvRule("r-a", "build-a"))
	tcr05Publish(t, service, 0)

	request := tcr05IssueRequest
	request.PriorSessionID = "sess-1"
	resolution, err := service.Preview(ctx, request, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if resolution.Outcome != rules.OutcomeConfigBlocked {
		t.Fatalf("outcome = %q, want config_blocked", resolution.Outcome)
	}
	if resolution.Environment != nil {
		t.Fatalf("the continuation was moved to %+v", resolution.Environment)
	}
	if _, ok := tcr05FindingsContain(resolution.Findings, "continuation_environment_mismatch"); !ok {
		t.Fatalf("findings = %+v, want continuation_environment_mismatch", resolution.Findings)
	}
	tcr05AssertNoReservation(t, fixture)
	if fixture.sessions.records != 0 {
		t.Fatalf("preview recorded %d sessions", fixture.sessions.records)
	}
}

// tcr05RealEnvironments is the production environment service with one
// verified target whose hard concurrency limit is one slot.
func tcr05RealEnvironments(t *testing.T) *environment.Service {
	t.Helper()
	probe := environmenttest.NewProbe()
	probe.Result = environment.ProbeResult{
		TreeID: "tree-cap", Identity: "sha256:tree-cap",
		Capabilities: []string{"nix"}, Capacity: 1, Version: "rsbxd-test",
	}
	service, err := environment.New(environment.Config{
		Probe: probe, AllowedTrustDomains: []string{"build"},
	})
	if err != nil {
		t.Fatalf("environment.New: %v", err)
	}
	if _, err := service.Register(t.Context(), environment.Registration{
		ID: "cap-1", Endpoint: "cap-1.example.test:7443", TLSRef: "ref/cap-1",
		StateRoot: "/srv/rsbx/cap-1", TrustDomain: "build",
		AllowedSources: []string{"atlas"}, Capabilities: []string{"nix"}, Concurrency: 1,
	}, "tcr05"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return service
}

// TestRuleConcurrentDispatch__NeverExceedsTheHardCap runs two rule-service
// replicas sharing one ledger. Both read one free slot; the ledger accepts
// exactly one reservation and the other dispatch ends saturated at the hard
// limit instead of over-committing.
func TestRuleConcurrentDispatch__NeverExceedsTheHardCap(t *testing.T) {
	ctx := t.Context()
	environments := tcr05RealEnvironments(t)
	fixture := tcr05NewFixture()
	store := rules.NewMemoryStore()
	config := fixture.config(environments, store)

	replicaA := tcr05NewService(t, config)
	tcr05Draft(t, replicaA, 0, tcr05EnvRule("r-cap", "cap-1"))
	tcr05Publish(t, replicaA, 0)
	replicaB := tcr05NewService(t, config)

	type attempt struct {
		binding rules.Binding
		err     error
	}
	replicas := []*rules.Service{replicaA, replicaB}
	attemptIDs := []string{"tc05-attempt-a", "tc05-attempt-b"}
	start := make(chan struct{})
	results := make(chan attempt, len(replicas))
	for i, replica := range replicas {
		go func() {
			<-start
			binding, err := replica.Bind(ctx, rules.Request{
				ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
				AttemptID: attemptIDs[i],
			})
			results <- attempt{binding: binding, err: err}
		}()
	}
	close(start)

	won, saturated := 0, 0
	winnerSlot := ""
	for range replicas {
		result := <-results
		switch {
		case result.err == nil:
			won++
			winnerSlot = result.binding.SlotID
		case errors.Is(result.err, rules.ErrEnvironmentSaturated):
			saturated++
			if result.binding.Resolution.Outcome != rules.OutcomeTemporarilySaturated {
				t.Fatalf("loser outcome = %q, want temporarily_saturated", result.binding.Resolution.Outcome)
			}
		default:
			t.Fatalf("unexpected dispatch error: %v", result.err)
		}
	}
	if won != 1 || saturated != 1 {
		t.Fatalf("dispatches: won=%d saturated=%d, want exactly one of each", won, saturated)
	}
	winner := ""
	for _, attemptID := range attemptIDs {
		if attemptID == winnerSlot {
			winner = attemptID
		}
	}
	if winner == "" {
		t.Fatalf("winning slot %q is not one of the attempts", winnerSlot)
	}

	views, err := environments.List(ctx, environment.Filter{}, environment.Grant{DeploymentWide: true})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(views) != 1 {
		t.Fatalf("environments = %d, want 1", len(views))
	}
	if views[0].Concurrency != 1 || views[0].ActiveSlots != 1 || views[0].FreeSlots != 0 {
		t.Fatalf("ledger = %+v, want one active slot and zero free at concurrency 1", views[0])
	}
}

func tcr05AdminRequest(t *testing.T, handler http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var raw []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode request: %v", err)
		}
		raw = encoded
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	return recorder
}

// TestWorkspaceScopedCredential__CannotMutateRules asserts the management
// surface closes the mutation gate for a workspace-bound credential and
// leaves the published set unchanged, while a preview outside the credential's
// scope is refused.
func TestWorkspaceScopedCredential__CannotMutateRules(t *testing.T) {
	fixture := tcr05NewFixture()
	service := fixture.service(t)
	handler, err := rules.NewAdminHandler(rules.AdminConfig{
		Service: service,
		Grant: func(*http.Request) (catalog.Grant, bool) {
			return catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "core"}}}, true
		},
		Actor: func(*http.Request) string { return "tcr05" },
	})
	if err != nil {
		t.Fatalf("NewAdminHandler: %v", err)
	}

	draftBody := map[string]any{"base_revision": 0, "rules": []rules.Rule{tcr05EnvRule("r-a", "build-a")}}
	if got := tcr05AdminRequest(t, handler, http.MethodPut, "/admin/rules/draft", draftBody).Code; got != http.StatusForbidden {
		t.Fatalf("workspace-scoped draft status = %d, want 403", got)
	}
	if got := tcr05AdminRequest(t, handler, http.MethodPost, "/admin/rules/publish", map[string]any{"base_revision": 0}).Code; got != http.StatusForbidden {
		t.Fatalf("workspace-scoped publish status = %d, want 403", got)
	}
	if got := tcr05AdminRequest(t, handler, http.MethodPost, "/admin/rules/rollback", map[string]any{"revision": 1, "base_revision": 0}).Code; got != http.StatusForbidden {
		t.Fatalf("workspace-scoped rollback status = %d, want 403", got)
	}
	state := tcr05State(t, service)
	if state.Revision != 0 || len(state.Published) != 0 {
		t.Fatalf("a refused credential moved the set: revision=%d published=%d", state.Revision, len(state.Published))
	}

	outside := tcr05AdminRequest(t, handler, http.MethodPost, "/admin/rules/preview", rules.Request{
		ServerID: "atlas", WorkspaceID: "other", AgentID: "dev", IssueID: "issue-1",
	})
	if outside.Code != http.StatusForbidden {
		t.Fatalf("out-of-scope preview status = %d, want 403", outside.Code)
	}
	inside := tcr05AdminRequest(t, handler, http.MethodPost, "/admin/rules/preview", rules.Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
	})
	if inside.Code != http.StatusOK {
		t.Fatalf("in-scope preview status = %d, want 200: %s", inside.Code, inside.Body.String())
	}
}
