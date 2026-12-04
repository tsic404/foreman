// TC01 只读就绪检查；归属 V2-AC01。
package acceptance

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/rules"
)

// tc01Catalog is the directory read seam. It is a scripted source, not a mock
// of the resolver: the real rules.Service consumes it.
type tc01Catalog struct {
	view catalog.DirectoryView
	err  error
}

func (f *tc01Catalog) Directory(context.Context, catalog.ServerID, string, catalog.Grant) (catalog.DirectoryView, error) {
	return f.view, f.err
}

// tc01Environments is the registered-environment and slot-ledger sink. It
// counts every reservation attempt so a read-only check is observable as the
// absence of a claim.
type tc01Environments struct {
	views      []environment.EnvironmentView
	acquires   int
	releases   int
	isolates   int
	acquireErr error
	listErr    error
}

func (f *tc01Environments) List(context.Context, environment.Filter, environment.Grant) ([]environment.EnvironmentView, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]environment.EnvironmentView{}, f.views...), nil
}

func (f *tc01Environments) AcquireSlot(_ context.Context, _ environment.ID, slotID string) (environment.Slot, error) {
	f.acquires++
	if f.acquireErr != nil {
		return environment.Slot{}, f.acquireErr
	}
	return environment.Slot{ID: slotID, State: environment.SlotActive}, nil
}

func (f *tc01Environments) ReleaseSlot(context.Context, environment.ID, string, bool) (environment.Slot, error) {
	f.releases++
	return environment.Slot{}, nil
}

func (f *tc01Environments) ReleaseSlotOnPodClosed(context.Context, environment.ID, string) (environment.Slot, error) {
	f.releases++
	return environment.Slot{}, nil
}

func (f *tc01Environments) IsolateSlot(context.Context, environment.ID, string) (environment.Slot, error) {
	f.isolates++
	return environment.Slot{}, nil
}

// tc01Sessions counts session-affinity writes.
type tc01Sessions struct {
	records int
}

func (s *tc01Sessions) EnvironmentForSession(context.Context, string, string) (string, bool) {
	return "", false
}

func (s *tc01Sessions) RecordSession(context.Context, string, string, string) {
	s.records++
}

type tc01Issues struct {
	project string
	err     error
}

func (f *tc01Issues) ByIssue(context.Context, string, string) (string, error) {
	return f.project, f.err
}

type tc01Releases struct {
	version string
	digests map[string]string
	ok      bool
}

func (f *tc01Releases) CurrentRelease(context.Context, string, release.Kind, string) (string, map[string]string, bool) {
	return f.version, f.digests, f.ok
}

type tc01Configs struct {
	revision agentconfig.Revision
	found    bool
	err      error
}

func (f *tc01Configs) Resolve(context.Context, agentconfig.Scope) (agentconfig.Revision, bool, error) {
	return f.revision, f.found, f.err
}

type tc01Fixture struct {
	catalog  *tc01Catalog
	envs     *tc01Environments
	issues   *tc01Issues
	releases *tc01Releases
	configs  *tc01Configs
	sessions *tc01Sessions
}

func tc01EnvView(id string, free int) environment.EnvironmentView {
	return environment.EnvironmentView{
		ID: id, Endpoint: "rsbxd://" + id, TLSRef: "ref/" + id, StateRoot: "/srv/rsbx/" + id,
		TrustDomain: "build", Concurrency: free + 1, FreeSlots: free,
		Phase: string(environment.PhaseActive), Schedulable: true,
		Verification: environment.VerificationView{State: string(environment.VerificationOK)},
	}
}

func tc01NewFixture() *tc01Fixture {
	return &tc01Fixture{
		catalog: &tc01Catalog{view: catalog.DirectoryView{
			ServerID: "atlas", Generation: 7, SyncedAt: "2026-01-01T00:00:00Z",
			Sync: string(catalog.SyncOK), Connection: string(catalog.ConnectionOK),
			Projects: []catalog.ProjectView{{
				ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile", Title: "mobile",
			}},
			Agents: []catalog.AgentView{{
				ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", Name: "dev",
				RuntimeID: "rt-1", RuntimeBound: true, Management: string(catalog.ManagedForeman),
			}},
			Runtimes: []catalog.RuntimeView{{
				ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt-1", Provider: "codex",
			}},
		}},
		envs:     &tc01Environments{views: []environment.EnvironmentView{tc01EnvView("build-a", 1)}},
		issues:   &tc01Issues{project: "mobile"},
		releases: &tc01Releases{version: "1.0.0", digests: map[string]string{"linux/amd64": "sha256:cli"}, ok: true},
		configs:  &tc01Configs{},
		sessions: &tc01Sessions{},
	}
}

func (f *tc01Fixture) service(t *testing.T) *rules.Service {
	t.Helper()
	service, err := rules.New(rules.Config{
		Environments: f.envs,
		Catalog:      f.catalog,
		Issues:       f.issues,
		Releases:     f.releases,
		Configs:      f.configs,
		Sessions:     f.sessions,
		Platform:     "linux/amd64",
		JobNamespace: "foreman",
	})
	if err != nil {
		t.Fatalf("rules.New: %v", err)
	}
	return service
}

func tc01CombinedRule() rules.Rule {
	return rules.Rule{
		ID: "tc01-combined", ServerID: "atlas", WorkspaceID: "core",
		AgentID: "dev", ProjectID: "mobile", EnvironmentID: "build-a", Enabled: true,
	}
}

func tc01Publish(t *testing.T, service *rules.Service, published ...rules.Rule) rules.Revision {
	t.Helper()
	ctx := context.Background()
	if _, err := service.Draft(ctx, 0, published, catalog.Grant{}, "tc01"); err != nil {
		t.Fatalf("Draft: %v", err)
	}
	revision, err := service.Publish(ctx, 0, catalog.Grant{}, "tc01")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return revision
}

var tc01IssueRequest = rules.Request{
	ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
}

// tc01Checks fills every readiness item so a case table reads as the whole
// observed answer rather than a hand-picked subset.
func tc01Checks(source, agent, runtimeID, project, rule, env, capacity, cliMultica, cliAgent, config rules.Outcome) map[string]rules.Outcome {
	return map[string]rules.Outcome{
		"source": source, "agent": agent, "runtime": runtimeID, "project": project,
		"rules": rule, "environment": env, "capacity": capacity,
		"cli_multica": cliMultica, "cli_agent": cliAgent, "config": config,
	}
}

func tc01AllReady() map[string]rules.Outcome {
	return tc01Checks(
		rules.OutcomeReady, rules.OutcomeReady, rules.OutcomeReady, rules.OutcomeReady,
		rules.OutcomeReady, rules.OutcomeReady, rules.OutcomeReady,
		rules.OutcomeReady, rules.OutcomeReady, rules.OutcomeReady,
	)
}

func tc01Check(t *testing.T, report rules.ReadinessReport, key string) rules.Check {
	t.Helper()
	for _, check := range report.Checks {
		if check.Key == key {
			return check
		}
	}
	t.Fatalf("readiness report has no %q check: %+v", key, report.Checks)
	return rules.Check{}
}

func tc01AssertChecks(t *testing.T, report rules.ReadinessReport, want map[string]rules.Outcome) {
	t.Helper()
	if len(report.Checks) != 10 {
		t.Fatalf("checks = %d, want 10: %+v", len(report.Checks), report.Checks)
	}
	seen := map[string]bool{}
	for _, check := range report.Checks {
		if seen[check.Key] {
			t.Fatalf("readiness item %q is reported twice", check.Key)
		}
		seen[check.Key] = true
		if check.EvidenceAt == "" {
			t.Fatalf("readiness item %q carries no evidence time", check.Key)
		}
		expected, ok := want[check.Key]
		if !ok {
			t.Fatalf("unexpected readiness item %q", check.Key)
		}
		if check.Status != expected {
			t.Fatalf("readiness item %q = %q, want %q (%+v)", check.Key, check.Status, expected, check)
		}
	}
	for key := range want {
		if !seen[key] {
			t.Fatalf("readiness report is missing item %q", key)
		}
	}
}

func tc01MakeUnmanaged(f *tc01Fixture) {
	f.catalog.view.Agents[0].Management = string(catalog.ManagedUnmanaged)
}

func tc01DropPlatform(f *tc01Fixture) {
	f.releases.digests = map[string]string{"linux/arm64": "sha256:cli"}
}

func tc01FillEnvironment(f *tc01Fixture) {
	f.envs.views[0].FreeSlots = 0
}

func tc01OfflineSource(f *tc01Fixture) {
	f.catalog.err = errors.New("source offline")
}

func tc01UnsyncedSource(f *tc01Fixture) {
	f.catalog.view.SyncedAt = ""
}

func tc01StaleSource(f *tc01Fixture) {
	f.catalog.view.Stale = true
}

func tc01ConfigWithoutSecret(f *tc01Fixture) {
	f.configs.found = true
	f.configs.revision = agentconfig.Revision{Revision: 4, FileName: "config.json", Digest: "sha256:cfg"}
}

func tc01ConfigDenied(f *tc01Fixture) {
	f.configs.err = errors.New("secret access denied")
}

func tc01ConfigUnverified(f *tc01Fixture) {
	f.configs.found = true
	f.configs.revision = agentconfig.Revision{
		Revision: 4, SecretRef: "secret/agent-config", FileName: "config.json", Digest: "sha256:cfg",
	}
}

// TestReadinessEachOutcome__ComesFromItsConstructedPrecondition drives the real
// readiness resolver over the same Issue identity and asserts the whole item
// answer for each of the five V2-C01 outcomes. The blocked and unknown items
// name the fact that produced them, and dependent facts that were never read
// stay unknown instead of being guessed.
func TestReadinessEachOutcome__ComesFromItsConstructedPrecondition(t *testing.T) {
	allReady := tc01AllReady()

	unmanaged := tc01AllReady()
	unmanaged["agent"] = rules.OutcomeUnmanaged
	unmanaged["runtime"] = rules.OutcomeUnknown
	unmanaged["project"] = rules.OutcomeUnknown
	unmanaged["rules"] = rules.OutcomeUnknown
	unmanaged["environment"] = rules.OutcomeUnknown
	unmanaged["capacity"] = rules.OutcomeUnknown
	unmanaged["cli_multica"] = rules.OutcomeUnknown
	unmanaged["cli_agent"] = rules.OutcomeUnknown
	unmanaged["config"] = rules.OutcomeUnknown

	missingArch := tc01AllReady()
	missingArch["cli_multica"] = rules.OutcomeConfigBlocked
	missingArch["cli_agent"] = rules.OutcomeConfigBlocked

	saturated := tc01AllReady()
	saturated["environment"] = rules.OutcomeTemporarilySaturated
	saturated["capacity"] = rules.OutcomeTemporarilySaturated

	allUnknown := tc01Checks(
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
	)

	secretMissing := tc01AllReady()
	secretMissing["config"] = rules.OutcomeConfigBlocked

	secretDenied := tc01AllReady()
	secretDenied["config"] = rules.OutcomeUnknown

	secretUnverified := tc01AllReady()
	secretUnverified["config"] = rules.OutcomeUnknown

	cases := []struct {
		name            string
		publish         []rules.Rule
		prepare         func(*tc01Fixture)
		wantOutcome     rules.Outcome
		wantPrimary     string
		wantDetailKey   string
		wantDetail      string
		wantRemediation string
		wantChecks      map[string]rules.Outcome
	}{
		{
			name: "ready", publish: []rules.Rule{tc01CombinedRule()},
			wantOutcome: rules.OutcomeReady, wantChecks: allReady,
		},
		{
			name: "unmanaged", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01MakeUnmanaged,
			wantOutcome: rules.OutcomeUnmanaged, wantPrimary: "unmanaged_runtime",
			wantDetailKey: "agent", wantDetail: "not operated by Foreman",
			wantRemediation: "/admin/agents", wantChecks: unmanaged,
		},
		{
			name: "config_blocked_missing_arch", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01DropPlatform,
			wantOutcome: rules.OutcomeConfigBlocked, wantPrimary: "multica_cli_missing",
			wantDetailKey: "cli_multica", wantDetail: "linux/amd64",
			wantRemediation: "/admin/cli", wantChecks: missingArch,
		},
		{
			name: "temporarily_saturated", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01FillEnvironment,
			wantOutcome: rules.OutcomeTemporarilySaturated, wantPrimary: "environment_saturated",
			wantDetailKey: "capacity", wantDetail: "concurrency limit",
			wantRemediation: "/admin/environments", wantChecks: saturated,
		},
		{
			name: "unknown_offline_source", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01OfflineSource,
			wantOutcome: rules.OutcomeUnknown, wantPrimary: "source_unknown",
			wantDetailKey: "source", wantDetail: "could not be read",
			wantRemediation: "/admin/servers", wantChecks: allUnknown,
		},
		{
			name: "config_blocked_missing_secret", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01ConfigWithoutSecret,
			wantOutcome: rules.OutcomeConfigBlocked, wantPrimary: "config_secret_missing",
			wantDetailKey: "config", wantDetail: "Secret",
			wantRemediation: "/admin/agent-configs", wantChecks: secretMissing,
		},
		{
			name: "unknown_secret_denied", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01ConfigDenied,
			wantOutcome: rules.OutcomeUnknown, wantPrimary: "config_unknown",
			wantDetailKey: "config", wantDetail: "could not be read",
			wantRemediation: "/admin/agent-configs", wantChecks: secretDenied,
		},
		{
			name: "unknown_secret_evidence", publish: []rules.Rule{tc01CombinedRule()}, prepare: tc01ConfigUnverified,
			wantOutcome: rules.OutcomeUnknown, wantPrimary: "config_unverified",
			wantDetailKey: "config", wantDetail: "projection-identity",
			wantRemediation: "/admin/agent-configs", wantChecks: secretUnverified,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc01NewFixture()
			service := fixture.service(t)
			if len(tc.publish) > 0 {
				tc01Publish(t, service, tc.publish...)
			}
			if tc.prepare != nil {
				tc.prepare(fixture)
			}

			report, err := service.Readiness(context.Background(), tc01IssueRequest, catalog.Grant{})
			if err != nil {
				t.Fatalf("Readiness: %v", err)
			}
			if report.Outcome != tc.wantOutcome {
				t.Fatalf("outcome = %q, want %q (findings %+v)", report.Outcome, tc.wantOutcome, report.Findings)
			}
			if tc.wantPrimary == "" {
				if report.Primary != nil {
					t.Fatalf("ready report carries primary finding %+v", report.Primary)
				}
			} else if report.Primary == nil || report.Primary.Code != tc.wantPrimary {
				t.Fatalf("primary = %+v, want %q", report.Primary, tc.wantPrimary)
			}
			tc01AssertChecks(t, report, tc.wantChecks)
			if tc.wantDetail != "" {
				check := tc01Check(t, report, tc.wantDetailKey)
				if !strings.Contains(check.Detail, tc.wantDetail) {
					t.Fatalf("%s detail = %q, want it to name %q", tc.wantDetailKey, check.Detail, tc.wantDetail)
				}
				if check.Remediation == nil || check.Remediation.Path != tc.wantRemediation {
					t.Fatalf("%s remediation = %+v, want %s", tc.wantDetailKey, check.Remediation, tc.wantRemediation)
				}
			}
			if fixture.envs.acquires != 0 || fixture.envs.releases != 0 || fixture.envs.isolates != 0 {
				t.Fatalf("readiness touched the slot ledger: acquire=%d release=%d isolate=%d",
					fixture.envs.acquires, fixture.envs.releases, fixture.envs.isolates)
			}
			if fixture.sessions.records != 0 {
				t.Fatalf("readiness recorded %d sessions", fixture.sessions.records)
			}
		})
	}
}

// TestReadinessOfflineStaleUnsyncedEvidence__StaysUndetermined proves the three
// source-evidence defects all leave every dependent item unknown: a stale
// catalog generation is not evidence that the rule, environment, project or
// capacity facts are ready.
func TestReadinessOfflineStaleUnsyncedEvidence__StaysUndetermined(t *testing.T) {
	cases := []struct {
		name    string
		prepare func(*tc01Fixture)
	}{
		{name: "source offline", prepare: tc01OfflineSource},
		{name: "source stale", prepare: tc01StaleSource},
		{name: "source unsynced", prepare: tc01UnsyncedSource},
	}
	allUnknown := tc01Checks(
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
		rules.OutcomeUnknown, rules.OutcomeUnknown, rules.OutcomeUnknown,
	)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := tc01NewFixture()
			service := fixture.service(t)
			tc01Publish(t, service, tc01CombinedRule())
			tc.prepare(fixture)

			report, err := service.Readiness(context.Background(), tc01IssueRequest, catalog.Grant{})
			if err != nil {
				t.Fatalf("Readiness: %v", err)
			}
			if report.Outcome != rules.OutcomeUnknown {
				t.Fatalf("outcome = %q, want unknown", report.Outcome)
			}
			if report.Environment != nil {
				t.Fatalf("undetermined report still selected environment %+v", report.Environment)
			}
			if report.RuleID != "" {
				t.Fatalf("undetermined report still names rule %q", report.RuleID)
			}
			tc01AssertChecks(t, report, allUnknown)
			if fixture.envs.acquires != 0 || fixture.sessions.records != 0 {
				t.Fatalf("undetermined readiness touched the sink: acquire=%d sessions=%d",
					fixture.envs.acquires, fixture.sessions.records)
			}
		})
	}
}

// TestReadinessCheck__IsReadOnlyAndDispatchRevalidates asserts both halves of
// V2-C01/V2-C19: the check claims no slot, records no session and refuses an
// out-of-scope credential without side effects, yet its ready verdict is not a
// dispatch guarantee — Bind re-reads capacity and the reservation races, so a
// ready check can still end saturated.
func TestReadinessCheck__IsReadOnlyAndDispatchRevalidates(t *testing.T) {
	ctx := context.Background()
	fixture := tc01NewFixture()
	service := fixture.service(t)
	tc01Publish(t, service, tc01CombinedRule())

	readOnlyRequest := tc01IssueRequest
	readOnlyRequest.PriorSessionID = "prior-session"
	report, err := service.Readiness(ctx, readOnlyRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Readiness: %v", err)
	}
	if report.Outcome != rules.OutcomeReady {
		t.Fatalf("outcome = %q, want ready (%+v)", report.Outcome, report.Findings)
	}
	if fixture.envs.acquires != 0 || fixture.envs.releases != 0 || fixture.envs.isolates != 0 {
		t.Fatalf("readiness touched the slot ledger: acquire=%d release=%d isolate=%d",
			fixture.envs.acquires, fixture.envs.releases, fixture.envs.isolates)
	}
	if fixture.sessions.records != 0 {
		t.Fatalf("readiness recorded %d sessions for a prior session", fixture.sessions.records)
	}

	// Changing authorization must be refused before any evidence read or
	// reservation: the grant does not cover this Issue's workspace.
	restricted := catalog.Grant{Scopes: []catalog.Scope{{ServerID: "atlas", WorkspaceID: "other"}}}
	if _, err := service.Readiness(ctx, tc01IssueRequest, restricted); !errors.Is(err, rules.ErrUnauthorized) {
		t.Fatalf("readiness with an out-of-scope grant err = %v, want ErrUnauthorized", err)
	}
	if fixture.envs.acquires != 0 || fixture.sessions.records != 0 {
		t.Fatalf("refused readiness touched the sink: acquire=%d sessions=%d",
			fixture.envs.acquires, fixture.sessions.records)
	}

	// Capacity changes between the check and the dispatch.
	fixture.envs.views[0].FreeSlots = 0
	_, err = service.Bind(ctx, rules.Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
		AttemptID: "tc01-attempt",
	})
	if !errors.Is(err, rules.ErrEnvironmentSaturated) {
		t.Fatalf("Bind after the check filled err = %v, want ErrEnvironmentSaturated", err)
	}

	// The read still showed a free slot; the reservation loses the race. This
	// is the concurrent dispatch the readiness answer cannot pre-empt.
	fixture.envs.views[0].FreeSlots = 1
	fixture.envs.acquireErr = environment.ErrFull
	binding, err := service.Bind(ctx, rules.Request{
		ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", IssueID: "issue-1",
		AttemptID: "tc01-attempt-race",
	})
	if !errors.Is(err, rules.ErrEnvironmentSaturated) {
		t.Fatalf("Bind after losing the reservation err = %v, want ErrEnvironmentSaturated", err)
	}
	if binding.Resolution.Outcome != rules.OutcomeTemporarilySaturated {
		t.Fatalf("failed dispatch outcome = %q, want temporarily_saturated", binding.Resolution.Outcome)
	}
	if fixture.envs.acquires != 1 {
		t.Fatalf("dispatch attempted %d reservations, want exactly 1", fixture.envs.acquires)
	}
}

// TestReadinessPreviewHit__IsNotReadiness keeps the readiness verdict and the
// preview resolution apart: an unverified configuration Secret still lets the
// preview name an environment (OutcomeReady) while readiness reports unknown,
// and neither call reserves a slot.
func TestReadinessPreviewHit__IsNotReadiness(t *testing.T) {
	ctx := context.Background()
	fixture := tc01NewFixture()
	tc01ConfigUnverified(fixture)
	service := fixture.service(t)
	tc01Publish(t, service, tc01CombinedRule())

	report, err := service.Readiness(ctx, tc01IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Readiness: %v", err)
	}
	if report.Outcome != rules.OutcomeUnknown {
		t.Fatalf("readiness outcome = %q, want unknown", report.Outcome)
	}
	if got := tc01Check(t, report, "config").Status; got != rules.OutcomeUnknown {
		t.Fatalf("config check = %q, want unknown", got)
	}
	if got := tc01Check(t, report, "environment").Status; got != rules.OutcomeReady {
		t.Fatalf("environment check = %q, want ready (preview still hits)", got)
	}
	if got := tc01Check(t, report, "rules").Status; got != rules.OutcomeReady {
		t.Fatalf("rules check = %q, want ready (the rule still matches)", got)
	}
	if report.Primary == nil || report.Primary.Code != "config_unverified" {
		t.Fatalf("primary = %+v, want config_unverified", report.Primary)
	}

	preview, err := service.Preview(ctx, tc01IssueRequest, catalog.Grant{})
	if err != nil {
		t.Fatalf("Preview: %v", err)
	}
	if preview.Outcome != rules.OutcomeReady || preview.Environment == nil ||
		preview.Environment.ID != "build-a" || preview.RuleID != "tc01-combined" {
		t.Fatalf("preview = %+v, want ready on tc01-combined/build-a", preview)
	}
	if fixture.envs.acquires != 0 || fixture.sessions.records != 0 {
		t.Fatalf("preview touched the sink: acquire=%d sessions=%d",
			fixture.envs.acquires, fixture.sessions.records)
	}
}
