package rules

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/environment"
)

// TestFileStorePersistsTheDocumentAcrossARestart keeps published rules a
// restart fact: the document reloads and a missing file starts empty.
func TestFileStore__PersistsTheDocumentAcrossARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "rules.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	empty, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if empty.Revision != 0 || len(empty.Published) != 0 {
		t.Fatalf("new store = %+v, want an empty document", empty)
	}

	snapshot := Snapshot{
		Revision:  1,
		Published: []Rule{{ID: "a5", EnvironmentID: "build-a", Enabled: true}},
		Draft:     []Rule{{ID: "a6", EnvironmentID: "build-b", Enabled: true}},
		History:   []Revision{{Revision: 1, Actor: "ops"}},
	}
	if err := store.Save(context.Background(), snapshot); err != nil {
		t.Fatalf("Save: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var decoded Snapshot
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode document: %v", err)
	}
	if decoded.Revision != 1 || len(decoded.Published) != 1 || decoded.Published[0].ID != "a5" {
		t.Fatalf("document = %+v", decoded)
	}

	reopened, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	loaded, err := reopened.Load(context.Background())
	if err != nil {
		t.Fatalf("Load reopened: %v", err)
	}
	if loaded.Revision != 1 || len(loaded.Draft) != 1 || loaded.Draft[0].ID != "a6" || loaded.History[0].Actor != "ops" {
		t.Fatalf("reopened document = %+v", loaded)
	}
}

// TestFileStoreRefusesUnreadableOrUnwritableDocuments keeps a corrupt document
// a startup error and a failed write an error, never a silent empty set.
func TestFileStore__RefusesUnreadableOrUnwritableDocuments(t *testing.T) {
	if _, err := NewFileStore(t.TempDir()); err == nil {
		t.Fatal("NewFileStore accepted a directory as its document")
	}
	malformed := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(malformed, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := NewFileStore(malformed); err == nil {
		t.Fatal("NewFileStore accepted a malformed document")
	}

	blocked := filepath.Join(t.TempDir(), "registry")
	if err := os.WriteFile(blocked, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	store, err := NewFileStore(filepath.Join(blocked, "rules.json"))
	if err == nil {
		if err := store.Save(context.Background(), Snapshot{Revision: 1}); err == nil {
			t.Fatal("Save answered success under a file-shaped parent")
		}
	}

	target := filepath.Join(t.TempDir(), "rules.json")
	targetStore, err := NewFileStore(target)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := targetStore.Save(context.Background(), Snapshot{Revision: 1}); err == nil {
		t.Fatal("Save answered success when the rename could not replace a directory")
	}
}

// TestRollbackPublishesAHistoricalSetAsANewRevision proves the rollback is a
// new revision that reuses the old content and records its source.
func TestRollback__PublishesAHistoricalSetAsANewRevision(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	service := newTestService(t, envs, testDirectory())
	ctx := context.Background()
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)
	second := Rule{ID: "a6", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true}
	draftAndPublish(t, service, []Rule{second}, 1)

	revision, err := service.Rollback(ctx, 1, 2, catalog.Grant{}, "ops-credential")
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if revision.Revision != 3 || revision.RolledBackFrom != 1 {
		t.Fatalf("rollback revision = %+v, want revision 3 from 1", revision)
	}
	if len(revision.Rules) != 1 || revision.Rules[0].ID != "a5" {
		t.Fatalf("rollback rules = %+v, want the first revision", revision.Rules)
	}
	state, err := service.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if state.Revision != 3 || len(state.Published) != 1 || state.Published[0].ID != "a5" {
		t.Fatalf("state after rollback = %+v", state)
	}
	if len(state.Draft) != 1 || state.Draft[0].ID != "a5" || state.DraftBaseRevision != 3 {
		t.Fatalf("draft after rollback = %+v", state.Draft)
	}
	if len(state.History) != 3 || state.History[0].Revision != 3 {
		t.Fatalf("history = %+v, want the new revision first", state.History)
	}
}

// TestRollbackRefusesUnknownStaleAndNowInvalidRevisions keeps a rollback from
// bypassing the checks a publish performs.
func TestRollback__RefusesUnknownStaleAndNowInvalidRevisions(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	service := newTestService(t, envs, testDirectory())
	ctx := context.Background()
	draftAndPublish(t, service, []Rule{combinedRule()}, 0)

	if _, err := service.Rollback(ctx, 99, 1, catalog.Grant{}, "ops"); !errors.Is(err, ErrRevisionNotFound) {
		t.Fatalf("unknown revision err = %v, want ErrRevisionNotFound", err)
	}
	if _, err := service.Rollback(ctx, 1, 0, catalog.Grant{}, "ops"); !errors.Is(err, ErrRevisionConflict) {
		t.Fatalf("stale base err = %v, want ErrRevisionConflict", err)
	}

	// The historical environment has since been retired: restoring it would
	// publish a dangling reference.
	envs.views = nil
	_, err := service.Rollback(ctx, 1, 1, catalog.Grant{}, "ops")
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("retired environment err = %v, want a validation refusal", err)
	}
	if validation.Findings[0].Code != "dangling_environment" {
		t.Fatalf("findings = %+v, want dangling_environment", validation.Findings)
	}
	state, err := service.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	if state.Revision != 1 {
		t.Fatalf("a refused rollback moved the revision to %d", state.Revision)
	}
}

// TestDraftRefusesTooManyRules bounds one publication.
func TestDraft__RefusesTooManyRules(t *testing.T) {
	service := newTestService(t, newFakeEnvironments(envView("build-a", 1)), testDirectory())
	rules := make([]Rule, MaxRules+1)
	for i := range rules {
		rules[i] = Rule{ID: "r", Enabled: true}
	}
	_, err := service.Draft(context.Background(), 0, rules, catalog.Grant{}, "ops")
	var validation *ValidationError
	if !errors.As(err, &validation) || validation.Findings[0].Code != "too_many_rules" {
		t.Fatalf("Draft err = %v, want a too_many_rules refusal", err)
	}
}

// toggleStore is a Store whose read or write can be made to fail after the
// service was built.
type toggleStore struct {
	snap     Snapshot
	failLoad bool
	failSave bool
}

func (s *toggleStore) Load(context.Context) (Snapshot, error) {
	if s.failLoad {
		return Snapshot{}, errors.New("store unreadable")
	}
	return s.snap, nil
}

func (s *toggleStore) Save(_ context.Context, snapshot Snapshot) error {
	if s.failSave {
		return errors.New("store unwritable")
	}
	s.snap = snapshot
	return nil
}

// TestServiceReportsStoreFailures keeps a broken store an error rather than an
// empty rule set.
func TestService__ReportsStoreFailures(t *testing.T) {
	ctx := context.Background()
	store := &toggleStore{}
	service := newTestServiceWithConfig(t, Config{
		Store:        store,
		Environments: newFakeEnvironments(envView("build-a", 1)),
		Catalog:      &fakeCatalog{view: testDirectory()},
	})
	if _, err := New(Config{
		Store:        &toggleStore{failLoad: true},
		Environments: newFakeEnvironments(),
		Catalog:      &fakeCatalog{view: testDirectory()},
	}); err == nil {
		t.Fatal("New accepted an unreadable store")
	}

	store.failLoad = true
	if _, err := service.State(ctx); err == nil {
		t.Fatal("State answered success for an unreadable store")
	}
	if _, err := service.Draft(ctx, 0, []Rule{combinedRule()}, catalog.Grant{}, "ops"); err == nil {
		t.Fatal("Draft answered success for an unreadable store")
	}
	if _, err := service.Publish(ctx, 0, catalog.Grant{}, "ops"); err == nil {
		t.Fatal("Publish answered success for an unreadable store")
	}
	if _, err := service.Rollback(ctx, 1, 0, catalog.Grant{}, "ops"); err == nil {
		t.Fatal("Rollback answered success for an unreadable store")
	}

	store.failLoad = false
	store.failSave = true
	if _, err := service.Draft(ctx, 0, []Rule{combinedRule()}, catalog.Grant{}, "ops"); err == nil {
		t.Fatal("Draft answered success for an unwritable store")
	}
	store.snap = Snapshot{Revision: 0, Draft: []Rule{combinedRule()}}
	if _, err := service.Publish(ctx, 0, catalog.Grant{}, "ops"); err == nil {
		t.Fatal("Publish answered success for an unwritable store")
	}
}

// TestNewRequiresTheEnvironmentAndCatalogSources pins the constructor's
// required seams.
func TestNew__RequiresTheEnvironmentAndCatalogSources(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New accepted a config without the environment registry")
	}
	if _, err := New(Config{Environments: newFakeEnvironments()}); err == nil {
		t.Fatal("New accepted a config without the catalog directory")
	}
}

// TestValidationFindings__CoverShapeAndReferences pins every refusal a draft can
// carry, with its remediation.
func TestValidationFindings__CoverShapeAndReferences(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	service := newTestService(t, envs, testDirectory())
	tooMany := make([]string, MaxCapabilities+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("cap-%d", i)
	}
	rules := []Rule{
		{ID: "bad id!", Enabled: true},
		{ID: "workspace-only", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true},
		{ID: "condition-only", AgentID: "dev", EnvironmentID: "build-a", Enabled: true},
		{ID: "too-many", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", RequiredCapabilities: tooMany, Enabled: true},
		{ID: "duplicate", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true},
		{ID: "duplicate", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true},
		{ID: "dangling", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-gone", Enabled: true},
		{ID: "domain", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", TrustDomain: "other", Enabled: true},
		{ID: "gap", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", RequiredCapabilities: []string{"nix"}, Enabled: true},
	}
	state, err := service.Draft(context.Background(), 0, rules, catalog.Grant{}, "ops")
	if err != nil {
		t.Fatalf("Draft: %v", err)
	}
	codes := map[string]bool{}
	for _, finding := range state.Findings {
		codes[finding.Code] = true
		if finding.Remediation.Label == "" || finding.Remediation.Path == "" {
			t.Fatalf("finding %+v carries no remediation", finding)
		}
	}
	for _, code := range []string{
		"invalid_rule_id", "workspace_without_server", "condition_without_workspace",
		"too_many_capabilities", "duplicate_rule_id", "dangling_environment",
		"environment_domain_mismatch", "environment_capability_gap",
	} {
		if !codes[code] {
			t.Fatalf("findings %+v are missing %s", codes, code)
		}
	}
}

// TestReferenceFindings__CheckTheSyncedDirectory keeps an Agent or Project rule
// from naming a row the current generation does not hold.
func TestReferenceFindings__CheckTheSyncedDirectory(t *testing.T) {
	envs := newFakeEnvironments(envView("build-a", 1))
	service := newTestService(t, envs, testDirectory())
	state, err := service.Draft(context.Background(), 0, []Rule{
		{ID: "known-agent", ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-a", Enabled: true},
		{ID: "unknown-agent", ServerID: "atlas", WorkspaceID: "core", AgentID: "ghost", EnvironmentID: "build-a", Enabled: true},
		{ID: "unknown-project", ServerID: "atlas", WorkspaceID: "core", ProjectID: "ghost", EnvironmentID: "build-a", Enabled: true},
	}, catalog.Grant{}, "ops")
	if err != nil {
		t.Fatalf("Draft: %v", err)
	}
	codes := map[string]string{}
	for _, finding := range state.Findings {
		codes[finding.RuleID] = finding.Code
	}
	if codes["known-agent"] != "" {
		t.Fatalf("the known agent produced finding %q", codes["known-agent"])
	}
	if codes["unknown-agent"] != "dangling_agent" || codes["unknown-project"] != "dangling_project" {
		t.Fatalf("findings = %+v, want dangling_agent and dangling_project", codes)
	}

	// Without a synced generation neither reference can be verified.
	unsynced := testDirectory()
	unsynced.SyncedAt = ""
	unsyncedService := newTestServiceWithConfig(t, Config{
		Environments: envs,
		Catalog:      &fakeCatalog{view: unsynced},
	})
	state, err = unsyncedService.Draft(context.Background(), 0, []Rule{
		{ID: "agent", ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-a", Enabled: true},
	}, catalog.Grant{}, "ops")
	if err != nil {
		t.Fatalf("Draft: %v", err)
	}
	if len(state.Findings) != 1 || state.Findings[0].Code != "reference_unknown" {
		t.Fatalf("unsynced findings = %+v, want reference_unknown", state.Findings)
	}
}

// TestSyncReferences__MovesTheEnvironmentIndex keeps the retirement index in
// step with the draft: an environment no longer named loses its rule.
func TestSyncReferences__MovesTheEnvironmentIndex(t *testing.T) {
	references := environment.NewMemoryRuleReferences()
	envs := newFakeEnvironments(envView("build-a", 1), envView("build-b", 1))
	service := newTestServiceWithConfig(t, Config{
		Store:        NewMemoryStore(),
		Environments: envs,
		Catalog:      &fakeCatalog{view: testDirectory()},
		References:   references,
	})
	ctx := context.Background()
	draftAndPublish(t, service, []Rule{{
		ID: "a5", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-a", Enabled: true,
	}}, 0)
	first, err := references.ReferencingRules(ctx, environment.ID("build-a"))
	if err != nil || len(first) != 1 || first[0] != "a5" {
		t.Fatalf("build-a references = %v, %v", first, err)
	}

	if _, err := service.Draft(ctx, 1, []Rule{{
		ID: "a5", ServerID: "atlas", WorkspaceID: "core", EnvironmentID: "build-b", Enabled: true,
	}}, catalog.Grant{}, "ops"); err != nil {
		t.Fatalf("Draft: %v", err)
	}
	if _, err := service.Publish(ctx, 1, catalog.Grant{}, "ops"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	first, err = references.ReferencingRules(ctx, environment.ID("build-a"))
	if err != nil || len(first) != 0 {
		t.Fatalf("build-a references after the move = %v, %v", first, err)
	}
	second, err := references.ReferencingRules(ctx, environment.ID("build-b"))
	if err != nil || len(second) != 1 || second[0] != "a5" {
		t.Fatalf("build-b references = %v, %v", second, err)
	}
}

// TestLevels__MatchesAndNormalization pins the vocabulary the resolver and the
// console share.
func TestLevels__MatchesAndNormalization(t *testing.T) {
	levels := []struct {
		rule  Rule
		level Level
		name  string
	}{
		{Rule{}, LevelGlobal, "global"},
		{Rule{ServerID: "atlas"}, LevelServer, "server"},
		{Rule{ServerID: "atlas", WorkspaceID: "core"}, LevelWorkspace, "workspace"},
		{Rule{ServerID: "atlas", WorkspaceID: "core", AgentID: "dev"}, LevelSingleDim, "single-dimension"},
		{Rule{ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", ProjectID: "mobile"}, LevelCombined, "combined"},
		{Rule{ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile"}, LevelSingleDim, "single-dimension"},
	}
	for _, tc := range levels {
		if got := tc.rule.Level(); got != tc.level {
			t.Fatalf("%+v level = %v, want %v", tc.rule, got, tc.level)
		}
		if got := tc.level.String(); got != tc.name {
			t.Fatalf("level %v name = %q, want %q", tc.level, got, tc.name)
		}
	}
	if got := Level(99).String(); got != "unknown" {
		t.Fatalf("unknown level name = %q", got)
	}

	rule := Rule{ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", ProjectID: "mobile"}
	if !rule.Matches("atlas", "core", "dev", "mobile") {
		t.Fatal("a rule did not match its own values")
	}
	for _, mismatch := range [][4]string{
		{"harbor", "core", "dev", "mobile"},
		{"atlas", "other", "dev", "mobile"},
		{"atlas", "core", "other", "mobile"},
		{"atlas", "core", "dev", "other"},
	} {
		if rule.Matches(mismatch[0], mismatch[1], mismatch[2], mismatch[3]) {
			t.Fatalf("rule matched %v", mismatch)
		}
	}
	if !(Rule{}).Matches("atlas", "core", "dev", "mobile") {
		t.Fatal("an empty rule did not match every value")
	}

	normalized := normalizeRules([]Rule{{
		ID: "a5", ServerID: "  atlas ", WorkspaceID: " core", EnvironmentID: " build-a ",
		RequiredCapabilities: []string{" zeta ", "alpha", "alpha", ""},
		PreferCapabilities:   []string{"beta", " beta "},
	}})
	if normalized[0].ServerID != "atlas" || normalized[0].WorkspaceID != "core" || normalized[0].EnvironmentID != "build-a" {
		t.Fatalf("normalized rule = %+v", normalized[0])
	}
	if got := normalized[0].RequiredCapabilities; len(got) != 2 || got[0] != "alpha" || got[1] != "zeta" {
		t.Fatalf("required capabilities = %v, want trimmed, deduplicated and sorted", got)
	}
	if got := normalized[0].PreferCapabilities; len(got) != 1 || got[0] != "beta" {
		t.Fatalf("prefer capabilities = %v", got)
	}
}

// TestConflictDetectionComparesEffectsAndScopes pins the same-level conflict
// rule and the dimension compatibility it depends on.
func TestConflictDetection__ComparesEffectsAndScopes(t *testing.T) {
	base := Rule{ServerID: "atlas", WorkspaceID: "core", AgentID: "dev", EnvironmentID: "build-b", Enabled: true}
	same := base
	if !compatible(base, same) {
		t.Fatal("a rule was not compatible with itself")
	}
	for _, other := range []Rule{
		{ServerID: "harbor", WorkspaceID: "core", AgentID: "dev"},
		{ServerID: "atlas", WorkspaceID: "other", AgentID: "dev"},
		{ServerID: "atlas", WorkspaceID: "core", AgentID: "other"},
	} {
		if compatible(base, other) {
			t.Fatalf("rule %+v is compatible with %+v across a differing dimension", base, other)
		}
	}
	withProject := base
	withProject.ProjectID = "mobile"
	otherProject := base
	otherProject.ProjectID = "web"
	if compatible(withProject, otherProject) {
		t.Fatalf("two project rules for different projects are compatible")
	}

	// Two project rules for the same project at one level are a conflict, and
	// no combined rule covers that pair.
	projectA := Rule{ID: "p1", ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile", EnvironmentID: "build-a", Enabled: true}
	projectB := Rule{ID: "p2", ServerID: "atlas", WorkspaceID: "core", ProjectID: "mobile", EnvironmentID: "build-b", Enabled: true}
	findings := conflictFindings([]Rule{projectA, projectB})
	if len(findings) != 1 || findings[0].Code != "rule_conflict" {
		t.Fatalf("findings = %+v, want one conflict", findings)
	}

	// Two different projects are not a conflict.
	other := projectB
	other.ProjectID = "web"
	if findings := conflictFindings([]Rule{projectA, other}); len(findings) != 0 {
		t.Fatalf("different projects produced %+v", findings)
	}

	// Disabled rules never conflict.
	disabled := projectB
	disabled.Enabled = false
	if findings := conflictFindings([]Rule{projectA, disabled}); len(findings) != 0 {
		t.Fatalf("a disabled rule produced %+v", findings)
	}
}

// TestValidationError__MessageAndStateViewSlices pins the error text and the
// non-nil collections the console decodes.
func TestValidationError__MessageAndStateViewSlices(t *testing.T) {
	if got := (&ValidationError{}).Error(); got != "the rule set is invalid" {
		t.Fatalf("empty validation error = %q", got)
	}
	if got := (&ValidationError{Findings: []Finding{{Message: "bad rule"}}}).Error(); got != "the rule set is invalid: bad rule" {
		t.Fatalf("validation error = %q", got)
	}
	view := stateView(Snapshot{}, nil)
	if view.Published == nil || view.Draft == nil || view.History == nil || view.Findings == nil {
		t.Fatalf("state view = %+v, want non-nil collections", view)
	}
	if cloneRules(nil) != nil {
		t.Fatal("cloneRules(nil) is not nil")
	}
	cloned := cloneRules([]Rule{{ID: "a", RequiredCapabilities: []string{"nix"}}})
	cloned[0].RequiredCapabilities[0] = "changed"
	if cloned[0].ID != "a" {
		t.Fatalf("cloned rule = %+v", cloned[0])
	}

	directory := testDirectory()
	if _, ok := findAgent(directory, "dev"); !ok {
		t.Fatal("findAgent missed a directory agent")
	}
	directory.Agents[0].Tombstoned = true
	if _, ok := findAgent(directory, "dev"); ok {
		t.Fatal("findAgent returned a tombstoned agent")
	}
	if !hasProject(directory, "mobile") || hasProject(directory, "ghost") {
		t.Fatal("hasProject did not follow the directory rows")
	}
	if missing := missingCapabilities([]string{"nix"}, []string{"nix", "gpu"}); len(missing) != 1 || missing[0] != "gpu" {
		t.Fatalf("missing capabilities = %v", missing)
	}
}
