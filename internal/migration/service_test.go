package migration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

const testCarrier = "ghcr.io/tsic404/rsbx@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

type fakeClaims struct {
	mu      sync.Mutex
	paused  bool
	reason  string
	pauses  int
	resumes int
	order   []string
}

func (f *fakeClaims) PauseClaims(reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paused = true
	f.reason = reason
	f.pauses++
	f.order = append(f.order, "pause")
}

func (f *fakeClaims) ResumeClaims() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paused = false
	f.reason = ""
	f.resumes++
	f.order = append(f.order, "resume")
}

func (f *fakeClaims) ClaimsPaused() (bool, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.paused, f.reason
}

func (f *fakeClaims) wasPausedAtRead() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.paused
}

type fakeInflight struct {
	mu     sync.Mutex
	values []int
	index  int
}

func (f *fakeInflight) next() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.values) == 0 {
		return 0
	}
	if f.index < len(f.values) {
		value := f.values[f.index]
		f.index++
		return value
	}
	return f.values[len(f.values)-1]
}

type fakeEnvironments struct {
	facts []EnvFact
}

func (f fakeEnvironments) Get(_ context.Context, id string) (EnvFact, bool, error) {
	for _, fact := range f.facts {
		if fact.ID == id {
			return fact, true, nil
		}
	}
	return EnvFact{}, false, nil
}

func (f fakeEnvironments) List(context.Context) ([]EnvFact, error) {
	return append([]EnvFact(nil), f.facts...), nil
}

type fakeCLIs struct {
	facts    map[string]CLIFact
	verified map[string]string
}

func (f fakeCLIs) Get(_ context.Context, cliID string) (CLIFact, bool, error) {
	fact, ok := f.facts[cliID]
	return fact, ok, nil
}

func (f fakeCLIs) List(context.Context) ([]CLIFact, error) {
	out := make([]CLIFact, 0, len(f.facts))
	for _, fact := range f.facts {
		out = append(out, fact)
	}
	return out, nil
}

func (f fakeCLIs) Verified(_ context.Context, cliID, version, platform string) (string, bool, error) {
	digest, ok := f.verified[cliID+"@"+version+"/"+platform]
	return digest, ok, nil
}

type fakeSecrets struct {
	facts []SecretSelection
}

func (f fakeSecrets) Current(_ context.Context, serverID, workspaceID, backend, profile string) (SecretFact, bool, error) {
	for _, fact := range f.facts {
		if fact.ServerID == serverID && fact.WorkspaceID == workspaceID &&
			fact.Backend == backend && fact.Profile == profile {
			return SecretFact{Revision: fact.Revision, SecretRef: fact.SecretRef}, true, nil
		}
	}
	return SecretFact{}, false, nil
}

func (f fakeSecrets) List(context.Context) ([]SecretSelection, error) {
	return append([]SecretSelection(nil), f.facts...), nil
}

type fakeCapabilities struct {
	trusted map[string]bool
}

func (f fakeCapabilities) Trusted(_ context.Context, adapter string) (bool, string, error) {
	trusted, ok := f.trusted[adapter]
	if !ok {
		return false, "no adapter with this name is registered", nil
	}
	if !trusted {
		return false, "the adapter probe failed", nil
	}
	return true, "", nil
}

type fakeRegistration struct {
	facts        map[string]RegistrationFact
	claims       *fakeClaims
	mu           sync.Mutex
	pausedAtRead []bool
}

func (f *fakeRegistration) Registration(_ context.Context, sourceID string) (RegistrationFact, error) {
	f.mu.Lock()
	if f.claims != nil {
		f.pausedAtRead = append(f.pausedAtRead, f.claims.wasPausedAtRead())
	}
	f.mu.Unlock()
	fact, ok := f.facts[sourceID]
	if !ok {
		return RegistrationFact{Detail: "the source is not registered"}, nil
	}
	return fact, nil
}

func validInventory() Inventory {
	return Inventory{
		Note:     "existing deployment",
		ServerID: "atlas",
		Items: []Item{
			{Class: ClassCarrier, Image: testCarrier},
			{Class: ClassEnvironment, EnvironmentID: "build-a"},
			{Class: ClassCLI, CLIID: "multica", Version: "0.13.0", Platform: "linux/amd64"},
			{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", SecretRef: "omp-config"},
		},
	}
}

type testSurface struct {
	claims       *fakeClaims
	inflight     *fakeInflight
	environments fakeEnvironments
	clis         fakeCLIs
	secrets      fakeSecrets
	capabilities fakeCapabilities
	registration *fakeRegistration
	store        *MemoryStore
	service      *Service
}

func newTestSurface(t *testing.T) *testSurface {
	t.Helper()
	surface := &testSurface{
		claims:   &fakeClaims{},
		inflight: &fakeInflight{values: []int{0}},
		environments: fakeEnvironments{facts: []EnvFact{
			{ID: "build-a", Phase: "active", Registered: true, Verified: true},
		}},
		clis: fakeCLIs{
			facts: map[string]CLIFact{
				"multica": {
					CLIID: "multica", ServerID: "atlas", Kind: "multica",
					CurrentVersion: "0.13.0", Platforms: []string{"linux/amd64"},
					Versions: []string{"0.13.0"},
				},
			},
			verified: map[string]string{"multica@0.13.0/linux/amd64": "digest"},
		},
		secrets: fakeSecrets{facts: []SecretSelection{
			{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", SecretRef: "omp-config", Revision: 1},
			{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", Profile: "account-b", SecretRef: "omp-config-b", Revision: 1},
		}},
		capabilities: fakeCapabilities{trusted: map[string]bool{"omp": true}},
		store:        NewMemoryStore(),
	}
	surface.registration = &fakeRegistration{
		claims: surface.claims,
		facts: map[string]RegistrationFact{
			"atlas": {Synced: true, Generation: 7, Runtimes: 2, ManagedAgents: 3},
		},
	}
	service, err := New(Config{
		Store:        surface.store,
		Carrier:      testCarrier,
		Environments: surface.environments,
		CLIs:         surface.clis,
		Secrets:      surface.secrets,
		Capabilities: surface.capabilities,
		Registration: surface.registration,
		Claims:       surface.claims,
		Inflight:     surface.inflight.next,
		Clock:        func() time.Time { return time.Unix(1_700_000_000, 0) },
		Logger:       testLogger(),
		DrainTimeout: 100 * time.Millisecond,
		DrainPoll:    time.Millisecond,
		DrainQuiet:   5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	surface.service = service
	return surface
}

func TestImportDraft__ClassifiesCarrierEnvironmentCLIAndSecret(t *testing.T) {
	surface := newTestSurface(t)
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	if record.Status != StatusDraft || len(record.Unmapped) != 0 || len(record.Items) != 4 {
		t.Fatalf("record = %+v, want a four-item draft", record)
	}
	if record.Items[0].Target.Carrier != testCarrier {
		t.Errorf("carrier target = %+v", record.Items[0].Target)
	}
	if record.Items[1].Target.EnvironmentID != "build-a" {
		t.Errorf("environment target = %+v", record.Items[1].Target)
	}
	if record.Items[2].Target.CLIID != "multica" || record.Items[2].Target.Platform != "linux/amd64" {
		t.Errorf("cli target = %+v", record.Items[2].Target)
	}
	if record.Items[3].Target.Revision != 1 || record.Items[3].Target.SecretRef != "omp-config" {
		t.Errorf("secret target = %+v", record.Items[3].Target)
	}
}

func TestImportDraft__ReportsEveryUnmappedItemExplicitly(t *testing.T) {
	surface := newTestSurface(t)
	// The request is decoded from real JSON so every carried key reaches
	// classification: a cross-class or unknown key is the refusal under test.
	raw := `{"items":[
		{"class":"unknown-thing","name":"legacy"},
		{"class":"carrier","image":"ghcr.io/tsic404/foreman-job:latest"},
		{"class":"environment"},
		{"class":"environment","environment_id":"build-a","host":"build-a.example"},
		{"class":"secret","server_id":"atlas","workspace_id":"ws-core","backend":"omp","secret_ref":"omp-config","content":{"model":"x"}}
	]}`
	var inventory Inventory
	if err := json.Unmarshal([]byte(raw), &inventory); err != nil {
		t.Fatalf("decode inventory: %v", err)
	}
	record, err := surface.service.Import(t.Context(), inventory, "ops")
	if !errors.Is(err, ErrUnmapped) {
		t.Fatalf("Import error = %v, want ErrUnmapped", err)
	}
	if record.Status != StatusBlocked {
		t.Fatalf("status = %s, want blocked", record.Status)
	}
	if len(record.Unmapped) != 5 {
		t.Fatalf("unmapped = %+v, want five refusals", record.Unmapped)
	}
	reasons := make([]string, 0, len(record.Unmapped))
	for _, unmapped := range record.Unmapped {
		reasons = append(reasons, unmapped.Reason)
	}
	joined := strings.Join(reasons, "\n")
	for _, want := range []string{"unknown class", "digest-pinned", "missing environment_id", "unmapped field(s) for class environment: host", "content cannot be imported"} {
		if !strings.Contains(joined, want) {
			t.Errorf("unmapped reasons %q do not mention %q", joined, want)
		}
	}
}

func TestCutover__PausesDrainsVerifiesAndResumes(t *testing.T) {
	surface := newTestSurface(t)
	surface.inflight = &fakeInflight{values: []int{2, 2, 1, 0, 0, 0, 0, 0, 0, 0}}
	// Rebuild the inflight seam because the service captured the old reader.
	surface.service.cfg.Inflight = surface.inflight.next
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{})
	if err != nil {
		t.Fatalf("Cutover: %v", err)
	}
	if cut.Status != StatusCutover {
		t.Fatalf("status = %s, want cutover", cut.Status)
	}
	if !cut.Flights.Drained || cut.Flights.InflightAfterDrain != 0 {
		t.Fatalf("flights = %+v, want a drained switch", cut.Flights)
	}
	if cut.Active == nil || cut.Active.Generation != 1 || cut.Previous == nil {
		t.Fatalf("active = %+v previous = %+v", cut.Active, cut.Previous)
	}
	if paused, _ := surface.claims.ClaimsPaused(); paused {
		t.Fatal("claims stayed paused after a successful cutover")
	}
	if surface.claims.pauses != 1 || surface.claims.resumes != 1 {
		t.Fatalf("claim calls = pauses %d resumes %d", surface.claims.pauses, surface.claims.resumes)
	}
	if len(surface.registration.pausedAtRead) == 0 || !surface.registration.pausedAtRead[0] {
		t.Fatal("the registration verification ran before claims were paused")
	}
	seen := map[string]bool{}
	for _, verification := range cut.Verifications {
		if !verification.OK {
			t.Errorf("verification %+v failed", verification)
		}
		seen[verification.Check] = true
	}
	for _, check := range []string{"carrier", "environment", "cli", "secret", "capability", "registration", "claims", "instances"} {
		if !seen[check] {
			t.Errorf("missing verification %q", check)
		}
	}
	state, err := surface.store.LoadState(t.Context())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if state.Active == nil || state.Active.Generation != 1 || state.ClaimsPaused {
		t.Fatalf("state = %+v, want generation 1 and dispatch resumed", state)
	}
}

func TestCutoverDrainTimeout__KeepsDispatchPaused(t *testing.T) {
	surface := newTestSurface(t)
	surface.inflight = &fakeInflight{values: []int{1}}
	surface.service.cfg.Inflight = surface.inflight.next
	surface.service.cfg.DrainTimeout = 40 * time.Millisecond
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrDrainTimeout) {
		t.Fatalf("Cutover error = %v, want ErrDrainTimeout", err)
	}
	if cut.Status != StatusFailed || !cut.ClaimsPaused {
		t.Fatalf("record = status %s paused %t", cut.Status, cut.ClaimsPaused)
	}
	if paused, _ := surface.claims.ClaimsPaused(); !paused {
		t.Fatal("a failed cutover resumed dispatch")
	}
	if surface.claims.resumes != 0 {
		t.Fatalf("resumes = %d, want none", surface.claims.resumes)
	}
	state, err := surface.store.LoadState(t.Context())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if !state.ClaimsPaused {
		t.Fatal("the pause verdict was not persisted")
	}
	if state.Active == nil || state.Active.Generation != 0 {
		t.Fatalf("state active = %+v, want the checked pre-cutover generation", state.Active)
	}
}

func TestCutoverVerificationFailure__RollsBackAndKeepsDispatchPaused(t *testing.T) {
	surface := newTestSurface(t)
	surface.capabilities.trusted["omp"] = false
	surface.service.cfg.Capabilities = surface.capabilities
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrVerificationFailed) {
		t.Fatalf("Cutover error = %v, want ErrVerificationFailed", err)
	}
	if cut.Status != StatusFailed || !cut.ClaimsPaused {
		t.Fatalf("record = status %s paused %t", cut.Status, cut.ClaimsPaused)
	}
	if cut.Active != cut.Previous && cut.Active != nil {
		t.Fatalf("active = %+v, want the previous generation", cut.Active)
	}
	failed := false
	for _, verification := range cut.Verifications {
		if verification.Check == "capability" && !verification.OK &&
			strings.Contains(verification.Detail, "not trusted") {
			failed = true
		}
	}
	if !failed {
		t.Fatalf("verifications = %+v, want the capability refusal", cut.Verifications)
	}
	if pause, _ := surface.claims.ClaimsPaused(); !pause {
		t.Fatal("a failed verification resumed dispatch")
	}
}

func TestCutover__RefusesMoreThanOneLiveInstance(t *testing.T) {
	surface := newTestSurface(t)
	surface.service.cfg.Instances = func(context.Context) (int, error) { return 2, nil }
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrMultiInstance) {
		t.Fatalf("Cutover error = %v, want ErrMultiInstance", err)
	}
	if cut.Status != StatusDraft {
		t.Fatalf("status = %s, want draft", cut.Status)
	}
	if surface.claims.pauses != 0 {
		t.Fatalf("pauses = %d, want none before the instance verdict", surface.claims.pauses)
	}
}

func TestCutover__RefusesBlockedDraft(t *testing.T) {
	surface := newTestSurface(t)
	inventory := validInventory()
	inventory.Items = append(inventory.Items, Item{Class: "unknown"})
	record, err := surface.service.Import(t.Context(), inventory, "ops")
	if !errors.Is(err, ErrUnmapped) {
		t.Fatalf("Import error = %v, want ErrUnmapped", err)
	}
	if _, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Cutover error = %v, want ErrNotReady", err)
	}
	if surface.claims.pauses != 0 {
		t.Fatalf("pauses = %d, want none", surface.claims.pauses)
	}
}

func TestRollback__RestoresPreviousGenerationWithoutReplay(t *testing.T) {
	surface := newTestSurface(t)
	first, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import first: %v", err)
	}
	if _, err := surface.service.Cutover(t.Context(), first.ID, "ops", CutoverOptions{}); err != nil {
		t.Fatalf("Cutover first: %v", err)
	}
	// The second draft moves to the account-b configuration, so the first
	// reference becomes idle and the rollback proves it was reported instead
	// of revoked by surprise.
	secondInventory := validInventory()
	secondInventory.Items[3] = Item{
		Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core",
		Backend: "omp", Profile: "account-b", SecretRef: "omp-config-b",
	}
	second, err := surface.service.Import(t.Context(), secondInventory, "ops")
	if err != nil {
		t.Fatalf("Import second: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), second.ID, "ops", CutoverOptions{})
	if err != nil {
		t.Fatalf("Cutover second: %v", err)
	}
	if cut.Active.Generation != 2 {
		t.Fatalf("second generation = %d, want 2", cut.Active.Generation)
	}
	if len(cut.Idle) != 1 || cut.Idle[0].SecretRef != "omp-config" {
		t.Fatalf("idle secrets = %+v, want the dropped reference", cut.Idle)
	}
	rolled, err := surface.service.Rollback(t.Context(), second.ID, "ops")
	if err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if rolled.Status != StatusRolledBack || !rolled.ClaimsPaused {
		t.Fatalf("rollback record = status %s paused %t", rolled.Status, rolled.ClaimsPaused)
	}
	if rolled.Active == nil || rolled.Active.Generation != 1 {
		t.Fatalf("rolled back active = %+v, want generation 1", rolled.Active)
	}
	if paused, _ := surface.claims.ClaimsPaused(); !paused {
		t.Fatal("rollback did not pause dispatch")
	}
	state, err := surface.store.LoadState(t.Context())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if state.Generation != 1 || state.Active == nil || !state.ClaimsPaused {
		t.Fatalf("state = %+v, want generation 1 and paused", state)
	}
}

func TestRestore__StopsDispatchAndFailsAnInterruptedCutover(t *testing.T) {
	surface := newTestSurface(t)
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	// Simulate a process exit after the pause but before the verdict.
	record.Status = StatusCutoverRunning
	record.ClaimsPaused = true
	record.PauseReason = "cutover " + record.ID
	if err := surface.store.PutRecord(t.Context(), record); err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	if err := surface.store.PutState(t.Context(), State{
		ClaimsPaused: true, PauseReason: "cutover " + record.ID,
	}); err != nil {
		t.Fatalf("PutState: %v", err)
	}

	restartClaims := &fakeClaims{}
	restarted, err := New(Config{
		Store: surface.store, Carrier: testCarrier,
		Environments: surface.environments, CLIs: surface.clis, Secrets: surface.secrets,
		Capabilities: surface.capabilities, Registration: surface.registration,
		Claims: restartClaims, Inflight: surface.inflight.next,
		Clock: func() time.Time { return time.Unix(1_700_000_100, 0) }, Logger: testLogger(),
		DrainTimeout: time.Second, DrainPoll: time.Millisecond, DrainQuiet: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New restarted: %v", err)
	}
	if err := restarted.Restore(t.Context()); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if paused, _ := restartClaims.ClaimsPaused(); !paused {
		t.Fatal("Restore did not reopen the pause verdict")
	}
	restored, ok, err := restarted.Get(t.Context(), record.ID)
	if err != nil || !ok {
		t.Fatalf("Get: %v %t", err, ok)
	}
	if restored.Status != StatusFailed || !restored.ClaimsPaused {
		t.Fatalf("restored record = status %s paused %t", restored.Status, restored.ClaimsPaused)
	}
}

func TestResume__NeedsAReasonAndClearsThePause(t *testing.T) {
	surface := newTestSurface(t)
	surface.cfgPause(t)
	if _, err := surface.service.Resume(t.Context(), "ops", " "); !errors.Is(err, ErrReasonRequired) {
		t.Fatalf("Resume without a reason = %v, want ErrReasonRequired", err)
	}
	view, err := surface.service.Resume(t.Context(), "ops", "rollback checked")
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if view.Paused {
		t.Fatalf("claims view = %+v, want resumed", view)
	}
}

func (s *testSurface) cfgPause(t *testing.T) {
	t.Helper()
	if err := s.store.PutState(t.Context(), State{ClaimsPaused: true, PauseReason: "rollback x"}); err != nil {
		t.Fatalf("PutState: %v", err)
	}
	s.claims.PauseClaims("rollback x")
}

func TestCutoverVerification__RefusesADrainingEnvironment(t *testing.T) {
	surface := newTestSurface(t)
	surface.environments.facts = []EnvFact{{ID: "build-a", Phase: "draining", Registered: true, Verified: true}}
	surface.service.cfg.Environments = surface.environments
	record, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	cut, err := surface.service.Cutover(t.Context(), record.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrVerificationFailed) {
		t.Fatalf("Cutover error = %v, want ErrVerificationFailed", err)
	}
	found := false
	for _, verification := range cut.Verifications {
		if verification.Check == "environment" && !verification.OK && strings.Contains(verification.Detail, "draining") {
			found = true
		}
	}
	if !found {
		t.Fatalf("verifications = %+v, want the draining refusal", cut.Verifications)
	}
}

type gateInflight struct {
	mu      sync.Mutex
	value   int
	reached chan struct{}
	once    sync.Once
}

func (g *gateInflight) next() int {
	g.mu.Lock()
	value := g.value
	g.mu.Unlock()
	if value > 0 {
		g.once.Do(func() { close(g.reached) })
	}
	return value
}

func (g *gateInflight) set(value int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.value = value
}

// TestCutover__RefusesASecondDraftWhileOneRuns pins the deployment-level
// in-flight marker: the first cutover owns the pause and the generation
// arithmetic for its whole duration, so a second draft is refused instead of
// resuming claims or overwriting the active generation.
func TestCutover__RefusesASecondDraftWhileOneRuns(t *testing.T) {
	surface := newTestSurface(t)
	gate := &gateInflight{value: 1, reached: make(chan struct{})}
	surface.service.cfg.Inflight = gate.next
	surface.service.cfg.DrainTimeout = 10 * time.Second
	surface.service.cfg.DrainPoll = 2 * time.Millisecond
	surface.service.cfg.DrainQuiet = time.Millisecond
	first, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import first: %v", err)
	}
	second, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import second: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := surface.service.Cutover(context.Background(), first.ID, "ops", CutoverOptions{})
		done <- err
	}()
	select {
	case <-gate.reached:
	case <-time.After(2 * time.Second):
		t.Fatal("the first cutover never paused and started draining")
	}

	refused, err := surface.service.Cutover(context.Background(), second.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrCutoverRunning) {
		t.Fatalf("second Cutover error = %v, want ErrCutoverRunning", err)
	}
	if refused.Status != StatusDraft {
		t.Fatalf("second draft status = %s, want draft", refused.Status)
	}
	if surface.claims.pauses != 1 {
		t.Fatalf("claim pauses = %d, want only the first cutover's", surface.claims.pauses)
	}

	gate.set(0)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("first Cutover: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first cutover did not finish")
	}
	state, err := surface.store.LoadState(t.Context())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if state.Generation != 1 || state.Active == nil || state.Active.RecordID != first.ID {
		t.Fatalf("state = %+v, want the first draft's generation 1", state)
	}
	stillDraft, ok, err := surface.service.Get(t.Context(), second.ID)
	if err != nil || !ok {
		t.Fatalf("Get second: %v %t", err, ok)
	}
	if stillDraft.Status != StatusDraft {
		t.Fatalf("second draft status = %s after the first finished", stillDraft.Status)
	}
}

// TestRollback__RefusesAnOlderGeneration pins the active-generation check: a
// draft that cut over earlier stays StatusCutover, but rolling it back after a
// newer draft became active must not silently move the deployment backwards.
func TestRollback__RefusesAnOlderGeneration(t *testing.T) {
	surface := newTestSurface(t)
	first, err := surface.service.Import(t.Context(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import first: %v", err)
	}
	if _, err := surface.service.Cutover(t.Context(), first.ID, "ops", CutoverOptions{}); err != nil {
		t.Fatalf("Cutover first: %v", err)
	}
	secondInventory := validInventory()
	secondInventory.Items[3] = Item{
		Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core",
		Backend: "omp", Profile: "account-b", SecretRef: "omp-config-b",
	}
	second, err := surface.service.Import(t.Context(), secondInventory, "ops")
	if err != nil {
		t.Fatalf("Import second: %v", err)
	}
	if _, err := surface.service.Cutover(t.Context(), second.ID, "ops", CutoverOptions{}); err != nil {
		t.Fatalf("Cutover second: %v", err)
	}

	refused, err := surface.service.Rollback(t.Context(), first.ID, "ops")
	if !errors.Is(err, ErrNotActive) {
		t.Fatalf("Rollback of the older draft = %v, want ErrNotActive", err)
	}
	if refused.Status != StatusCutover {
		t.Fatalf("older draft status = %s, want untouched cutover", refused.Status)
	}
	state, err := surface.store.LoadState(t.Context())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if state.Generation != 2 || state.Active == nil || state.Active.RecordID != second.ID {
		t.Fatalf("state = %+v, want the second draft's generation 2", state)
	}
	if state.ClaimsPaused {
		t.Fatal("the refused rollback paused dispatch")
	}

	rolled, err := surface.service.Rollback(t.Context(), second.ID, "ops")
	if err != nil {
		t.Fatalf("Rollback active draft: %v", err)
	}
	if rolled.Active == nil || rolled.Active.Generation != 1 {
		t.Fatalf("rolled back generation = %+v, want 1", rolled.Active)
	}
}
