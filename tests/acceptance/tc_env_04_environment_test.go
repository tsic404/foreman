// TC-ENV-04 环境验证、排空和退役守边界；归属 V2-AC15。
package acceptance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

var tcenv04Now = time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

// tcenv04Probe is a scriptable probe. Verification is the only remote call the
// environment package makes, so the probe records the calls and holds the
// modelled host tree that retirement must leave alone.
type tcenv04Probe struct {
	mu     sync.Mutex
	result environment.ProbeResult
	err    error
	calls  int
	remote map[string]string
}

func tcenv04NewProbe(tree string) *tcenv04Probe {
	return &tcenv04Probe{
		result: tcenv04Facts(tree),
		remote: map[string]string{"/srv/rsbx/" + tree + "/marker": "keep"},
	}
}

func tcenv04Facts(tree string) environment.ProbeResult {
	return environment.ProbeResult{
		TreeID:       tree,
		Identity:     "sha256:" + tree,
		Capabilities: []string{"nix"},
		Capacity:     8,
		Version:      "rsbxd-tcenv04",
	}
}

func (p *tcenv04Probe) answer(result environment.ProbeResult, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.result, p.err = result, err
}

func (p *tcenv04Probe) Inspect(context.Context, environment.Target) (environment.ProbeResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.result, p.err
}

func (p *tcenv04Probe) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func (p *tcenv04Probe) hostFiles() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]string, len(p.remote))
	for name, content := range p.remote {
		out[name] = content
	}
	return out
}

// tcenv04BrokenRefs models the rule index being unreadable: the evidence about
// a remaining reference is unknown, which is a blocker rather than a pass.
type tcenv04BrokenRefs struct{}

func (tcenv04BrokenRefs) ReferencingRules(context.Context, environment.ID) ([]string, error) {
	return nil, errors.New("rule reference index is unavailable")
}

func tcenv04Service(t *testing.T, probe environment.Probe, store environment.Store, domains []string, refs environment.RuleReferenceSource) *environment.Service {
	t.Helper()
	cfg := environment.Config{
		Probe:               probe,
		AllowedTrustDomains: domains,
		Clock:               func() time.Time { return tcenv04Now },
	}
	if store != nil {
		cfg.Store = store
	}
	if refs != nil {
		cfg.RuleReferences = refs
	}
	service, err := environment.New(cfg)
	if err != nil {
		t.Fatalf("environment.New: %v", err)
	}
	return service
}

func tcenv04Registration(id, endpoint, root string, concurrency int) environment.Registration {
	return environment.Registration{
		ID:             id,
		Endpoint:       endpoint,
		TLSRef:         "ref/" + id,
		StateRoot:      root,
		TrustDomain:    "build",
		AllowedSources: []string{"atlas"},
		Capabilities:   []string{"nix"},
		Concurrency:    concurrency,
	}
}

func tcenv04MustRegister(t *testing.T, service *environment.Service, id, endpoint, root string, concurrency int) environment.EnvironmentView {
	t.Helper()
	view, err := service.Register(t.Context(), tcenv04Registration(id, endpoint, root, concurrency), "ops")
	if err != nil {
		t.Fatalf("Register %s: %v", id, err)
	}
	return view
}

func tcenv04View(t *testing.T, service *environment.Service, id environment.ID) environment.EnvironmentView {
	t.Helper()
	view, err := service.Get(t.Context(), id, environment.Grant{DeploymentWide: true})
	if err != nil {
		t.Fatalf("Get %s: %v", id, err)
	}
	return view
}

func tcenv04RetirementReasons(t *testing.T, err error) string {
	t.Helper()
	var blocked *environment.BlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("retirement refusal = %v, want *environment.BlockedError", err)
	}
	return strings.Join(blocked.Reasons, "; ")
}

func tcenv04AssertOutOfPool(t *testing.T, service *environment.Service, id environment.ID) {
	t.Helper()
	ctx := t.Context()
	view := tcenv04View(t, service, id)
	if view.Registered || view.Verified || view.Schedulable {
		t.Fatalf("%s registered=%v verified=%v schedulable=%v, want it outside the pool", id, view.Registered, view.Verified, view.Schedulable)
	}
	if view.Phase != string(environment.PhasePending) {
		t.Fatalf("%s phase = %q, want pending", id, view.Phase)
	}
	if view.Verification.State != string(environment.VerificationFailed) {
		t.Fatalf("%s verification = %q, want failed", id, view.Verification.State)
	}
	if got := service.CountRegistered(ctx); got != 0 {
		t.Fatalf("CountRegistered = %d, want 0", got)
	}
	if got := service.Candidates(ctx, environment.CandidateFilter{}); len(got) != 0 {
		t.Fatalf("Candidates = %+v, want none", got)
	}
	if _, err := service.AcquireSlot(ctx, id, "tcenv04-check-slot"); !errors.Is(err, environment.ErrNotVerified) {
		t.Fatalf("AcquireSlot = %v, want ErrNotVerified", err)
	}
}

// A target that never verified is stored for repair but is not a scheduling
// candidate: unreachable, TLS-mismatched, identity-mismatched, duplicate-tree
// and residency-denied targets all stay out of the pool.
func TestUnverifiedEnvironmentTargets__NeverEnterThePool(t *testing.T) {
	ctx := t.Context()

	t.Run("unreachable target", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		probe.answer(environment.ProbeResult{}, errors.New("dial tcp 10.0.0.7:7443: connect: connection refused"))
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		view := tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if !strings.Contains(view.Verification.Error, "connection refused") {
			t.Fatalf("verification error = %q, want the transport failure", view.Verification.Error)
		}
		tcenv04AssertOutOfPool(t, service, "build-a")
	})

	t.Run("TLS mismatch target", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		probe.answer(environment.ProbeResult{}, errors.New("tls: certificate is valid for build-b.example.test, not build-a.example.test"))
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		view := tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if !strings.Contains(view.Verification.Error, "tls:") {
			t.Fatalf("verification error = %q, want the TLS failure", view.Verification.Error)
		}
		tcenv04AssertOutOfPool(t, service, "build-a")
	})

	t.Run("identity mismatch target", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		reg := tcenv04Registration("build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		reg.ExpectedIdentity = "sha256:expected"
		view, err := service.Register(ctx, reg, "ops")
		if err != nil {
			t.Fatalf("Register: %v", err)
		}
		if !strings.Contains(view.Verification.Error, "identity") {
			t.Fatalf("verification error = %q, want the identity refusal", view.Verification.Error)
		}
		tcenv04AssertOutOfPool(t, service, "build-a")
	})

	t.Run("unauthorized residency", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		reg := tcenv04Registration("build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		reg.TrustDomain = "lab"
		if _, err := service.Register(ctx, reg, "ops"); err == nil {
			t.Fatal("Register accepted a target outside the allowed residency domains")
		}
		if _, err := service.Get(ctx, "build-a", environment.Grant{DeploymentWide: true}); !errors.Is(err, environment.ErrNotFound) {
			t.Fatalf("a refused residency left a row behind: %v", err)
		}
		if probe.callCount() != 0 {
			t.Fatalf("probe calls = %d, want 0 for a residency refusal", probe.callCount())
		}
	})

	t.Run("duplicate tree", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		_, err := service.Register(ctx, tcenv04Registration("build-b", "build-b.example.test:7443", "/srv/rsbx/build-b", 2), "ops")
		if !errors.Is(err, environment.ErrTreeExists) {
			t.Fatalf("duplicate tree registration = %v, want ErrTreeExists", err)
		}
		if _, err := service.Get(ctx, "build-b", environment.Grant{DeploymentWide: true}); !errors.Is(err, environment.ErrNotFound) {
			t.Fatalf("the refused duplicate left a row behind: %v", err)
		}
		if got := service.Candidates(ctx, environment.CandidateFilter{}); len(got) != 1 || got[0].ID != "build-a" {
			t.Fatalf("Candidates = %+v, want only build-a", got)
		}
	})

	t.Run("failed reverification leaves the pool", func(t *testing.T) {
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if got := service.Candidates(ctx, environment.CandidateFilter{}); len(got) != 1 {
			t.Fatalf("Candidates before the failed attempt = %+v, want build-a", got)
		}

		probe.answer(environment.ProbeResult{}, errors.New("probe did not finish before the deadline"))
		view, err := service.Verify(ctx, "build-a", "ops")
		if err != nil {
			t.Fatalf("Verify: %v", err)
		}
		if view.Verified || view.Schedulable || view.Verification.State != string(environment.VerificationFailed) {
			t.Fatalf("failed reverification view = %+v, want verified=false schedulable=false failed", view)
		}
		if got := service.Candidates(ctx, environment.CandidateFilter{}); len(got) != 0 {
			t.Fatalf("Candidates after a failed attempt = %+v, want none", got)
		}
		if _, err := service.AcquireSlot(ctx, "build-a", "tcenv04-failed"); !errors.Is(err, environment.ErrNotVerified) {
			t.Fatalf("AcquireSlot = %v, want ErrNotVerified", err)
		}

		// Repairing the target and verifying again is the only way back in.
		probe.answer(tcenv04Facts("tree-1"), nil)
		view, err = service.Verify(ctx, "build-a", "ops")
		if err != nil {
			t.Fatalf("Verify after repair: %v", err)
		}
		if !view.Verified || !view.Schedulable {
			t.Fatalf("repaired view = %+v, want verified and schedulable", view)
		}
		if _, err := service.AcquireSlot(ctx, "build-a", "tcenv04-repaired"); err != nil {
			t.Fatalf("AcquireSlot after repair: %v", err)
		}
	})
}

// The readiness preview is read-only: it probes without writing the ledger,
// claiming a slot or downloading anything. A successful preview does not make
// a stale or draining environment ready.
func TestEnvironmentReadinessPreview__IsReadOnlyAndDoesNotImplyReadiness(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
	before := tcenv04View(t, service, "build-a")
	callsBefore := probe.callCount()
	hostBefore := probe.hostFiles()

	// The target now reports a different tree: Observe answers the fresh fact
	// without replacing the verified binding.
	probe.answer(tcenv04Facts("tree-observed"), nil)
	observed, err := service.Observe(ctx, "build-a", environment.Grant{DeploymentWide: true})
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if observed.TreeID != "tree-observed" {
		t.Fatalf("observed tree = %q, want the probe's current answer", observed.TreeID)
	}
	after := tcenv04View(t, service, "build-a")
	if after.Revision != before.Revision {
		t.Fatalf("Observe advanced revision %d -> %d, want the ledger untouched", before.Revision, after.Revision)
	}
	if after.Verification.State != string(environment.VerificationOK) || after.Verification.TreeID != "tree-1" {
		t.Fatalf("Observe rewrote verification: %+v, want the stored ok/tree-1", after.Verification)
	}
	if after.UsedSlots != 0 || after.ActiveSlots != 0 || after.IsolatedSlots != 0 {
		t.Fatalf("Observe occupied capacity: %+v", after)
	}
	if after.FreeSlots != after.Concurrency {
		t.Fatalf("free slots = %d, want %d", after.FreeSlots, after.Concurrency)
	}
	if probe.callCount() != callsBefore+1 {
		t.Fatalf("probe calls = %d, want one read-only call", probe.callCount())
	}
	if got := probe.hostFiles(); len(got) != len(hostBefore) || got["/srv/rsbx/tree-1/marker"] != "keep" {
		t.Fatalf("the preview changed the modelled host tree: %+v", got)
	}
	slots, err := service.Slots(ctx, "build-a", environment.Grant{DeploymentWide: true})
	if err != nil {
		t.Fatalf("Slots: %v", err)
	}
	if len(slots) != 0 {
		t.Fatalf("slots = %+v, want none after a preview", slots)
	}
	if got := service.Candidates(ctx, environment.CandidateFilter{}); len(got) != 1 {
		t.Fatalf("Candidates = %+v, want build-a still available", got)
	}

	// A stale environment still answers a preview hit, but dispatch refuses.
	stale, err := service.Update(ctx, "build-a", environment.Patch{Endpoint: new("build-a2.example.test:7443")}, "ops")
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if stale.Verified || stale.Schedulable || stale.Verification.State != string(environment.VerificationStale) {
		t.Fatalf("stale view = %+v, want verified=false schedulable=false stale", stale)
	}
	hit, err := service.Observe(ctx, "build-a", environment.Grant{DeploymentWide: true})
	if err != nil || hit.TreeID != "tree-observed" {
		t.Fatalf("Observe after the edit = (%+v, %v), want the hit", hit, err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "tcenv04-stale-dispatch"); !errors.Is(err, environment.ErrNotVerified) {
		t.Fatalf("AcquireSlot after a preview hit = %v, want ErrNotVerified", err)
	}

	t.Run("draining preview", func(t *testing.T) {
		drainingProbe := tcenv04NewProbe("tree-1")
		draining := tcenv04Service(t, drainingProbe, nil, []string{"build"}, nil)
		tcenv04MustRegister(t, draining, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if _, err := draining.Drain(ctx, "build-a", "ops"); err != nil {
			t.Fatalf("Drain: %v", err)
		}
		hit, err := draining.Observe(ctx, "build-a", environment.Grant{DeploymentWide: true})
		if err != nil || hit.TreeID != "tree-1" {
			t.Fatalf("Observe while draining = (%+v, %v), want a hit", hit, err)
		}
		if _, err := draining.AcquireSlot(ctx, "build-a", "tcenv04-drain-preview"); !errors.Is(err, environment.ErrDraining) {
			t.Fatalf("AcquireSlot = %v, want ErrDraining despite the preview hit", err)
		}
	})
}

// Drain refuses every new reservation atomically without evicting the sessions
// already running; capacity returns only through the two close facts.
func TestEnvironmentDrain__RefusesNewSlotsWithoutEvictingInFlight(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)

	if _, err := service.AcquireSlot(ctx, "build-a", "slot-1"); err != nil {
		t.Fatalf("AcquireSlot slot-1: %v", err)
	}
	if _, err := service.BeginSlot(ctx, "build-a", "slot-1", "claim-a"); err != nil {
		t.Fatalf("BeginSlot: %v", err)
	}
	if _, err := service.BindSlot(ctx, "build-a", "slot-1", "claim-a", "session-a"); err != nil {
		t.Fatalf("BindSlot: %v", err)
	}
	if _, err := service.MarkSlotStarted(ctx, "build-a", "slot-1", "claim-a"); err != nil {
		t.Fatalf("MarkSlotStarted: %v", err)
	}

	if _, err := service.Drain(ctx, "build-a", "ops"); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	view := tcenv04View(t, service, "build-a")
	if view.Phase != string(environment.PhaseDraining) || view.Schedulable {
		t.Fatalf("drained view = %+v, want draining and not schedulable", view)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-2"); !errors.Is(err, environment.ErrDraining) {
		t.Fatalf("AcquireSlot while draining = %v, want ErrDraining", err)
	}

	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := service.AcquireSlot(ctx, "build-a", fmt.Sprintf("tcenv04-drain-race-%d", i))
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)
	for err := range results {
		if !errors.Is(err, environment.ErrDraining) {
			t.Fatalf("concurrent AcquireSlot while draining = %v, want ErrDraining", err)
		}
	}

	slot, found, err := service.SlotState(ctx, "build-a", "slot-1")
	if err != nil || !found {
		t.Fatalf("SlotState after Drain = (%+v, %v, %v), want the in-flight slot kept", slot, found, err)
	}
	if slot.Phase != environment.SlotPhaseStarted || !slot.Started || slot.SessionID != "session-a" || slot.ClaimID != "claim-a" {
		t.Fatalf("in-flight slot = %+v, want the started session untouched", slot)
	}
	if len(service.Candidates(ctx, environment.CandidateFilter{})) != 0 {
		t.Fatal("a draining environment stayed in the scheduling pool")
	}

	// The in-flight attempt finishes; its capacity returns even while draining,
	// but the environment still refuses a new reservation.
	if _, err := service.ReleaseSlotByClaim(ctx, "build-a", "slot-1", "claim-a", true, true); err != nil {
		t.Fatalf("ReleaseSlotByClaim: %v", err)
	}
	if _, found, err := service.SlotState(ctx, "build-a", "slot-1"); err != nil || found {
		t.Fatalf("SlotState after both close facts = (found=%v, err=%v), want released", found, err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-3"); !errors.Is(err, environment.ErrDraining) {
		t.Fatalf("AcquireSlot after draining capacity returned = %v, want ErrDraining", err)
	}

	if _, err := service.Resume(ctx, "build-a", "ops"); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-3"); err != nil {
		t.Fatalf("AcquireSlot after Resume: %v", err)
	}

	t.Run("never verified target", func(t *testing.T) {
		failing := tcenv04NewProbe("tree-1")
		failing.answer(environment.ProbeResult{}, errors.New("connection refused"))
		never := tcenv04Service(t, failing, nil, []string{"build"}, nil)
		tcenv04MustRegister(t, never, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if _, err := never.Drain(ctx, "build-a", "ops"); !errors.Is(err, environment.ErrNotVerified) {
			t.Fatalf("Drain on a never-verified target = %v, want ErrNotVerified", err)
		}
	})
}

// Concurrent dispatch is decided by one committed ledger: the hard cap admits
// exactly the configured number of reservations and never more.
func TestEnvironmentConcurrentDispatch__NeverExceedsTheHardCap(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 1)

	var wg sync.WaitGroup
	results := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := service.AcquireSlot(ctx, "build-a", fmt.Sprintf("tcenv04-cap-race-%d", i))
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)

	granted, refused := 0, 0
	for err := range results {
		switch {
		case err == nil:
			granted++
		case errors.Is(err, environment.ErrFull):
			refused++
		default:
			t.Fatalf("concurrent AcquireSlot = %v, want nil or ErrFull", err)
		}
	}
	if granted != 1 || refused != 7 {
		t.Fatalf("concurrent dispatch granted=%d refused=%d, want 1/7", granted, refused)
	}
	view := tcenv04View(t, service, "build-a")
	if view.UsedSlots != 1 || view.ActiveSlots != 1 || view.FreeSlots != 0 {
		t.Fatalf("ledger after the race = %+v, want one used slot and no free capacity", view)
	}
	if len(service.Candidates(ctx, environment.CandidateFilter{})) != 0 {
		t.Fatal("a full environment stayed in the scheduling pool")
	}
}

// A policy edit inside the last verified capacity takes effect without a new
// verification; raising the limit above the observed capacity invalidates the
// target and blocks dispatch until it is verified again.
func TestEnvironmentCapLowering__DoesNotForceARerun(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 3)
	callsBefore := probe.callCount()

	if _, err := service.AcquireSlot(ctx, "build-a", "slot-1"); err != nil {
		t.Fatalf("AcquireSlot slot-1: %v", err)
	}
	lowered, err := service.Update(ctx, "build-a", environment.Patch{Concurrency: new(2)}, "ops")
	if err != nil {
		t.Fatalf("Update concurrency down: %v", err)
	}
	if lowered.Concurrency != 2 || !lowered.Verified || !lowered.Schedulable || lowered.Verification.State != string(environment.VerificationOK) {
		t.Fatalf("lowered view = %+v, want the verified target at the new limit", lowered)
	}
	if probe.callCount() != callsBefore {
		t.Fatalf("probe calls = %d, want no rerun after lowering the cap", probe.callCount())
	}
	if _, found, err := service.SlotState(ctx, "build-a", "slot-1"); err != nil || !found {
		t.Fatalf("the live slot disappeared across the policy edit: found=%v err=%v", found, err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-2"); err != nil {
		t.Fatalf("AcquireSlot slot-2: %v", err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-3"); !errors.Is(err, environment.ErrFull) {
		t.Fatalf("AcquireSlot beyond the lowered cap = %v, want ErrFull", err)
	}

	raised, err := service.Update(ctx, "build-a", environment.Patch{Concurrency: new(9)}, "ops")
	if err != nil {
		t.Fatalf("Update concurrency up: %v", err)
	}
	if raised.Verified || raised.Schedulable || raised.Verification.State != string(environment.VerificationStale) {
		t.Fatalf("raised view = %+v, want stale and out of the pool", raised)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-4"); !errors.Is(err, environment.ErrNotVerified) {
		t.Fatalf("AcquireSlot after an unverified capacity raise = %v, want ErrNotVerified", err)
	}

	if _, err := service.Update(ctx, "build-a", environment.Patch{Concurrency: new(2)}, "ops"); err != nil {
		t.Fatalf("Update concurrency back: %v", err)
	}
	verified, err := service.Verify(ctx, "build-a", "ops")
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if !verified.Verified || !verified.Schedulable {
		t.Fatalf("verified view = %+v, want the target back in the pool", verified)
	}
}

// Retirement is refused while any active or isolated slot, unconfirmed cleanup
// or rule reference remains; every blocker is reported, not just the first.
func TestEnvironmentRetirement__WaitsForSlotsCleanupsAndRuleReferences(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	refs := environment.NewMemoryRuleReferences()
	refs.Add("build-a", "tcenv04-rule")
	service := tcenv04Service(t, probe, nil, []string{"build"}, refs)
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 3)

	if _, err := service.AcquireSlot(ctx, "build-a", "slot-1"); err != nil {
		t.Fatalf("AcquireSlot slot-1: %v", err)
	}
	if _, err := service.AcquireSlot(ctx, "build-a", "slot-2"); err != nil {
		t.Fatalf("AcquireSlot slot-2: %v", err)
	}
	if _, err := service.IsolateSlot(ctx, "build-a", "slot-2"); err != nil {
		t.Fatalf("IsolateSlot: %v", err)
	}
	if err := service.AddPendingCleanup(ctx, "build-a", "cleanup-1", "/srv/worktrees/task-1"); err != nil {
		t.Fatalf("AddPendingCleanup: %v", err)
	}

	_, err := service.Retire(ctx, "build-a", "ops")
	if !errors.Is(err, environment.ErrRetireBlocked) {
		t.Fatalf("Retire = %v, want ErrRetireBlocked", err)
	}
	reasons := tcenv04RetirementReasons(t, err)
	for _, want := range []string{"active slot", "isolated slot", "unconfirmed cleanup", "rule"} {
		if !strings.Contains(reasons, want) {
			t.Fatalf("blockers = %q, want %q included", reasons, want)
		}
	}
	if _, err := service.Get(ctx, "build-a", environment.Grant{DeploymentWide: true}); err != nil {
		t.Fatalf("a blocked retirement removed the registration: %v", err)
	}
	if retired, err := service.Retired(ctx, environment.Grant{DeploymentWide: true}); err != nil || len(retired) != 0 {
		t.Fatalf("Retired during the block = (%+v, %v), want none", retired, err)
	}

	if _, err := service.ConfirmCleanup(ctx, "build-a", "slot-2", "ops"); err != nil {
		t.Fatalf("ConfirmCleanup: %v", err)
	}
	_, err = service.Retire(ctx, "build-a", "ops")
	reasons = tcenv04RetirementReasons(t, err)
	if strings.Contains(reasons, "isolated slot") || !strings.Contains(reasons, "active slot") || !strings.Contains(reasons, "rule") {
		t.Fatalf("blockers after the isolated slot cleared = %q", reasons)
	}

	if _, err := service.ReleaseSlot(ctx, "build-a", "slot-1", true); err != nil {
		t.Fatalf("ReleaseSlot: %v", err)
	}
	if err := service.ConfirmPendingCleanup(ctx, "build-a", "cleanup-1", "ops"); err != nil {
		t.Fatalf("ConfirmPendingCleanup: %v", err)
	}
	_, err = service.Retire(ctx, "build-a", "ops")
	reasons = tcenv04RetirementReasons(t, err)
	if strings.Contains(reasons, "slot") || strings.Contains(reasons, "cleanup") || !strings.Contains(reasons, "rule") {
		t.Fatalf("blockers after slots and cleanups settled = %q", reasons)
	}

	refs.Remove("build-a", "tcenv04-rule")
	retirement, err := service.Retire(ctx, "build-a", "ops")
	if err != nil {
		t.Fatalf("Retire after all blockers cleared: %v", err)
	}
	if retirement.ID != "build-a" {
		t.Fatalf("retirement id = %q, want build-a", retirement.ID)
	}
	if _, err := service.Get(ctx, "build-a", environment.Grant{DeploymentWide: true}); !errors.Is(err, environment.ErrNotFound) {
		t.Fatalf("the retired registration is still readable: %v", err)
	}
}

// Unknown rule evidence is a blocker: an unreadable reference index must not
// be treated as "no references".
func TestEnvironmentRetirementUnknownRuleEvidence__BlocksRetirement(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, tcenv04BrokenRefs{})
	tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)

	_, err := service.Retire(ctx, "build-a", "ops")
	if !errors.Is(err, environment.ErrRetireBlocked) {
		t.Fatalf("Retire = %v, want ErrRetireBlocked on unknown rule evidence", err)
	}
	if reasons := tcenv04RetirementReasons(t, err); !strings.Contains(reasons, "cannot be read") {
		t.Fatalf("blockers = %q, want the unreadable rule index named", reasons)
	}
	if _, err := service.Get(ctx, "build-a", environment.Grant{DeploymentWide: true}); err != nil {
		t.Fatalf("an unknown-evidence block removed the registration: %v", err)
	}
}

// A successful retirement leaves a tombstone snapshot and never touches the
// remote tree: the only probe call happened during registration.
func TestEnvironmentRetirement__LeavesATombstoneAndSparesTheHostTree(t *testing.T) {
	ctx := t.Context()
	probe := tcenv04NewProbe("tree-1")
	service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
	reg := tcenv04Registration("build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
	if _, err := service.Register(ctx, reg, "ops"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	callsBefore := probe.callCount()
	filesBefore := probe.hostFiles()

	retirement, err := service.Retire(ctx, "build-a", "ops")
	if err != nil {
		t.Fatalf("Retire: %v", err)
	}
	if probe.callCount() != callsBefore {
		t.Fatalf("retirement ran the probe %d extra time(s), want a local tombstone only", probe.callCount()-callsBefore)
	}
	filesAfter := probe.hostFiles()
	if len(filesAfter) != len(filesBefore) || filesAfter["/srv/rsbx/tree-1/marker"] != "keep" {
		t.Fatalf("retirement changed the host tree: before=%+v after=%+v", filesBefore, filesAfter)
	}

	tomb := retirement.Tombstone
	if retirement.ID != "build-a" || !retirement.RetiredAt.Equal(tcenv04Now) {
		t.Fatalf("retirement = %+v, want build-a at the fixed clock", retirement)
	}
	if tomb.ID != "build-a" || tomb.Endpoint != "build-a.example.test:7443" ||
		tomb.StateRoot != "/srv/rsbx/build-a" || tomb.TreeID != "tree-1" ||
		tomb.TrustDomain != "build" || len(tomb.AllowedSources) != 1 || tomb.AllowedSources[0] != "atlas" ||
		tomb.Actor != "ops" {
		t.Fatalf("tombstone = %+v, want the registration snapshot and actor", tomb)
	}

	tombstones, err := service.Retired(ctx, environment.Grant{DeploymentWide: true})
	if err != nil {
		t.Fatalf("Retired: %v", err)
	}
	if len(tombstones) != 1 || tombstones[0].ID != "build-a" || tombstones[0].TreeID != "tree-1" {
		t.Fatalf("Retired = %+v, want the build-a tombstone", tombstones)
	}
	if _, err := service.Get(ctx, "build-a", environment.Grant{DeploymentWide: true}); !errors.Is(err, environment.ErrNotFound) {
		t.Fatalf("Get after retirement = %v, want ErrNotFound", err)
	}
	if _, err := service.Register(ctx, reg, "ops"); !errors.Is(err, environment.ErrRetired) {
		t.Fatalf("re-registering a retired id = %v, want ErrRetired", err)
	}

	audit, err := service.Audit(ctx)
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	var found bool
	for _, entry := range audit {
		if entry.Action != environment.AuditRetire || entry.EnvironmentID != "build-a" || entry.Result != string(environment.AuditOK) {
			continue
		}
		found = true
		if !strings.Contains(entry.Detail, "remote data untouched") {
			t.Fatalf("retire audit detail = %q, want it to state the remote tree was untouched", entry.Detail)
		}
	}
	if !found {
		t.Fatal("the retirement left no successful audit row")
	}
}

// A new physical tree behind the same address is a new environment: the old id
// leaves the pool and cannot adopt the new tree. TLS rotation is refused while
// a binding is live, applies only to the next verification, and removing a
// residency domain takes effect immediately.
func TestEnvironmentTreeReplacementTLSRotationAndRevocation__KeepTheirBoundaries(t *testing.T) {
	t.Run("new physical tree needs a new id", func(t *testing.T) {
		ctx := t.Context()
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, nil, []string{"build"}, nil)
		first := tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if !first.Schedulable || first.Verification.TreeID != "tree-1" {
			t.Fatalf("first environment = %+v, want tree-1 in the pool", first)
		}

		probe.answer(tcenv04Facts("tree-2"), nil)
		replacement := tcenv04MustRegister(t, service, "build-b", "build-a.example.test:7443", "/srv/rsbx/build-b", 2)
		if !replacement.Schedulable || replacement.Verification.TreeID != "tree-2" {
			t.Fatalf("replacement = %+v, want the new tree under the new id", replacement)
		}

		stale := tcenv04View(t, service, "build-a")
		if stale.Schedulable || stale.Verification.State != string(environment.VerificationFailed) {
			t.Fatalf("old id after the tree change = %+v, want it out of the pool", stale)
		}
		if !strings.Contains(stale.Verification.Error, "new environment id") {
			t.Fatalf("old id error = %q, want the new-id instruction", stale.Verification.Error)
		}
		verified, err := service.Verify(ctx, "build-a", "ops")
		if err != nil {
			t.Fatalf("Verify old id against the new tree: %v", err)
		}
		if verified.Verified || !strings.Contains(verified.Verification.Error, "different persistent tree") {
			t.Fatalf("old id re-verified against tree-2: %+v", verified)
		}

		_, err = service.Register(ctx, tcenv04Registration("build-c", "build-c.example.test:7443", "/srv/rsbx/build-c", 2), "ops")
		if !errors.Is(err, environment.ErrTreeExists) {
			t.Fatalf("duplicate of the new tree = %v, want ErrTreeExists", err)
		}
		if _, err := service.Get(ctx, "build-c", environment.Grant{DeploymentWide: true}); !errors.Is(err, environment.ErrNotFound) {
			t.Fatalf("the refused duplicate left a row behind: %v", err)
		}
		if pool := service.Candidates(ctx, environment.CandidateFilter{}); len(pool) != 1 || pool[0].ID != "build-b" {
			t.Fatalf("pool = %+v, want only the new id", pool)
		}
	})

	t.Run("TLS rotation and revocation", func(t *testing.T) {
		ctx := t.Context()
		store := environment.NewMemoryStore()
		probe := tcenv04NewProbe("tree-1")
		service := tcenv04Service(t, probe, store, []string{"build"}, nil)
		tcenv04MustRegister(t, service, "build-a", "build-a.example.test:7443", "/srv/rsbx/build-a", 2)
		if _, err := service.AcquireSlot(ctx, "build-a", "slot-1"); err != nil {
			t.Fatalf("AcquireSlot: %v", err)
		}

		rotated := "ref/build-a-rotated"
		if _, err := service.Update(ctx, "build-a", environment.Patch{TLSRef: &rotated}, "ops"); !errors.Is(err, environment.ErrSlotsPresent) {
			t.Fatalf("TLS rotation with a live binding = %v, want ErrSlotsPresent", err)
		}
		if got := tcenv04View(t, service, "build-a").TLSRef; got != "ref/build-a" {
			t.Fatalf("TLS ref after the refused rotation = %q, want the frozen value", got)
		}

		if _, err := service.ReleaseSlot(ctx, "build-a", "slot-1", true); err != nil {
			t.Fatalf("ReleaseSlot: %v", err)
		}
		updated, err := service.Update(ctx, "build-a", environment.Patch{TLSRef: &rotated}, "ops")
		if err != nil {
			t.Fatalf("TLS rotation after the binding closed: %v", err)
		}
		if updated.TLSRef != rotated || updated.Verified || updated.Schedulable ||
			updated.Verification.State != string(environment.VerificationStale) {
			t.Fatalf("rotated view = %+v, want the new ref stale until verified", updated)
		}
		if _, err := service.AcquireSlot(ctx, "build-a", "slot-2"); !errors.Is(err, environment.ErrNotVerified) {
			t.Fatalf("dispatch after rotation = %v, want ErrNotVerified", err)
		}
		verified, err := service.Verify(ctx, "build-a", "ops")
		if err != nil {
			t.Fatalf("Verify after rotation: %v", err)
		}
		if !verified.Verified || verified.TLSRef != rotated {
			t.Fatalf("verified view = %+v, want the rotated TLS ref active", verified)
		}

		// Revoking the residency domain takes effect against the committed
		// registration on the next request, with no new verification.
		revoked := tcenv04Service(t, probe, store, []string{"lab"}, nil)
		view, err := revoked.Get(ctx, "build-a", environment.Grant{DeploymentWide: true})
		if err != nil {
			t.Fatalf("Get from the revoked deployment: %v", err)
		}
		if view.PolicyAllowed || view.Schedulable {
			t.Fatalf("revoked view = %+v, want policy_allowed=false schedulable=false", view)
		}
		if pool := revoked.Candidates(ctx, environment.CandidateFilter{}); len(pool) != 0 {
			t.Fatalf("revoked pool = %+v, want none", pool)
		}
		if _, err := revoked.AcquireSlot(ctx, "build-a", "slot-3"); !errors.Is(err, environment.ErrTrustDomainDenied) {
			t.Fatalf("dispatch after revocation = %v, want ErrTrustDomainDenied", err)
		}
		if _, err := revoked.Verify(ctx, "build-a", "ops"); !errors.Is(err, environment.ErrTrustDomainDenied) {
			t.Fatalf("verification after revocation = %v, want ErrTrustDomainDenied", err)
		}
	})
}
