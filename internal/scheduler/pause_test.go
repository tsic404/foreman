package scheduler

import (
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/registry"
)

// TestPauseClaims__StopsBothBudgets pins the dispatch gate: the migration
// cutover closes it before draining, and both the global and the per-workspace
// claim loops read a zero budget until it reopens.
func TestPauseClaims__StopsBothBudgets(t *testing.T) {
	sched := &Scheduler{
		cfg: Config{MaxInflightJobs: 8, ClaimBatchMax: 4, WorkspaceID: "ws-core"},
		reg: registry.New(time.Now),
	}
	if got := sched.ClaimBudget(); got != 4 {
		t.Fatalf("ClaimBudget before the pause = %d, want 4", got)
	}
	if got := sched.ClaimBudgetFor("ws-core"); got != 4 {
		t.Fatalf("ClaimBudgetFor before the pause = %d, want 4", got)
	}

	sched.PauseClaims("cutover mig-1")
	if paused, reason := sched.ClaimsPaused(); !paused || reason != "cutover mig-1" {
		t.Fatalf("ClaimsPaused = %t %q", paused, reason)
	}
	if got := sched.ClaimBudget(); got != 0 {
		t.Fatalf("ClaimBudget while paused = %d, want 0", got)
	}
	if got := sched.ClaimBudgetFor("ws-core"); got != 0 {
		t.Fatalf("ClaimBudgetFor while paused = %d, want 0", got)
	}

	sched.ResumeClaims()
	if paused, _ := sched.ClaimsPaused(); paused {
		t.Fatal("ResumeClaims left the gate closed")
	}
	if got := sched.ClaimBudget(); got != 4 {
		t.Fatalf("ClaimBudget after the resume = %d, want 4", got)
	}
	if got := sched.ClaimBudgetFor("ws-core"); got != 4 {
		t.Fatalf("ClaimBudgetFor after the resume = %d, want 4", got)
	}
}

// TestPauseClaims__WaitsForAnInFlightRound pins the fence: a claim round that
// read its budget before the pause must finish before the gate reports
// closed, so the cutover's drain never runs beside a claim that can still
// land an attempt.
func TestPauseClaims__WaitsForAnInFlightRound(t *testing.T) {
	sched := &Scheduler{cfg: Config{MaxInflightJobs: 4, ClaimBatchMax: 2}, reg: registry.New(time.Now)}
	end := sched.BeginClaimRound()
	paused := make(chan struct{})
	go func() {
		sched.PauseClaims("cutover mig-1")
		close(paused)
	}()
	select {
	case <-paused:
		t.Fatal("PauseClaims returned while a claim round still held the fence")
	case <-time.After(20 * time.Millisecond):
	}
	end()
	select {
	case <-paused:
	case <-time.After(time.Second):
		t.Fatal("PauseClaims did not return after the claim round ended")
	}
	if got := sched.ClaimBudget(); got != 0 {
		t.Fatalf("ClaimBudget after the fenced pause = %d, want 0", got)
	}
}
