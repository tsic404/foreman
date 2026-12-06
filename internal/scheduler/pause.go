package scheduler

import "sync"

// claimPause is the deployment's claim dispatch gate. The migration cutover
// closes it before draining in-flight attempts and opens it only after the new
// registration and configuration are verified; a failure leaves it closed so
// no new task starts on the rolled-back configuration.
type claimPause struct {
	mu     sync.RWMutex
	paused bool
	reason string
	// round fences a pause against an in-progress claim round. A round holds
	// it for its whole budget→reserve→C3→hand-over sequence; closing the gate
	// takes it exclusively, so when PauseClaims returns no claim can still
	// land an attempt behind the drain.
	round sync.RWMutex
}

// BeginClaimRound keeps one claim round inside the pause fence. The returned
// function must run when the round has handed over or discarded its answer.
func (s *Scheduler) BeginClaimRound() func() {
	s.claims.round.RLock()
	return s.claims.round.RUnlock
}

// PauseClaims refuses every new claim. Calling it while paused replaces the
// reason, which is what a repeated cutover attempt does.
func (s *Scheduler) PauseClaims(reason string) {
	s.claims.round.Lock()
	defer s.claims.round.Unlock()
	s.claims.mu.Lock()
	defer s.claims.mu.Unlock()
	s.claims.paused = true
	s.claims.reason = reason
}

// ResumeClaims re-opens new dispatch. The caller is the migration surface,
// after an operator explicitly resumes following a failed cutover or a
// rollback.
func (s *Scheduler) ResumeClaims() {
	s.claims.mu.Lock()
	defer s.claims.mu.Unlock()
	s.claims.paused = false
	s.claims.reason = ""
}

// ClaimsPaused answers the gate and the reason it was closed.
func (s *Scheduler) ClaimsPaused() (bool, string) {
	s.claims.mu.RLock()
	defer s.claims.mu.RUnlock()
	return s.claims.paused, s.claims.reason
}

// claimsPaused is the hot-path check both claim budgets use.
func (s *Scheduler) claimsPaused() bool {
	s.claims.mu.RLock()
	defer s.claims.mu.RUnlock()
	return s.claims.paused
}
