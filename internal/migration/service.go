package migration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultDrainTimeout bounds one cutover's in-flight drain. A longer wait
	// than this is the operator's explicit choice per request.
	DefaultDrainTimeout = 2 * time.Minute
	// defaultDrainPoll is the in-flight poll cadence.
	defaultDrainPoll = 200 * time.Millisecond
	// defaultDrainQuiet is how long the in-flight count must stay at zero
	// before the pause is trusted. The scheduler's claim-round fence already
	// makes the pause exclusive with a round; this window is defense in depth
	// for a scheduler that does not expose the fence.
	defaultDrainQuiet = 250 * time.Millisecond
	// maxDrainTimeout bounds one request's chosen drain budget.
	maxDrainTimeout = time.Hour
)

// Config is the migration surface's configuration. Every lookup and the claim
// control are required: a half-wired surface could pause claims without
// verifying the replacement, or verify without a way to stop dispatch.
type Config struct {
	Store        Store
	Carrier      string
	Environments EnvironmentLookup
	CLIs         CLILookup
	Secrets      SecretLookup
	Capabilities CapabilityLookup
	Registration RegistrationLookup
	Claims       ClaimControl
	Inflight     func() int
	// Instances answers the live instance count; nil means a deployment with
	// no shared store, where this process is the whole instance set.
	Instances func(ctx context.Context) (int, error)
	Clock     func() time.Time
	Logger    *slog.Logger
	// DrainTimeout, DrainPoll and DrainQuiet are the process defaults; a
	// request may raise the drain timeout within maxDrainTimeout.
	DrainTimeout time.Duration
	DrainPoll    time.Duration
	DrainQuiet   time.Duration
}

// Service owns the import drafts and the deployment-wide cutover state.
type Service struct {
	cfg   Config
	store Store
	log   *slog.Logger

	mu sync.Mutex
	// cutoverID is the deployment-level in-flight marker. One cutover at a
	// time is the only way the pause, drain and generation arithmetic have a
	// single owner: a second draft's cutover must not resume claims or compute
	// a generation beside it.
	cutoverID string
}

// New builds the service.
func New(cfg Config) (*Service, error) {
	switch {
	case cfg.Store == nil:
		return nil, errors.New("migration: a store is required")
	case strings.TrimSpace(cfg.Carrier) == "":
		return nil, errors.New("migration: the deployment's carrier reference is required")
	case cfg.Environments == nil:
		return nil, errors.New("migration: an environment lookup is required")
	case cfg.CLIs == nil:
		return nil, errors.New("migration: a CLI lookup is required")
	case cfg.Secrets == nil:
		return nil, errors.New("migration: a Secret lookup is required")
	case cfg.Capabilities == nil:
		return nil, errors.New("migration: a capability lookup is required")
	case cfg.Registration == nil:
		return nil, errors.New("migration: a registration lookup is required")
	case cfg.Claims == nil:
		return nil, errors.New("migration: claim control is required")
	case cfg.Inflight == nil:
		return nil, errors.New("migration: an in-flight reader is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = DefaultDrainTimeout
	}
	if cfg.DrainPoll <= 0 {
		cfg.DrainPoll = defaultDrainPoll
	}
	if cfg.DrainQuiet <= 0 {
		cfg.DrainQuiet = defaultDrainQuiet
	}
	return &Service{cfg: cfg, store: cfg.Store, log: cfg.Logger}, nil
}

// Import classifies one existing deployment's facts and stores the draft. An
// unmapped item is an explicit refusal: the draft is kept (StatusBlocked) so
// the operator can read every reason, and the error names that refusal.
func (s *Service) Import(ctx context.Context, inventory Inventory, actor string) (Record, error) {
	if len(inventory.Items) == 0 {
		return Record{}, ErrEmptyInventory
	}
	now := s.cfg.Clock()
	id, err := newRecordID(now)
	if err != nil {
		return Record{}, err
	}
	record := Record{
		ID:        id,
		Status:    StatusDraft,
		Note:      strings.TrimSpace(inventory.Note),
		ServerID:  strings.TrimSpace(inventory.ServerID),
		Actor:     actor,
		CreatedAt: now,
		UpdatedAt: now,
		Revision:  1,
		Items:     []ItemView{},
		Unmapped:  []Unmapped{},
	}
	for index, item := range inventory.Items {
		view, unmapped, err := s.classify(ctx, item, index)
		if err != nil {
			return Record{}, err
		}
		if unmapped != nil {
			record.Unmapped = append(record.Unmapped, *unmapped)
			continue
		}
		record.Items = append(record.Items, view)
	}
	if len(record.Unmapped) > 0 {
		record.Status = StatusBlocked
		record.LastError = fmt.Sprintf("%d item(s) have no mapping", len(record.Unmapped))
	}
	auditAppend(&record, AuditEntry{
		At: now, Actor: actor, Action: AuditImport, Result: auditResult(len(record.Unmapped) == 0),
		Detail: fmt.Sprintf("%d mapped, %d unmapped", len(record.Items), len(record.Unmapped)),
	})
	if err := s.save(ctx, &record); err != nil {
		return Record{}, err
	}
	s.log.Info("migration.imported", "import_id", record.ID, "status", record.Status,
		"mapped", len(record.Items), "unmapped", len(record.Unmapped))
	if len(record.Unmapped) > 0 {
		return record, ErrUnmapped
	}
	return record, nil
}

// Get answers one draft with the deployment's current claim-pause state. The
// pause is deployment-wide, so a historical record reports today's truth, not
// the pause state at the time it was written.
func (s *Service) Get(ctx context.Context, id string) (Record, bool, error) {
	record, ok, err := s.store.GetRecord(ctx, id)
	if err != nil || !ok {
		return record, ok, err
	}
	state, err := s.store.LoadState(ctx)
	if err != nil {
		return Record{}, false, err
	}
	record.ClaimsPaused = state.ClaimsPaused
	record.PauseReason = state.PauseReason
	return record, true, nil
}

// List answers every draft, oldest first.
func (s *Service) List(ctx context.Context) ([]Record, error) {
	records, err := s.store.ListRecords(ctx)
	if err != nil {
		return nil, err
	}
	state, err := s.store.LoadState(ctx)
	if err != nil {
		return nil, err
	}
	for index := range records {
		records[index].ClaimsPaused = state.ClaimsPaused
		records[index].PauseReason = state.PauseReason
	}
	return records, nil
}

// Claims answers the live dispatch gate.
func (s *Service) Claims() ClaimsView {
	paused, reason := s.cfg.Claims.ClaimsPaused()
	return ClaimsView{Paused: paused, Reason: reason, Inflight: s.cfg.Inflight()}
}

// Resume re-opens new dispatch after a failed cutover or a rollback. It
// requires a reason: the pause is the failure verdict's effect, and reopening
// it is an operator decision that has to be auditable.
func (s *Service) Resume(ctx context.Context, actor, reason string) (ClaimsView, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return ClaimsView{}, ErrReasonRequired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cutoverID != "" {
		return ClaimsView{}, fmt.Errorf("%w: %s is running", ErrCutoverRunning, s.cutoverID)
	}
	state, err := s.store.LoadState(ctx)
	if err != nil {
		return ClaimsView{}, err
	}
	if !state.ClaimsPaused {
		return s.Claims(), ErrClaimsRunning
	}
	now := s.cfg.Clock()
	state.ClaimsPaused = false
	state.PauseReason = ""
	state.UpdatedAt = now
	stateAuditAppend(&state, AuditEntry{At: now, Actor: actor, Action: AuditResume, Result: AuditOK, Detail: reason})
	if err := s.store.PutState(ctx, state); err != nil {
		return ClaimsView{}, err
	}
	s.cfg.Claims.ResumeClaims()
	s.log.Info("migration.claims_resumed", "actor", actor, "reason", reason)
	return s.Claims(), nil
}

// Cutover pauses claims, drains in-flight attempts, verifies the replacement
// and only then makes the imported configuration active. Any failure rolls the
// verified configuration back to the previous generation and leaves new
// dispatch paused; no branch of this method claims, dispatches or rewrites an
// attempt.
func (s *Service) Cutover(ctx context.Context, id, actor string, opts CutoverOptions) (Record, error) {
	timeout, err := s.drainTimeout(opts)
	if err != nil {
		return Record{}, err
	}
	s.mu.Lock()
	record, ok, err := s.store.GetRecord(ctx, id)
	if err != nil {
		s.mu.Unlock()
		return Record{}, err
	}
	if !ok {
		s.mu.Unlock()
		return Record{}, ErrNotFound
	}
	if s.cutoverID != "" {
		running := s.cutoverID
		s.mu.Unlock()
		return record, fmt.Errorf("%w: %s is running", ErrCutoverRunning, running)
	}
	switch record.Status {
	case StatusDraft, StatusFailed, StatusRolledBack:
	default:
		s.mu.Unlock()
		return record, fmt.Errorf("%w: status is %s", ErrNotReady, record.Status)
	}
	if len(record.Unmapped) > 0 || record.Status == StatusBlocked {
		s.mu.Unlock()
		return record, fmt.Errorf("%w: %d unmapped item(s)", ErrNotReady, len(record.Unmapped))
	}
	if instances, err := s.instances(ctx); err != nil || instances != 1 {
		s.mu.Unlock()
		return record, multiInstanceError(instances, err)
	}

	state, err := s.store.LoadState(ctx)
	if err != nil {
		s.mu.Unlock()
		return record, err
	}
	// Snapshot the generation a failure falls back to before anything is
	// paused: a cutover that cannot read the previous configuration must not
	// stop dispatch either.
	previous, err := s.previousConfiguration(ctx, state)
	if err != nil {
		s.mu.Unlock()
		return record, err
	}

	s.cutoverID = id
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.cutoverID = ""
		s.mu.Unlock()
	}()

	now := s.cfg.Clock()
	pauseReason := fmt.Sprintf("cutover %s", id)
	record.Status = StatusCutoverRunning
	record.Previous = previous
	record.LastError = ""
	record.Verifications = nil
	record.ClaimsPaused = true
	record.PauseReason = pauseReason
	record.Flights = Flights{PausedAt: now, DrainTimeout: timeout.String()}
	if err := s.save(ctx, &record); err != nil {
		return record, err
	}

	// Pause first, then persist the pause verdict: a restart between the two
	// still restores the pause from the state written below, and a crash
	// before the write leaves at most one claim round that the drain covers.
	s.cfg.Claims.PauseClaims(pauseReason)
	state = s.pauseState(ctx, state, pauseReason, actor, now)
	record.Flights.InflightAtPause = s.cfg.Inflight()

	drained, afterDrain, drainedAt := s.drain(ctx, timeout)
	record.Flights.Drained = drained
	record.Flights.InflightAfterDrain = afterDrain
	record.Flights.DrainedAt = drainedAt
	if !drained {
		return s.failCutover(ctx, &record, state, actor,
			fmt.Errorf("%w: %d attempt(s) still open after %s", ErrDrainTimeout, afterDrain, timeout))
	}

	verifications, failures := s.verify(ctx, &record)
	record.Verifications = verifications
	if len(failures) > 0 {
		return s.failCutover(ctx, &record, state, actor,
			fmt.Errorf("%w: %s", ErrVerificationFailed, strings.Join(failures, "; ")))
	}

	active := s.activeConfiguration(&record, previous)

	now = s.cfg.Clock()
	state.Active = &active
	state.Generation = active.Generation
	state.ClaimsPaused = false
	state.PauseReason = ""
	state.UpdatedAt = now
	stateAuditAppend(&state, AuditEntry{At: now, Actor: actor, Action: AuditCutover, Result: AuditOK,
		Detail: fmt.Sprintf("generation %d", active.Generation)})
	if err := s.store.PutState(ctx, state); err != nil {
		// The active configuration is not proven stored: leave dispatch paused
		// and report it as a failed switch rather than a silent success.
		return s.failCutover(ctx, &record, state, actor, err)
	}

	record.Status = StatusCutover
	record.Active = &active
	record.Idle = idleSecrets(previous, &active)
	record.ClaimsPaused = false
	record.PauseReason = ""
	record.LastError = ""
	auditAppend(&record, AuditEntry{At: now, Actor: actor, Action: AuditCutover, Result: AuditOK,
		Detail: fmt.Sprintf("generation %d", active.Generation)})
	saveErr := s.save(ctx, &record)
	// The active generation is stored; reopening dispatch is the switch's
	// effect and must not be skipped because the evidence write failed.
	s.cfg.Claims.ResumeClaims()
	if saveErr != nil {
		return record, saveErr
	}
	s.log.Info("migration.cutover", "import_id", record.ID, "generation", active.Generation,
		"idle_secrets", len(record.Idle))
	return record, nil
}

// Rollback restores the previous verified configuration and pauses new
// dispatch. It never re-enqueues an attempt: the in-flight rows were settled
// by their own flow, and a rollback is a configuration decision only.
func (s *Service) Rollback(ctx context.Context, id, actor string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok, err := s.store.GetRecord(ctx, id)
	if err != nil {
		return Record{}, err
	}
	if !ok {
		return Record{}, ErrNotFound
	}
	if s.cutoverID != "" {
		return record, fmt.Errorf("%w: %s is running", ErrCutoverRunning, s.cutoverID)
	}
	if record.Status != StatusCutover {
		return record, fmt.Errorf("%w: status is %s", ErrNotActive, record.Status)
	}
	state, err := s.store.LoadState(ctx)
	if err != nil {
		return Record{}, err
	}
	if state.Active == nil || state.Active.RecordID != record.ID {
		return record, fmt.Errorf("%w: this draft is not the active generation", ErrNotActive)
	}
	now := s.cfg.Clock()
	reason := fmt.Sprintf("rollback %s", id)
	s.cfg.Claims.PauseClaims(reason)
	state.Active = nil
	state.Generation = 0
	if record.Previous != nil {
		previous := cloneConfiguration(*record.Previous)
		state.Active = &previous
		state.Generation = previous.Generation
	}
	state.ClaimsPaused = true
	state.PauseReason = reason
	state.UpdatedAt = now
	stateAuditAppend(&state, AuditEntry{At: now, Actor: actor, Action: AuditRollback, Result: AuditOK,
		Detail: fmt.Sprintf("restored generation %d", state.Generation)})
	if err := s.store.PutState(ctx, state); err != nil {
		return record, err
	}
	record.Status = StatusRolledBack
	record.Active = state.Active
	record.ClaimsPaused = true
	record.PauseReason = reason
	auditAppend(&record, AuditEntry{At: now, Actor: actor, Action: AuditRollback, Result: AuditOK,
		Detail: fmt.Sprintf("restored generation %d", state.Generation)})
	if err := s.save(ctx, &record); err != nil {
		return record, err
	}
	s.log.Info("migration.rollback", "import_id", record.ID, "generation", state.Generation)
	return record, nil
}

// Restore applies the persisted pause verdict at startup and marks a cutover
// that the previous process did not finish. Without this a failed cutover
// would come back up claiming again.
func (s *Service) Restore(ctx context.Context) error {
	state, err := s.store.LoadState(ctx)
	if err != nil {
		return err
	}
	if state.ClaimsPaused {
		s.cfg.Claims.PauseClaims(state.PauseReason)
	}
	records, err := s.store.ListRecords(ctx)
	if err != nil {
		return err
	}
	now := s.cfg.Clock()
	for _, record := range records {
		if record.Status != StatusCutoverRunning {
			continue
		}
		record.Status = StatusFailed
		record.ClaimsPaused = state.ClaimsPaused
		record.PauseReason = state.PauseReason
		record.LastError = "the process exited during the cutover; the configuration was not switched and new dispatch stays paused"
		auditAppend(&record, AuditEntry{At: now, Action: AuditCutover, Result: AuditFailed,
			Detail: "interrupted by a process exit"})
		if err := s.save(ctx, &record); err != nil {
			return err
		}
	}
	if state.ClaimsPaused {
		s.log.Warn("migration.claims_paused", "reason", state.PauseReason)
	}
	return nil
}

// failCutover is the single failure path: the active configuration returns to
// the previous generation, new dispatch stays paused, and the record names the
// refusal.
func (s *Service) failCutover(ctx context.Context, record *Record, state State, actor string, cause error) (Record, error) {
	now := s.cfg.Clock()
	state.Active = record.Previous
	state.Generation = 0
	if record.Previous != nil {
		state.Generation = record.Previous.Generation
	}
	state.ClaimsPaused = true
	state.PauseReason = record.PauseReason
	state.UpdatedAt = now
	stateAuditAppend(&state, AuditEntry{At: now, Actor: actor, Action: AuditCutover, Result: AuditFailed,
		Detail: cause.Error()})
	if err := s.store.PutState(ctx, state); err != nil {
		s.log.Error("migration.pause_not_stored", "import_id", record.ID, "err", err.Error())
	}
	record.Status = StatusFailed
	record.Active = state.Active
	record.ClaimsPaused = true
	record.LastError = cause.Error()
	auditAppend(record, AuditEntry{At: now, Actor: actor, Action: AuditCutover, Result: AuditFailed,
		Detail: cause.Error()})
	if err := s.save(ctx, record); err != nil {
		s.log.Error("migration.failure_not_stored", "import_id", record.ID, "err", err.Error())
	}
	s.log.Warn("migration.cutover_failed", "import_id", record.ID, "err", cause.Error())
	return *record, cause
}

// pauseState writes the pause verdict and returns the state the cutover will
// finish with. A write failure is not fatal to pausing (the in-process gate is
// already closed) but is reported to the caller's log.
func (s *Service) pauseState(ctx context.Context, state State, reason, actor string, now time.Time) State {
	state.ClaimsPaused = true
	state.PauseReason = reason
	state.UpdatedAt = now
	stateAuditAppend(&state, AuditEntry{At: now, Actor: actor, Action: AuditPause, Result: AuditOK, Detail: reason})
	if err := s.store.PutState(ctx, state); err != nil {
		s.log.Error("migration.pause_not_stored", "err", err.Error())
	}
	return state
}

// drain waits for the in-flight attempts to settle. The pause stops new
// claims; the quiet window covers a claim round that read its budget just
// before the pause. The deadline is the real elapsed time, not the record's
// clock seam.
func (s *Service) drain(ctx context.Context, timeout time.Duration) (bool, int, time.Time) {
	deadline := time.Now().Add(timeout)
	quietSince := time.Time{}
	last := s.cfg.Inflight()
	for {
		now := time.Now()
		current := s.cfg.Inflight()
		if current != last {
			last = current
			quietSince = time.Time{}
		}
		if current == 0 {
			if quietSince.IsZero() {
				quietSince = now
			}
			if now.Sub(quietSince) >= s.cfg.DrainQuiet {
				return true, 0, s.cfg.Clock()
			}
		}
		if !now.Before(deadline) {
			return false, current, time.Time{}
		}
		poll := s.cfg.DrainPoll
		if remaining := time.Until(deadline); remaining < poll {
			poll = remaining
		}
		if poll <= 0 {
			poll = time.Millisecond
		}
		select {
		case <-ctx.Done():
			return false, s.cfg.Inflight(), time.Time{}
		case <-time.After(poll):
		}
	}
}

// verify runs every read-only check. Failures are collected, not short
// circuited, so one cutover attempt reports every reason it cannot switch.
func (s *Service) verify(ctx context.Context, record *Record) ([]Verification, []string) {
	now := s.cfg.Clock()
	verifications := make([]Verification, 0, len(record.Items)+4)
	failures := []string{}
	add := func(check, subject string, ok bool, detail string) {
		verifications = append(verifications, Verification{
			Check: check, Subject: subject, OK: ok, Detail: detail, ObservedAt: now,
		})
		if !ok {
			failures = append(failures, fmt.Sprintf("%s %s: %s", check, subject, detail))
		}
	}

	byClass := map[Class][]ItemView{}
	for _, item := range record.Items {
		byClass[item.Class] = append(byClass[item.Class], item)
	}
	carriers := byClass[ClassCarrier]
	switch {
	case len(carriers) == 0:
		add("carrier", "the imported configuration", false, "the draft names no carrier")
	case len(carriers) > 1:
		add("carrier", "the imported configuration", false,
			fmt.Sprintf("the draft names %d carriers; one unified carrier is the deployment reference", len(carriers)))
	default:
		image := carriers[0].Target.Carrier
		add("carrier", image, image == s.cfg.Carrier,
			carrierDetail(image, s.cfg.Carrier))
	}

	if len(byClass[ClassEnvironment]) == 0 {
		add("environment", "the imported configuration", false, "the draft names no remote environment")
	}
	for _, item := range sortedItems(byClass[ClassEnvironment]) {
		fact, found, err := s.cfg.Environments.Get(ctx, item.Target.EnvironmentID)
		switch {
		case err != nil:
			add("environment", item.Target.EnvironmentID, false, "read failed: "+err.Error())
		case !found:
			add("environment", item.Target.EnvironmentID, false, "no registered environment with this id")
		case !fact.Registered || !fact.Verified:
			add("environment", item.Target.EnvironmentID, false,
				fmt.Sprintf("phase=%s registered=%t verified=%t", fact.Phase, fact.Registered, fact.Verified))
		case fact.Phase != "active":
			add("environment", item.Target.EnvironmentID, false,
				fmt.Sprintf("phase is %s; a cutover target must be active, not draining or pending", fact.Phase))
		default:
			add("environment", item.Target.EnvironmentID, true, "phase="+fact.Phase)
		}
	}

	if len(byClass[ClassCLI]) == 0 {
		add("cli", "the imported configuration", false, "the draft names no controlled CLI")
	}
	for _, item := range sortedItems(byClass[ClassCLI]) {
		digest, ok, err := s.cfg.CLIs.Verified(ctx, item.Target.CLIID, item.Target.Version, item.Target.Platform)
		switch {
		case err != nil:
			add("cli", cliSubject(item.Target), false, "read failed: "+err.Error())
		case !ok:
			add("cli", cliSubject(item.Target), false,
				"no published verified artifact for this version and platform")
		default:
			add("cli", cliSubject(item.Target), true, "digest="+digest)
		}
	}

	if len(byClass[ClassSecret]) == 0 {
		add("secret", "the imported configuration", false, "the draft names no Secret reference")
	}
	for _, item := range sortedItems(byClass[ClassSecret]) {
		subject := secretSubject(item.Target)
		fact, found, err := s.cfg.Secrets.Current(ctx, item.Target.ServerID, item.Target.WorkspaceID,
			item.Target.Backend, item.Target.Profile)
		switch {
		case err != nil:
			add("secret", subject, false, "read failed: "+err.Error())
		case !found:
			add("secret", subject, false, "no recorded configuration revision for this scope")
		case fact.Revision != item.Target.Revision:
			add("secret", subject, false,
				fmt.Sprintf("the recorded revision is %d, not the imported %d", fact.Revision, item.Target.Revision))
		case fact.SecretRef != item.Target.SecretRef:
			add("secret", subject, false, "the recorded Secret reference changed since the import")
		default:
			add("secret", subject, true, fmt.Sprintf("revision %d", fact.Revision))
		}
	}

	backends := map[string]bool{}
	for _, item := range byClass[ClassSecret] {
		backends[item.Target.Backend] = true
	}
	for _, backend := range sortedKeys(backends) {
		trusted, reason, err := s.cfg.Capabilities.Trusted(ctx, backend)
		switch {
		case err != nil:
			add("capability", backend, false, "read failed: "+err.Error())
		case !trusted:
			add("capability", backend, false, "the adapter is not trusted: "+reason)
		default:
			add("capability", backend, true, "adapter trusted")
		}
	}

	servers := map[string]bool{}
	if record.ServerID != "" {
		servers[record.ServerID] = true
	}
	for _, item := range record.Items {
		if item.Target.ServerID != "" {
			servers[item.Target.ServerID] = true
		}
	}
	if len(servers) == 0 {
		add("registration", "the new deployment", false,
			"the draft names no source; the replacement registration cannot be verified")
	}
	for _, sourceID := range sortedKeys(servers) {
		fact, err := s.cfg.Registration.Registration(ctx, sourceID)
		if err != nil {
			add("registration", sourceID, false, "read failed: "+err.Error())
			continue
		}
		switch {
		case !fact.Synced || fact.Generation == 0:
			add("registration", sourceID, false, "the source has no synced directory generation")
		case fact.Runtimes == 0:
			add("registration", sourceID, false, "no runtime registered by this deployment")
		case fact.ManagedAgents == 0:
			add("registration", sourceID, false,
				"no agent is bound to a runtime this deployment registered")
		default:
			add("registration", sourceID, true,
				fmt.Sprintf("generation %d, %d runtime(s), %d bound agent(s)",
					fact.Generation, fact.Runtimes, fact.ManagedAgents))
		}
	}

	// Final guard: a claim round that read its budget before the pause may
	// have landed during verification. Switching with a new attempt in flight
	// would break the drain guarantee, so it fails instead.
	if inflight := s.cfg.Inflight(); inflight != 0 {
		add("claims", "the switch", false, fmt.Sprintf("%d attempt(s) landed after the drain", inflight))
	} else {
		add("claims", "the switch", true, "no attempt is in flight")
	}
	if instances, err := s.instances(ctx); err != nil {
		add("instances", "the switch", false, "live instance count unavailable: "+err.Error())
	} else if instances != 1 {
		add("instances", "the switch", false, fmt.Sprintf("%d live instances", instances))
	} else {
		add("instances", "the switch", true, "one live instance")
	}
	return verifications, failures
}

// classify resolves one item. It answers a mapped view, an explicit unmapped
// reason, or a read error that is not the item's fault.
func (s *Service) classify(ctx context.Context, item Item, index int) (ItemView, *Unmapped, error) {
	name := describeItem(item, index)
	if strings.TrimSpace(string(item.Class)) == "" {
		return ItemView{}, &Unmapped{Name: name, Reason: "missing class"}, nil
	}
	if item.Class != ClassCarrier && item.Class != ClassEnvironment &&
		item.Class != ClassCLI && item.Class != ClassSecret {
		return ItemView{}, &Unmapped{Class: item.Class, Name: name,
			Reason: fmt.Sprintf("unknown class %q; expected carrier, environment, cli or secret", item.Class)}, nil
	}
	if fields := item.unmappedFields(); len(fields) > 0 {
		return ItemView{}, &Unmapped{Class: item.Class, Name: name,
			Reason: fmt.Sprintf("unmapped field(s) for class %s: %s", item.Class, strings.Join(fields, ", "))}, nil
	}

	switch item.Class {
	case ClassCarrier:
		image := strings.TrimSpace(item.Image)
		if image == "" {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing image"}, nil
		}
		if !carrierImagePattern.MatchString(image) {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "the carrier must be a digest-pinned image reference (...@sha256:<64 hex>); a tag is not a verified carrier"}, nil
		}
		return ItemView{Class: item.Class, Name: name, Target: Target{Carrier: image}}, nil, nil

	case ClassEnvironment:
		id := strings.TrimSpace(item.EnvironmentID)
		if id == "" {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "missing environment_id; an endpoint or state root is not the registry identity"}, nil
		}
		fact, found, err := s.cfg.Environments.Get(ctx, id)
		if err != nil {
			return ItemView{}, nil, err
		}
		if !found {
			return ItemView{}, &Unmapped{Class: item.Class, Name: id,
				Reason: "no registered environment with this id"}, nil
		}
		if !fact.Registered {
			return ItemView{}, &Unmapped{Class: item.Class, Name: id,
				Reason: "the environment never completed verification; there is no registered target to map"}, nil
		}
		return ItemView{Class: item.Class, Name: id, Target: Target{EnvironmentID: id}}, nil, nil

	case ClassCLI:
		cliID := strings.TrimSpace(item.CLIID)
		version := strings.TrimSpace(item.Version)
		platform := normalizePlatform(item.Platform)
		switch {
		case cliID == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing cli_id"}, nil
		case version == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing version"}, nil
		case platform == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing platform"}, nil
		}
		fact, found, err := s.cfg.CLIs.Get(ctx, cliID)
		if err != nil {
			return ItemView{}, nil, err
		}
		if !found {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "no CLI definition with this cli_id"}, nil
		}
		if !slices.Contains(fact.Versions, version) && fact.CurrentVersion != version {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: fmt.Sprintf("the CLI definition has no registered version %q", version)}, nil
		}
		if !slices.ContainsFunc(fact.Platforms, func(candidate string) bool {
			return normalizePlatform(candidate) == platform
		}) {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: fmt.Sprintf("the CLI definition does not require platform %q", platform)}, nil
		}
		return ItemView{Class: item.Class, Name: name, Target: Target{
			CLIID: cliID, Version: version, Platform: platform, ServerID: fact.ServerID,
		}}, nil, nil

	case ClassSecret:
		if len(item.Content) > 0 && string(item.Content) != "null" {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "a Secret's content cannot be imported; store it in the new Secret backend and import only its reference"}, nil
		}
		serverID := strings.TrimSpace(item.ServerID)
		workspaceID := strings.TrimSpace(item.WorkspaceID)
		backend := strings.TrimSpace(item.Backend)
		profile := strings.TrimSpace(item.Profile)
		ref := strings.TrimSpace(item.SecretRef)
		switch {
		case serverID == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing server_id"}, nil
		case workspaceID == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing workspace_id"}, nil
		case backend == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "missing backend"}, nil
		case ref == "":
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "missing secret_ref; the import carries a reference, never content"}, nil
		}
		fact, found, err := s.cfg.Secrets.Current(ctx, serverID, workspaceID, backend, profile)
		if err != nil {
			return ItemView{}, nil, err
		}
		if !found {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: "no recorded configuration revision for this scope"}, nil
		}
		if item.Revision != 0 && item.Revision != fact.Revision {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: fmt.Sprintf("the recorded revision is %d, not the imported %d", fact.Revision, item.Revision)}, nil
		}
		if fact.SecretRef != ref {
			return ItemView{}, &Unmapped{Class: item.Class, Name: name,
				Reason: fmt.Sprintf("the recorded Secret reference is %q", fact.SecretRef)}, nil
		}
		return ItemView{Class: item.Class, Name: name, Target: Target{
			ServerID: serverID, WorkspaceID: workspaceID, Backend: backend,
			Profile: profile, SecretRef: fact.SecretRef, Revision: fact.Revision,
		}}, nil, nil
	}
	return ItemView{}, &Unmapped{Class: item.Class, Name: name, Reason: "unclassifiable item"}, nil
}

// previousConfiguration answers the generation a failed switch falls back to.
// The stored active configuration wins; before the first cutover the live
// state is the deployment's existing configuration.
func (s *Service) previousConfiguration(ctx context.Context, state State) (*Configuration, error) {
	if state.Active != nil {
		previous := cloneConfiguration(*state.Active)
		return &previous, nil
	}
	environments, err := s.cfg.Environments.List(ctx)
	if err != nil {
		return nil, err
	}
	clis, err := s.cfg.CLIs.List(ctx)
	if err != nil {
		return nil, err
	}
	secrets, err := s.cfg.Secrets.List(ctx)
	if err != nil {
		return nil, err
	}
	observed := Configuration{
		Generation: state.Generation,
		Note:       "the configuration observed before this deployment's first cutover",
		Carrier:    s.cfg.Carrier,
		VerifiedAt: s.cfg.Clock(),
	}
	for _, fact := range environments {
		if fact.Registered {
			observed.Environments = append(observed.Environments, fact.ID)
		}
	}
	for _, fact := range clis {
		if fact.CurrentVersion == "" {
			continue
		}
		observed.CLIs = append(observed.CLIs, CLISelection{
			CLIID: fact.CLIID, ServerID: fact.ServerID, Version: fact.CurrentVersion,
			Platforms: append([]string(nil), fact.Platforms...),
		})
	}
	observed.Secrets = append(observed.Secrets, secrets...)
	return &observed, nil
}

// activeConfiguration turns the draft into the generation being switched to.
// The verification has already proven one carrier and at least one item of
// every other class.
func (s *Service) activeConfiguration(record *Record, previous *Configuration) Configuration {
	generation := uint64(1)
	if previous != nil {
		generation = previous.Generation + 1
	}
	active := Configuration{
		Generation: generation,
		Note:       record.Note,
		RecordID:   record.ID,
		VerifiedAt: s.cfg.Clock(),
	}
	environments := map[string]bool{}
	cliSelections := map[string]*CLISelection{}
	secrets := map[string]SecretSelection{}
	for _, item := range record.Items {
		switch item.Class {
		case ClassCarrier:
			active.Carrier = item.Target.Carrier
		case ClassEnvironment:
			environments[item.Target.EnvironmentID] = true
		case ClassCLI:
			cliKey := item.Target.CLIID + "\x00" + item.Target.Version
			selection, ok := cliSelections[cliKey]
			if !ok {
				selection = &CLISelection{CLIID: item.Target.CLIID, ServerID: item.Target.ServerID, Version: item.Target.Version}
				cliSelections[cliKey] = selection
			}
			if !slices.Contains(selection.Platforms, item.Target.Platform) {
				selection.Platforms = append(selection.Platforms, item.Target.Platform)
			}
		case ClassSecret:
			key := targetSecretKey(item.Target)
			secrets[key] = SecretSelection{
				ServerID: item.Target.ServerID, WorkspaceID: item.Target.WorkspaceID,
				Backend: item.Target.Backend, Profile: item.Target.Profile,
				SecretRef: item.Target.SecretRef, Revision: item.Target.Revision,
			}
		}
	}
	for _, id := range sortedKeys(environments) {
		active.Environments = append(active.Environments, id)
	}
	for _, key := range sortedKeys(cliSelections) {
		selection := *cliSelections[key]
		sort.Strings(selection.Platforms)
		active.CLIs = append(active.CLIs, selection)
	}
	for _, key := range sortedKeys(secrets) {
		active.Secrets = append(active.Secrets, secrets[key])
	}
	return active
}

// idleSecrets lists the previous generation's references the new generation
// dropped. Revoking them is the deployment operator's act; Foreman reports the
// set and never reaches into the upstream credential face.
func idleSecrets(previous, active *Configuration) []SecretSelection {
	if previous == nil {
		return nil
	}
	kept := map[string]bool{}
	for _, secret := range active.Secrets {
		kept[secretKey(secret)+"\x00"+secret.SecretRef] = true
	}
	var idle []SecretSelection
	for _, secret := range previous.Secrets {
		if kept[secretKey(secret)+"\x00"+secret.SecretRef] {
			continue
		}
		idle = append(idle, secret)
	}
	slices.SortFunc(idle, func(a, b SecretSelection) int {
		return stringsCompare(secretKey(a)+"\x00"+a.SecretRef, secretKey(b)+"\x00"+b.SecretRef)
	})
	return idle
}

func (s *Service) drainTimeout(opts CutoverOptions) (time.Duration, error) {
	if opts.DrainTimeoutSeconds == 0 {
		return s.cfg.DrainTimeout, nil
	}
	if opts.DrainTimeoutSeconds < 1 || opts.DrainTimeoutSeconds > int(maxDrainTimeout/time.Second) {
		return 0, ErrInvalidDrainTimeout
	}
	return time.Duration(opts.DrainTimeoutSeconds) * time.Second, nil
}

func (s *Service) instances(ctx context.Context) (int, error) {
	if s.cfg.Instances == nil {
		return 1, nil
	}
	return s.cfg.Instances(ctx)
}

// save stamps and stores one record. Callers hold s.mu unless they are the
// cutover's single writer, which the running map already excludes.
func (s *Service) save(ctx context.Context, record *Record) error {
	record.UpdatedAt = s.cfg.Clock()
	record.Revision++
	return s.store.PutRecord(ctx, *record)
}

func auditResult(ok bool) string {
	if ok {
		return AuditOK
	}
	return AuditRejected
}

func multiInstanceError(instances int, err error) error {
	if err != nil {
		return fmt.Errorf("%w: the live instance count is unavailable: %v", ErrMultiInstance, err)
	}
	return fmt.Errorf("%w: %d live instances", ErrMultiInstance, instances)
}

func carrierDetail(imported, running string) string {
	if imported == running {
		return "matches the deployment's verified carrier"
	}
	return fmt.Sprintf("the imported carrier %q is not the carrier this deployment runs (%q)", imported, running)
}

func cliSubject(target Target) string {
	return target.CLIID + "@" + target.Version + "/" + target.Platform
}

func secretSubject(target Target) string {
	subject := target.ServerID + "/" + target.WorkspaceID + "/" + target.Backend
	if target.Profile != "" {
		subject += "/" + target.Profile
	}
	return subject
}

func secretKey(secret SecretSelection) string {
	return secret.ServerID + "\x00" + secret.WorkspaceID + "\x00" + secret.Backend + "\x00" + secret.Profile
}

func targetSecretKey(target Target) string {
	return target.ServerID + "\x00" + target.WorkspaceID + "\x00" + target.Backend + "\x00" + target.Profile
}

func sortedItems(items []ItemView) []ItemView {
	out := append([]ItemView(nil), items...)
	slices.SortFunc(out, func(a, b ItemView) int {
		return stringsCompare(itemSortKey(a), itemSortKey(b))
	})
	return out
}

func itemSortKey(item ItemView) string {
	switch item.Class {
	case ClassCarrier:
		return item.Target.Carrier
	case ClassEnvironment:
		return item.Target.EnvironmentID
	case ClassCLI:
		return cliSubject(item.Target)
	default:
		return secretSubject(item.Target)
	}
}

func randomHex(bytes int) (string, error) {
	buffer := make([]byte, bytes)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(buffer), nil
}
