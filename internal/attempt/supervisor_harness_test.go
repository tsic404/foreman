package attempt

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"
)

// The fakes below are the scripted seams the acceptance cases use: each one
// records the call it observed and answers what the case installed.

type supCache struct {
	artifacts []Artifact
	err       error
	calls     []CLI
}

func (c *supCache) Ensure(_ context.Context, cli CLI) (Artifact, error) {
	c.calls = append(c.calls, cli)
	if c.err != nil {
		return Artifact{}, c.err
	}
	for _, artifact := range c.artifacts {
		if artifact.Kind == cli.Kind {
			return artifact, nil
		}
	}
	return Artifact{}, fmt.Errorf("no scripted artifact for %q", cli.Kind)
}

type supRemote struct {
	ready         Session
	readyErr      error
	closeEvidence CloseEvidence
	closeErr      error
	readyCalls    []Binding
	closeCalls    []Session
}

func (r *supRemote) Ready(_ context.Context, binding Binding) (Session, error) {
	r.readyCalls = append(r.readyCalls, binding)
	if r.readyErr != nil {
		return Session{}, r.readyErr
	}
	return r.ready, nil
}

func (r *supRemote) Close(_ context.Context, session Session) (CloseEvidence, error) {
	r.closeCalls = append(r.closeCalls, session)
	if r.closeErr != nil {
		return CloseEvidence{}, r.closeErr
	}
	return r.closeEvidence, nil
}

type supRegistrar struct {
	registration Registration
	err          error
	calls        []Session
}

func (r *supRegistrar) Register(_ context.Context, _ Binding, session Session) (Registration, error) {
	r.calls = append(r.calls, session)
	if r.err != nil {
		return Registration{}, r.err
	}
	return r.registration, nil
}

type supRunner struct {
	result RunResult
	err    error
	calls  []Artifact
}

func (r *supRunner) Run(_ context.Context, _ Binding, _ Session, agent Artifact) (RunResult, error) {
	r.calls = append(r.calls, agent)
	if r.err != nil {
		return RunResult{}, r.err
	}
	return r.result, nil
}

type supRelease struct {
	claim     string
	confirmed bool
}

type supSlots struct {
	status      SlotStatus
	statusErr   error
	beginErr    error
	takeoverErr error
	bindErr     error
	startedErr  error
	releaseErr  error

	statusCalls   int
	beginCalls    []string
	takeoverCalls []supTakeover
	bindCalls     []Session
	startedCalls  []string
	releases      []supRelease
}

type supTakeover struct {
	claim    string
	expected string
}

func (s *supSlots) Status(_ context.Context, _ Binding) (SlotStatus, error) {
	s.statusCalls++
	if s.statusErr != nil {
		return SlotStatus{}, s.statusErr
	}
	return s.status, nil
}

func (s *supSlots) Begin(_ context.Context, _ Binding, claimID string) error {
	s.beginCalls = append(s.beginCalls, claimID)
	return s.beginErr
}

func (s *supSlots) TakeOver(_ context.Context, _ Binding, claimID, expectedClaimID string) error {
	s.takeoverCalls = append(s.takeoverCalls, supTakeover{claim: claimID, expected: expectedClaimID})
	return s.takeoverErr
}

func (s *supSlots) Bind(_ context.Context, _ Binding, _ string, session Session) error {
	s.bindCalls = append(s.bindCalls, session)
	return s.bindErr
}

func (s *supSlots) MarkStarted(_ context.Context, _ Binding, claimID string) error {
	s.startedCalls = append(s.startedCalls, claimID)
	return s.startedErr
}

func (s *supSlots) Release(_ context.Context, _ Binding, claimID string, confirmed bool) error {
	s.releases = append(s.releases, supRelease{claim: claimID, confirmed: confirmed})
	return s.releaseErr
}

type supStore struct {
	records   map[string]Record
	loadErr   error
	saveErrs  []error
	saves     []Record
	loadCalls int
}

func (s *supStore) Load(_ context.Context, attemptID string) (Record, bool, error) {
	s.loadCalls++
	if s.loadErr != nil {
		return Record{}, false, s.loadErr
	}
	record, ok := s.records[attemptID]
	return record, ok, nil
}

func (s *supStore) Save(_ context.Context, record Record) error {
	s.saves = append(s.saves, record)
	if len(s.saveErrs) > 0 {
		err := s.saveErrs[0]
		s.saveErrs = s.saveErrs[1:]
		if err != nil {
			return err
		}
	}
	if s.records == nil {
		s.records = map[string]Record{}
	}
	s.records[record.AttemptID] = record
	return nil
}

type supHarness struct {
	t       *testing.T
	sup     *Supervisor
	binding Binding

	cache     *supCache
	remote    *supRemote
	registrar *supRegistrar
	runner    *supRunner
	slots     *supSlots
	store     *supStore
	logs      *bytes.Buffer

	claims int
}

func newSupHarness(t *testing.T) *supHarness {
	t.Helper()
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))
	multica, _ := binding.Multica()
	h := &supHarness{
		t:       t,
		binding: binding,
		cache:   &supCache{},
		remote: &supRemote{
			ready: Session{
				ID:            "rsbx-session-1",
				EnvironmentID: binding.EnvironmentID,
				Generation:    binding.EnvironmentGen,
				Endpoint:      binding.Endpoint,
			},
			closeEvidence: CloseEvidence{Confirmed: true, Detail: "closed"},
		},
		registrar: &supRegistrar{registration: Registration{
			DaemonID:  binding.DaemonID,
			RuntimeID: binding.JobRuntimeID,
			Version:   multica.Version,
		}},
		runner: &supRunner{result: RunResult{Delivered: true}},
		slots:  &supSlots{status: SlotStatus{Exists: true, State: SlotActive, Phase: SlotPhaseIdle, ClaimID: "claim-prior"}},
		store:  &supStore{records: map[string]Record{}},
		logs:   &bytes.Buffer{},
	}
	missing := filepath.Join(t.TempDir(), "cli")
	for _, cli := range binding.CLIs {
		h.cache.artifacts = append(h.cache.artifacts, Artifact{
			Kind: cli.Kind, Backend: cli.Backend, Version: cli.Version,
			Platform: cli.Platform, Digest: cli.Digest,
			Path: filepath.Join(missing, cli.Kind),
		})
	}
	h.sup = &Supervisor{
		Cache:     h.cache,
		Remote:    h.remote,
		Registrar: h.registrar,
		Runner:    h.runner,
		Slots:     h.slots,
		Store:     h.store,
		Logger:    slog.New(slog.NewTextHandler(h.logs, nil)),
	}
	h.sup.NewClaim = func() string {
		h.claims++
		return fmt.Sprintf("claim-%d", h.claims)
	}
	return h
}

func (h *supHarness) run() (Outcome, error) {
	h.t.Helper()
	return h.sup.Run(context.Background(), h.binding)
}

func (h *supHarness) savedRecord() (Record, bool) {
	record, ok := h.store.records[h.binding.AttemptID]
	if !ok && len(h.store.saves) > 0 {
		record, ok = h.store.saves[len(h.store.saves)-1], true
	}
	return record, ok
}
