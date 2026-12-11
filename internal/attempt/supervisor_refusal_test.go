package attempt

import (
	"errors"
	"testing"
)

func TestSupervisorRun__RefusesAnInvalidBindingBeforeTouchingAnySeam(t *testing.T) {
	h := newSupHarness(t)
	h.binding.AttemptID = ""

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StagePreparing || refusal.Reason != "binding_invalid" {
		t.Fatalf("refusal = %+v, want the binding refusal", refusal)
	}
	if out.Stage != StageRefused {
		t.Fatalf("Stage = %q, want refused", out.Stage)
	}
	if h.slots.statusCalls != 0 || len(h.cache.calls) != 0 || len(h.remote.readyCalls) != 0 {
		t.Fatal("an invalid binding reached a seam")
	}
}

func TestSupervisorRun__RefusesWhenARequiredSeamIsNotWired(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(*Supervisor)
	}{
		{name: "cache", break_: func(s *Supervisor) { s.Cache = nil }},
		{name: "remote", break_: func(s *Supervisor) { s.Remote = nil }},
		{name: "registrar", break_: func(s *Supervisor) { s.Registrar = nil }},
		{name: "runner", break_: func(s *Supervisor) { s.Runner = nil }},
		{name: "slots", break_: func(s *Supervisor) { s.Slots = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSupHarness(t)
			tc.break_(h.sup)
			_, err := h.run()
			if err == nil {
				t.Fatal("Run = nil, want a refusal error")
			}
			if refusal := refusalOf(t, err); refusal.Stage != StagePreparing || refusal.Reason != "wiring_incomplete" {
				t.Fatalf("refusal = %+v, want the wiring refusal", refusal)
			}
			if h.slots.statusCalls != 0 {
				t.Fatal("an incompletely wired supervisor read the slot ledger")
			}
		})
	}
}

func TestSupervisorRun__RefusesWhenTheAttemptRecordCannotBeRead(t *testing.T) {
	h := newSupHarness(t)
	h.store.loadErr = errors.New("store permission denied")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "store_unreadable" {
		t.Fatalf("refusal = %+v, want the store refusal", refusal)
	}
	if h.slots.statusCalls != 0 {
		t.Fatal("the supervisor read the slot ledger without the local record")
	}
}

func TestSupervisorRun__RefusesARecordThatNamesAnotherEnvironment(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID:     h.binding.AttemptID,
		EnvironmentID: "env-other",
		SessionID:     "rsbx-session-other",
		Endpoint:      h.binding.Endpoint,
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "session_relocated" {
		t.Fatalf("refusal = %+v, want the relocation refusal", refusal)
	}
	if !errors.Is(err, ErrSessionRelocated) {
		t.Fatal("the relocation was not classed as ErrSessionRelocated")
	}
	if out.Stage != StageRefused || out.Session.EnvironmentID != "env-other" || out.Session.ID != "rsbx-session-other" {
		t.Fatalf("Outcome = %+v, want the original session reported", out)
	}
	if h.slots.statusCalls != 0 || len(h.cache.calls) != 0 {
		t.Fatal("a relocated attempt prepared or reserved a slot")
	}
}

func TestSupervisorRun__RefusesARecordThatNamesAnotherEndpoint(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID:     h.binding.AttemptID,
		EnvironmentID: h.binding.EnvironmentID,
		SessionID:     "rsbx-session-other",
		Endpoint:      "other.example.test:7443",
	}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "session_relocated" {
		t.Fatalf("refusal = %+v, want the relocation refusal", refusal)
	}
}

func TestSupervisorRun__RefusesWhenTheSlotLedgerCannotBeRead(t *testing.T) {
	h := newSupHarness(t)
	h.slots.statusErr = errors.New("ledger unreachable")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "slot_unreadable" {
		t.Fatalf("refusal = %+v, want the ledger refusal", refusal)
	}
	if len(h.cache.calls) != 0 {
		t.Fatal("the supervisor prepared a CLI without the shared reservation")
	}
}

func TestSupervisorRun__IsolatesTheSlotWhenTheReservationNamesAnotherSession(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID:     h.binding.AttemptID,
		EnvironmentID: h.binding.EnvironmentID,
		SessionID:     "rsbx-session-record",
		Endpoint:      h.binding.Endpoint,
	}
	h.slots.status.SessionID = "rsbx-session-slot"

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "session_identity_conflict" {
		t.Fatalf("refusal = %+v, want the identity conflict", refusal)
	}
	if !out.Isolated || out.Stage != StageIsolated {
		t.Fatalf("Outcome = %+v, want the conflict isolated", out)
	}
	if out.Session.ID != "rsbx-session-slot" {
		t.Fatalf("Session = %+v, want the reservation's session reported", out.Session)
	}
	if len(h.slots.takeoverCalls) != 1 || h.slots.takeoverCalls[0].expected != "claim-prior" {
		t.Fatalf("TakeOver calls = %+v, want the observed claim fenced", h.slots.takeoverCalls)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the conflicting slot kept isolated", h.slots.releases)
	}
	if len(h.cache.calls) != 0 || len(h.remote.readyCalls) != 0 {
		t.Fatal("a conflicting attempt prepared or opened a session")
	}
}

func TestSupervisorRun__RefusesWhenTheConflictingSlotCannotBeFenced(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		SessionID: "rsbx-session-record",
	}
	h.slots.status.SessionID = "rsbx-session-slot"
	h.slots.takeoverErr = errors.New("another executor owns the slot")

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "slot_not_claimed" {
		t.Fatalf("refusal = %+v, want the takeover refusal", refusal)
	}
	if out.Stage != StageRefused || out.Isolated {
		t.Fatalf("Outcome = %+v, want an unclaimed refusal", out)
	}
	if len(h.slots.releases) != 0 {
		t.Fatal("a slot the supervisor never claimed was released")
	}
}

func TestSupervisorRun__RefusesAReservationThatIsNotTheFrozenSession(t *testing.T) {
	h := newSupHarness(t)
	h.binding.SessionID = "rsbx-session-frozen"
	h.slots.status.SessionID = "rsbx-session-other"

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "session_identity_conflict" {
		t.Fatalf("refusal = %+v, want the frozen-session conflict", refusal)
	}
	if out.Session.ID != "rsbx-session-other" {
		t.Fatalf("Session = %+v, want the reservation's session reported", out.Session)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the unknown session kept isolated", h.slots.releases)
	}
}

func TestSupervisorRun__RefusesWhenTheFrozenSessionConflictCannotBeFenced(t *testing.T) {
	h := newSupHarness(t)
	h.binding.SessionID = "rsbx-session-frozen"
	h.slots.status.SessionID = "rsbx-session-other"
	h.slots.takeoverErr = errors.New("lease expired")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "slot_not_claimed" {
		t.Fatalf("refusal = %+v, want the takeover refusal", refusal)
	}
}

func TestSupervisorRun__RefusesAnAttemptWithoutASharedReservation(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status.Exists = false

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StagePreparing || refusal.Reason != "slot_missing" {
		t.Fatalf("refusal = %+v, want the missing-slot refusal", refusal)
	}
	if len(h.cache.calls) != 0 {
		t.Fatal("the supervisor prepared a CLI without a reservation")
	}
}

func TestSupervisorRun__RefusesWhenTheIdleReservationCannotBeBegun(t *testing.T) {
	h := newSupHarness(t)
	h.slots.beginErr = errors.New("slot already taken")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "slot_not_claimed" {
		t.Fatalf("refusal = %+v, want the Begin refusal", refusal)
	}
	if len(h.cache.calls) != 0 || len(h.remote.readyCalls) != 0 {
		t.Fatal("an unclaimed attempt prepared or connected")
	}
}

func TestSupervisorRun__ReportsTheAlreadyClosedAttemptWithoutReopeningIt(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Generation: h.binding.EnvironmentGen, Endpoint: h.binding.Endpoint,
		SessionID: "rsbx-session-1", Started: true, Delivered: true, Closed: true,
	}
	h.slots.status = SlotStatus{Exists: true, State: SlotActive, ClaimID: "claim-prior"}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an error for the already-started attempt")
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("err = %v, want the already-started attempt interrupted", err)
	}
	if out.Stage != StageInterrupted {
		t.Fatalf("Stage = %q, want interrupted", out.Stage)
	}
	if !out.SlotReleased {
		t.Fatal("the proven-closed reservation was not returned to the pool")
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want one confirmed settlement", h.slots.releases)
	}
	if len(h.remote.readyCalls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("a closed attempt opened a session or re-dispatched")
	}
}

func TestSupervisorRun__ReportsAClosedUndispatchedAttemptAsClosed(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Generation: h.binding.EnvironmentGen, Endpoint: h.binding.Endpoint,
		SessionID: "rsbx-session-1", Closed: true,
	}
	h.slots.status = SlotStatus{Exists: false}

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the terminal state reported", err)
	}
	if out.Stage != StageClosed || out.Isolated {
		t.Fatalf("Outcome = %+v, want closed", out)
	}
	if len(h.remote.readyCalls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("a closed attempt opened a session or dispatched")
	}
}

func TestSupervisorRun__RefusesWhenTheClosedSlotCannotBeFenced(t *testing.T) {
	h := newSupHarness(t)
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-1", Closed: true,
	}
	h.slots.status = SlotStatus{Exists: true, State: SlotActive, ClaimID: "claim-prior"}
	h.slots.takeoverErr = errors.New("lease stolen")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "slot_not_claimed" {
		t.Fatalf("refusal = %+v, want the takeover refusal", refusal)
	}
}
