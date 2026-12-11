package attempt

import (
	"errors"
	"strings"
	"testing"
)

func TestSupervisorRun__ClosesThePriorSessionWhenTheReservationIsGone(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Generation: h.binding.EnvironmentGen, Endpoint: h.binding.Endpoint,
		SessionID: "rsbx-session-prior",
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "previous_session_closed" {
		t.Fatalf("refusal = %+v, want the recovered-session refusal", refusal)
	}
	if len(h.remote.closeCalls) != 1 || h.remote.closeCalls[0].ID != "rsbx-session-prior" {
		t.Fatalf("Close calls = %+v, want only the prior session closed", h.remote.closeCalls)
	}
	if out.Stage != StageClosed || !out.Close.Confirmed {
		t.Fatalf("Outcome = %+v, want the proven close reported", out)
	}
	if len(h.remote.readyCalls) != 0 || len(h.cache.calls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("recovery prepared a CLI, opened a session or dispatched")
	}
	record, _ := h.savedRecord()
	if !record.Closed || record.Isolated {
		t.Fatalf("record = %+v, want closed and not isolated", record)
	}
}

func TestSupervisorRun__KeepsThePriorSessionIsolatedWhenItsCloseIsUnproven(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.remote.closeEvidence = CloseEvidence{Confirmed: false, Detail: "carrier lost"}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-prior",
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "previous_session_isolated" {
		t.Fatalf("refusal = %+v, want the isolated-session refusal", refusal)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v, want isolated", out)
	}
	record, _ := h.savedRecord()
	if !record.Isolated || record.Closed {
		t.Fatalf("record = %+v, want the unproven close persisted", record)
	}
}

func TestSupervisorRun__ReportsAPriorDeliveredSessionAsClosedWithoutReplay(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-prior",
		Started: true, Delivered: true,
	}

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the idempotent close", err)
	}
	if out.Stage != StageClosed || !out.Close.Confirmed {
		t.Fatalf("Outcome = %+v, want the delivered close", out)
	}
	if !out.Delivered {
		t.Fatalf("Outcome = %+v, want the delivered fact the record carries", out)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the delivered attempt was replayed")
	}
}

func TestSupervisorRun__InterruptsAPriorStartedSessionWithoutADeliveryFact(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-prior",
		Started: true,
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("err = %v, want the started attempt classed interrupted", err)
	}
	var interruptedErr *InterruptedError
	if !errors.As(err, &interruptedErr) || interruptedErr.Reason != "already_started" {
		t.Fatalf("err = %v, want the already-started reason", err)
	}
	if out.Stage != StageClosed || out.Delivered {
		t.Fatalf("Outcome = %+v, want the proven close with no delivery", out)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the interrupted attempt was replayed")
	}
}

func TestSupervisorRun__InterruptsAPriorStartedSessionWithAnUnprovenClose(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.remote.closeEvidence = CloseEvidence{Confirmed: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-prior",
		Started: true,
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	if !errors.Is(err, ErrInterrupted) || out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v err = %v, want an isolated interruption", out, err)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the interrupted attempt was replayed")
	}
}

func TestSupervisorRun__IsolatesAnInterruptedReadyWindowWithNoSessionIdentity(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, Started: true,
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("err = %v, want the dispatched attempt classed interrupted", err)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v, want the unknown session isolated", out)
	}
	record, _ := h.savedRecord()
	if !record.Isolated {
		t.Fatalf("record = %+v, want the unknown ready window persisted as isolated", record)
	}
	if len(h.remote.closeCalls) != 0 || len(h.remote.readyCalls) != 0 {
		t.Fatal("an unknown prior session was closed or re-opened")
	}
}

func TestSupervisorRun__RefusesAnUnknownPriorSessionWithoutDispatch(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, Isolated: true,
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "previous_session_unknown" {
		t.Fatalf("refusal = %+v, want the unknown-session refusal", refusal)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v, want isolated", out)
	}
	if len(h.slots.releases) != 0 {
		t.Fatal("a slot the rebuilt Job never claimed was released")
	}
}

func TestSupervisorRun__RecoversAStartedReservationThroughTakeover(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{
		Exists: true, State: SlotActive, Phase: SlotPhaseStarted,
		ClaimID: "claim-prior", SessionID: "rsbx-session-prior",
	}
	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	if !errors.Is(err, ErrInterrupted) || out.Stage != StageClosed {
		t.Fatalf("Outcome = %+v err = %v, want the closed interruption", out, err)
	}
	if len(h.slots.takeoverCalls) != 1 || h.slots.takeoverCalls[0].expected != "claim-prior" {
		t.Fatalf("TakeOver calls = %+v, want the observed claim fenced", h.slots.takeoverCalls)
	}
	if len(h.remote.closeCalls) != 1 || h.remote.closeCalls[0].ID != "rsbx-session-prior" {
		t.Fatalf("Close calls = %+v, want the prior session closed", h.remote.closeCalls)
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the proven close settled", h.slots.releases)
	}
	if len(h.remote.readyCalls) != 0 || len(h.cache.calls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("recovery opened a new session, prepared a CLI or dispatched")
	}
}

func TestSupervisorRun__RecoversALocalPriorSessionThroughTakeover(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: true, State: SlotActive, ClaimID: "claim-prior"}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, SessionID: "rsbx-session-prior",
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "previous_session_closed" {
		t.Fatalf("refusal = %+v, want the recovered-session refusal", refusal)
	}
	if out.Stage != StageClosed {
		t.Fatalf("Stage = %q, want closed", out.Stage)
	}
	if len(h.slots.takeoverCalls) != 1 || len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("takeovers=%+v releases=%+v, want the prior execution fenced and settled", h.slots.takeoverCalls, h.slots.releases)
	}
}

func TestSupervisorRun__RefusesWhenThePriorExecutionCannotBeFenced(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: true, State: SlotActive, Phase: SlotPhaseStarted, ClaimID: "claim-prior"}
	h.slots.takeoverErr = errors.New("lease lost")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StagePreparing || refusal.Reason != "slot_not_claimed" {
		t.Fatalf("refusal = %+v, want the takeover refusal", refusal)
	}
	if len(h.remote.closeCalls) != 0 {
		t.Fatal("the supervisor closed a session it could not fence")
	}
}

func TestSupervisorRun__IsolatesAnOpeningReservationWithoutASessionID(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{
		Exists: true, State: SlotActive, Phase: SlotPhaseOpening,
		ClaimID: "claim-prior",
	}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "previous_session_unknown" {
		t.Fatalf("refusal = %+v, want the unknown-session refusal", refusal)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v, want the opening window isolated", out)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the unknown window kept isolated", h.slots.releases)
	}
	if len(h.remote.readyCalls) != 0 {
		t.Fatal("an unknown opening was retried")
	}
}

func TestSupervisorRun__IsolatesAnAlreadyIsolatedSlotWithoutRetrying(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{
		Exists: true, State: SlotIsolated, Phase: SlotPhaseConnected,
		ClaimID: "claim-prior", SessionID: "rsbx-session-prior",
	}
	h.remote.closeEvidence = CloseEvidence{Confirmed: false}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "previous_session_isolated" {
		t.Fatalf("refusal = %+v, want the isolated-session refusal", refusal)
	}
	if out.Stage != StageIsolated {
		t.Fatalf("Stage = %q, want isolated", out.Stage)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want an unconfirmed settlement", h.slots.releases)
	}
}

func TestSupervisorRun__LogsAnIsolatedRecordThatCannotBePersisted(t *testing.T) {
	h := newSupHarness(t)
	h.slots.status = SlotStatus{Exists: false}
	h.store.records[h.binding.AttemptID] = Record{
		AttemptID: h.binding.AttemptID, EnvironmentID: h.binding.EnvironmentID,
		Endpoint: h.binding.Endpoint, Started: true,
	}
	h.store.saveErrs = []error{errors.New("disk full")}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want the interruption reported")
	}
	if !errors.Is(err, ErrInterrupted) || !out.Isolated {
		t.Fatalf("Outcome = %+v err = %v, want the isolated interruption", out, err)
	}
	if !strings.Contains(h.logs.String(), "attempt.isolated_record_failed") {
		t.Fatalf("logs = %q, want the failed isolated record logged", h.logs.String())
	}
}

func TestSupervisorRun__LogsAClosedRecordThatCannotBePersisted(t *testing.T) {
	h := newSupHarness(t)
	// The successful run writes the base, started and delivered records; the
	// proof-of-close write is the one that fails.
	h.store.saveErrs = []error{nil, nil, nil, errors.New("disk full")}

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the attempt settled", err)
	}
	if out.Stage != StageClosed {
		t.Fatalf("Stage = %q, want the proven close reported", out.Stage)
	}
	if !strings.Contains(h.logs.String(), "attempt.record_close_failed") {
		t.Fatalf("logs = %q, want the failed close record logged", h.logs.String())
	}
}

func TestPriorSession__FallsBackToTheLocalRecord(t *testing.T) {
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))
	record := Record{SessionID: "rsbx-session-record"}
	if got := priorSession(binding, record, true, SlotStatus{}); got.ID != "rsbx-session-record" {
		t.Fatalf("priorSession = %+v, want the local session id", got)
	}
	closed := Record{SessionID: "rsbx-session-record", Closed: true}
	if got := priorSession(binding, closed, true, SlotStatus{}); got.ID != "" {
		t.Fatalf("priorSession = %+v, want no prior session from a closed record", got)
	}
	if got := priorSession(binding, Record{}, false, SlotStatus{SessionID: "rsbx-session-slot"}); got.ID != "rsbx-session-slot" {
		t.Fatalf("priorSession = %+v, want the ledger session id", got)
	}
	if got := priorSession(binding, record, true, SlotStatus{}); got.EnvironmentID != binding.EnvironmentID ||
		got.Generation != binding.EnvironmentGen || got.Endpoint != binding.Endpoint {
		t.Fatalf("priorSession = %+v, want the frozen binding identity filled in", got)
	}
}
