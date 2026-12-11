package attempt

import (
	"errors"
	"strings"
	"testing"
)

func TestSupervisorRun__ClosesTheAttemptAfterOneDeliveredDispatch(t *testing.T) {
	h := newSupHarness(t)

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want a closed attempt", err)
	}
	if out.Stage != StageClosed {
		t.Fatalf("Stage = %q, want %q", out.Stage, StageClosed)
	}
	if !out.Delivered || !out.SlotReleased {
		t.Fatalf("Delivered=%v SlotReleased=%v, want both true", out.Delivered, out.SlotReleased)
	}
	if !out.Close.Confirmed {
		t.Fatalf("Close = %+v, want the proven close evidence", out.Close)
	}
	if len(out.Prepared) != 2 {
		t.Fatalf("Prepared = %+v, want exactly the two frozen CLIs", out.Prepared)
	}
	if out.Session.ID != "rsbx-session-1" || out.Session.Endpoint != h.binding.Endpoint {
		t.Fatalf("Session = %+v, want the verified remote session", out.Session)
	}
	if out.Registration.DaemonID != h.binding.DaemonID {
		t.Fatalf("Registration = %+v, want the daemon fact", out.Registration)
	}

	if len(h.cache.calls) != 2 || h.cache.calls[0].Kind != KindMultica || h.cache.calls[1].Kind != KindAgent {
		t.Fatalf("Cache calls = %+v, want multica then agent", h.cache.calls)
	}
	if len(h.slots.beginCalls) != 1 || h.slots.beginCalls[0] != "claim-1" {
		t.Fatalf("Begin calls = %v, want the freshly minted claim", h.slots.beginCalls)
	}
	if len(h.slots.bindCalls) != 1 || h.slots.bindCalls[0].ID != "rsbx-session-1" {
		t.Fatalf("Bind calls = %+v, want the verified session", h.slots.bindCalls)
	}
	if len(h.slots.startedCalls) != 1 || h.slots.startedCalls[0] != "claim-1" {
		t.Fatalf("MarkStarted calls = %v, want dispatch committed before the runner", h.slots.startedCalls)
	}
	if len(h.runner.calls) != 1 || h.runner.calls[0].Kind != KindAgent {
		t.Fatalf("Runner calls = %+v, want the selected Agent artifact", h.runner.calls)
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed || h.slots.releases[0].claim != "claim-1" {
		t.Fatalf("Release calls = %+v, want one confirmed settlement", h.slots.releases)
	}
	record, ok := h.savedRecord()
	if !ok {
		t.Fatal("the attempt record was never persisted")
	}
	if !record.Started || !record.Delivered || !record.Closed || record.Isolated {
		t.Fatalf("record = %+v, want started/delivered/closed and not isolated", record)
	}
	if record.SessionID != "rsbx-session-1" || record.Generation != h.binding.EnvironmentGen {
		t.Fatalf("record = %+v, want the verified session identity persisted", record)
	}
}

func TestSupervisorRun__KeepsTheSlotUnreleasedWhenTheCloseIsUnproven(t *testing.T) {
	h := newSupHarness(t)
	h.remote.closeEvidence = CloseEvidence{Confirmed: false, Detail: "carrier gone"}

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the attempt to settle as isolated", err)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Stage=%q Isolated=%v, want the isolated terminal state", out.Stage, out.Isolated)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("Release calls = %+v, want one unconfirmed settlement", h.slots.releases)
	}
	record, _ := h.savedRecord()
	if !record.Isolated || record.Closed {
		t.Fatalf("record = %+v, want isolated and not closed", record)
	}
}

func TestSupervisorRun__TreatsACloseErrorAsAnUnprovenClose(t *testing.T) {
	h := newSupHarness(t)
	h.remote.closeErr = errors.New("rsbx adapter timed out")

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the attempt settled as isolated", err)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Stage=%q Isolated=%v, want isolated", out.Stage, out.Isolated)
	}
	if !strings.Contains(out.Close.Detail, "rsbx adapter timed out") {
		t.Fatalf("Close.Detail = %q, want the adapter failure", out.Close.Detail)
	}
	if !strings.Contains(out.Detail, "remote close failed") {
		t.Fatalf("Detail = %q, want the close failure recorded", out.Detail)
	}
}

func TestSupervisorRun__ReportsAReleaseFailureWithoutLosingTheClose(t *testing.T) {
	h := newSupHarness(t)
	h.slots.releaseErr = errors.New("ledger offline")

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the settled attempt", err)
	}
	if out.Stage != StageClosed {
		t.Fatalf("Stage = %q, want the proven close reported", out.Stage)
	}
	if out.SlotReleased {
		t.Fatal("a failed release was reported as a settled slot")
	}
	if !strings.Contains(out.Detail, "remote_close: release failed: ledger offline") {
		t.Fatalf("Detail = %q, want the release failure named", out.Detail)
	}
	if !strings.Contains(h.logs.String(), "attempt.slot_release_failed") {
		t.Fatalf("logs = %q, want the release failure logged", h.logs.String())
	}
}

func TestSupervisorRun__RefusesWhenTheCacheCannotPrepareTheFrozenCLI(t *testing.T) {
	h := newSupHarness(t)
	h.cache.err = errors.New("proxy answered 503")

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v, want *Refusal", err)
	}
	if refusal.Stage != StagePreparing || refusal.Reason != "cli_prepare_failed" {
		t.Fatalf("refusal = %+v, want the preparation refusal", refusal)
	}
	if !errors.Is(err, ErrRefused) {
		t.Fatal("the preparation failure is not a refusal")
	}
	if out.Stage != StageRefused || len(out.Prepared) != 0 {
		t.Fatalf("Outcome = %+v, want refused before anything was prepared", out)
	}
	if len(h.slots.beginCalls) != 1 || len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("begins=%v releases=%+v, want the reservation begun then confirmed released", h.slots.beginCalls, h.slots.releases)
	}
	if len(h.remote.readyCalls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("the supervisor contacted the remote side after preparation failed")
	}
	logged := h.logs.String()
	for _, want := range []string{
		"attempt.cli_prepare_failed", "stage=preparing/download",
		"cli_kind=multica", "proxy answered 503",
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("logs = %q, want %q", logged, want)
		}
	}
}

func TestSupervisorRun__RefusesACacheArtifactThatIsNotTheFrozenCLI(t *testing.T) {
	h := newSupHarness(t)
	h.cache.artifacts[0].Version = "9.9.9"

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "cli_prepare_failed" || refusal.Stage != StagePreparing {
		t.Fatalf("refusal = %+v, want the preparation refusal", refusal)
	}
	if out.Stage != StageRefused {
		t.Fatalf("Stage = %q, want refused", out.Stage)
	}
	if !strings.Contains(h.logs.String(), "stage=preparing/verify") {
		t.Fatalf("logs = %q, want the verification stage recorded", h.logs.String())
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the untouched reservation returned", h.slots.releases)
	}
	if len(h.remote.readyCalls) != 0 {
		t.Fatal("the supervisor opened a session with a mismatched CLI")
	}
}

func TestSupervisorRun__RefusesACLIWhoseLoaderTheJobDoesNotCarry(t *testing.T) {
	h := newSupHarness(t)
	path := writeCLI(t, elfWithInterpreter("/nonexistent/ld-musl-x86_64.so.1"))
	h.cache.artifacts[1].Path = path

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "cli_prepare_failed" {
		t.Fatalf("refusal = %+v, want the runtime refusal", refusal)
	}
	if !strings.Contains(h.logs.String(), "stage=preparing/runtime") {
		t.Fatalf("logs = %q, want the runtime stage recorded", h.logs.String())
	}
}

func TestSupervisorRun__ReturnsTheReservationWhenTheRemoteSessionWasNotCreated(t *testing.T) {
	h := newSupHarness(t)
	h.remote.readyErr = ErrSessionNotCreated

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "remote_not_ready" {
		t.Fatalf("refusal = %+v, want the ready refusal", refusal)
	}
	if !errors.Is(err, ErrSessionNotCreated) {
		t.Fatal("the proven no-session answer was lost")
	}
	if out.Stage != StageRefused || out.Isolated {
		t.Fatalf("Outcome = %+v, want a released refusal", out)
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the proven-free reservation returned", h.slots.releases)
	}
	if _, ok := h.store.records[h.binding.AttemptID]; ok {
		t.Fatal("a proven no-session answer persisted an isolated record")
	}
}

func TestSupervisorRun__IsolatesTheSlotWhenTheReadyResultIsUnknown(t *testing.T) {
	h := newSupHarness(t)
	h.remote.readyErr = errors.New("rsbx start exited 7")

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "remote_ready_unknown" {
		t.Fatalf("refusal = %+v, want the unknown ready result", refusal)
	}
	if out.Stage != StageIsolated || !out.Isolated {
		t.Fatalf("Outcome = %+v, want isolated", out)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want one unconfirmed settlement", h.slots.releases)
	}
	record, ok := h.savedRecord()
	if !ok || !record.Isolated || record.Closed {
		t.Fatalf("record = %+v (found=%v), want the isolated window persisted", record, ok)
	}
}

func TestSupervisorRun__RefusesASessionThatDoesNotMatchTheFrozenIdentity(t *testing.T) {
	h := newSupHarness(t)
	h.remote.ready.EnvironmentID = "env-other"
	h.slots.bindErr = errors.New("ledger refuses the bind")

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "remote_identity_mismatch" {
		t.Fatalf("refusal = %+v, want the identity refusal", refusal)
	}
	if out.Stage != StageRefused || out.Session.EnvironmentID != "env-other" {
		t.Fatalf("Outcome = %+v, want the observed session reported", out)
	}
	if len(h.slots.bindCalls) != 1 {
		t.Fatalf("Bind calls = %+v, want the best-effort bind attempted", h.slots.bindCalls)
	}
	if !strings.Contains(h.logs.String(), "attempt.session_not_bound") {
		t.Fatalf("logs = %q, want the failed best-effort bind logged", h.logs.String())
	}
	if len(h.remote.closeCalls) != 1 || len(h.runner.calls) != 0 {
		t.Fatalf("closes=%d runs=%d, want the mismatched session closed and nothing dispatched", len(h.remote.closeCalls), len(h.runner.calls))
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the reservation settled", h.slots.releases)
	}
}

func TestSupervisorRun__RefusesWhenTheLedgerWillNotBindTheSession(t *testing.T) {
	h := newSupHarness(t)
	h.slots.bindErr = errors.New("claim fenced")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "session_not_bound" {
		t.Fatalf("refusal = %+v, want the bind refusal", refusal)
	}
	if len(h.remote.closeCalls) != 1 {
		t.Fatalf("closes = %d, want the opened session closed", len(h.remote.closeCalls))
	}
	if len(h.registrar.calls) != 0 || len(h.runner.calls) != 0 {
		t.Fatal("the attempt registered or dispatched without a bound session")
	}
}

func TestSupervisorRun__RefusesWhenTheSessionRecordCannotBePersisted(t *testing.T) {
	h := newSupHarness(t)
	h.store.saveErrs = []error{errors.New("disk full")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageConnecting || refusal.Reason != "session_not_persisted" {
		t.Fatalf("refusal = %+v, want the persistence refusal", refusal)
	}
	if len(h.remote.closeCalls) != 1 {
		t.Fatalf("closes = %d, want the opened session closed", len(h.remote.closeCalls))
	}
	if len(h.registrar.calls) != 0 {
		t.Fatal("the attempt registered without the durable session fact")
	}
}

func TestSupervisorRun__RefusesWhenTheDaemonRegistrationFails(t *testing.T) {
	h := newSupHarness(t)
	h.registrar.err = errors.New("daemon did not announce")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageRegistering || refusal.Reason != "registration_failed" {
		t.Fatalf("refusal = %+v, want the registration refusal", refusal)
	}
	if len(h.remote.closeCalls) != 1 || len(h.runner.calls) != 0 {
		t.Fatalf("closes=%d runs=%d, want the session closed and nothing dispatched", len(h.remote.closeCalls), len(h.runner.calls))
	}
}

func TestSupervisorRun__RefusesWhenTheRegistrationNamesAnotherRuntime(t *testing.T) {
	h := newSupHarness(t)
	h.registrar.registration.RuntimeID = "runtime-other"

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageRegistering || refusal.Reason != "registration_mismatch" {
		t.Fatalf("refusal = %+v, want the registration mismatch", refusal)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the attempt dispatched under a mismatched registration")
	}
}

func TestSupervisorRun__RefusesWhenDispatchCannotBeCommitted(t *testing.T) {
	h := newSupHarness(t)
	h.slots.startedErr = errors.New("ledger fenced")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageDispatching || refusal.Reason != "dispatch_not_marked" {
		t.Fatalf("refusal = %+v, want the dispatch refusal", refusal)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the business command ran before dispatch was committed")
	}
	if len(h.remote.closeCalls) != 1 {
		t.Fatalf("closes = %d, want the session closed", len(h.remote.closeCalls))
	}
}

func TestSupervisorRun__RefusesWhenTheDispatchRecordCannotBePersisted(t *testing.T) {
	h := newSupHarness(t)
	// The base session record saves first; the started record is the second.
	h.store.saveErrs = []error{nil, errors.New("disk full")}

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageDispatching || refusal.Reason != "dispatch_not_persisted" {
		t.Fatalf("refusal = %+v, want the dispatch persistence refusal", refusal)
	}
	if len(h.runner.calls) != 0 {
		t.Fatal("the business command ran without the durable dispatch fact")
	}
}

func TestSupervisorRun__ReportsAnUndeliveredDispatchAsARefusal(t *testing.T) {
	h := newSupHarness(t)
	h.runner.err = ErrNotDelivered

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Stage != StageDispatching || refusal.Reason != "not_delivered" {
		t.Fatalf("refusal = %+v, want the delivery refusal", refusal)
	}
	if !errors.Is(err, ErrNotDelivered) {
		t.Fatal("the delivery failure was lost")
	}
	if out.Delivered {
		t.Fatal("an undelivered dispatch was reported as delivered")
	}
	record, _ := h.savedRecord()
	if record.Delivered || !record.Closed {
		t.Fatalf("record = %+v, want not delivered and closed", record)
	}
}

func TestSupervisorRun__ReportsARunThatDeliveredNothingAsARefusal(t *testing.T) {
	h := newSupHarness(t)
	h.runner.result = RunResult{Delivered: false, ExitCode: 2}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want a refusal error")
	}
	if refusal := refusalOf(t, err); refusal.Reason != "not_delivered" {
		t.Fatalf("refusal = %+v, want the delivery refusal", refusal)
	}
	if !errors.Is(err, ErrNotDelivered) {
		t.Fatal("the delivery failure was lost")
	}
	if out.Stage != StageRefused {
		t.Fatalf("Stage = %q, want refused", out.Stage)
	}
}

func TestSupervisorRun__ReportsAnInterruptedDispatchAsInterrupted(t *testing.T) {
	h := newSupHarness(t)
	h.runner.err = errors.New("agent crashed mid-run")
	h.remote.closeEvidence = CloseEvidence{Confirmed: false, Detail: "unknown"}

	out, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	var interruptedErr *InterruptedError
	if !errors.As(err, &interruptedErr) {
		t.Fatalf("err = %v, want *InterruptedError", err)
	}
	if interruptedErr.Stage != StageDispatching || interruptedErr.Reason != "dispatch_interrupted" {
		t.Fatalf("interrupted = %+v, want the dispatch interruption", interruptedErr)
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatal("the interruption was not classed as ErrInterrupted")
	}
	if out.Stage != StageInterrupted || !out.Isolated {
		t.Fatalf("Stage=%q Isolated=%v, want the interruption reported with the unproven close isolated", out.Stage, out.Isolated)
	}
	if len(h.slots.releases) != 1 || h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want one unconfirmed settlement", h.slots.releases)
	}
}

func TestSupervisorRun__ReportsAnInterruptedDispatchThatClosedCleanly(t *testing.T) {
	h := newSupHarness(t)
	h.runner.err = errors.New("agent crashed mid-run")

	_, err := h.run()
	if err == nil {
		t.Fatal("Run = nil, want an interrupted error")
	}
	if !errors.Is(err, ErrInterrupted) {
		t.Fatalf("err = %v, want an interruption", err)
	}
	record, _ := h.savedRecord()
	if !record.Started || !record.Closed {
		t.Fatalf("record = %+v, want the started/closed facts persisted", record)
	}
	if len(h.slots.releases) != 1 || !h.slots.releases[0].confirmed {
		t.Fatalf("releases = %+v, want the proven close settled", h.slots.releases)
	}
}

func TestSupervisorRun__UsesAnInMemoryStoreWhenNoneIsWired(t *testing.T) {
	h := newSupHarness(t)
	h.sup.Store = nil
	h.sup.NewClaim = nil

	out, err := h.run()
	if err != nil {
		t.Fatalf("Run = %v, want the attempt closed", err)
	}
	if out.Stage != StageClosed || !out.Delivered {
		t.Fatalf("Outcome = %+v, want a delivered close", out)
	}
	if len(h.slots.beginCalls) != 1 || h.slots.beginCalls[0] == "" {
		t.Fatalf("Begin calls = %v, want a minted claim id", h.slots.beginCalls)
	}
}

func refusalOf(t *testing.T, err error) *Refusal {
	t.Helper()
	var refusal *Refusal
	if !errors.As(err, &refusal) {
		t.Fatalf("err = %v, want *Refusal", err)
	}
	return refusal
}
