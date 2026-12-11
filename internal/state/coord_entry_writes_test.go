package state

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/registry"
)

// TestCommitJobCreated__RecordsTheStampAndFreezesTerminalRows pins the S-3 write: a
// pending row becomes job_created with the apiserver's stamp, a later creation
// restamp keeps the row writable, and a terminal row is never moved back.
func TestCommitJobCreated__RecordsTheStampAndFreezesTerminalRows(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	entry := coordTestEntry("task-1", `{"body":"x"}`)
	entry.State = registry.StatePending
	if err := store.SetEntry(ctx, "ws-1", "task-1", entry); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	created := time.Unix(1_700_000_100, 0)
	got, ok, err := store.CommitJobCreated(ctx, "ws-1", "task-1", created)
	if err != nil || !ok {
		t.Fatalf("CommitJobCreated: ok=%v err=%v", ok, err)
	}
	if got.State != registry.StateJobCreated || !got.JobCreatedAt.Equal(created) {
		t.Fatalf("row = %+v, want job_created stamped at %s", got, created)
	}

	// The creation restamp is always writable while the row is live.
	restamp := created.Add(time.Second)
	if _, ok, err := store.CommitJobCreated(ctx, "ws-1", "task-1", restamp); err != nil || !ok {
		t.Fatalf("restamp: ok=%v err=%v", ok, err)
	}
	stored, _, _ := store.GetEntry(ctx, "ws-1", "task-1")
	if !stored.JobCreatedAt.Equal(restamp) {
		t.Fatalf("job_created_at = %s, want %s", stored.JobCreatedAt, restamp)
	}

	if _, _, err := store.CommitTerminal(ctx, "ws-1", "task-1", registry.ResultCompleted, "", restamp, restamp); err != nil {
		t.Fatalf("CommitTerminal: %v", err)
	}
	late, ok, err := store.CommitJobCreated(ctx, "ws-1", "task-1", restamp.Add(time.Minute))
	if err != nil || ok || late.State != registry.StateTerminal {
		t.Fatalf("late creation: ok=%v state=%s err=%v, want the terminal row untouched", ok, late.State, err)
	}
}

// TestCommitDaemonRegistered__PersistsBothVersionsAndRefusesPendingOrTerminal pins the S-4 write: the
// registration advances job_created to daemon_registered and persists the two
// versions the daemon reported, while a pending or terminal row refuses it.
func TestCommitDaemonRegistered__PersistsBothVersionsAndRefusesPendingOrTerminal(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	entry := coordTestEntry("task-1", `{"body":"x"}`)
	entry.State = registry.StateJobCreated
	if err := store.SetEntry(ctx, "ws-1", "task-1", entry); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	at := time.Unix(1_700_000_200, 0)
	got, ok, err := store.CommitDaemonRegistered(ctx, "ws-1", "task-1", at, "cli-1.2.3", "agent-9.9")
	if err != nil || !ok {
		t.Fatalf("CommitDaemonRegistered: ok=%v err=%v", ok, err)
	}
	if got.State != registry.StateDaemonRegistered {
		t.Fatalf("state = %s, want daemon_registered", got.State)
	}
	if got.DaemonCLIVersion != "cli-1.2.3" || got.AgentRuntimeVersion != "agent-9.9" ||
		!got.DaemonRegisteredAt.Equal(at) {
		t.Fatalf("registration facts = %+v", got)
	}

	// Both versions survive the shared snapshot, so a restarted instance reads
	// the same facts the daemon reported.
	stored, _, _ := store.GetEntry(ctx, "ws-1", "task-1")
	if stored.DaemonCLIVersion != "cli-1.2.3" || stored.AgentRuntimeVersion != "agent-9.9" {
		t.Fatalf("persisted versions = %q/%q", stored.DaemonCLIVersion, stored.AgentRuntimeVersion)
	}

	// A pending row has no Job to register yet.
	pending := coordTestEntry("task-2", `{"body":"y"}`)
	pending.State = registry.StatePending
	if err := store.SetEntry(ctx, "ws-1", "task-2", pending); err != nil {
		t.Fatalf("SetEntry pending: %v", err)
	}
	if got, ok, err := store.CommitDaemonRegistered(ctx, "ws-1", "task-2", at, "v", "v"); err != nil || ok {
		t.Fatalf("pending registration: ok=%v state=%s err=%v, want refused", ok, got.State, err)
	}

	// A terminal row is frozen against the registration.
	if _, _, err := store.CommitTerminal(ctx, "ws-1", "task-1", registry.ResultCompleted, "", at, at); err != nil {
		t.Fatalf("CommitTerminal: %v", err)
	}
	if _, ok, err := store.CommitDaemonRegistered(ctx, "ws-1", "task-1", at, "other", "other"); err != nil || ok {
		t.Fatalf("terminal registration: ok=%v err=%v, want refused", ok, err)
	}
}

// TestCommitDelivering__StampsTheWindowAndRearmsAfterIt pins the direct
// delivery commit: the store stamps the delivery and its confirmation window,
// the payload is copied into the row, and the window decides whether a second
// commit is deliverable.
func TestCommitDelivering__StampsTheWindowAndRearmsAfterIt(t *testing.T) {
	ctx := context.Background()
	_, store, _, mr := coordTestStore(t)
	if err := store.SetEntry(ctx, "ws-1", "task-1", coordTestEntry("task-1", `{"body":"old"}`)); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	window := time.Minute
	got, ok, err := store.CommitDelivering(ctx, "ws-1", "task-1", []byte(`{"body":"new"}`), window)
	if err != nil || !ok {
		t.Fatalf("CommitDelivering: ok=%v err=%v", ok, err)
	}
	if got.State != registry.StateDelivering || got.Deliveries != 1 || got.ClaimsAfterDelivery != 0 {
		t.Fatalf("row after the commit = %+v", got)
	}
	if string(got.Payload) != `{"body":"new"}` {
		t.Fatalf("payload = %s, want the committed body", got.Payload)
	}
	if got.DeliveredAt.IsZero() || !got.DeliveryDeadline.After(got.DeliveredAt) {
		t.Fatalf("delivery stamps = %s / %s", got.DeliveredAt, got.DeliveryDeadline)
	}

	// Inside the open window the row is not deliverable again.
	if _, ok, err := store.CommitDelivering(ctx, "ws-1", "task-1", []byte(`{"body":"x"}`), window); err != nil || ok {
		t.Fatalf("in-window commit: ok=%v err=%v, want refused", ok, err)
	}

	// Past the window the re-arm exit makes it deliverable again, counted.
	mr.SetTime(time.Now().Add(2 * time.Minute))
	again, ok, err := store.CommitDelivering(ctx, "ws-1", "task-1", []byte(`{"body":"again"}`), window)
	if err != nil || !ok || again.Deliveries != 2 {
		t.Fatalf("re-delivery: ok=%v deliveries=%d err=%v, want the second commit", ok, again.Deliveries, err)
	}

	// A terminal row is never delivered again.
	terminal := coordTestEntry("task-2", `{"body":"z"}`)
	terminal.State = registry.StateTerminal
	if err := store.SetEntry(ctx, "ws-1", "task-2", terminal); err != nil {
		t.Fatalf("SetEntry terminal: %v", err)
	}
	if _, ok, err := store.CommitDelivering(ctx, "ws-1", "task-2", []byte(`{"body":"z"}`), window); err != nil || ok {
		t.Fatalf("terminal commit: ok=%v err=%v, want refused", ok, err)
	}
}

// TestCommitDecidedReport__KeepsTheFirstBody pins the once-only decided
// report: the first body is recorded, a later body never replaces it, an empty
// body is not a fact, and a missing row records nothing.
func TestCommitDecidedReport__KeepsTheFirstBody(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	if err := store.SetEntry(ctx, "ws-1", "task-1", coordTestEntry("task-1", `{"body":"x"}`)); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	got, ok, err := store.CommitDecidedReport(ctx, "ws-1", "task-1", []byte("first"))
	if err != nil || !ok || string(got.DecidedReport) != "first" {
		t.Fatalf("first report: ok=%v report=%q err=%v", ok, got.DecidedReport, err)
	}
	if _, ok, err := store.CommitDecidedReport(ctx, "ws-1", "task-1", []byte("second")); err != nil || ok {
		t.Fatalf("second report: ok=%v err=%v, want refused", ok, err)
	}
	stored, _, _ := store.GetEntry(ctx, "ws-1", "task-1")
	if string(stored.DecidedReport) != "first" {
		t.Fatalf("decided report = %q, want the first body", stored.DecidedReport)
	}
	if _, ok, err := store.CommitDecidedReport(ctx, "ws-1", "task-1", nil); err != nil || ok {
		t.Fatalf("empty report: ok=%v err=%v, want refused", ok, err)
	}
	if _, ok, err := store.CommitDecidedReport(ctx, "ws-1", "absent", []byte("body")); err != nil || ok {
		t.Fatalf("missing row: ok=%v err=%v, want refused", ok, err)
	}
}

// TestSettleNoResult__ClearsOnlyTheReportsOwnVerdict pins §4.4: the verdict
// is cleared only when it is still the one the report answered, and the settled
// record follows the cleared row.
func TestSettleNoResult__ClearsOnlyTheReportsOwnVerdict(t *testing.T) {
	ctx := context.Background()
	full, store, now, _ := coordTestStore(t)
	if _, err := store.EnqueueEntry(ctx, "ws-1", "task-1", coordTestEntry("task-1", `{"body":"x"}`)); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if _, _, err := store.CommitTerminal(ctx, "ws-1", "task-1", registry.ResultFailed, "job_failed", *now, *now); err != nil {
		t.Fatalf("CommitTerminal: %v", err)
	}

	// Another report's verdict is not this report's to clear.
	if got, ok, err := store.SettleNoResult(ctx, "ws-1", "task-1", registry.ResultCompleted); err != nil || ok || got.Result != registry.ResultFailed {
		t.Fatalf("foreign verdict: ok=%v result=%s err=%v, want untouched", ok, got.Result, err)
	}

	got, ok, err := store.SettleNoResult(ctx, "ws-1", "task-1", registry.ResultFailed)
	if err != nil || !ok {
		t.Fatalf("SettleNoResult: ok=%v err=%v", ok, err)
	}
	if got.Result != "" || got.FailureReason != "" {
		t.Fatalf("row = %+v, want the verdict and its attribution cleared", got)
	}
	settled, ok, err := full.GetSettled(ctx, "ws-1", "task-1")
	if err != nil || !ok || settled.Result != "" {
		t.Fatalf("settled record = %+v (ok=%v err=%v), want the cleared verdict", settled, ok, err)
	}

	// The same verdict cannot be cleared twice.
	if _, ok, err := store.SettleNoResult(ctx, "ws-1", "task-1", registry.ResultFailed); err != nil || ok {
		t.Fatalf("repeat settle: ok=%v err=%v, want refused", ok, err)
	}

	// A live row has no verdict to settle.
	if err := store.SetEntry(ctx, "ws-1", "task-2", coordTestEntry("task-2", `{"body":"y"}`)); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	if _, ok, err := store.SettleNoResult(ctx, "ws-1", "task-2", registry.ResultFailed); err != nil || ok {
		t.Fatalf("live row settle: ok=%v err=%v, want refused", ok, err)
	}
	if _, ok, err := store.SettleNoResult(ctx, "ws-1", "absent", registry.ResultFailed); err != nil || ok {
		t.Fatalf("missing row settle: ok=%v err=%v, want refused", ok, err)
	}
}

// TestDeleteEntry__RemovesTheRowQueueAndIndexes pins the full delete: the
// live row, its queue marker and both shared indexes disappear together, and a
// repeated delete of an absent row is a no-op.
func TestDeleteEntry__RemovesTheRowQueueAndIndexes(t *testing.T) {
	ctx := context.Background()
	full, store, _, _ := coordTestStore(t)
	entry := coordTestEntry("task-1", `{"body":"x"}`)
	if _, err := store.EnqueueEntry(ctx, "ws-1", "task-1", entry); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	// The claim's row write is what indexes the Job name and daemon id.
	if err := store.SetEntry(ctx, "ws-1", "task-1", entry); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	if _, ok, err := store.GetEntryByJob(ctx, "fm-task-1"); err != nil || !ok {
		t.Fatalf("job index before delete: ok=%v err=%v", ok, err)
	}
	if err := store.DeleteEntry(ctx, "ws-1", "task-1"); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	if _, ok, err := full.GetEntry(ctx, "ws-1", "task-1"); err != nil || ok {
		t.Fatalf("row survived delete: ok=%v err=%v", ok, err)
	}
	if depth, err := store.QueueDepth(ctx); err != nil || depth != 0 {
		t.Fatalf("queue depth = %d (err %v), want 0", depth, err)
	}
	if _, ok, err := store.GetEntryByJob(ctx, "fm-task-1"); err != nil || ok {
		t.Fatalf("job index survived delete: ok=%v err=%v", ok, err)
	}
	if _, ok, err := store.GetEntryByDaemon(ctx, "fm-task-1"); err != nil || ok {
		t.Fatalf("daemon index survived delete: ok=%v err=%v", ok, err)
	}
	if err := store.DeleteEntry(ctx, "ws-1", "task-1"); err != nil {
		t.Fatalf("repeated delete: %v", err)
	}
}

// TestSetEntry__DropsMovedIndexes pins the index move: when a rewritten row
// carries a different Job name or daemon id, the old index no longer resolves
// to the row that dropped it, while the new one does.
func TestSetEntry__DropsMovedIndexes(t *testing.T) {
	ctx := context.Background()
	_, store, _, mr := coordTestStore(t)
	first := coordTestEntry("task-1", `{"body":"x"}`)
	first.JobName, first.DaemonID = "fm-old", "daemon-old"
	if err := store.SetEntry(ctx, "ws-1", "task-1", first); err != nil {
		t.Fatalf("first SetEntry: %v", err)
	}
	second := coordTestEntry("task-1", `{"body":"x"}`)
	second.JobName, second.DaemonID = "fm-new", "daemon-new"
	if err := store.SetEntry(ctx, "ws-1", "task-1", second); err != nil {
		t.Fatalf("second SetEntry: %v", err)
	}
	for _, stale := range []string{"fm-old", "daemon-old"} {
		if _, ok, err := store.GetEntryByJob(ctx, stale); err != nil || ok {
			t.Fatalf("stale job index %q still resolves: ok=%v err=%v", stale, ok, err)
		}
	}
	if _, ok, err := store.GetEntryByJob(ctx, "fm-new"); err != nil || !ok {
		t.Fatalf("new job index: ok=%v err=%v", ok, err)
	}
	if _, ok, err := store.GetEntryByDaemon(ctx, "daemon-new"); err != nil || !ok {
		t.Fatalf("new daemon index: ok=%v err=%v", ok, err)
	}
	for _, key := range mr.Keys() {
		if strings.HasSuffix(key, "fm-old") || strings.HasSuffix(key, "daemon-old") {
			t.Fatalf("stale index key %q survived the rewrite", key)
		}
	}
}

// TestGetEntryByDaemon__ResolvesOnlyTheRowsOwnDaemonID pins the daemon-id lookup and
// its guards: the row's own daemon id must match the index, so a stale or
// malformed index never answers for another attempt.
func TestGetEntryByDaemon__ResolvesOnlyTheRowsOwnDaemonID(t *testing.T) {
	ctx := context.Background()
	s, store, _, mr := coordTestStore(t)
	if _, ok, err := store.GetEntryByDaemon(ctx, "daemon-absent"); err != nil || ok {
		t.Fatalf("missing daemon: ok=%v err=%v", ok, err)
	}
	entry := coordTestEntry("task-1", `{"body":"x"}`)
	entry.DaemonID = "daemon-1"
	if err := store.SetEntry(ctx, "ws-1", "task-1", entry); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	got, ok, err := store.GetEntryByDaemon(ctx, "daemon-1")
	if err != nil || !ok || got.TaskID != "task-1" {
		t.Fatalf("daemon lookup = %+v (ok=%v err=%v)", got, ok, err)
	}

	rs := s.(*redisStore)
	// A malformed index (no separator or an empty task id) is a miss.
	for _, raw := range []string{"ws-1", "ws-1\x00", "\x00task-1"} {
		if err := mr.Set(rs.daemonIndexKey("broken"), raw); err != nil {
			t.Fatalf("seed index: %v", err)
		}
		if _, ok, err := store.GetEntryByDaemon(ctx, "broken"); err != nil || ok {
			t.Fatalf("malformed index %q: ok=%v err=%v, want a miss", raw, ok, err)
		}
	}
	// A stale index pointing at a row whose daemon id moved is a miss.
	if err := mr.Set(rs.daemonIndexKey("daemon-stale"), "ws-1\x00task-1"); err != nil {
		t.Fatalf("seed stale index: %v", err)
	}
	if _, ok, err := store.GetEntryByDaemon(ctx, "daemon-stale"); err != nil || ok {
		t.Fatalf("stale daemon index: ok=%v err=%v, want a miss", ok, err)
	}
}
