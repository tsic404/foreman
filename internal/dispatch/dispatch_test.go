package dispatch

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/registry"
)

type leaseStub struct {
	ready bool
	err   error
	calls int

	mu     sync.Mutex
	failed []failedTask
}

func (l *leaseStub) ConfirmCleanup(context.Context, string, string) error { return nil }

type failedTask struct {
	WorkspaceID string
	TaskID      string
	Reason      string
}

func (l *leaseStub) PrepareLease(context.Context, string, string, string) (bool, error) {
	l.calls++
	return l.ready, l.err
}

func (l *leaseStub) FailTask(_ context.Context, workspaceID, taskID, reason string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failed = append(l.failed, failedTask{WorkspaceID: workspaceID, TaskID: taskID, Reason: reason})
	return nil
}

func (l *leaseStub) failedTasks() []failedTask {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]failedTask(nil), l.failed...)
}

type rig struct {
	disp  *Dispatcher
	reg   *registry.Registry
	lease *leaseStub
	now   *time.Time
}

func newRig(t *testing.T, cfg Config) *rig {
	t.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reg := registry.New(registry.WithClock(func() time.Time { return now }))
	lease := &leaseStub{ready: true}
	disp := New(cfg, reg, lease, nil, WithClock(func() time.Time { return now }))
	return &rig{disp: disp, reg: reg, lease: lease, now: &now}
}

// termRecorder records the terminal verdicts the dispatcher reports.
type termRecorder struct{ terminals []string }

func (m *termRecorder) TaskClaimed()               {}
func (m *termRecorder) TaskTerminal(result string) { m.terminals = append(m.terminals, result) }
func (m *termRecorder) InflightJobs(int)           {}
func (m *termRecorder) DuplicateDispatch()         {}
func (m *termRecorder) ClaimError(string)          {}
func (m *termRecorder) DeliveryClaim(string)       {}
func (m *termRecorder) DeliveryLatency(float64)    {}

func newRigWithMetrics(t *testing.T, cfg Config) (*rig, *termRecorder) {
	t.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reg := registry.New(registry.WithClock(func() time.Time { return now }))
	lease := &leaseStub{ready: true}
	rec := &termRecorder{}
	disp := New(cfg, reg, lease, rec, WithClock(func() time.Time { return now }))
	return &rig{disp: disp, reg: reg, lease: lease, now: &now}, rec
}

func (r *rig) daemon(id string, runtimes ...string) {
	r.reg.PutDaemon(registry.Daemon{ID: id, WorkspaceID: "ws", Runtimes: runtimes})
}

func task(id, issue, agent, runtimeID string) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{
		"id": id, "workspace_id": "ws", "issue_id": issue,
		"agent_id": agent, "runtime_id": runtimeID,
	})
	return raw
}

// A claimed task whose runtime no daemon serves must not sit in the queue
// forever: after the TTL the row is dropped so the server's lease can
// re-dispatch it, and the id stays claimable in case the runtime returns.
func TestOrphanRuntimeTaskIsDroppedAfterTheTTL(t *testing.T) {
	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}, Online: true})
	now := time.Now()
	disp := New(Config{OrphanRuntimeTTL: time.Minute}, reg, &leaseStub{}, nil)
	if err := reg.PutClaim(registry.TaskEntry{TaskID: "t-ghost", WorkspaceID: "ws", RuntimeID: "rt-unknown", ClaimedAt: now.Add(-2 * time.Minute)}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if err := disp.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, ok := reg.Get("t-ghost"); ok {
		t.Fatal("the undeliverable row must be dropped")
	}
	if reg.IsDone("ws", "t-ghost") {
		t.Fatal("the dropped id must stay claimable, not settled")
	}

	// A task whose runtime a daemon still serves is untouched.
	if err := reg.PutClaim(registry.TaskEntry{TaskID: "t-live", WorkspaceID: "ws", RuntimeID: "rt-1", ClaimedAt: now.Add(-2 * time.Minute)}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if err := disp.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, ok := reg.Get("t-live"); !ok {
		t.Fatal("a servable task must stay queued")
	}
}

func TestClaimPlanCountsIdleDaemonsAndTheirRuntimes(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1", "rt-2")
	r.daemon("b", "rt-2")
	r.reg.SetDaemonOffline("b")

	maxTasks, runtimes := r.disp.ClaimPlan("ws")
	if maxTasks != 1 {
		t.Fatalf("ClaimPlan maxTasks = %d, want 1", maxTasks)
	}
	if len(runtimes) != 2 || runtimes[0] != "rt-1" || runtimes[1] != "rt-2" {
		t.Fatalf("ClaimPlan runtimes = %v, want [rt-1 rt-2]", runtimes)
	}
}

func TestAffinityPinsIssueAgentToDaemon(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	// b polls first: the unpinned pair is bound to it.
	delivery, err := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1)
	if err != nil || !delivery.Delivered || len(delivery.Tasks) != 1 {
		t.Fatalf("Deliver b = %+v, %v", delivery, err)
	}
	key := registry.AffinityKey("ws", "issue-1", "agent-1")
	if got := r.reg.Affinity(key); got != "b" {
		t.Fatalf("affinity = %q, want b", got)
	}

	// The same pair now belongs to b: a must not steal it, even while b is
	// busy, because that is exactly the state b's disk holds.
	if err := r.disp.OnClaim(ctx, "ws", task("t2", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("a must not receive a task pinned to b")
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("b is busy and must claim nothing")
	}

	// Settle t1: b frees up and gets t2.
	r.disp.OnTerminal("t1", "complete")
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("a must still not receive t2")
	}
	if d, err := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); err != nil || !d.Delivered {
		t.Fatalf("Deliver b after settle = %+v, %v", d, err)
	}
}

func TestAffinityFallsBackWhenHolderIsOffline(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b must receive the unpinned task")
	}
	r.disp.OnTerminal("t1", "complete")

	r.reg.SetDaemonOffline("b")
	r.disp.DaemonOffline(context.Background(), "b")

	if err := r.disp.OnClaim(ctx, "ws", task("t2", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("a must take over the pair once b is offline")
	}
	if got := r.reg.Affinity(registry.AffinityKey("ws", "issue-1", "agent-1")); got != "a" {
		t.Fatalf("affinity = %q, want a", got)
	}
}

func TestClaimPlanCountsQueuedWorkFiledUnderAnAlias(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	payload, _ := json.Marshal(map[string]any{
		"id": "t1", "workspace_id": "ws-alias", "issue_id": "i",
		"agent_id": "agent", "runtime_id": "rt-1",
	})
	if err := r.disp.OnClaim(ctx, "ws-alias", payload); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	// The daemon's one slot is already spoken for by work the server filed
	// under the alias id; claiming more would over-subscribe the workspace.
	if maxTasks, _ := r.disp.ClaimPlan("ws"); maxTasks != 0 {
		t.Fatalf("ClaimPlan = %d, want 0: the alias queue already uses the slot", maxTasks)
	}
}

func TestConcurrentClaimsFromOneDaemonNeverExceedItsCapacity(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	for _, id := range []string{"t1", "t2", "t3", "t4", "t5"} {
		if err := r.disp.OnClaim(ctx, "ws", task(id, "issue-"+id, "agent", "rt-1")); err != nil {
			t.Fatalf("OnClaim %s: %v", id, err)
		}
	}

	const claims = 5
	const asked = 3
	var wg sync.WaitGroup
	ids := make(chan string, claims*asked)
	for i := 0; i < claims; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			delivery, err := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, asked)
			if err != nil {
				return
			}
			for _, raw := range delivery.Tasks {
				var payload struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(raw, &payload)
				ids <- payload.ID
			}
		}()
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]bool)
	for id := range ids {
		if seen[id] {
			t.Fatalf("%s was delivered twice", id)
		}
		seen[id] = true
	}
	if len(seen) != asked {
		t.Fatalf("delivered %d tasks, want exactly the %d the daemon asked for", len(seen), asked)
	}
	if got := r.reg.FreeSlots("a"); got != 0 {
		t.Fatalf("free slots = %d after filling, want 0", got)
	}
}

func TestDroppedStartedTaskIsFailedUpstream(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()

	// A started task dies with its daemon: the server must hear about it or
	// the run stays dispatched and its chat session waits behind it.
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("a must receive t1")
	}
	r.disp.OnStart("t1", "a")
	r.reg.SetDaemonOffline("a")
	r.disp.DaemonOffline(ctx, "a")

	failed := r.lease.failedTasks()
	if len(failed) != 1 || failed[0].TaskID != "t1" || failed[0].WorkspaceID != "ws" {
		t.Fatalf("failed reports = %+v, want t1 in ws", failed)
	}

	// An unstarted delivery only goes back to the queue: nothing ran, so no
	// upstream verdict is owed.
	if err := r.disp.OnClaim(ctx, "ws", task("t2", "issue-2", "agent-2", "rt-1")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b must receive t2")
	}
	r.reg.SetDaemonOffline("b")
	r.disp.DaemonOffline(ctx, "b")
	if got := len(r.lease.failedTasks()); got != 1 {
		t.Fatalf("fail reports = %d, want still 1 (unstarted work is requeued)", got)
	}
	if e, ok := r.reg.Get("t2"); !ok || e.State != registry.StatePending {
		t.Fatalf("t2 = %+v, want requeued pending", e)
	}
}

func TestRuntimeMismatchSkipsTask(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("c", "rt-2")
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-2")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("a does not serve rt-2")
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "c", []string{"rt-2"}, 1); !d.Delivered {
		t.Fatal("c serves rt-2 and must receive it")
	}
}

func TestAssignTimeoutReleasesTaskToQueue(t *testing.T) {
	r := newRig(t, Config{AssignTimeout: time.Minute, ReconcileInterval: time.Second})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	*r.now = r.now.Add(2 * time.Minute)
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	e, ok := r.reg.Get("t1")
	if !ok || e.State != registry.StatePending || e.DaemonID != "" {
		t.Fatalf("task = %+v, want pending after the assign timeout", e)
	}
}

func TestLeaseRenewalAndVanishedTask(t *testing.T) {
	r := newRig(t, Config{ReconcileInterval: time.Second})
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if r.lease.calls != 1 {
		t.Fatalf("PrepareLease calls = %d, want 1", r.lease.calls)
	}
	if e, _ := r.reg.Get("t1"); e.LeaseKeepUntil.IsZero() {
		t.Fatal("ready lease must be recorded")
	}

	r.lease.err = ErrTaskNotFound
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, ok := r.reg.Get("t1"); ok {
		t.Fatal("vanished task must leave the queue")
	}
	if !r.reg.IsDone("ws", "t1") {
		t.Fatal("vanished task must be remembered as settled")
	}
}

func TestSilentDaemonIsExpiredAndItsWorkRequeued(t *testing.T) {
	r := newRig(t, Config{HeartbeatTimeout: time.Minute, ReconcileInterval: time.Second})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	*r.now = r.now.Add(2 * time.Minute)
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if d, ok := r.reg.Daemon("a"); !ok || d.Online {
		t.Fatalf("daemon = %+v, want offline", d)
	}
	e, ok := r.reg.Get("t1")
	if !ok || e.State != registry.StatePending {
		t.Fatalf("task = %+v, want requeued after the daemon went silent", e)
	}
}

func TestDeliveryFillsTheSlotsADaemonAsksFor(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	for _, id := range []string{"t1", "t2"} {
		if err := r.disp.OnClaim(ctx, "ws", task(id, "issue-"+id, "agent", "rt-1")); err != nil {
			t.Fatalf("OnClaim %s: %v", id, err)
		}
	}
	d, err := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 10)
	if err != nil || len(d.Tasks) != 2 {
		t.Fatalf("Deliver = %+v, %v; want both queued tasks (the daemon asked for 10)", d, err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 10); d.Delivered {
		t.Fatal("a daemon at capacity must receive nothing")
	}
	if err := r.disp.OnClaim(ctx, "ws", task("t3", "issue-t3", "agent", "rt-1")); err != nil {
		t.Fatalf("OnClaim t3: %v", err)
	}
	r.disp.OnTerminal("t1", "complete")
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 10); !d.Delivered || len(d.Tasks) != 1 {
		t.Fatalf("after one slot frees Deliver = %+v, want t3", d)
	}
}

func TestOneDaemonCannotDrainTheQueueWhenOthersCanWork(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()
	ids := []string{"t1", "t2", "t3", "t4"}
	for _, id := range ids {
		if err := r.disp.OnClaim(ctx, "ws", task(id, "issue-"+id, "agent", "rt-1")); err != nil {
			t.Fatalf("OnClaim %s: %v", id, err)
		}
	}
	first, err := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 10)
	if err != nil {
		t.Fatalf("Deliver a: %v", err)
	}
	if got := len(first.Tasks); got != 2 {
		t.Fatalf("a received %d tasks, want an even share of 2", got)
	}
	// The rest reaches the other daemon instead of a draining the queue.
	delivered := len(first.Tasks)
	for _, daemon := range []string{"b", "a", "b"} {
		d, err := r.disp.Deliver(ctx, "ws", daemon, []string{"rt-1"}, 10)
		if err != nil {
			t.Fatalf("Deliver %s: %v", daemon, err)
		}
		delivered += len(d.Tasks)
	}
	if delivered != len(ids) {
		t.Fatalf("delivered %d of %d tasks", delivered, len(ids))
	}
}

func TestSingleSlotDaemonGetsOneTaskAndReportsCapacity(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	for _, id := range []string{"t1", "t2"} {
		if err := r.disp.OnClaim(ctx, "ws", task(id, "issue-"+id, "agent", "rt-1")); err != nil {
			t.Fatalf("OnClaim %s: %v", id, err)
		}
	}
	d, err := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1)
	if err != nil || len(d.Tasks) != 1 {
		t.Fatalf("Deliver = %+v, %v; want exactly one task", d, err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("a single-slot daemon must receive nothing while its task runs")
	}
	if maxTasks, _ := r.disp.ClaimPlan("ws"); maxTasks != 0 {
		t.Fatalf("ClaimPlan = %d, want 0: the only daemon is full", maxTasks)
	}
}

func TestClaimPlanDoesNotLetABusyPinBlockUnrelatedRuntimes(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	r.daemon("c", "rt-2")
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b must take the unpinned task")
	}
	if err := r.disp.OnClaim(ctx, "ws", task("t2", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}

	maxTasks, runtimes := r.disp.ClaimPlan("ws")
	if maxTasks != 2 {
		t.Fatalf("ClaimPlan maxTasks = %d, want 2: a and c are free, t2 waits on busy b", maxTasks)
	}
	if len(runtimes) != 2 || runtimes[0] != "rt-1" || runtimes[1] != "rt-2" {
		t.Fatalf("ClaimPlan runtimes = %v, want [rt-1 rt-2]", runtimes)
	}
}

func TestConcurrentPollsDoNotSplitOnePairAcrossDaemons(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()
	for _, id := range []string{"t1", "t2"} {
		if err := r.disp.OnClaim(ctx, "ws", task(id, "issue-1", "agent-1", "rt-1")); err != nil {
			t.Fatalf("OnClaim %s: %v", id, err)
		}
	}

	type answer struct {
		daemon    string
		delivered bool
		taskID    string
	}
	results := make(chan answer, 2)
	var wg sync.WaitGroup
	for _, daemonID := range []string{"a", "b"} {
		wg.Add(1)
		go func(daemonID string) {
			defer wg.Done()
			d, _ := r.disp.Deliver(ctx, "ws", daemonID, []string{"rt-1"}, 1)
			out := answer{daemon: daemonID, delivered: d.Delivered}
			if d.Delivered {
				var payload struct {
					ID string `json:"id"`
				}
				_ = json.Unmarshal(d.Tasks[0], &payload)
				out.taskID = payload.ID
			}
			results <- out
		}(daemonID)
	}
	wg.Wait()
	close(results)

	var winner answer
	for got := range results {
		if got.delivered {
			if winner.daemon != "" {
				t.Fatalf("both daemons received a task of one pair: %+v and %+v", winner, got)
			}
			winner = got
		}
	}
	if winner.daemon == "" {
		t.Fatal("no daemon received a task")
	}
	key := registry.AffinityKey("ws", "issue-1", "agent-1")
	if got := r.reg.Affinity(key); got != winner.daemon {
		t.Fatalf("affinity = %q, want the winner %q", got, winner.daemon)
	}
	r.disp.OnTerminal(winner.taskID, "complete")
	loser := "a"
	if winner.daemon == "a" {
		loser = "b"
	}
	if d, _ := r.disp.Deliver(ctx, "ws", loser, []string{"rt-1"}, 1); d.Delivered {
		t.Fatalf("loser %s took the pair's second task", loser)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", winner.daemon, []string{"rt-1"}, 1); !d.Delivered {
		t.Fatalf("winner %s did not receive the pair's second task", winner.daemon)
	}
}

func taskModel(id, issue, agent, runtimeID, model string) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{
		"id": id, "workspace_id": "ws", "issue_id": issue,
		"agent_id": agent, "runtime_id": runtimeID,
		"agent": map[string]any{"model": model},
	})
	return raw
}

func TestModelDiscoveryConstrainsPlacement(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	r.reg.SetDaemonModels("a", "rt-1", []registry.Model{
		{ID: "kimi", Provider: "omp", Authoritative: true},
	}, *r.now)
	r.reg.SetDaemonModels("b", "rt-1", []registry.Model{
		{ID: "other", Provider: "omp", Authoritative: true},
	}, *r.now)
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", taskModel("t1", "issue-1", "agent-1", "rt-1", "kimi")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("b does not advertise kimi; a does, so b must skip")
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("a advertises kimi and must receive the task")
	}

	r.daemon("c", "rt-1")
	if err := r.disp.OnClaim(ctx, "ws", taskModel("t2", "issue-2", "agent-2", "rt-1", "missing")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "c", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("no daemon advertises the model; the task must still be delivered")
	}
}

func TestModelMismatchBreaksABusyPin(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	r.reg.SetDaemonModels("a", "rt-1", []registry.Model{
		{ID: "kimi", Provider: "omp", Authoritative: true},
	}, *r.now)
	r.reg.SetDaemonModels("b", "rt-1", []registry.Model{
		{ID: "other", Provider: "omp", Authoritative: true},
	}, *r.now)
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", taskModel("t1", "issue-1", "agent-1", "rt-1", "kimi")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("a must take the kimi task")
	}
	// The pair is pinned to busy a, but a cannot run the other model and b can.
	if err := r.disp.OnClaim(ctx, "ws", taskModel("t2", "issue-1", "agent-1", "rt-1", "other")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b advertises the model; the pin to a must not block it")
	}
	if got := r.reg.Affinity(registry.AffinityKey("ws", "issue-1", "agent-1")); got != "b" {
		t.Fatalf("affinity = %q, want b", got)
	}
}

func TestWaitLocalDirectoryIsExemptFromAssignTimeout(t *testing.T) {
	r := newRig(t, Config{AssignTimeout: time.Minute, ReconcileInterval: time.Second})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	r.disp.OnWaitLocalDir("t1")
	*r.now = r.now.Add(2 * time.Minute)
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	e, ok := r.reg.Get("t1")
	if !ok || e.State != registry.StateAssigned || e.DaemonID != "a" {
		t.Fatalf("task = %+v, want still assigned while parked on the local-directory lock", e)
	}
}

func taskChatModel(id, chat, agent, runtimeID, model string) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{
		"id": id, "workspace_id": "ws", "chat_session_id": chat,
		"agent_id": agent, "runtime_id": runtimeID,
		"agent": map[string]any{"model": model},
	})
	return raw
}

func TestChatAffinityPinsChatSessionToDaemon(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	ctx := context.Background()

	if err := r.disp.OnClaim(ctx, "ws", taskChatModel("t1", "chat-1", "agent-1", "rt-1", "")); err != nil {
		t.Fatalf("OnClaim t1: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b must take the unpinned chat task")
	}
	r.disp.OnTerminal("t1", "complete")

	if err := r.disp.OnClaim(ctx, "ws", taskChatModel("t2", "chat-1", "agent-1", "rt-1", "")); err != nil {
		t.Fatalf("OnClaim t2: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); d.Delivered {
		t.Fatal("a must not steal a chat pinned to b")
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("b must receive the continuation of its chat")
	}
	r.disp.OnTerminal("t2", "complete")

	// The same agent in another conversation is a different affinity domain.
	if err := r.disp.OnClaim(ctx, "ws", taskChatModel("t3", "chat-2", "agent-1", "rt-1", "")); err != nil {
		t.Fatalf("OnClaim t3: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("a must take the other chat")
	}
	if got := r.reg.Affinity(registry.AffinityKeyFor("ws", "", "chat-1", "agent-1")); got != "b" {
		t.Fatalf("chat-1 affinity = %q, want b", got)
	}
	if got := r.reg.Affinity(registry.AffinityKeyFor("ws", "", "chat-2", "agent-1")); got != "a" {
		t.Fatalf("chat-2 affinity = %q, want a", got)
	}
}

func TestChatAffinityFollowsModelWithinRuntime(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-1")
	r.daemon("c", "rt-2")
	r.reg.SetDaemonModels("a", "rt-1", []registry.Model{
		{ID: "m1", Provider: "omp", Authoritative: true},
	}, *r.now)
	r.reg.SetDaemonModels("b", "rt-1", []registry.Model{
		{ID: "m2", Provider: "omp", Authoritative: true},
	}, *r.now)
	r.reg.SetDaemonModels("c", "rt-2", []registry.Model{
		{ID: "m2", Provider: "omp", Authoritative: true},
	}, *r.now)
	ctx := context.Background()
	claim := func(taskID, model string) {
		t.Helper()
		if err := r.disp.OnClaim(ctx, "ws", taskChatModel(taskID, "chat-1", "agent-1", "rt-1", model)); err != nil {
			t.Fatalf("OnClaim %s: %v", taskID, err)
		}
	}
	runtimes := map[string]string{"a": "rt-1", "b": "rt-1", "c": "rt-2"}
	deliver := func(daemon string) bool {
		t.Helper()
		d, err := r.disp.Deliver(ctx, "ws", daemon, []string{runtimes[daemon]}, 1)
		if err != nil {
			t.Fatalf("Deliver %s: %v", daemon, err)
		}
		return d.Delivered
	}

	claim("t1", "m1")
	if !deliver("a") {
		t.Fatal("a must take the m1 chat task")
	}
	r.disp.OnTerminal("t1", "complete")

	// Same chat, model only on b: the pin moves within the runtime. c holds
	// the model too but backs a different runtime and must not take it.
	claim("t2", "m2")
	if deliver("a") {
		t.Fatal("a does not advertise m2; the task must move")
	}
	if deliver("c") {
		t.Fatal("c backs rt-2, not the task's rt-1")
	}
	if !deliver("b") {
		t.Fatal("b advertises m2 in the task's runtime")
	}
	r.disp.OnTerminal("t2", "complete")

	// The pin follows the model again: b lacks m1, a has it.
	claim("t3", "m1")
	if deliver("b") {
		t.Fatal("b does not advertise m1")
	}
	if !deliver("a") {
		t.Fatal("a advertises m1")
	}
	if got := r.reg.Affinity(registry.AffinityKeyFor("ws", "", "chat-1", "agent-1")); got != "a" {
		t.Fatalf("affinity = %q, want a after the model move", got)
	}
}

func TestDifferentRuntimeModelDoesNotCountAsRuntimeSupport(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	r.daemon("b", "rt-2")
	r.reg.SetDaemonModels("a", "rt-1", []registry.Model{
		{ID: "other", Provider: "omp", Authoritative: true},
	}, *r.now)
	r.reg.SetDaemonModels("b", "rt-2", []registry.Model{
		{ID: "kimi", Provider: "omp", Authoritative: true},
	}, *r.now)
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", taskChatModel("t1", "chat-1", "agent-1", "rt-1", "kimi")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "b", []string{"rt-2"}, 1); d.Delivered {
		t.Fatal("b must not take a task for rt-1")
	}
	// No daemon of rt-1 advertises kimi; the documented fallback lets the
	// runtime's daemon fail the task instead of stalling the queue forever.
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("the rt-1 daemon must receive the task so the missing model fails there")
	}
}

func TestClaimWorkspaceAliasIsTolerated(t *testing.T) {
	r := newRig(t, Config{})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "alias-ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim with an aliased claim workspace: %v", err)
	}
	e, ok := r.reg.Get("t1")
	if !ok || e.WorkspaceID != "ws" {
		t.Fatalf("task = %+v, want the payload's canonical workspace ws", e)
	}
}

// A run cancelled before delivery never reports, so its held row must not stay
// pending forever once the server stops renewing the lease.
func TestLeaseLapsedTaskIsDroppedAfterTheTTL(t *testing.T) {
	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}, Online: true})
	now := time.Now()
	disp := New(Config{LeaseLapseTTL: time.Minute}, reg, &leaseStub{ready: false}, nil)
	if err := reg.PutClaim(registry.TaskEntry{TaskID: "t-cancelled", WorkspaceID: "ws", RuntimeID: "rt-1", ClaimedAt: now.Add(-2 * time.Minute)}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if err := disp.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if _, ok := reg.Get("t-cancelled"); ok {
		t.Fatal("the lapsed row must be dropped")
	}
	if reg.IsDone("ws", "t-cancelled") {
		t.Fatal("the dropped id must stay claimable, not settled")
	}
}

// A task whose daemon went silent is failed upstream, and that failure is a
// terminal result: tasks_total is the success-rate source, so it must not stay
// at zero while forward_total{fail} rises.
func TestSilentDaemonFailureCountsAsTerminal(t *testing.T) {
	r, rec := newRigWithMetrics(t, Config{HeartbeatTimeout: time.Minute, ReconcileInterval: time.Second})
	r.daemon("a", "rt-1")
	ctx := context.Background()
	if err := r.disp.OnClaim(ctx, "ws", task("t1", "issue-1", "agent-1", "rt-1")); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if d, _ := r.disp.Deliver(ctx, "ws", "a", []string{"rt-1"}, 1); !d.Delivered {
		t.Fatal("delivery failed")
	}
	if _, ok := r.reg.MarkStarted("t1", "a", *r.now); !ok {
		t.Fatal("MarkStarted failed")
	}
	*r.now = r.now.Add(2 * time.Minute)
	if err := r.disp.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := r.lease.failedTasks(); len(got) != 1 || got[0].TaskID != "t1" {
		t.Fatalf("failed upstream = %+v, want t1", got)
	}
	if len(rec.terminals) != 1 || rec.terminals[0] != "failed" {
		t.Fatalf("terminal results = %v, want [failed]", rec.terminals)
	}
}
