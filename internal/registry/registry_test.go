package registry

import (
	"testing"
	"time"
)

func fixedClock(t *testing.T) (*Registry, *time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reg := New(WithClock(func() time.Time { return now }))
	return reg, &now
}

func TestClaimAssignTerminalReleasesDaemon(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})

	if err := reg.PutClaim(TaskEntry{
		TaskID: "t1", WorkspaceID: "ws", RuntimeID: "rt-1", Payload: []byte(`{"id":"t1"}`),
	}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if free := reg.FreeSlots("a"); free != 1 {
		t.Fatalf("FreeSlots = %d, want 1 before assignment", free)
	}
	if got := reg.PendingCount("ws"); got != 1 {
		t.Fatalf("PendingCount = %d, want 1", got)
	}
	if _, ok := reg.Assign("t1", "a", *now); !ok {
		t.Fatal("Assign failed")
	}
	if free := reg.FreeSlots("a"); free != 0 {
		t.Fatalf("FreeSlots = %d, want 0 while the task is assigned", free)
	}
	if idle := reg.DaemonsWithFreeSlots("ws"); len(idle) != 0 {
		t.Fatalf("free-slot daemons = %v, want none", idle)
	}
	reg.MarkStarted("t1", "a", *now)
	if e, _ := reg.Get("t1"); e.State != StateRunning {
		t.Fatalf("state = %s, want running", e.State)
	}
	if _, first, err := reg.MarkTerminal("t1", ResultCompleted, *now); err != nil || !first {
		t.Fatalf("MarkTerminal = first %v err %v", first, err)
	}
	if _, ok := reg.Get("t1"); ok {
		t.Fatal("terminal task must leave the live table")
	}
	if !reg.IsDone("ws", "t1") {
		t.Fatal("terminal task must enter the settled index")
	}
	if idle := reg.DaemonsWithFreeSlots("ws"); len(idle) != 1 {
		t.Fatalf("free-slot daemons = %v, want the daemon back", idle)
	}
	if _, ok := reg.SettledInWorkspace("ws", "t1"); !ok {
		t.Fatal("SettledInWorkspace must answer inside retention")
	}
}

// A start report that arrives after the assign timeout released the task must
// bind the run again. Leaving DaemonID empty made a running row no daemon
// owned: no lease renewal, no release, never delivered again.
func TestLateStartRebindsTheRunToTheDaemonThatReportedIt(t *testing.T) {
	reg := New()
	now := time.Now()
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}, Online: true})
	reg.PutDaemon(Daemon{ID: "b", WorkspaceID: "ws", Runtimes: []string{"rt-1"}, Online: true})
	if err := reg.PutClaim(TaskEntry{TaskID: "t1", WorkspaceID: "ws", RuntimeID: "rt-1"}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if _, ok := reg.Assign("t1", "a", now); !ok {
		t.Fatal("Assign failed")
	}
	if !reg.ReleaseUnstarted("t1", now) {
		t.Fatal("ReleaseUnstarted failed")
	}

	e, ok := reg.MarkStarted("t1", "a", now)
	if !ok {
		t.Fatal("MarkStarted must accept the late report")
	}
	if e.DaemonID != "a" || e.State != StateRunning {
		t.Fatalf("entry = %+v, want running on a", e)
	}
	if free := reg.FreeSlots("a"); free != 0 {
		t.Fatalf("FreeSlots(a) = %d, the rebound run must consume the only slot", free)
	}

	// A start from the daemon that no longer holds the task must not steal it.
	if _, ok := reg.MarkStarted("t1", "b", now); ok {
		t.Fatal("a late start from another daemon must not take the row")
	}
	if e, _ := reg.Get("t1"); e.DaemonID != "a" {
		t.Fatalf("owner = %q, want a", e.DaemonID)
	}
}

func TestRuntimeWorkspaceFollowsTheRegistrationAnswer(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a@ws1", WorkspaceID: "ws1", Runtimes: []string{"rt-1"}})
	if ws, ok := reg.RuntimeWorkspace("rt-1"); !ok || ws != "ws1" {
		t.Fatalf("RuntimeWorkspace = %q,%v, want ws1", ws, ok)
	}

	// A claim resolved for another row may add the same id there; that is not
	// evidence about which workspace the runtime belongs to.
	reg.PutDaemon(Daemon{ID: "b@ws2", WorkspaceID: "ws2"})
	reg.AddDaemonRuntime("b@ws2", "rt-1", *now)
	if ws, _ := reg.RuntimeWorkspace("rt-1"); ws != "ws1" {
		t.Fatalf("RuntimeWorkspace = %q after an alias row, want ws1", ws)
	}

	// A genuine re-registration under another workspace is authoritative.
	reg.PutDaemon(Daemon{ID: "c@ws3", WorkspaceID: "ws3", Runtimes: []string{"rt-1"}})
	if ws, _ := reg.RuntimeWorkspace("rt-1"); ws != "ws3" {
		t.Fatalf("RuntimeWorkspace = %q after re-registration, want ws3", ws)
	}

	// Removing the runtime everywhere drops the mapping.
	reg.RemoveDaemonRuntimes("a@ws1", []string{"rt-1"})
	reg.RemoveDaemonRuntimes("b@ws2", []string{"rt-1"})
	reg.RemoveDaemonRuntimes("c@ws3", []string{"rt-1"})
	if _, ok := reg.RuntimeWorkspace("rt-1"); ok {
		t.Fatal("RuntimeWorkspace still resolves a runtime no row holds")
	}
}

func TestForeignRuntimeIsNotCarriedOnAnotherWorkspaceRow(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "d@ws1", WorkspaceID: "ws1", Runtimes: []string{"rt-1"}})
	reg.PutDaemon(Daemon{ID: "d@ws2", WorkspaceID: "ws2", Runtimes: []string{"rt-2"}})

	// A claim resolved for ws-2 names rt-1 as well; carrying it there would
	// name a runtime the server knows under another workspace and its claim
	// would come back empty forever.
	reg.AddDaemonRuntime("d@ws2", "rt-1", *now)
	d, _ := reg.Daemon("d@ws2")
	if d.HoldsRuntime("rt-1") {
		t.Fatal("ws-2 row carries a runtime registered under ws-1")
	}
	if ws, _ := reg.RuntimeWorkspace("rt-1"); ws != "ws1" {
		t.Fatalf("RuntimeWorkspace(rt-1) = %q, want ws1", ws)
	}
}

func TestOfflineTasksReququesUnstartedDropsRunning(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})
	for _, id := range []string{"t-assigned", "t-running"} {
		if err := reg.PutClaim(TaskEntry{TaskID: id, WorkspaceID: "ws", RuntimeID: "rt-1"}); err != nil {
			t.Fatalf("PutClaim %s: %v", id, err)
		}
		if _, ok := reg.Assign(id, "a", *now); !ok {
			t.Fatalf("Assign %s failed", id)
		}
	}
	reg.MarkStarted("t-running", "a", *now)

	requeued, dropped := reg.OfflineTasks("a")
	if len(requeued) != 1 || requeued[0] != "t-assigned" {
		t.Fatalf("requeued = %v, want [t-assigned]", requeued)
	}
	if len(dropped) != 1 || dropped[0] != "t-running" {
		t.Fatalf("dropped = %v, want [t-running]", dropped)
	}
	if e, ok := reg.Get("t-assigned"); !ok || e.State != StatePending || e.DaemonID != "" {
		t.Fatalf("assigned-unstarted task = %+v, want pending and unbound", e)
	}
	if _, ok := reg.Get("t-running"); ok {
		t.Fatal("running task must be dropped locally")
	}
	if !reg.IsDone("ws", "t-running") {
		t.Fatal("dropped running task must stay settled")
	}
}

func TestAffinityKeyRequiresBothIdentities(t *testing.T) {
	if AffinityKey("ws", "", "agent") != "" {
		t.Fatal("key without issue must be empty")
	}
	if AffinityKey("ws", "issue", "") != "" {
		t.Fatal("key without agent must be empty")
	}
	key := AffinityKey("ws", "issue", "agent")
	if key == "" {
		t.Fatal("complete triple must have a key")
	}
	reg, now := fixedClock(t)
	reg.SetAffinity(key, "a", *now)
	if got := reg.Affinity(key); got != "a" {
		t.Fatalf("Affinity = %q, want a", got)
	}
	reg.PruneAffinity(now.Add(affinityRetention + time.Hour))
	if got := reg.Affinity(key); got != "" {
		t.Fatalf("expired affinity = %q, want empty", got)
	}
}

func TestExpireStaleAndRuntimeUnion(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1", "rt-2"}})
	reg.PutDaemon(Daemon{ID: "b", WorkspaceID: "ws", Runtimes: []string{"rt-2", "rt-3"}})

	got := reg.RuntimeIDsInWorkspace("ws", true)
	want := []string{"rt-1", "rt-2", "rt-3"}
	if len(got) != len(want) {
		t.Fatalf("runtime union = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("runtime union = %v, want %v", got, want)
		}
	}

	*now = now.Add(2 * time.Minute)
	expired := reg.ExpireStale(*now, time.Minute)
	if len(expired) != 2 {
		t.Fatalf("expired = %v, want both daemons", expired)
	}
	if got := reg.RuntimeIDsInWorkspace("ws", true); len(got) != 0 {
		t.Fatalf("online runtime union = %v, want empty", got)
	}
}

// A bogus claim limit must not inflate the capacity Foreman learns: the value
// feeds the upstream claim's max_tasks.
func TestObservedCapacityIsBounded(t *testing.T) {
	r := New()
	r.PutDaemon(Daemon{ID: "d1", WorkspaceID: "ws", Online: true})
	r.ObserveDaemonCapacity("d1", 1_000_000_000)
	if d, _ := r.Daemon("d1"); d.Capacity != maxObservedCapacity {
		t.Fatalf("capacity = %d, want %d", d.Capacity, maxObservedCapacity)
	}
	r.ObserveDaemonCapacity("d1", 20)
	if d, _ := r.Daemon("d1"); d.Capacity != maxObservedCapacity {
		t.Fatalf("a smaller claim shrank the estimate: %d", d.Capacity)
	}
}

func TestRemoveDaemonRuntimesKeepsRemainingOnes(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1", "rt-2"}})
	if err := reg.PutClaim(TaskEntry{TaskID: "t1", WorkspaceID: "ws", RuntimeID: "rt-1"}); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if _, ok := reg.Assign("t1", "a", *now); !ok {
		t.Fatal("Assign failed")
	}

	d, ok := reg.RemoveDaemonRuntimes("a", []string{"rt-1"})
	if !ok || !d.Online {
		t.Fatalf("daemon = %+v, want online", d)
	}
	if len(d.Runtimes) != 1 || d.Runtimes[0] != "rt-2" {
		t.Fatalf("runtimes = %v, want [rt-2]", d.Runtimes)
	}
	requeued, dropped := reg.OfflineTasksForRuntime("a", "rt-1")
	if len(requeued) != 1 || requeued[0] != "t1" || len(dropped) != 0 {
		t.Fatalf("release = %v/%v, want t1 requeued", requeued, dropped)
	}
	if e, _ := reg.Get("t1"); e.State != StatePending || e.DaemonID != "" {
		t.Fatalf("task = %+v, want pending", e)
	}
}

func TestModelDiscoveryAggregatesPerRuntime(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})
	reg.PutDaemon(Daemon{ID: "b", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})
	reg.SetDaemonModels("a", "rt-1", []Model{
		{ID: "kimi", Label: "Kimi", Provider: "omp", Authoritative: true},
	}, *now)
	reg.SetDaemonModels("b", "rt-1", []Model{
		{ID: "other", Label: "Other", Provider: "omp", Authoritative: true},
	}, *now)

	if supported, known := reg.DaemonSupportsModel("a", "rt-1", "kimi"); !supported || !known {
		t.Fatalf("a supports kimi = %v/%v, want true/true", supported, known)
	}
	if supported, known := reg.DaemonSupportsModel("b", "rt-1", "kimi"); supported || !known {
		t.Fatalf("b supports kimi = %v/%v, want false/true", supported, known)
	}
	if supported, known := reg.DaemonSupportsModel("a", "rt-1", "omp/kimi"); !supported || !known {
		t.Fatalf("provider-prefixed selector = %v/%v, want true/true", supported, known)
	}
	if supported, known := reg.DaemonSupportsModel("a", "rt-2", "kimi"); supported || known {
		t.Fatalf("unknown runtime = %v/%v, want false/false", supported, known)
	}

	groups := reg.RuntimeGroups("ws")
	if len(groups) != 1 || groups[0].RuntimeID != "rt-1" {
		t.Fatalf("groups = %+v, want one rt-1", groups)
	}
	if len(groups[0].Daemons) != 2 {
		t.Fatalf("group daemons = %v, want both", groups[0].Daemons)
	}
	if len(groups[0].Models) != 2 {
		t.Fatalf("group models = %+v, want union of two", groups[0].Models)
	}
}

func TestFallbackModelCatalogIsNotAuthoritative(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})
	reg.SetDaemonModels("a", "rt-1", []Model{
		{ID: "kimi", Provider: "omp", Authoritative: false},
	}, *now)
	if supported, known := reg.DaemonSupportsModel("a", "rt-1", "kimi"); supported || known {
		t.Fatalf("fallback catalog = %v/%v, want unused for dispatch", supported, known)
	}
}

func TestAffinityKeyForChatSession(t *testing.T) {
	if AffinityKeyFor("ws", "", "", "agent") != "" {
		t.Fatal("task with no issue or chat must have no affinity key")
	}
	if AffinityKeyFor("ws", "", "chat", "") != "" {
		t.Fatal("key without agent must be empty")
	}
	one := AffinityKeyFor("ws", "", "chat-1", "agent")
	two := AffinityKeyFor("ws", "", "chat-2", "agent")
	if one == "" || two == "" || one == two {
		t.Fatalf("chat keys = %q, %q; want distinct non-empty keys", one, two)
	}
	if AffinityKeyFor("ws", "issue", "chat", "agent") == one {
		t.Fatal("an issue task must not share a chat session's affinity key")
	}
	if AffinityKey("ws", "", "agent") != "" {
		t.Fatal("the issue-only key must stay empty for a chat task")
	}
}

func TestRuntimeGroupsSeparateDistinctRuntimes(t *testing.T) {
	reg, now := fixedClock(t)
	reg.PutDaemon(Daemon{ID: "a", WorkspaceID: "ws", Runtimes: []string{"rt-1"}})
	reg.PutDaemon(Daemon{ID: "b", WorkspaceID: "ws", Runtimes: []string{"rt-2"}})
	reg.SetDaemonModels("a", "rt-1", []Model{
		{ID: "kimi", Provider: "omp", Authoritative: true},
	}, *now)
	reg.SetDaemonModels("b", "rt-2", []Model{
		{ID: "kimi", Provider: "omp", Authoritative: true},
	}, *now)

	groups := reg.RuntimeGroups("ws")
	if len(groups) != 2 {
		t.Fatalf("groups = %+v, want one per runtime", groups)
	}
	for _, group := range groups {
		if len(group.Daemons) != 1 || len(group.Models) != 1 {
			t.Fatalf("group %s = %+v, want one daemon and one model", group.RuntimeID, group)
		}
	}
	if supported, known := reg.DaemonSupportsModel("a", "rt-1", "kimi"); !supported || !known {
		t.Fatalf("a/rt-1 kimi = %v/%v", supported, known)
	}
	if supported, known := reg.DaemonSupportsModel("a", "rt-2", "kimi"); supported || known {
		t.Fatalf("a/rt-2 kimi = %v/%v, want no cross-runtime support", supported, known)
	}
}
