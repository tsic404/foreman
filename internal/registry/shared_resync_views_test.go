package registry

import (
	"context"
	"errors"
	"testing"
	"time"
)

// sharedViewStore is the shared face of one takeover resync plus the
// partitioned reads. The embedded interface keeps the fixture free of the
// unrelated coordination methods; every method the tested paths call is
// overridden below.
type sharedViewStore struct {
	SharedStore

	entries    []TaskEntry
	settled    []TaskEntry
	revoked    map[string]map[string]time.Time
	entriesErr error
	settledErr error
	revokedErr error

	getFn      func(ws, taskID string) (TaskEntry, bool, error)
	byJobFn    func(jobName string) (TaskEntry, bool, error)
	settledFn  func(ws, taskID string) (TaskEntry, bool, error)
	lastListAt []string
}

func (s *sharedViewStore) Shared() bool { return true }

func (s *sharedViewStore) ListEntries(context.Context) ([]TaskEntry, error) {
	if s.entriesErr != nil {
		return nil, s.entriesErr
	}
	return s.entries, nil
}

func (s *sharedViewStore) ListSettled(context.Context) ([]TaskEntry, error) {
	if s.settledErr != nil {
		return nil, s.settledErr
	}
	return s.settled, nil
}

func (s *sharedViewStore) ListRevoked(context.Context) (map[string]map[string]time.Time, error) {
	if s.revokedErr != nil {
		return nil, s.revokedErr
	}
	return s.revoked, nil
}

func (s *sharedViewStore) GetEntry(_ context.Context, ws, taskID string) (TaskEntry, bool, error) {
	if s.getFn != nil {
		return s.getFn(ws, taskID)
	}
	return TaskEntry{}, false, nil
}

func (s *sharedViewStore) GetEntryByJob(_ context.Context, jobName string) (TaskEntry, bool, error) {
	if s.byJobFn != nil {
		return s.byJobFn(jobName)
	}
	return TaskEntry{}, false, nil
}

func (s *sharedViewStore) GetEntryByDaemon(_ context.Context, daemonID string) (TaskEntry, bool, error) {
	return TaskEntry{}, false, nil
}

// The StateStore-only methods keep the fixture assignable to WithStateStore.

func (s *sharedViewStore) PutEntry(context.Context, string, string, TaskEntry) error { return nil }

func (s *sharedViewStore) PutSettled(context.Context, string, string, TaskEntry) error { return nil }

func (s *sharedViewStore) GetSettled(_ context.Context, ws, taskID string) (TaskEntry, bool, error) {
	if s.settledFn != nil {
		return s.settledFn(ws, taskID)
	}
	return TaskEntry{}, false, nil
}

func (s *sharedViewStore) Revoke(context.Context, string, string, time.Time) error { return nil }

func (s *sharedViewStore) IsRevoked(context.Context, string, string) (bool, error) {
	return false, nil
}

func (s *sharedViewStore) Ping(context.Context) error { return nil }

func newSharedViewRegistry(t *testing.T, store *sharedViewStore, now time.Time) *Registry {
	t.Helper()
	r := New(func() time.Time { return now }, WithStateStore(store))
	t.Cleanup(func() { _ = r.Close(context.Background()) })
	return r
}

// TestResync__RebuildsEveryIndexFromTheSharedRows pins the takeover contract:
// after a resync the local index answers exactly the store's live rows, the
// Job/daemon/runtime indexes point at them, rows the store no longer holds are
// dropped, and the settled records are re-seeded.
func TestResync__RebuildsEveryIndexFromTheSharedRows(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	store := &sharedViewStore{
		entries: []TaskEntry{
			{TaskID: "t1", WorkspaceID: "ws1", JobName: "job1", DaemonID: "fm-t1", JobRuntimeID: "rt1", State: StatePending},
			{TaskID: "", WorkspaceID: "ws1", JobName: "ignored"},
			{TaskID: "t2", WorkspaceID: "ws2", State: StateRunning},
		},
		settled: []TaskEntry{
			{TaskID: "t1", WorkspaceID: "ws1", State: StateTerminal, CompletedAt: now},
			{TaskID: "t3", WorkspaceID: "ws3", State: StateTerminal, DrainDeadline: now.Add(time.Minute)},
			{TaskID: "", WorkspaceID: "ws3"},
		},
		revoked: map[string]map[string]time.Time{"ws1": {"digest-1": now}},
	}
	r := newSharedViewRegistry(t, store, now)
	r.Cache(TaskEntry{TaskID: "stale", WorkspaceID: "ws1", JobName: "stale-job"})

	if err := r.Resync(context.Background()); err != nil {
		t.Fatalf("Resync: %v", err)
	}
	if _, ok := r.Get("stale", "ws1"); ok {
		t.Fatal("a row absent from the shared state survived the resync")
	}
	if e, ok := r.Get("t1", "ws1"); !ok || e.JobName != "job1" {
		t.Fatalf("Get(t1) = %+v (ok=%v), want the shared row", e, ok)
	}
	if _, ok := r.Get("t2", "ws2"); !ok {
		t.Fatal("the second workspace's shared row was not restored")
	}
	if _, ok := r.Get("ignored", "ws1"); ok {
		t.Fatal("a shared row without a task id was restored")
	}
	if e, ok := r.ByJob("job1"); !ok || e.TaskID != "t1" {
		t.Fatalf("ByJob(job1) = %+v (ok=%v), want t1", e, ok)
	}
	if e, ok := r.ByDaemon("fm-t1"); !ok || e.TaskID != "t1" {
		t.Fatalf("ByDaemon(fm-t1) = %+v (ok=%v), want t1", e, ok)
	}
	rt, ok := r.RuntimeByDaemon("fm-t1")
	if !ok || rt.TaskID != "t1" || rt.JobRuntimeID != "rt1" || rt.Provider != "omp" || !rt.Online {
		t.Fatalf("RuntimeByDaemon(fm-t1) = %+v (ok=%v), want the restored runtime", rt, ok)
	}
	if _, ok := r.Settled("t1", "ws1"); !ok {
		t.Fatal("the settled record of t1 was not re-seeded")
	}
	if _, ok := r.Settled("t3", "ws3"); !ok {
		t.Fatal("a settled record without a completion time was not re-seeded from its drain deadline")
	}
}

// TestResync__SurfacesEveryStoreFailure pins the fail-closed takeover: an
// unreachable live, settled or revocation set fails the resync before the new
// leader serves, so no half-rebuilt index is served.
func TestResync__SurfacesEveryStoreFailure(t *testing.T) {
	storeErr := errors.New("shared state unavailable")
	cases := []struct {
		name  string
		store *sharedViewStore
	}{
		{name: "live rows unreadable", store: &sharedViewStore{entriesErr: storeErr}},
		{name: "settled rows unreadable", store: &sharedViewStore{settledErr: storeErr}},
		{name: "revocation set unreadable", store: &sharedViewStore{revokedErr: storeErr}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newSharedViewRegistry(t, tc.store, time.Now())
			if err := r.Resync(context.Background()); !errors.Is(err, storeErr) {
				t.Fatalf("Resync error = %v, want the store's failure", err)
			}
		})
	}
}

// TestResyncWithoutSharedFace__IsANoOp pins the single-instance form: without
// a shared face there is nothing to reconcile and the local index stays as it
// is.
func TestResyncWithoutSharedFace__IsANoOp(t *testing.T) {
	r := New(time.Now)
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1"})
	if err := r.Resync(context.Background()); err != nil {
		t.Fatalf("Resync without a shared face: %v", err)
	}
	if _, ok := r.Get("t1", "ws1"); !ok {
		t.Fatal("Resync dropped the local row without a shared face to replace it")
	}
}

// TestGetInWorkspace__AuthoritativeMissDropsTheLocalCopy pins AC-78: when the
// store answers "no such row", the local copy must not keep authorising its
// credential.
func TestGetInWorkspace__AuthoritativeMissDropsTheLocalCopy(t *testing.T) {
	store := &sharedViewStore{getFn: func(string, string) (TaskEntry, bool, error) {
		return TaskEntry{}, false, nil
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "job1"})

	if _, ok := r.GetInWorkspace("ws1", "t1"); ok {
		t.Fatal("GetInWorkspace answered a row the shared store authoritatively lost")
	}
	if _, ok := r.Get("t1", "ws1"); ok {
		t.Fatal("the local copy survived the authoritative miss")
	}
}

// TestGetInWorkspace__StoreRowWinsOverTheLocalCopy pins the adjudication
// source: when the store answers, its row is what every instance reads and it
// refreshes the local cache.
func TestGetInWorkspace__StoreRowWinsOverTheLocalCopy(t *testing.T) {
	store := &sharedViewStore{getFn: func(ws, taskID string) (TaskEntry, bool, error) {
		if ws != "ws1" || taskID != "t1" {
			t.Fatalf("read shared (%q,%q), want (ws1,t1)", ws, taskID)
		}
		return TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "authoritative"}, true, nil
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "stale-local"})

	e, ok := r.GetInWorkspace("ws1", "t1")
	if !ok || e.JobName != "authoritative" {
		t.Fatalf("GetInWorkspace = %+v (ok=%v), want the shared row", e, ok)
	}
	if cached, _ := r.Get("t1", "ws1"); cached.JobName != "authoritative" {
		t.Fatalf("local cache = %+v, want it refreshed from the shared row", cached)
	}
}

// TestGetInWorkspace__StoreFailureFallsBackToTheLocalCopy pins the outage
// grace window: an unreachable store leaves the in-process copy answering
// instead of failing the daemon face closed.
func TestGetInWorkspace__StoreFailureFallsBackToTheLocalCopy(t *testing.T) {
	store := &sharedViewStore{getFn: func(string, string) (TaskEntry, bool, error) {
		return TaskEntry{}, false, errors.New("outage")
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "local"})

	if e, ok := r.GetInWorkspace("ws1", "t1"); !ok || e.JobName != "local" {
		t.Fatalf("GetInWorkspace = %+v (ok=%v), want the local copy during an outage", e, ok)
	}
}

// TestGetInScope__AuthoritativeMissKeepsTheLocalCopy pins the read-only
// projection rule: an ops read must never evict a row another path still owns.
func TestGetInScope__AuthoritativeMissKeepsTheLocalCopy(t *testing.T) {
	store := &sharedViewStore{getFn: func(string, string) (TaskEntry, bool, error) {
		return TaskEntry{}, false, nil
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "owned"})

	if _, ok := r.GetInScope("ws1", "t1"); ok {
		t.Fatal("GetInScope answered a row the shared store does not hold")
	}
	if _, ok := r.Get("t1", "ws1"); !ok {
		t.Fatal("the ops read evicted a local row another path still owns")
	}
}

// TestListInWorkspace__ReadsAndFiltersTheSharedRows pins the multi-instance
// ops projection: every instance answers the same list, filtered by workspace,
// and an unreachable store falls back to the local index.
func TestListInWorkspace__ReadsAndFiltersTheSharedRows(t *testing.T) {
	store := &sharedViewStore{entries: []TaskEntry{
		{TaskID: "t1", WorkspaceID: "ws1"},
		{TaskID: "t2", WorkspaceID: "ws2"},
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "local-only", WorkspaceID: "ws1"})

	got := r.ListInWorkspace("ws1")
	if len(got) != 1 || got[0].TaskID != "t1" {
		t.Fatalf("ListInWorkspace(ws1) = %+v, want only the shared ws1 row", got)
	}
	if all := r.ListInWorkspace(""); len(all) != 2 {
		t.Fatalf("ListInWorkspace(\"\") = %d rows, want every shared row", len(all))
	}

	store.entriesErr = errors.New("outage")
	fallback := r.ListInWorkspace("ws1")
	if len(fallback) != 1 || fallback[0].TaskID != "local-only" {
		t.Fatalf("ListInWorkspace fallback = %+v, want the local index", fallback)
	}
}

// TestListInScope__FiltersByTheSourcePartition pins the source-aware
// projection: the same workspace id on two servers stays two partitions.
func TestListInScope__FiltersByTheSourcePartition(t *testing.T) {
	store := &sharedViewStore{entries: []TaskEntry{
		{TaskID: "t1", SourceID: "src-1", WorkspaceID: "ws1"},
		{TaskID: "t2", SourceID: "src-2", WorkspaceID: "ws1"},
	}}
	r := newSharedViewRegistry(t, store, time.Now())

	got := r.ListInScope("src-1\x00ws1")
	if len(got) != 1 || got[0].TaskID != "t1" {
		t.Fatalf("ListInScope(src-1/ws1) = %+v, want only t1", got)
	}
	if all := r.ListInScope(""); len(all) != 2 {
		t.Fatalf("ListInScope(\"\") = %d rows, want every shared row", len(all))
	}
}

// TestByJobInWorkspace__AnswersOnlyTheTokenWorkspace pins the source-aware Job
// lookup: a shared row of another workspace is a miss even when the Job name
// matches.
func TestByJobInWorkspace__AnswersOnlyTheTokenWorkspace(t *testing.T) {
	store := &sharedViewStore{byJobFn: func(jobName string) (TaskEntry, bool, error) {
		return TaskEntry{TaskID: "t1", WorkspaceID: "ws2", JobName: jobName}, true, nil
	}}
	r := newSharedViewRegistry(t, store, time.Now())

	if _, ok := r.ByJobInWorkspace("ws1", "job1"); ok {
		t.Fatal("ByJobInWorkspace answered a Job owned by another workspace")
	}
	if e, ok := r.ByJobInWorkspace("ws2", "job1"); !ok || e.TaskID != "t1" {
		t.Fatalf("ByJobInWorkspace(ws2) = %+v (ok=%v), want t1", e, ok)
	}
}

// TestByJobInWorkspace__AuthoritativeMissDropsTheLocalJobIndex pins the stale
// index face: the Job name no longer resolves in the store, so the local row
// must not keep answering through its Job index.
func TestByJobInWorkspace__AuthoritativeMissDropsTheLocalJobIndex(t *testing.T) {
	store := &sharedViewStore{byJobFn: func(string) (TaskEntry, bool, error) {
		return TaskEntry{}, false, nil
	}}
	r := newSharedViewRegistry(t, store, time.Now())
	r.Cache(TaskEntry{TaskID: "t1", WorkspaceID: "ws1", JobName: "job1"})

	if _, ok := r.ByJobInWorkspace("ws1", "job1"); ok {
		t.Fatal("ByJobInWorkspace answered a Job the shared store authoritatively lost")
	}
	if _, ok := r.ByJob("job1"); ok {
		t.Fatal("the local Job index survived the authoritative miss")
	}
}

// TestSettledInWorkspace__SeedsTheRetainedRecordFromTheStore pins the
// post-reclaim answer face: a settled row the local index does not know is
// read from the store and then answers locally.
func TestSettledInWorkspace__SeedsTheRetainedRecordFromTheStore(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	store := &sharedViewStore{settledFn: func(ws, taskID string) (TaskEntry, bool, error) {
		if ws != "ws1" || taskID != "t1" {
			t.Fatalf("read settled (%q,%q), want (ws1,t1)", ws, taskID)
		}
		return TaskEntry{TaskID: "t1", WorkspaceID: "ws1", State: StateTerminal, CompletedAt: now}, true, nil
	}}
	r := newSharedViewRegistry(t, store, now)

	e, ok := r.SettledInWorkspace("ws1", "t1")
	if !ok || e.TaskID != "t1" {
		t.Fatalf("SettledInWorkspace = %+v (ok=%v), want the retained record", e, ok)
	}
	if _, ok := r.Settled("t1", "ws1"); !ok {
		t.Fatal("the retained record was not seeded into the local settled index")
	}
}

// TestSettledInScope__SeedsFromTheDrainDeadline pins the partition form of the
// retained record and the fallback timestamp when the completion time is
// absent.
func TestSettledInScope__SeedsFromTheDrainDeadline(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	store := &sharedViewStore{settledFn: func(ws, taskID string) (TaskEntry, bool, error) {
		return TaskEntry{TaskID: "t1", SourceID: "src-1", WorkspaceID: "ws1", State: StateTerminal, DrainDeadline: now}, true, nil
	}}
	r := newSharedViewRegistry(t, store, now)

	e, ok := r.SettledInScope("src-1\x00ws1", "t1")
	if !ok || e.TaskID != "t1" {
		t.Fatalf("SettledInScope = %+v (ok=%v), want the retained record", e, ok)
	}
	if _, ok := r.Settled("t1", "src-1\x00ws1"); !ok {
		t.Fatal("the retained record was not seeded under its source partition")
	}
}

// TestSettledInWorkspace__StoreFailureAnswersNoRecord pins the fail-closed
// retained read: an unreachable store is a miss, never a fabricated terminal
// verdict.
func TestSettledInWorkspace__StoreFailureAnswersNoRecord(t *testing.T) {
	store := &sharedViewStore{settledFn: func(string, string) (TaskEntry, bool, error) {
		return TaskEntry{}, false, errors.New("outage")
	}}
	r := newSharedViewRegistry(t, store, time.Now())

	if _, ok := r.SettledInWorkspace("ws1", "t1"); ok {
		t.Fatal("SettledInWorkspace answered a record although the store failed")
	}
}
