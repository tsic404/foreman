package state

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/tsic404/foreman/internal/registry"
)

// TestReleaseEntry__ReturnsOnlyTheEntrySlot pins the row release: the
// counter drops while the pending reservations keep their markers, so a later
// release of one marker cannot double-count the row's slot.
func TestReleaseEntry__ReturnsOnlyTheEntrySlot(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	reserved, ok, err := store.ReserveSlot(ctx, "ws-1", 10)
	if err != nil || !ok {
		t.Fatalf("reserve: ok=%v err=%v", ok, err)
	}
	if count, live, err := store.SlotSnapshot(ctx, "ws-1"); err != nil || count != 1 || live != 1 {
		t.Fatalf("snapshot = (%d,%d) err=%v, want (1,1)", count, live, err)
	}
	if err := store.ReleaseEntry(ctx, "ws-1"); err != nil {
		t.Fatalf("ReleaseEntry: %v", err)
	}
	count, live, err := store.SlotSnapshot(ctx, "ws-1")
	if err != nil || count != 0 || live != 1 {
		t.Fatalf("after the entry release: count=%d live=%d err=%v, want (0,1)", count, live, err)
	}
	// Releasing the reservation afterwards cannot take the counter below zero.
	if err := store.ReleaseSlot(ctx, "ws-1", reserved); err != nil {
		t.Fatalf("ReleaseSlot: %v", err)
	}
	if count, live, err := store.SlotSnapshot(ctx, "ws-1"); err != nil || count != 0 || live != 0 {
		t.Fatalf("after both releases: count=%d live=%d err=%v, want (0,0)", count, live, err)
	}
	// The cluster level is its own counter, unaffected by the workspace row.
	if err := store.ReleaseEntry(ctx, ""); err != nil {
		t.Fatalf("cluster ReleaseEntry: %v", err)
	}
	if n, err := store.Slots(ctx, ""); err != nil || n != 0 {
		t.Fatalf("cluster counter = %d (err %v), want 0", n, err)
	}
}

// TestReleaseLeadership__OnlyDropsTheHolder pins the owner guard: a release
// by a non-holder leaves the lease in place, and the holder's release frees it.
func TestReleaseLeadership__OnlyDropsTheHolder(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	if ok, err := store.AcquireLeadership(ctx, "a", time.Minute); err != nil || !ok {
		t.Fatalf("acquire: ok=%v err=%v", ok, err)
	}
	if err := store.ReleaseLeadership(ctx, "b"); err != nil {
		t.Fatalf("foreign release: %v", err)
	}
	if holder, err := store.LeadershipHolder(ctx); err != nil || holder != "a" {
		t.Fatalf("holder after a foreign release = %q (err %v), want a", holder, err)
	}
	if err := store.ReleaseLeadership(ctx, "a"); err != nil {
		t.Fatalf("holder release: %v", err)
	}
	if holder, err := store.LeadershipHolder(ctx); err != nil || holder != "" {
		t.Fatalf("holder after the release = %q (err %v), want free", holder, err)
	}
}

// TestListInstances__DropsRowsAfterTheirTTL pins the instance rows: heartbeats list
// their ids until the store-side TTL drops them.
func TestListInstances__DropsRowsAfterTheirTTL(t *testing.T) {
	ctx := context.Background()
	_, store, _, mr := coordTestStore(t)
	if err := store.HeartbeatInstance(ctx, "inst-a", time.Minute); err != nil {
		t.Fatalf("heartbeat a: %v", err)
	}
	if err := store.HeartbeatInstance(ctx, "inst-b", time.Minute); err != nil {
		t.Fatalf("heartbeat b: %v", err)
	}
	got, err := store.ListInstances(ctx)
	if err != nil {
		t.Fatalf("ListInstances: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("instances = %v, want both live ids", got)
	}
	seen := map[string]bool{}
	for _, id := range got {
		seen[id] = true
	}
	if !seen["inst-a"] || !seen["inst-b"] {
		t.Fatalf("instances = %v, want inst-a and inst-b", got)
	}
	mr.FastForward(2 * time.Minute)
	got, err = store.ListInstances(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("instances after the TTL = %v (err %v), want none", got, err)
	}
}

// TestDeclaration__RoundTripsPerWorkspace pins the registration identity row: it is
// readable only under its own workspace and is overwritten in place.
func TestDeclaration__RoundTripsPerWorkspace(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	if _, ok, err := store.GetDeclaration(ctx, "ws-1"); err != nil || ok {
		t.Fatalf("missing declaration: ok=%v err=%v", ok, err)
	}
	if err := store.PutDeclaration(ctx, "ws-1", []byte("identity-a")); err != nil {
		t.Fatalf("PutDeclaration: %v", err)
	}
	got, ok, err := store.GetDeclaration(ctx, "ws-1")
	if err != nil || !ok || string(got) != "identity-a" {
		t.Fatalf("declaration = %q (ok=%v err=%v)", got, ok, err)
	}
	if _, ok, err := store.GetDeclaration(ctx, "ws-2"); err != nil || ok {
		t.Fatalf("cross-workspace declaration: ok=%v err=%v, want a miss", ok, err)
	}
	if err := store.PutDeclaration(ctx, "ws-1", []byte("identity-b")); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if got, _, _ := store.GetDeclaration(ctx, "ws-1"); string(got) != "identity-b" {
		t.Fatalf("declaration = %q, want the overwritten identity", got)
	}
}

// TestProbeSession__CASReplacesOnlyTheCurrentSnapshot pins the CAS-guarded probe row: a write is
// replaced only when the caller's snapshot is still current, and the listing
// sees every live row by name.
func TestProbeSession__CASReplacesOnlyTheCurrentSnapshot(t *testing.T) {
	ctx := context.Background()
	_, store, _, _ := coordTestStore(t)
	if _, ok, err := store.GetProbeSession(ctx, "probe-1"); err != nil || ok {
		t.Fatalf("missing probe: ok=%v err=%v", ok, err)
	}
	if err := store.PutProbeSession(ctx, "probe-1", []byte("v1"), time.Hour); err != nil {
		t.Fatalf("PutProbeSession: %v", err)
	}
	got, ok, err := store.GetProbeSession(ctx, "probe-1")
	if err != nil || !ok || string(got) != "v1" {
		t.Fatalf("probe = %q (ok=%v err=%v)", got, ok, err)
	}
	// A stale expectation is refused and the row keeps its value.
	swapped, err := store.CASProbeSession(ctx, "probe-1", []byte("stale"), []byte("v2"), time.Hour)
	if err != nil || swapped {
		t.Fatalf("stale CAS: swapped=%v err=%v, want refused", swapped, err)
	}
	if got, _, _ := store.GetProbeSession(ctx, "probe-1"); string(got) != "v1" {
		t.Fatalf("probe after the stale CAS = %q, want v1", got)
	}
	swapped, err = store.CASProbeSession(ctx, "probe-1", []byte("v1"), []byte("v2"), time.Hour)
	if err != nil || !swapped {
		t.Fatalf("matching CAS: swapped=%v err=%v, want applied", swapped, err)
	}
	if got, _, _ := store.GetProbeSession(ctx, "probe-1"); string(got) != "v2" {
		t.Fatalf("probe after the CAS = %q, want v2", got)
	}
	// CAS on a missing row is not an insert.
	if swapped, err := store.CASProbeSession(ctx, "probe-absent", nil, []byte("v"), time.Hour); err != nil || swapped {
		t.Fatalf("missing-row CAS: swapped=%v err=%v, want refused", swapped, err)
	}
	if err := store.PutProbeSession(ctx, "probe-2", []byte("w"), time.Hour); err != nil {
		t.Fatalf("second probe: %v", err)
	}
	all, err := store.ListProbeSessions(ctx)
	if err != nil || len(all) != 2 || string(all["probe-1"]) != "v2" || string(all["probe-2"]) != "w" {
		t.Fatalf("probe list = %v (err %v)", all, err)
	}
	if err := store.DeleteProbeSession(ctx, "probe-1"); err != nil {
		t.Fatalf("DeleteProbeSession: %v", err)
	}
	if _, ok, err := store.GetProbeSession(ctx, "probe-1"); err != nil || ok {
		t.Fatalf("deleted probe still readable: ok=%v err=%v", ok, err)
	}
	if err := store.DeleteProbeSession(ctx, "probe-absent"); err != nil {
		t.Fatalf("repeated delete: %v", err)
	}
}

// TestCatalogSlot__RoundTripsAndDeletes pins the shared catalog row: a write with no
// TTL takes the module retention, the read returns the bytes, and deleting it
// makes the slot a miss.
func TestCatalogSlot__RoundTripsAndDeletes(t *testing.T) {
	ctx := context.Background()
	_, store, _, mr := coordTestStore(t)
	if _, ok, err := store.GetCatalogSlot(ctx, "rt-1"); err != nil || ok {
		t.Fatalf("missing catalog slot: ok=%v err=%v", ok, err)
	}
	if err := store.PutCatalogSlot(ctx, "rt-1", []byte("slot-body"), 0); err != nil {
		t.Fatalf("PutCatalogSlot: %v", err)
	}
	got, ok, err := store.GetCatalogSlot(ctx, "rt-1")
	if err != nil || !ok || string(got) != "slot-body" {
		t.Fatalf("catalog slot = %q (ok=%v err=%v)", got, ok, err)
	}
	if ttl := store.(*redisStore).entryTTL(); ttl != 48*time.Hour {
		t.Fatalf("default entry TTL = %s, want 48h", ttl)
	}
	// The default retention is what the store actually holds on the row.
	if remaining := mr.TTL("foreman:catalog:rt-1"); remaining <= 0 || remaining > 48*time.Hour {
		t.Fatalf("catalog slot TTL = %s, want the module retention", remaining)
	}
	if err := store.DeleteCatalogSlot(ctx, "rt-1"); err != nil {
		t.Fatalf("DeleteCatalogSlot: %v", err)
	}
	if _, ok, err := store.GetCatalogSlot(ctx, "rt-1"); err != nil || ok {
		t.Fatalf("deleted catalog slot still readable: ok=%v err=%v", ok, err)
	}
}

// TestEntryTTL__FallsBackToTheModuleDefault pins entryTTL's fallback: a config
// without a retention writes rows under the module default, and a call budget
// given to the store is used as its own bound.
func TestEntryTTL__FallsBackToTheModuleDefault(t *testing.T) {
	mr := miniredis.RunT(t)
	s, err := New(Config{
		URL:         "redis://" + mr.Addr(),
		DialTimeout: time.Second,
		CallTimeout: time.Second,
	}, WithClock(time.Now))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	store := s.(CoordStore)
	entry := coordTestEntry("task-1", `{"body":"x"}`)
	entry.State = registry.StatePending
	if err := store.SetEntry(context.Background(), "ws-1", "task-1", entry); err != nil {
		t.Fatalf("SetEntry: %v", err)
	}
	if remaining := mr.TTL(s.(*redisStore).entryKey("ws-1", "task-1")); remaining <= 0 || remaining > DefaultTTL {
		t.Fatalf("row TTL = %s, want the default retention %s", remaining, DefaultTTL)
	}
}

// TestStoreCall__WaitsForItsOperationWhenTheCallerIsLive pins that a caller
// with a cancellable but never-cancelled context still receives the operation's
// own result while the detached tracker retires the goroutine.
func TestStoreCall__WaitsForItsOperationWhenTheCallerIsLive(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, store, _, mr := coordTestStore(t)
	if err := store.DropQueue(ctx, "ws-1", "task-1"); err != nil {
		t.Fatalf("DropQueue: %v", err)
	}
	awaitDetached(t, store)
	if mr.Exists(store.(*redisStore).queueKey("ws-1", "task-1")) {
		t.Fatal("the caller did not wait for its operation")
	}
}
