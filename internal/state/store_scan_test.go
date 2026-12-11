package state

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/tsic404/foreman/internal/registry"
)

func scanTestStore(t *testing.T, now time.Time) (Store, *redisStore, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	s, err := New(Config{
		URL:         "redis://" + mr.Addr(),
		DialTimeout: time.Second,
		EntryTTL:    time.Hour,
	}, WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, s.(*redisStore), mr
}

// TestListEntries__CrossesWorkspaces pins the restore scan: it sees every
// workspace's live row with its own workspace id, and deleting one row leaves
// the other in the scan.
func TestListEntries__CrossesWorkspaces(t *testing.T) {
	ctx := context.Background()
	store, _, _ := scanTestStore(t, time.Now())
	got, err := store.ListEntries(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty scan = %v (err %v)", got, err)
	}
	a := registry.TaskEntry{TaskID: "t-a", WorkspaceID: "ws-a", State: registry.StatePending}
	b := registry.TaskEntry{TaskID: "t-b", WorkspaceID: "ws-b", State: registry.StatePending}
	if err := store.PutEntry(ctx, "ws-a", "t-a", a); err != nil {
		t.Fatalf("PutEntry a: %v", err)
	}
	if err := store.PutEntry(ctx, "ws-b", "t-b", b); err != nil {
		t.Fatalf("PutEntry b: %v", err)
	}
	got, err = store.ListEntries(ctx)
	if err != nil || len(got) != 2 {
		t.Fatalf("scan = %v (err %v), want both rows", got, err)
	}
	workspaces := map[string]string{}
	for _, e := range got {
		workspaces[e.TaskID] = e.WorkspaceID
	}
	if workspaces["t-a"] != "ws-a" || workspaces["t-b"] != "ws-b" {
		t.Fatalf("scan rows = %v, want each row with its own workspace", workspaces)
	}
	if err := store.DeleteEntry(ctx, "ws-a", "t-a"); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	got, err = store.ListEntries(ctx)
	if err != nil || len(got) != 1 || got[0].TaskID != "t-b" {
		t.Fatalf("scan after delete = %v (err %v), want only t-b", got, err)
	}
}

// TestListSettled__ListsAndDeletesRecords pins the settled scan: terminal records are
// listed across workspaces and the delete removes exactly one.
func TestListSettled__ListsAndDeletesRecords(t *testing.T) {
	ctx := context.Background()
	store, _, _ := scanTestStore(t, time.Now())
	if got, err := store.ListSettled(ctx); err != nil || len(got) != 0 {
		t.Fatalf("empty scan = %v (err %v)", got, err)
	}
	a := registry.TaskEntry{TaskID: "t-a", WorkspaceID: "ws-a", State: registry.StateTerminal, Result: registry.ResultCompleted}
	b := registry.TaskEntry{TaskID: "t-b", WorkspaceID: "ws-b", State: registry.StateTerminal, Result: registry.ResultFailed}
	for ws, e := range map[string]registry.TaskEntry{"ws-a": a, "ws-b": b} {
		if err := store.PutSettled(ctx, ws, e.TaskID, e); err != nil {
			t.Fatalf("PutSettled %s: %v", e.TaskID, err)
		}
	}
	got, err := store.ListSettled(ctx)
	if err != nil || len(got) != 2 {
		t.Fatalf("scan = %v (err %v), want both records", got, err)
	}
	results := map[string]registry.Result{}
	for _, e := range got {
		results[e.TaskID] = e.Result
	}
	if results["t-a"] != registry.ResultCompleted || results["t-b"] != registry.ResultFailed {
		t.Fatalf("scan rows = %v, want the persisted verdicts", results)
	}
	if err := store.DeleteSettled(ctx, "ws-a", "t-a"); err != nil {
		t.Fatalf("DeleteSettled: %v", err)
	}
	got, err = store.ListSettled(ctx)
	if err != nil || len(got) != 1 || got[0].TaskID != "t-b" {
		t.Fatalf("scan after delete = %v (err %v), want only t-b", got, err)
	}
}

// TestListRevoked__GroupsByWorkspace pins the restart seed of the revocation set:
// rows are grouped per workspace with their stored expiry, and a digest revoked
// for one workspace never adjudicates another.
func TestListRevoked__GroupsByWorkspace(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)
	store, _, _ := scanTestStore(t, now)
	exprA := now.Add(time.Hour)
	exprB := now.Add(2 * time.Hour)
	if err := store.Revoke(ctx, "ws-a", "hash-a", exprA); err != nil {
		t.Fatalf("Revoke a: %v", err)
	}
	if err := store.Revoke(ctx, "ws-b", "hash-b", exprB); err != nil {
		t.Fatalf("Revoke b: %v", err)
	}
	// A digest already expired, or an empty digest, is not a revocation.
	if err := store.Revoke(ctx, "ws-a", "expired", now); err != nil {
		t.Fatalf("expired revoke: %v", err)
	}
	if err := store.Revoke(ctx, "ws-a", "", exprA); err != nil {
		t.Fatalf("empty hash revoke: %v", err)
	}
	got, err := store.ListRevoked(ctx)
	if err != nil {
		t.Fatalf("ListRevoked: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("revocations = %v, want the two workspaces", got)
	}
	if until, ok := got["ws-a"]["hash-a"]; !ok || !until.Equal(exprA) {
		t.Fatalf("ws-a revocations = %v, want hash-a until %s", got["ws-a"], exprA)
	}
	if until, ok := got["ws-b"]["hash-b"]; !ok || !until.Equal(exprB) {
		t.Fatalf("ws-b revocations = %v, want hash-b until %s", got["ws-b"], exprB)
	}
	if _, ok := got["ws-a"]["expired"]; ok {
		t.Fatal("an already expired digest was stored")
	}
	if rev, err := store.IsRevoked(ctx, "ws-b", "hash-a"); err != nil || rev {
		t.Fatalf("cross-workspace IsRevoked = %v, %v", rev, err)
	}
}

// TestListRevoked__SkipsMalformedRows pins the scan's tolerance: a row whose
// key shape or value the store cannot interpret is skipped rather than failing
// the restart seed, and the well-formed rows still come back.
func TestListRevoked__SkipsMalformedRows(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0)
	store, rs, mr := scanTestStore(t, now)
	if got, err := store.ListRevoked(ctx); err != nil || len(got) != 0 {
		t.Fatalf("empty scan = %v (err %v)", got, err)
	}
	if err := store.Revoke(ctx, "ws-a", "good", now.Add(time.Hour)); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	// keyRevoke + "no-separator": no digest delimiter at all.
	if err := mr.Set(keyRevoke+"no-separator", "1700000000"); err != nil {
		t.Fatalf("seed bare key: %v", err)
	}
	// keyRevoke + "ws:" : the digest is empty.
	if err := mr.Set(keyRevoke+"ws-empty:", "1700000000"); err != nil {
		t.Fatalf("seed empty digest: %v", err)
	}
	// A well-shaped key whose value is not a Unix second.
	if err := mr.Set(rs.revokeKey("ws-b", "bad-value"), "not-a-number"); err != nil {
		t.Fatalf("seed bad value: %v", err)
	}
	got, err := store.ListRevoked(ctx)
	if err != nil {
		t.Fatalf("ListRevoked: %v", err)
	}
	if len(got) != 1 || len(got["ws-a"]) != 1 {
		t.Fatalf("revocations = %v, want only ws-a/good", got)
	}
	if _, ok := got["ws-a"]["good"]; !ok {
		t.Fatalf("ws-a revocations = %v, want good", got["ws-a"])
	}
	if _, ok := got["ws-b"]; ok {
		t.Fatalf("ws-b revocations = %v, want the unparsable value skipped", got["ws-b"])
	}
}

// TestStoreRead__FailsOnACorruptSnapshot pins the codec error face: a stored row
// that is not a valid snapshot fails the read and the scan instead of silently
// restoring a zero entry.
func TestStoreRead__FailsOnACorruptSnapshot(t *testing.T) {
	ctx := context.Background()
	store, rs, mr := scanTestStore(t, time.Now())
	if err := mr.Set(rs.entryKey("ws-1", "t-1"), "{not json"); err != nil {
		t.Fatalf("seed corrupt entry: %v", err)
	}
	if _, ok, err := store.GetEntry(ctx, "ws-1", "t-1"); err == nil || ok {
		t.Fatalf("GetEntry on a corrupt row: ok=%v err=%v, want an error", ok, err)
	}
	if _, err := store.ListEntries(ctx); err == nil || !strings.Contains(err.Error(), "corrupt entry") {
		t.Fatalf("ListEntries error = %v, want the corrupt-entry error", err)
	}

	if err := mr.Set(rs.doneKey("ws-1", "t-1"), "{not json"); err != nil {
		t.Fatalf("seed corrupt settled record: %v", err)
	}
	if _, ok, err := store.GetSettled(ctx, "ws-1", "t-1"); err == nil || ok {
		t.Fatalf("GetSettled on a corrupt row: ok=%v err=%v, want an error", ok, err)
	}
	if _, err := store.ListSettled(ctx); err == nil || !strings.Contains(err.Error(), "corrupt settled record") {
		t.Fatalf("ListSettled error = %v, want the corrupt-settled error", err)
	}
}

// TestNoStore__ListsEmptyAndWritesAreNoOps pins the optional-store face: with
// no URL every read is a miss, every list is empty and every write is accepted
// without effect, so the process behaves like the pre-stage-one code.
func TestNoStore__ListsEmptyAndWritesAreNoOps(t *testing.T) {
	ctx := context.Background()
	store, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	entries, err := store.ListEntries(ctx)
	if err != nil || len(entries) != 0 {
		t.Fatalf("ListEntries = %v (err %v), want empty", entries, err)
	}
	settled, err := store.ListSettled(ctx)
	if err != nil || len(settled) != 0 {
		t.Fatalf("ListSettled = %v (err %v), want empty", settled, err)
	}
	revoked, err := store.ListRevoked(ctx)
	if err != nil || len(revoked) != 0 {
		t.Fatalf("ListRevoked = %v (err %v), want empty", revoked, err)
	}
	if err := store.PutSettled(ctx, "ws-1", "t-1", registry.TaskEntry{TaskID: "t-1"}); err != nil {
		t.Fatalf("PutSettled: %v", err)
	}
	if _, ok, err := store.GetSettled(ctx, "ws-1", "t-1"); err != nil || ok {
		t.Fatalf("GetSettled = %v, %v, want a miss", ok, err)
	}
	for _, err := range []error{
		store.DeleteEntry(ctx, "ws-1", "t-1"),
		store.DeleteSettled(ctx, "ws-1", "t-1"),
		store.Revoke(ctx, "ws-1", "hash", time.Now().Add(time.Hour)),
	} {
		if err != nil {
			t.Fatalf("no-op write returned %v", err)
		}
	}
}
