package remotemaint

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

func TestRunOnceRound__ConfirmsClosedSlotsAndReclaimsOnlyStaleObjects(t *testing.T) {
	rig := newRig(t)
	// Deliberately unsorted: a round scans environments and objects by ID.
	rig.envs.views = []environment.EnvironmentView{
		reclaimableEnv("build-b", "tree-b"),
		reclaimableEnv("build-a", "tree-a"),
	}
	rig.envs.slots = map[string][]environment.SlotView{
		"build-a": {isolatedSlot("slot-a", "session-a")},
		"build-b": {isolatedSlot("slot-b", "session-b")},
	}
	rig.sessions.closed = map[string]bool{
		closedKey("build-a", "session-a"): true,
		closedKey("build-b", "session-b"): false,
	}

	reclaimed := staleObject("build-a", "tree-a", "obj-a1")
	referenced := staleObject("build-a", "tree-a", "obj-a2")
	referenced.NixRoots = []string{"/nix/store/live-root"}
	locked := staleObject("build-b", "tree-b", "obj-b1")
	locked.Sessions = []string{"session-b"}
	fresh := staleObject("build-a", "tree-a", "obj-a3")
	fresh.LastUsed = fixedTime.Add(-10 * time.Minute)
	rig.inventory.objects = map[string][]Object{
		"build-a": {fresh, referenced, reclaimed},
		"build-b": {locked},
	}
	rig.sessions.open = map[string][]string{"build-b": {"session-b"}}
	rig.refs.roots = map[string][]string{"build-a": {"/nix/store/live-root"}}

	report, err := rig.service.RunOnce(t.Context())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if report.SlotsConfirmed != 1 || report.Reclaimed != 1 || report.Skipped != 3 {
		t.Fatalf("report = %+v, want 1 confirmed, 1 reclaimed, 3 skipped", report)
	}

	var gotIDs, gotReasons []string
	for _, entry := range report.Entries {
		gotIDs = append(gotIDs, entry.ObjectID)
		gotReasons = append(gotReasons, entry.Reason)
	}
	wantIDs := []string{"slot-a", "obj-a1", "obj-a2", "slot-b", "obj-b1"}
	wantReasons := []string{"remote_close_confirmed", "ttl_and_quiet_period", "nix_root_referenced", "session_still_open", "slot_present"}
	if !reflect.DeepEqual(gotIDs, wantIDs) || !reflect.DeepEqual(gotReasons, wantReasons) {
		t.Fatalf("decisions = %v reasons = %v, want %v / %v", gotIDs, gotReasons, wantIDs, wantReasons)
	}
	wantActions := []AuditAction{AuditConfirm, AuditReclaim, AuditSkip, AuditSkip, AuditSkip}
	for i, entry := range report.Entries {
		if entry.Action != wantActions[i] {
			t.Fatalf("entry %d action = %q, want %q", i, entry.Action, wantActions[i])
		}
		if !entry.At.Equal(fixedTime) {
			t.Fatalf("entry %d timestamp = %v, want the round clock", i, entry.At)
		}
	}

	if !reflect.DeepEqual(rig.audit.Entries(), report.Entries) {
		t.Fatalf("auditor entries = %+v, want the report entries", rig.audit.Entries())
	}
	if len(rig.inventory.deletes) != 1 || rig.inventory.deletes[0].ID != reclaimed.ID {
		t.Fatalf("deletes = %+v, want only %s", rig.inventory.deletes, reclaimed.ID)
	}
	if got := rig.inventory.deletes[0]; got.Path != reclaimed.Path || got.Generation != reclaimed.Generation || got.Owner != reclaimed.Owner {
		t.Fatalf("delete received %+v, want the re-read object identity", got)
	}

	wantLockKeys := map[string]int{
		domainKey("build-a", "", ""):      1,
		domainKey("build-a", "src", "ws"): 2,
		domainKey("build-b", "", ""):      1,
		domainKey("build-b", "src", "ws"): 1,
	}
	gotLockKeys := map[string]int{}
	for _, key := range rig.locks.keys {
		gotLockKeys[key]++
	}
	if !reflect.DeepEqual(gotLockKeys, wantLockKeys) {
		t.Fatalf("lock keys = %v, want %v", gotLockKeys, wantLockKeys)
	}
	if rig.locks.unlocks != len(rig.locks.keys) {
		t.Fatalf("unlocks = %d, want every one of %d locks released", rig.locks.unlocks, len(rig.locks.keys))
	}
	if !reflect.DeepEqual(rig.envs.confirmCalls, []string{"build-a/slot-a"}) {
		t.Fatalf("confirm calls = %v, want only the closed slot", rig.envs.confirmCalls)
	}
	if !reflect.DeepEqual(rig.inventory.listCalls, []string{"build-a", "build-b"}) {
		t.Fatalf("inventory scans = %v, want environments in ID order", rig.inventory.listCalls)
	}
}

func TestRunOnceWhenOneLedgerFails__KeepsOtherDecisionsAndReturnsError(t *testing.T) {
	rig := newRig(t)
	ledgerErr := errors.New("ledger unavailable")
	inventoryErr := errors.New("inventory unavailable")
	rig.envs.views = []environment.EnvironmentView{
		reclaimableEnv("build-a", "tree-a"),
		reclaimableEnv("build-b", "tree-b"),
	}
	rig.envs.SlotsFunc = func(id environment.ID, _ int) ([]environment.SlotView, error) {
		if id == "build-a" {
			return nil, ledgerErr
		}
		return nil, nil
	}
	stale := staleObject("build-b", "tree-b", "obj-b1")
	rig.inventory.objects = map[string][]Object{"build-b": {stale}}
	rig.inventory.ListFunc = func(environmentID string) ([]Object, error) {
		if environmentID == "build-a" {
			return nil, inventoryErr
		}
		return rig.inventory.objects[environmentID], nil
	}

	report, err := rig.service.RunOnce(t.Context())
	if !errors.Is(err, ledgerErr) || !errors.Is(err, inventoryErr) {
		t.Fatalf("RunOnce error = %v, want both environment failures joined", err)
	}
	if !strings.Contains(err.Error(), "read slots of build-a") {
		t.Fatalf("RunOnce error = %q, want the failing environment named", err)
	}
	if report.Reclaimed != 1 || report.SlotsConfirmed != 0 {
		t.Fatalf("report = %+v, want the other environment's reclaim kept", report)
	}
	if len(rig.inventory.deletes) != 1 || rig.inventory.deletes[0].ID != stale.ID {
		t.Fatalf("deletes = %+v, want %s", rig.inventory.deletes, stale.ID)
	}
}

func TestRunOnceWhenEnvironmentListingFails__ReturnsEmptyReportAndError(t *testing.T) {
	rig := newRig(t)
	listErr := errors.New("registry unavailable")
	rig.envs.ListFunc = func() ([]environment.EnvironmentView, error) { return nil, listErr }

	report, err := rig.service.RunOnce(t.Context())
	if !errors.Is(err, listErr) {
		t.Fatalf("RunOnce error = %v, want the listing failure", err)
	}
	if !strings.Contains(err.Error(), "list environments") {
		t.Fatalf("RunOnce error = %q, want the list operation named", err)
	}
	if len(report.Entries) != 0 || report.Reclaimed != 0 || report.Skipped != 0 {
		t.Fatalf("report = %+v, want no decisions", report)
	}
	if len(rig.inventory.listCalls) != 0 {
		t.Fatalf("inventory scans = %v, want none", rig.inventory.listCalls)
	}
}

func TestRunOnceWithCancelledContext__ScansNoEnvironment(t *testing.T) {
	rig := newRig(t)
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	ctx, cancel := testContextWithCancel()
	defer cancel()

	report, err := rig.service.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if len(report.Entries) != 0 || report.Reclaimed != 0 || report.SlotsConfirmed != 0 {
		t.Fatalf("report = %+v, want no decisions after cancellation", report)
	}
	if len(rig.inventory.listCalls) != 0 || len(rig.envs.slotReads) != 0 {
		t.Fatalf("scans = inventory %v slots %v, want none", rig.inventory.listCalls, rig.envs.slotReads)
	}
}

func TestReportRecordWithoutAuditor__KeepsEntryOnTheReport(t *testing.T) {
	rig := newRig(t)
	rig.service.cfg.Audit = nil
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	rig.inventory.objects = map[string][]Object{"build-a": {staleObject("build-a", "tree-a", "obj-a1")}}
	rig.inventory.GetFunc = func(string, string) (Object, bool, error) { return Object{}, false, nil }

	var report Report
	if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if report.Skipped != 1 || len(report.Entries) != 1 {
		t.Fatalf("report = %+v, want the skip kept without an auditor", report)
	}
	if report.Entries[0].Reason != "object_vanished" || report.Entries[0].Action != AuditSkip {
		t.Fatalf("entry = %+v, want an object_vanished skip", report.Entries[0])
	}
}

func testContextWithCancel() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx, cancel
}
