package remotemaint

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

func TestReclaimObjectsSkipsNonCandidates__NoLockNoDelete(t *testing.T) {
	rig := newRig(t)
	zero := staleObject("build-a", "tree-a", "obj-zero")
	zero.LastUsed = time.Time{}
	fresh := staleObject("build-a", "tree-a", "obj-fresh")
	fresh.LastUsed = fixedTime.Add(-10 * time.Minute)
	rig.inventory.objects = map[string][]Object{"build-a": {zero, fresh}}

	var report Report
	if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if len(rig.locks.keys) != 0 || len(rig.inventory.getCalls) != 0 || len(rig.inventory.deletes) != 0 {
		t.Fatalf("locks = %v gets = %v deletes = %v, want young objects left alone", rig.locks.keys, rig.inventory.getCalls, rig.inventory.deletes)
	}
	if len(report.Entries) != 0 || report.Reclaimed != 0 {
		t.Fatalf("report = %+v, want no decision for a non-candidate", report)
	}
}

func TestReclaimObjectsSkipReasons__AuditFirstUnprovenFact(t *testing.T) {
	cases := []struct {
		name   string
		setup  func(*maintenanceRig)
		reason string
	}{
		{
			name: "environment_unreadable",
			setup: func(rig *maintenanceRig) {
				rig.envs.GetFunc = func(environment.ID) (environment.EnvironmentView, error) {
					return environment.EnvironmentView{}, errors.New("ledger unavailable")
				}
			},
			reason: "environment_unreadable",
		},
		{
			name: "state_root_unreadable",
			setup: func(rig *maintenanceRig) {
				view := reclaimableEnv("build-a", "tree-a")
				view.StateRoot = ""
				rig.envs.views = []environment.EnvironmentView{view}
			},
			reason: "state_root_unreadable",
		},
		{
			name: "object_unreadable",
			setup: func(rig *maintenanceRig) {
				rig.inventory.GetFunc = func(string, string) (Object, bool, error) {
					return Object{}, false, errors.New("inventory unavailable")
				}
			},
			reason: "object_unreadable",
		},
		{
			name: "object_vanished",
			setup: func(rig *maintenanceRig) {
				rig.inventory.GetFunc = func(string, string) (Object, bool, error) {
					return Object{}, false, nil
				}
			},
			reason: "object_vanished",
		},
		{
			name: "object_changed",
			setup: func(rig *maintenanceRig) {
				rig.inventory.GetFunc = func(_ string, objectID string) (Object, bool, error) {
					changed := staleObject("build-a", "tree-a", objectID)
					changed.Owner = "another-attempt"
					return changed, true, nil
				}
			},
			reason: "object_changed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRig(t)
			rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
			rig.inventory.objects = map[string][]Object{"build-a": {staleObject("build-a", "tree-a", "obj-a1")}}
			tc.setup(rig)

			var report Report
			if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
				t.Fatalf("reclaimObjects: %v", err)
			}
			if report.Skipped != 1 || report.Reclaimed != 0 {
				t.Fatalf("report = %+v, want one skip and no reclaim", report)
			}
			if len(rig.inventory.deletes) != 0 {
				t.Fatalf("deletes = %+v, want none without a proven identity", rig.inventory.deletes)
			}
			if len(rig.envs.slotReads) != 0 || len(rig.sessions.openCalls) != 0 || len(rig.refs.calls) != 0 {
				t.Fatalf("recheck ran: slots %v sessions %v references %v", rig.envs.slotReads, rig.sessions.openCalls, rig.refs.calls)
			}
			entries := rig.audit.Entries()
			if len(entries) != 1 {
				t.Fatalf("audit entries = %+v, want one skip", entries)
			}
			entry := entries[0]
			if entry.Action != AuditSkip || entry.Reason != tc.reason || entry.ObjectID != "obj-a1" ||
				entry.EnvironmentID != "build-a" || entry.Kind != KindWorktree ||
				entry.SourceID != "src" || entry.WorkspaceID != "ws" || !entry.At.Equal(fixedTime) {
				t.Fatalf("entry = %+v, want a %s skip with the full object identity", entry, tc.reason)
			}
		})
	}
}

func TestReclaimObjectsWithStaleCandidate__DeletesTheReReadObject(t *testing.T) {
	rig := newRig(t)
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	candidate := staleObject("build-a", "tree-a", "obj-a1")
	candidate.Bytes = 1024
	rig.inventory.objects = map[string][]Object{"build-a": {candidate}}
	reRead := candidate
	reRead.Bytes = 2048
	rig.inventory.GetFunc = func(string, string) (Object, bool, error) { return reRead, true, nil }

	var report Report
	if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if report.Reclaimed != 1 || report.Skipped != 0 {
		t.Fatalf("report = %+v, want one reclaim", report)
	}
	if len(rig.inventory.deletes) != 1 {
		t.Fatalf("deletes = %+v, want one", rig.inventory.deletes)
	}
	if got := rig.inventory.deletes[0]; got.Bytes != reRead.Bytes {
		t.Fatalf("deleted object = %+v, want the in-lock re-read (bytes %d)", got, reRead.Bytes)
	}
	entries := rig.audit.Entries()
	if len(entries) != 1 || entries[0].Action != AuditReclaim || entries[0].Reason != "ttl_and_quiet_period" {
		t.Fatalf("audit entries = %+v, want one reclaim", entries)
	}
	if entries[0].Kind != KindWorktree || entries[0].SourceID != "src" || entries[0].WorkspaceID != "ws" || !entries[0].At.Equal(fixedTime) {
		t.Fatalf("entry = %+v, want the reclaimed object identity", entries[0])
	}
}

func TestReclaimObjectsWhenDeleteFails__AuditsFailureWithoutCounting(t *testing.T) {
	rig := newRig(t)
	deleteErr := errors.New("delete rejected")
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	candidate := staleObject("build-a", "tree-a", "obj-a1")
	rig.inventory.objects = map[string][]Object{"build-a": {candidate}}
	rig.inventory.DeleteFunc = func(Object) error { return deleteErr }

	var report Report
	if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if report.Reclaimed != 0 || report.Skipped != 0 {
		t.Fatalf("report = %+v, want the failed delete counted nowhere", report)
	}
	entries := rig.audit.Entries()
	if len(entries) != 1 || entries[0].Action != AuditFailed || entries[0].Reason != deleteErr.Error() {
		t.Fatalf("audit entries = %+v, want one failure", entries)
	}
}

func TestReclaimObjectsWhenInventoryListingFails__ReturnsWrappedError(t *testing.T) {
	rig := newRig(t)
	listErr := errors.New("inventory unavailable")
	rig.inventory.ListFunc = func(string) ([]Object, error) { return nil, listErr }

	var report Report
	err := rig.service.reclaimObjects(t.Context(), "build-a", &report)
	if !errors.Is(err, listErr) {
		t.Fatalf("reclaimObjects error = %v, want the listing failure", err)
	}
	if !strings.Contains(err.Error(), "list remote objects of build-a") {
		t.Fatalf("reclaimObjects error = %q, want the environment named", err)
	}
	if len(report.Entries) != 0 {
		t.Fatalf("report = %+v, want no decisions", report)
	}
}

func TestReclaimObjectsWhenDomainLockFails__ReturnsLockError(t *testing.T) {
	rig := newRig(t)
	lockErr := errors.New("locker unavailable")
	rig.locks.Err = lockErr
	rig.inventory.objects = map[string][]Object{"build-a": {staleObject("build-a", "tree-a", "obj-a1")}}

	var report Report
	err := rig.service.reclaimObjects(t.Context(), "build-a", &report)
	if !errors.Is(err, lockErr) {
		t.Fatalf("reclaimObjects error = %v, want the lock failure", err)
	}
	if !strings.Contains(err.Error(), domainKey("build-a", "src", "ws")) {
		t.Fatalf("reclaimObjects error = %q, want the domain key named", err)
	}
	if len(rig.inventory.deletes) != 0 || len(rig.envs.getCalls) != 0 {
		t.Fatalf("deletes = %v gets = %v, want no work without the lock", rig.inventory.deletes, rig.envs.getCalls)
	}
}

func TestReclaimObjectsAfterContextDone__StopsBeforeLocking(t *testing.T) {
	rig := newRig(t)
	rig.inventory.objects = map[string][]Object{"build-a": {staleObject("build-a", "tree-a", "obj-a1")}}
	ctx, cancel := testContextWithCancel()
	defer cancel()

	var report Report
	if err := rig.service.reclaimObjects(ctx, "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if len(rig.locks.keys) != 0 || len(rig.inventory.deletes) != 0 || len(report.Entries) != 0 {
		t.Fatalf("locks = %v deletes = %v report = %+v, want a cancelled round to stop", rig.locks.keys, rig.inventory.deletes, report)
	}
}

func TestReclaimObjectsOnCandidateWithMatchingFacts__LeavesObjectAlone(t *testing.T) {
	// A candidate whose Nix roots are no longer referenced and whose sessions
	// are all closed is the one shape the round may delete.
	rig := newRig(t)
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	candidate := staleObject("build-a", "tree-a", "obj-a1")
	candidate.NixRoots = []string{"/nix/store/stale"}
	candidate.SharedByAttempts = []string{"", "attempt-1"}
	rig.inventory.objects = map[string][]Object{"build-a": {candidate}}
	rig.refs.roots = map[string][]string{"build-a": {"/nix/store/other"}}

	var report Report
	if err := rig.service.reclaimObjects(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("reclaimObjects: %v", err)
	}
	if !reflect.DeepEqual(rig.inventory.deletes, []Object{candidate}) {
		t.Fatalf("deletes = %+v, want the candidate", rig.inventory.deletes)
	}
	if report.Reclaimed != 1 {
		t.Fatalf("report = %+v, want one reclaim", report)
	}
}
