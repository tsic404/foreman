package remotemaint

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/environment"
)

func TestConfirmOneSlotWithClosedSession__ConfirmsRemoteCloseOnly(t *testing.T) {
	rig := newRig(t)
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "session-a")}}
	rig.sessions.closed = map[string]bool{closedKey("build-a", "session-a"): true}

	var report Report
	if err := rig.service.confirmSlots(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("confirmSlots: %v", err)
	}
	if report.SlotsConfirmed != 1 || report.Skipped != 0 {
		t.Fatalf("report = %+v, want exactly one confirmed slot", report)
	}
	if !reflect.DeepEqual(rig.envs.confirmCalls, []string{"build-a/slot-a"}) {
		t.Fatalf("confirm calls = %v, want build-a/slot-a", rig.envs.confirmCalls)
	}
	if len(rig.audit.Entries()) != 1 {
		t.Fatalf("audit entries = %+v, want one confirmation", rig.audit.Entries())
	}
	entry := rig.audit.Entries()[0]
	if entry.Action != AuditConfirm || entry.Reason != "remote_close_confirmed" || entry.ObjectID != "slot-a" || !entry.At.Equal(fixedTime) {
		t.Fatalf("entry = %+v, want a remote_close_confirmed confirmation", entry)
	}
	if len(rig.locks.keys) != 1 || rig.locks.unlocks != 1 {
		t.Fatalf("locks = %v unlocks = %d, want the slot domain locked and released once", rig.locks.keys, rig.locks.unlocks)
	}
}

func TestConfirmSlotsWithActiveSlots__TakesNoLockAndReadsNoSession(t *testing.T) {
	rig := newRig(t)
	rig.envs.slots = map[string][]environment.SlotView{
		"build-a": {{ID: "slot-a", State: string(environment.SlotActive), SessionID: "session-a"}},
	}

	var report Report
	if err := rig.service.confirmSlots(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("confirmSlots: %v", err)
	}
	if len(rig.locks.keys) != 0 || len(rig.sessions.closedCalls) != 0 || len(report.Entries) != 0 {
		t.Fatalf("locks = %v session reads = %v entries = %+v, want an untouched active slot", rig.locks.keys, rig.sessions.closedCalls, report.Entries)
	}
}

func TestConfirmSlotsWithoutSessionFacts__ConfirmsNothing(t *testing.T) {
	rig := newRig(t)
	rig.service.cfg.Sessions = nil
	rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "session-a")}}

	var report Report
	if err := rig.service.confirmSlots(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("confirmSlots: %v", err)
	}
	if len(rig.envs.slotReads) != 0 || len(report.Entries) != 0 || len(rig.locks.keys) != 0 {
		t.Fatalf("slot reads = %v entries = %+v locks = %v, want an unwired session source to be inert", rig.envs.slotReads, report.Entries, rig.locks.keys)
	}
}

func TestConfirmSlotsWhenDomainLockFails__ReturnsLockError(t *testing.T) {
	rig := newRig(t)
	lockErr := errors.New("locker unavailable")
	rig.locks.Err = lockErr
	rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "session-a")}}

	var report Report
	err := rig.service.confirmSlots(t.Context(), "build-a", &report)
	if !errors.Is(err, lockErr) {
		t.Fatalf("confirmSlots error = %v, want the lock failure", err)
	}
	if !strings.Contains(err.Error(), "lock ") {
		t.Fatalf("confirmSlots error = %q, want the lock operation named", err)
	}
	if len(rig.envs.confirmCalls) != 0 || report.SlotsConfirmed != 0 {
		t.Fatalf("confirm calls = %v report = %+v, want no confirmation without the lock", rig.envs.confirmCalls, report)
	}
}

func TestConfirmOneSlotWhenRemoteCloseIsRejected__AuditsFailureWithoutCounting(t *testing.T) {
	rig := newRig(t)
	closeErr := errors.New("remote close rejected")
	rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
	rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "session-a")}}
	rig.sessions.closed = map[string]bool{closedKey("build-a", "session-a"): true}
	rig.envs.ConfirmFunc = func(environment.ID, string) (environment.Slot, error) {
		return environment.Slot{}, closeErr
	}

	var report Report
	if err := rig.service.confirmSlots(t.Context(), "build-a", &report); err != nil {
		t.Fatalf("confirmSlots: %v", err)
	}
	if report.SlotsConfirmed != 0 || report.Skipped != 0 {
		t.Fatalf("report = %+v, want no confirmed or skipped slot", report)
	}
	entries := rig.audit.Entries()
	if len(entries) != 1 || entries[0].Action != AuditFailed || entries[0].Reason != closeErr.Error() {
		t.Fatalf("audit entries = %+v, want one failed close", entries)
	}
}

func TestConfirmOneSlotSkipReasons__AuditsFirstUnprovenFact(t *testing.T) {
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
			name: "slots_unreadable",
			setup: func(rig *maintenanceRig) {
				rig.envs.SlotsFunc = func(_ environment.ID, call int) ([]environment.SlotView, error) {
					if call == 2 {
						return nil, errors.New("slots unavailable")
					}
					return []environment.SlotView{isolatedSlot("slot-a", "session-a")}, nil
				}
			},
			reason: "slots_unreadable",
		},
		{
			name: "slot_state_changed",
			setup: func(rig *maintenanceRig) {
				rig.envs.SlotsFunc = func(_ environment.ID, call int) ([]environment.SlotView, error) {
					if call == 2 {
						return []environment.SlotView{{ID: "slot-a", State: string(environment.SlotActive), SessionID: "session-a"}}, nil
					}
					return []environment.SlotView{isolatedSlot("slot-a", "session-a")}, nil
				}
			},
			reason: "slot_state_changed",
		},
		{
			name: "slot_vanished",
			setup: func(rig *maintenanceRig) {
				rig.envs.SlotsFunc = func(_ environment.ID, call int) ([]environment.SlotView, error) {
					if call == 2 {
						return nil, nil
					}
					return []environment.SlotView{isolatedSlot("slot-a", "session-a")}, nil
				}
			},
			reason: "slot_state_changed",
		},
		{
			name: "session_identity_missing",
			setup: func(rig *maintenanceRig) {
				rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "")}}
			},
			reason: "session_identity_missing",
		},
		{
			name: "session_unreadable",
			setup: func(rig *maintenanceRig) {
				rig.sessions.ClosedFunc = func(string, string) (bool, error) {
					return false, errors.New("session facts unavailable")
				}
			},
			reason: "session_unreadable",
		},
		{
			name: "session_still_open",
			setup: func(rig *maintenanceRig) {
				rig.sessions.closed = map[string]bool{closedKey("build-a", "session-a"): false}
			},
			reason: "session_still_open",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRig(t)
			rig.envs.views = []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}
			rig.envs.slots = map[string][]environment.SlotView{"build-a": {isolatedSlot("slot-a", "session-a")}}
			rig.sessions.closed = map[string]bool{closedKey("build-a", "session-a"): true}
			tc.setup(rig)

			var report Report
			if err := rig.service.confirmSlots(t.Context(), "build-a", &report); err != nil {
				t.Fatalf("confirmSlots: %v", err)
			}
			if report.Skipped != 1 || report.SlotsConfirmed != 0 {
				t.Fatalf("report = %+v, want one skip and no confirmation", report)
			}
			if len(rig.envs.confirmCalls) != 0 {
				t.Fatalf("confirm calls = %v, want none", rig.envs.confirmCalls)
			}
			entries := rig.audit.Entries()
			if len(entries) != 1 {
				t.Fatalf("audit entries = %+v, want one skip", entries)
			}
			entry := entries[0]
			if entry.Action != AuditSkip || entry.Reason != tc.reason || entry.ObjectID != "slot-a" || !entry.At.Equal(fixedTime) {
				t.Fatalf("entry = %+v, want a %s skip", entry, tc.reason)
			}
		})
	}
}
