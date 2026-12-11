package remotemaint

import (
	"errors"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

func TestRecheck__RejectsEveryUnprovenGate(t *testing.T) {
	factErr := errors.New("remote fact unavailable")
	fresh := fixedTime.Add(-30 * time.Minute)

	cases := []struct {
		name   string
		view   func(environment.EnvironmentView) environment.EnvironmentView
		object func(Object) Object
		rig    func(*maintenanceRig)
		want   bool
		reason string
	}{
		{
			name:   "environment_mismatch",
			object: func(o Object) Object { o.EnvironmentID = "build-elsewhere"; return o },
			reason: "environment_mismatch",
		},
		{
			name:   "generation_missing",
			object: func(o Object) Object { o.Generation = ""; return o },
			reason: "generation_mismatch",
		},
		{
			name:   "tree_identity_missing",
			view:   func(v environment.EnvironmentView) environment.EnvironmentView { v.Verification.TreeID = ""; return v },
			reason: "generation_mismatch",
		},
		{
			name:   "generation_stale",
			object: func(o Object) Object { o.Generation = "tree-old"; return o },
			reason: "generation_mismatch",
		},
		{
			name:   "owner_missing",
			object: func(o Object) Object { o.Owner = ""; return o },
			reason: "owner_missing",
		},
		{
			name:   "attempt_missing",
			object: func(o Object) Object { o.AttemptID = ""; return o },
			reason: "owner_missing",
		},
		{
			name:   "path_outside_root",
			object: func(o Object) Object { o.Path = "/srv/other/obj-a1"; return o },
			reason: "path_outside_authorized_root",
		},
		{
			name:   "reference_reappeared",
			object: func(o Object) Object { o.LastUsed = fresh; return o },
			reason: "reference_reappeared",
		},
		{
			name:   "references_incomplete",
			object: func(o Object) Object { o.ReferencesComplete = false; return o },
			reason: "references_incomplete",
		},
		{
			name: "slots_unreadable",
			rig: func(rig *maintenanceRig) {
				rig.envs.SlotsFunc = func(environment.ID, int) ([]environment.SlotView, error) {
					return nil, factErr
				}
			},
			reason: "slots_unreadable",
		},
		{
			name: "slot_present_by_attempt",
			rig: func(rig *maintenanceRig) {
				rig.envs.slots = map[string][]environment.SlotView{
					"build-a": {{ID: "attempt-1", State: string(environment.SlotActive)}},
				}
			},
			reason: "slot_present",
		},
		{
			name: "slot_present_by_session",
			rig: func(rig *maintenanceRig) {
				rig.envs.slots = map[string][]environment.SlotView{
					"build-a": {{ID: "slot-x", State: string(environment.SlotActive), SessionID: "session-1"}},
				}
			},
			object: func(o Object) Object { o.Sessions = []string{"session-1"}; return o },
			reason: "slot_present",
		},
		{
			name:   "shared_reference_present",
			object: func(o Object) Object { o.SharedByAttempts = []string{"attempt-2"}; return o },
			reason: "shared_reference_present",
		},
		{
			name:   "sessions_unwired",
			rig:    func(rig *maintenanceRig) { rig.service.cfg.Sessions = nil },
			reason: "sessions_unreadable",
		},
		{
			name: "sessions_unreadable",
			rig: func(rig *maintenanceRig) {
				rig.sessions.OpenFunc = func(string) ([]string, error) { return nil, factErr }
			},
			reason: "sessions_unreadable",
		},
		{
			name:   "session_open",
			object: func(o Object) Object { o.Sessions = []string{"session-1"}; return o },
			rig: func(rig *maintenanceRig) {
				rig.sessions.open = map[string][]string{"build-a": {"session-1"}}
			},
			reason: "session_open",
		},
		{
			name:   "nix_roots_unwired",
			rig:    func(rig *maintenanceRig) { rig.service.cfg.References = nil },
			reason: "nix_roots_unreadable",
		},
		{
			name: "nix_roots_unreadable",
			rig: func(rig *maintenanceRig) {
				rig.refs.NixRootsFunc = func(string) ([]string, error) { return nil, factErr }
			},
			reason: "nix_roots_unreadable",
		},
		{
			name:   "nix_root_referenced",
			object: func(o Object) Object { o.NixRoots = []string{"/nix/store/live"}; return o },
			rig: func(rig *maintenanceRig) {
				rig.refs.roots = map[string][]string{"build-a": {"/nix/store/live"}}
			},
			reason: "nix_root_referenced",
		},
		{
			name:   "all_facts_proven",
			object: func(o Object) Object { return o },
			want:   true,
		},
		{
			name: "closed_session_unreferenced_root",
			object: func(o Object) Object {
				o.Sessions = []string{"session-1", ""}
				o.NixRoots = []string{"/nix/store/stale"}
				return o
			},
			rig: func(rig *maintenanceRig) {
				rig.refs.roots = map[string][]string{"build-a": {"/nix/store/other"}}
			},
			want: true,
		},
		{
			name:   "own_attempt_shares_are_ignored",
			object: func(o Object) Object { o.SharedByAttempts = []string{"", "attempt-1"}; return o },
			want:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRig(t)
			view := reclaimableEnv("build-a", "tree-1")
			if tc.view != nil {
				view = tc.view(view)
			}
			object := staleObject("build-a", "tree-1", "obj-a1")
			if tc.object != nil {
				object = tc.object(object)
			}
			if tc.rig != nil {
				tc.rig(rig)
			}

			ok, reason := rig.service.recheck(t.Context(), view, object)
			if ok != tc.want {
				t.Fatalf("recheck ok = %v, want %v", ok, tc.want)
			}
			if reason != tc.reason {
				t.Fatalf("recheck reason = %q, want %q", reason, tc.reason)
			}
		})
	}
}
