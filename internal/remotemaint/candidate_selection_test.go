package remotemaint

import (
	"errors"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

func TestIsCandidate__RequiresBothPeriodsElapsed(t *testing.T) {
	cases := []struct {
		name     string
		ttl      time.Duration
		quiet    time.Duration
		lastUsed time.Time
		want     bool
	}{
		{name: "zero_timestamp", ttl: time.Hour, quiet: time.Hour, lastUsed: time.Time{}, want: false},
		{name: "younger_than_quiet", ttl: time.Hour, quiet: 2 * time.Hour, lastUsed: fixedTime.Add(-90 * time.Minute), want: false},
		{name: "younger_than_ttl", ttl: 2 * time.Hour, quiet: time.Hour, lastUsed: fixedTime.Add(-90 * time.Minute), want: false},
		{name: "exactly_quiet_and_ttl", ttl: time.Hour, quiet: time.Hour, lastUsed: fixedTime.Add(-time.Hour), want: true},
		{name: "past_both", ttl: time.Hour, quiet: 30 * time.Minute, lastUsed: fixedTime.Add(-3 * time.Hour), want: true},
		{name: "future_timestamp", ttl: time.Hour, quiet: time.Hour, lastUsed: fixedTime.Add(time.Minute), want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRigWithPeriods(t, tc.ttl, tc.quiet)
			object := Object{ID: "obj-a1", LastUsed: tc.lastUsed}
			if got := rig.service.isCandidate(object); got != tc.want {
				t.Fatalf("isCandidate(%v) = %v, want %v", tc.lastUsed, got, tc.want)
			}
		})
	}
}

func TestWithinRoot__OnlyDescendantPathsAuthorized(t *testing.T) {
	cases := []struct {
		name string
		root string
		path string
		want bool
	}{
		{name: "direct_child", root: "/srv/state", path: "/srv/state/worktrees/a", want: true},
		{name: "nested_child", root: "/srv/state", path: "/srv/state/a/b/c", want: true},
		{name: "root_with_trailing_separator", root: "/srv/state/", path: "/srv/state/a", want: true},
		{name: "path_is_root", root: "/srv/state", path: "/srv/state", want: false},
		{name: "escape_parent", root: "/srv/state", path: "/srv/state/../elsewhere", want: false},
		{name: "sibling_prefix", root: "/srv/state", path: "/srv/state-other/a", want: false},
		{name: "empty_root", root: "", path: "/srv/state/a", want: false},
		{name: "empty_path", root: "/srv/state", path: "", want: false},
		{name: "relative_path", root: "/srv/state", path: "relative/a", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := withinRoot(tc.root, tc.path); got != tc.want {
				t.Fatalf("withinRoot(%q, %q) = %v, want %v", tc.root, tc.path, got, tc.want)
			}
		})
	}
}

func TestSameStringSet__OrderIndependentWithMultiplicity(t *testing.T) {
	cases := []struct {
		name string
		a    []string
		b    []string
		want bool
	}{
		{name: "both_empty", a: nil, b: nil, want: true},
		{name: "nil_and_empty_slice", a: nil, b: []string{}, want: true},
		{name: "same_values", a: []string{"x", "y"}, b: []string{"x", "y"}, want: true},
		{name: "reordered", a: []string{"x", "y"}, b: []string{"y", "x"}, want: true},
		{name: "different_length", a: []string{"x"}, b: []string{"x", "y"}, want: false},
		{name: "different_value", a: []string{"x"}, b: []string{"y"}, want: false},
		{name: "duplicate_counts_differ", a: []string{"x", "x"}, b: []string{"x"}, want: false},
		{name: "repeated_values", a: []string{"x", "x", "y"}, b: []string{"x", "y", "x"}, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameStringSet(tc.a, tc.b); got != tc.want {
				t.Fatalf("sameStringSet(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestSameIdentity__AnyChangedOwnershipFactRejectsTheObject(t *testing.T) {
	base := staleObject("build-a", "tree-a", "obj-a1")
	base.Sessions = []string{"session-1", "session-2"}
	base.NixRoots = []string{"/nix/store/root-1"}
	base.SharedByAttempts = []string{"attempt-2"}

	cases := []struct {
		name   string
		mutate func(Object) Object
		want   bool
	}{
		{name: "unchanged", mutate: func(o Object) Object { return o }, want: true},
		{name: "sessions_reordered", mutate: func(o Object) Object {
			o.Sessions = []string{"session-2", "session-1"}
			return o
		}, want: true},
		{name: "id", mutate: func(o Object) Object { o.ID = "obj-a2"; return o }, want: false},
		{name: "kind", mutate: func(o Object) Object { o.Kind = KindBareRepo; return o }, want: false},
		{name: "environment", mutate: func(o Object) Object { o.EnvironmentID = "build-b"; return o }},
		{name: "source", mutate: func(o Object) Object { o.SourceID = "src-2"; return o }},
		{name: "workspace", mutate: func(o Object) Object { o.WorkspaceID = "ws-2"; return o }},
		{name: "generation", mutate: func(o Object) Object { o.Generation = "tree-b"; return o }},
		{name: "owner", mutate: func(o Object) Object { o.Owner = "attempt-3"; return o }},
		{name: "attempt", mutate: func(o Object) Object { o.AttemptID = "attempt-3"; return o }},
		{name: "references_complete", mutate: func(o Object) Object { o.ReferencesComplete = false; return o }},
		{name: "sessions", mutate: func(o Object) Object { o.Sessions = []string{"session-1", "session-3"}; return o }},
		{name: "nix_roots", mutate: func(o Object) Object { o.NixRoots = []string{"/nix/store/root-2"}; return o }},
		{name: "shared_attempts", mutate: func(o Object) Object { o.SharedByAttempts = []string{"attempt-3"}; return o }},
		{name: "path", mutate: func(o Object) Object { o.Path = "/srv/state/other"; return o }},
		{name: "newer_last_used", mutate: func(o Object) Object { o.LastUsed = base.LastUsed.Add(time.Second); return o }, want: false},
		{name: "older_last_used", mutate: func(o Object) Object { o.LastUsed = base.LastUsed.Add(-time.Second); return o }, want: true},
		{name: "shared_attempts_cleared", mutate: func(o Object) Object { o.SharedByAttempts = []string{}; return o }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := base
			if got := sameIdentity(a, tc.mutate(a)); got != tc.want {
				t.Fatalf("sameIdentity = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestFindSlot__ReturnsTheMatchingLedgerRow(t *testing.T) {
	slots := []environment.SlotView{
		{ID: "slot-a", State: string(environment.SlotActive)},
		{ID: "slot-b", State: string(environment.SlotIsolated)},
	}
	if got, ok := findSlot(slots, "slot-b"); !ok || got.ID != "slot-b" || got.State != string(environment.SlotIsolated) {
		t.Fatalf("findSlot(slot-b) = %+v, %v", got, ok)
	}
	if _, ok := findSlot(slots, "slot-missing"); ok {
		t.Fatalf("findSlot(slot-missing) reported a slot")
	}
}

func TestDomainKey__SeparatesAdjacentFields(t *testing.T) {
	if got, want := domainKey("env", "src", "ws"), "env\x00src\x00ws"; got != want {
		t.Fatalf("domainKey = %q, want %q", got, want)
	}
	if domainKey("env", "sr", "cws") == domainKey("env", "src", "ws") {
		t.Fatalf("adjacent field values collide")
	}
	if domainKey("env", "", "") == domainKey("env", "", "ws") {
		t.Fatalf("missing workspace does not change the key")
	}
}

func TestContains__ReportsMembership(t *testing.T) {
	values := []string{"a", "", "c"}
	for _, tc := range []struct {
		want string
		ok   bool
	}{
		{want: "a", ok: true},
		{want: "", ok: true},
		{want: "missing", ok: false},
	} {
		if got := contains(values, tc.want); got != tc.ok {
			t.Fatalf("contains(%v, %q) = %v, want %v", values, tc.want, got, tc.ok)
		}
	}
	if contains(nil, "a") {
		t.Fatalf("contains(nil, a) = true")
	}
}

func TestErrUnreadable__FormatsAndUnwrapsTheCause(t *testing.T) {
	var nilErr *ErrUnreadable
	if nilErr.Error() != "" {
		t.Fatalf("nil ErrUnreadable error = %q, want empty", nilErr.Error())
	}

	cause := errors.New("connection reset")
	err := &ErrUnreadable{Fact: "slot ledger", Err: cause}
	if got := err.Error(); got != "remote fact slot ledger is unreadable: connection reset" {
		t.Fatalf("error = %q, want the fact and cause", got)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("errors.Is(err, cause) = false, want the cause unwrapped")
	}
}
