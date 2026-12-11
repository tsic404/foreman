package catalog

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestNextSyncAtFollowsTheRetryBudget pins the automatic cadence: the normal
// period until the budget is spent, then doubling backoff capped at one day.
func TestNextSyncAt__FollowsTheRetryBudget(t *testing.T) {
	now := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	if got := nextSyncAt(Source{AutoSync: false, SyncPeriod: time.Minute}, now); !got.IsZero() {
		t.Fatalf("opted-out source next sync = %v, want zero", got)
	}
	if got := nextSyncAt(Source{AutoSync: true}, now); !got.Equal(now.Add(DefaultSyncPeriod)) {
		t.Fatalf("default period = %v, want %v", got, now.Add(DefaultSyncPeriod))
	}
	cases := []struct {
		name         string
		period       time.Duration
		budget       int
		failures     int
		wantInterval time.Duration
	}{
		{"within budget", 10 * time.Second, 3, 1, 10 * time.Second},
		{"one over budget", 10 * time.Second, 3, 4, 20 * time.Second},
		{"two over budget", 10 * time.Second, 3, 5, 40 * time.Second},
		{"spent budget", 10 * time.Second, 1, 100, 24 * time.Hour},
	}
	for _, tc := range cases {
		src := Source{AutoSync: true, SyncPeriod: tc.period, RetryBudget: tc.budget, FailureCount: tc.failures}
		if got := nextSyncAt(src, now); !got.Equal(now.Add(tc.wantInterval)) {
			t.Fatalf("%s: next sync = %v, want %v", tc.name, got, now.Add(tc.wantInterval))
		}
	}
}

// TestScopeWorkspacesRefusesARevokedWorkspace keeps a configured workspace the
// credential no longer answers for a visible scope failure rather than a
// silent narrowing.
func TestScopeWorkspaces__RefusesARevokedWorkspace(t *testing.T) {
	workspaces := []Workspace{{ID: "ws-core", Name: "core"}, {ID: "ws-dev", Name: "dev"}}
	all, err := scopeWorkspaces(Source{}, workspaces)
	if err != nil || len(all) != 2 {
		t.Fatalf("unscoped = %+v, %v; want every workspace", all, err)
	}
	subset, err := scopeWorkspaces(Source{AllowedWorkspaces: []string{"ws-dev"}}, workspaces)
	if err != nil {
		t.Fatalf("subset: %v", err)
	}
	if len(subset) != 1 || subset[0].ID != "ws-dev" {
		t.Fatalf("subset = %+v, want the configured workspace", subset)
	}
	_, err = scopeWorkspaces(Source{AllowedWorkspaces: []string{"ws-core", "ws-gone"}}, workspaces)
	var upstream *UpstreamError
	if !errors.As(err, &upstream) || upstream.Kind != UpstreamUnauthorized {
		t.Fatalf("missing workspace err = %v, want an unauthorized scope failure", err)
	}
	if !strings.Contains(err.Error(), "1 configured workspace") {
		t.Fatalf("scope error = %q, want it to name the missing count", err)
	}
}

// TestDiffTombstonesTracksAbsenceAndReappearance pins the tombstone rules: a
// removed object is recorded once, an existing tombstone keeps its removal
// time, and a reappearing object drops its tombstone.
func TestDiffTombstones__TracksAbsenceAndReappearance(t *testing.T) {
	removedAt := time.Date(2026, 11, 19, 9, 0, 0, 0, time.UTC)
	now := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	previous := Snapshot{
		Workspaces: []Workspace{{ID: "ws-core", Name: "core"}},
		Agents:     []Agent{{WorkspaceID: "ws-core", ID: "agent-1"}},
		Tombstones: []Tombstone{{Kind: TombstoneAgent, WorkspaceID: "ws-core", ID: "agent-old", RemovedAt: removedAt, Generation: 1}},
	}
	next := Snapshot{}
	tombstones := diffTombstones(previous, next, 2, now)
	if len(tombstones) != 3 {
		t.Fatalf("tombstones = %+v, want workspace, agent and the retained old tombstone", tombstones)
	}
	byKey := map[string]Tombstone{}
	for _, tombstone := range tombstones {
		byKey[string(tombstone.Kind)+"/"+tombstone.ID] = tombstone
	}
	if got := byKey["workspace/ws-core"]; got.Generation != 2 || !got.RemovedAt.Equal(now) {
		t.Fatalf("workspace tombstone = %+v, want the new generation and removal time", got)
	}
	if got := byKey["agent/agent-1"]; got.WorkspaceID != "ws-core" || !got.RemovedAt.Equal(now) {
		t.Fatalf("agent tombstone = %+v", got)
	}
	if got := byKey["agent/agent-old"]; !got.RemovedAt.Equal(removedAt) || got.Generation != 2 {
		t.Fatalf("retained tombstone = %+v, want its original removal time at the new generation", got)
	}

	reappeared := diffTombstones(next, previous, 3, now)
	if len(reappeared) != 0 {
		t.Fatalf("tombstones after reappearance = %+v, want none", reappeared)
	}
}

// TestBoundedErrorClipsTheRecordedReason keeps a long upstream failure from
// filling the source record and the audit row.
func TestBoundedError__ClipsTheRecordedReason(t *testing.T) {
	if got := boundedError(nil); got != "" {
		t.Fatalf("nil error = %q", got)
	}
	if got := boundedError(errors.New("  short reason  ")); got != "short reason" {
		t.Fatalf("short error = %q, want it trimmed", got)
	}
	exact := strings.Repeat("a", 300)
	if got := boundedError(errors.New(exact)); got != exact {
		t.Fatalf("exactly bounded error changed length %d", len(got))
	}
	long := strings.Repeat("b", 400)
	got := boundedError(errors.New(long))
	if len(got) != 303 || !strings.HasSuffix(got, "…") {
		t.Fatalf("long error = %d bytes ending %q, want the 300-byte clip plus an ellipsis", len(got), got[len(got)-1:])
	}
}

// TestCountManagementCountsOnlyTheRequestedClass.
func TestCountManagement__CountsOnlyTheRequestedClass(t *testing.T) {
	agents := []Agent{
		{Management: ManagedForeman},
		{Management: ManagedForeman},
		{Management: ManagedUnmanaged},
		{Management: ManagedUnbound},
	}
	if got := countManagement(agents, ManagedForeman); got != 2 {
		t.Fatalf("foreman count = %d, want 2", got)
	}
	if got := countManagement(agents, ManagedUnmanaged); got != 1 {
		t.Fatalf("unmanaged count = %d, want 1", got)
	}
	if got := countManagement(nil, ManagedForeman); got != 0 {
		t.Fatalf("empty count = %d", got)
	}
}

// TestSourceVisibleProvesAReachThreeWays keeps a grant from reaching a source
// only through facts it cannot see.
func TestSourceVisible__ProvesAReachThreeWays(t *testing.T) {
	src := Source{ID: "atlas", AllowedWorkspaces: []string{"ws-core"}}
	snap := Snapshot{Workspaces: []Workspace{{ID: "ws-dev"}}}
	if !sourceVisible(src, Snapshot{}, false, Grant{}) {
		t.Fatal("the deployment-wide grant did not reach the source")
	}
	if !sourceVisible(src, Snapshot{}, false, Grant{Scopes: []Scope{{ServerID: "atlas", WorkspaceID: "ws-core"}}}) {
		t.Fatal("the configured scope did not prove the source")
	}
	if sourceVisible(src, Snapshot{}, false, Grant{Scopes: []Scope{{ServerID: "atlas", WorkspaceID: "ws-dev"}}}) {
		t.Fatal("a grant reached a source with no configured scope and no snapshot")
	}
	if !sourceVisible(src, snap, true, Grant{Scopes: []Scope{{ServerID: "atlas", WorkspaceID: "ws-dev"}}}) {
		t.Fatal("a synced workspace did not prove the source")
	}
	if sourceVisible(Source{ID: "atlas"}, snap, false, Grant{Scopes: []Scope{{ServerID: "atlas", WorkspaceID: "ws-dev"}}}) {
		t.Fatal("a grant reached a source whose directory is not synced")
	}
}

// TestWriteBackCapabilityNamesEveryClosureReason keeps the editor closed with a
// reason instead of faking a writable source.
func TestWriteBackCapability__NamesEveryClosureReason(t *testing.T) {
	cases := []struct {
		name        string
		src         Source
		hasSnapshot bool
		enabled     bool
	}{
		{"revoked", Source{Connection: ConnectionUnauthorized}, true, false},
		{"no snapshot", Source{Connection: ConnectionOK}, false, false},
		{"unreachable", Source{Connection: ConnectionFailed}, true, false},
		{"writable", Source{Connection: ConnectionOK}, true, true},
	}
	for _, tc := range cases {
		capability := writeBackCapability(tc.src, tc.hasSnapshot)
		if capability.Enabled != tc.enabled {
			t.Fatalf("%s: capability = %+v, want enabled=%v", tc.name, capability, tc.enabled)
		}
		if !tc.enabled && capability.Reason == "" {
			t.Fatalf("%s: closed editor carries no reason", tc.name)
		}
	}
}

// TestCanonicalSourceURL__NormalizesOnlyTheSpelling.
func TestCanonicalSourceURL__NormalizesOnlyTheSpelling(t *testing.T) {
	if got := canonicalSourceURL("  https://atlas.example.test/  "); got != "https://atlas.example.test" {
		t.Fatalf("canonical URL = %q", got)
	}
	if got := canonicalSourceURL("https://atlas.example.test/path/"); got != "https://atlas.example.test/path" {
		t.Fatalf("path URL = %q", got)
	}
}

// TestManagementFor__ClassifiesTheActualBinding keeps the class derived from the
// binding and this deployment's runtime set.
func TestManagementFor__ClassifiesTheActualBinding(t *testing.T) {
	managed := map[string]bool{"rt-foreman": true}
	if got := managementFor(Agent{RuntimeID: "", RuntimeBound: false}, managed); got != ManagedUnbound {
		t.Fatalf("unbound = %q", got)
	}
	if got := managementFor(Agent{RuntimeID: "rt-foreman", RuntimeBound: false}, managed); got != ManagedUnbound {
		t.Fatalf("bound flag false = %q, want unbound", got)
	}
	if got := managementFor(Agent{RuntimeID: "rt-foreman", RuntimeBound: true}, managed); got != ManagedForeman {
		t.Fatalf("foreman = %q", got)
	}
	if got := managementFor(Agent{RuntimeID: "rt-other", RuntimeBound: true}, managed); got != ManagedUnmanaged {
		t.Fatalf("outside = %q", got)
	}
}
