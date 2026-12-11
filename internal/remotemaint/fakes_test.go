package remotemaint

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

// fixedTime is the clock every round test uses, so audit timestamps are exact.
var fixedTime = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

const (
	testTTL   = 2 * time.Hour
	testQuiet = time.Hour
)

func fixedNow() time.Time { return fixedTime }

// maintenanceRig wires one service with in-memory fakes. Tests configure the
// fakes and then either drive RunOnce or one unexported step.
type maintenanceRig struct {
	service   *Service
	envs      *fakeEnvironments
	inventory *fakeInventory
	sessions  *fakeSessions
	refs      *fakeReferences
	locks     *fakeLocker
	audit     *MemoryAuditor
}

func newRig(t *testing.T) *maintenanceRig {
	t.Helper()
	return newRigWithPeriods(t, testTTL, testQuiet)
}

func newRigWithPeriods(t *testing.T, ttl, quiet time.Duration) *maintenanceRig {
	t.Helper()
	rig := &maintenanceRig{
		envs:      &fakeEnvironments{},
		inventory: &fakeInventory{},
		sessions:  &fakeSessions{},
		refs:      &fakeReferences{},
		locks:     &fakeLocker{},
		audit:     NewMemoryAuditor(),
	}
	service, err := New(Config{
		Environments: rig.envs,
		Inventory:    rig.inventory,
		Sessions:     rig.sessions,
		References:   rig.refs,
		Locks:        rig.locks,
		Audit:        rig.audit,
		Now:          fixedNow,
		TTL:          ttl,
		Quiet:        quiet,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	rig.service = service
	return rig
}

// reclaimableEnv is one registered environment whose state root and tree
// identity authorize descendant objects.
func reclaimableEnv(id, treeID string) environment.EnvironmentView {
	return environment.EnvironmentView{
		ID:           id,
		StateRoot:    "/srv/state",
		Verification: environment.VerificationView{TreeID: treeID},
	}
}

// staleObject is a fully associated object past both the TTL and quiet period.
func staleObject(envID, treeID, id string) Object {
	return Object{
		ID:                 id,
		Kind:               KindWorktree,
		EnvironmentID:      envID,
		SourceID:           "src",
		WorkspaceID:        "ws",
		Generation:         treeID,
		Owner:              "attempt-1",
		AttemptID:          "attempt-1",
		Path:               "/srv/state/worktrees/" + id,
		ReferencesComplete: true,
		LastUsed:           fixedTime.Add(-3 * time.Hour),
	}
}

func isolatedSlot(id, sessionID string) environment.SlotView {
	return environment.SlotView{ID: id, State: string(environment.SlotIsolated), SessionID: sessionID}
}

func closedKey(environmentID, sessionID string) string {
	return environmentID + "\x00" + sessionID
}

type fakeEnvironments struct {
	views []environment.EnvironmentView
	slots map[string][]environment.SlotView

	ListFunc    func() ([]environment.EnvironmentView, error)
	GetFunc     func(id environment.ID) (environment.EnvironmentView, error)
	SlotsFunc   func(id environment.ID, call int) ([]environment.SlotView, error)
	ConfirmFunc func(id environment.ID, slotID string) (environment.Slot, error)

	mu           sync.Mutex
	getCalls     []string
	slotReads    []string
	confirmCalls []string
}

func (f *fakeEnvironments) List(context.Context, environment.Filter, environment.Grant) ([]environment.EnvironmentView, error) {
	if f.ListFunc != nil {
		return f.ListFunc()
	}
	return append([]environment.EnvironmentView(nil), f.views...), nil
}

func (f *fakeEnvironments) Get(_ context.Context, id environment.ID, _ environment.Grant) (environment.EnvironmentView, error) {
	f.mu.Lock()
	f.getCalls = append(f.getCalls, string(id))
	f.mu.Unlock()
	if f.GetFunc != nil {
		return f.GetFunc(id)
	}
	for _, view := range f.views {
		if view.ID == string(id) {
			return view, nil
		}
	}
	return environment.EnvironmentView{}, environment.ErrNotFound
}

func (f *fakeEnvironments) Slots(_ context.Context, id environment.ID, _ environment.Grant) ([]environment.SlotView, error) {
	f.mu.Lock()
	f.slotReads = append(f.slotReads, string(id))
	call := len(f.slotReads)
	f.mu.Unlock()
	if f.SlotsFunc != nil {
		return f.SlotsFunc(id, call)
	}
	return append([]environment.SlotView(nil), f.slots[string(id)]...), nil
}

func (f *fakeEnvironments) ConfirmRemoteClose(_ context.Context, id environment.ID, slotID string) (environment.Slot, error) {
	f.mu.Lock()
	f.confirmCalls = append(f.confirmCalls, string(id)+"/"+slotID)
	f.mu.Unlock()
	if f.ConfirmFunc != nil {
		return f.ConfirmFunc(id, slotID)
	}
	return environment.Slot{ID: slotID, State: environment.SlotActive}, nil
}

type fakeInventory struct {
	objects map[string][]Object

	ListFunc   func(environmentID string) ([]Object, error)
	GetFunc    func(environmentID, objectID string) (Object, bool, error)
	DeleteFunc func(Object) error

	mu        sync.Mutex
	listCalls []string
	getCalls  []string
	deletes   []Object
}

func (f *fakeInventory) List(_ context.Context, environmentID string) ([]Object, error) {
	f.mu.Lock()
	f.listCalls = append(f.listCalls, environmentID)
	f.mu.Unlock()
	if f.ListFunc != nil {
		return f.ListFunc(environmentID)
	}
	return append([]Object(nil), f.objects[environmentID]...), nil
}

func (f *fakeInventory) Get(_ context.Context, environmentID, objectID string) (Object, bool, error) {
	f.mu.Lock()
	f.getCalls = append(f.getCalls, environmentID+"/"+objectID)
	f.mu.Unlock()
	if f.GetFunc != nil {
		return f.GetFunc(environmentID, objectID)
	}
	for _, object := range f.objects[environmentID] {
		if object.ID == objectID {
			return object, true, nil
		}
	}
	return Object{}, false, nil
}

func (f *fakeInventory) Delete(_ context.Context, object Object) error {
	f.mu.Lock()
	f.deletes = append(f.deletes, object)
	f.mu.Unlock()
	if f.DeleteFunc != nil {
		return f.DeleteFunc(object)
	}
	return nil
}

type fakeSessions struct {
	open   map[string][]string
	closed map[string]bool

	OpenFunc   func(environmentID string) ([]string, error)
	ClosedFunc func(environmentID, sessionID string) (bool, error)

	mu          sync.Mutex
	openCalls   []string
	closedCalls []string
}

func (f *fakeSessions) Open(_ context.Context, environmentID string) ([]string, error) {
	f.mu.Lock()
	f.openCalls = append(f.openCalls, environmentID)
	f.mu.Unlock()
	if f.OpenFunc != nil {
		return f.OpenFunc(environmentID)
	}
	return append([]string(nil), f.open[environmentID]...), nil
}

func (f *fakeSessions) Closed(_ context.Context, environmentID, sessionID string) (bool, error) {
	f.mu.Lock()
	f.closedCalls = append(f.closedCalls, closedKey(environmentID, sessionID))
	f.mu.Unlock()
	if f.ClosedFunc != nil {
		return f.ClosedFunc(environmentID, sessionID)
	}
	return f.closed[closedKey(environmentID, sessionID)], nil
}

type fakeReferences struct {
	roots map[string][]string

	NixRootsFunc func(environmentID string) ([]string, error)

	mu    sync.Mutex
	calls []string
}

func (f *fakeReferences) NixRoots(_ context.Context, environmentID string) ([]string, error) {
	f.mu.Lock()
	f.calls = append(f.calls, environmentID)
	f.mu.Unlock()
	if f.NixRootsFunc != nil {
		return f.NixRootsFunc(environmentID)
	}
	return append([]string(nil), f.roots[environmentID]...), nil
}

// fakeLocker records the domains it serializes instead of blocking, so a test
// can assert which keys one round takes without coordinating goroutines.
type fakeLocker struct {
	Err error

	mu      sync.Mutex
	keys    []string
	unlocks int
}

func (l *fakeLocker) Lock(_ context.Context, key string) (func(), error) {
	l.mu.Lock()
	l.keys = append(l.keys, key)
	l.mu.Unlock()
	if l.Err != nil {
		return nil, l.Err
	}
	return func() {
		l.mu.Lock()
		l.unlocks++
		l.mu.Unlock()
	}, nil
}
