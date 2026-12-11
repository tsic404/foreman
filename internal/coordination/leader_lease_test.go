package coordination

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/state"
)

// leaseFakeStore overrides only the lease primitives; every other CoordStore
type leaseFakeStore struct {
	state.CoordStore

	mu         sync.Mutex
	available  bool
	acquireOK  bool
	acquireErr error
	renewOK    bool
	renewErr   error
	instances  []string
	listErr    error
	released   []string
	heartbeats int
}

func (s *leaseFakeStore) Available() bool { return s.available }

func (s *leaseFakeStore) AcquireLeadership(context.Context, string, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acquireOK, s.acquireErr
}

func (s *leaseFakeStore) RenewLeadership(context.Context, string, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renewOK, s.renewErr
}

func (s *leaseFakeStore) ReleaseLeadership(_ context.Context, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.released = append(s.released, owner)
	return nil
}

func (s *leaseFakeStore) ListInstances(context.Context) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.instances...), s.listErr
}

func (s *leaseFakeStore) HeartbeatInstance(context.Context, string, time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.heartbeats++
	return nil
}

func (s *leaseFakeStore) setRenew(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewOK = ok
}

func (s *leaseFakeStore) releaseCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.released)
}

func (s *leaseFakeStore) heartbeatCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heartbeats
}

type leaderTestMetrics struct {
	mu      sync.Mutex
	results []string
}

func (m *leaderTestMetrics) LeaderChange(result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results = append(m.results, result)
}

func (m *leaderTestMetrics) snapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.results...)
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func leaseConfig() Config {
	return Config{LeaseTTL: 300 * time.Millisecond, TakeoverWindow: 0}
}

// TestRunGrantedLease__HoldsUntilShutdownThenReleases pins the happy path: an
// uncontended instance serves while the context lives and hands the lease back
// when the root context ends, so the next leader starts from a free lease.
func TestRunGrantedLease__HoldsUntilShutdownThenReleases(t *testing.T) {
	store := &leaseFakeStore{available: true, acquireOK: true, renewOK: true}
	metrics := &leaderTestMetrics{}
	l := New(store, "instance-a", leaseConfig(), WithMetrics(metrics))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	waitUntil(t, "the lease to be granted", l.Held)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v, want nil after shutdown cancellation", err)
	}
	if got := store.releaseCount(); got == 0 {
		t.Fatal("the granted lease was never released")
	}
	if results := metrics.snapshot(); len(results) != 1 || results[0] != "acquired" {
		t.Fatalf("lease changes = %v, want exactly [acquired]", results)
	}
}

// TestRunReconcileFailure__ReleasesLeaseAndNeverServes pins the takeover rule:
// a reconcile that fails must not grant the control plane, and the lease must
// be released so a healthy candidate can take over.
func TestRunReconcileFailure__ReleasesLeaseAndNeverServes(t *testing.T) {
	store := &leaseFakeStore{available: true, acquireOK: true, renewOK: true}
	l := New(store, "instance-b", leaseConfig(), WithOnAcquire(func(context.Context) error {
		return errors.New("reconcile refused")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	waitUntil(t, "the failed grant to release the lease", func() bool { return store.releaseCount() > 0 })
	if l.Held() {
		t.Fatal("Held became true although the takeover reconcile failed")
	}
	cancel()
	<-done
	if l.Held() {
		t.Fatal("Held became true after the run ended")
	}
}

// TestRunGrantLostBeforeServing__StaysFollower pins the re-verification step:
// if the lease lapsed between reconcile and serving, the candidate releases
// instead of serving on a lease another instance may now hold.
func TestRunGrantLostBeforeServing__StaysFollower(t *testing.T) {
	store := &leaseFakeStore{available: true, acquireOK: true, renewOK: false}
	l := New(store, "instance-c", leaseConfig())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	waitUntil(t, "the lapsed grant to be released", func() bool { return store.releaseCount() > 0 })
	if l.Held() {
		t.Fatal("Held became true although the lease could not be renewed before serving")
	}
	cancel()
	<-done
}

// TestRunLostLease__DropsHeldAndNotifies pins the follower transition: a
// failed renewal clears Held, fires the loss hook and counts the change, so
// control loops stop claiming on a lease somebody else may own.
func TestRunLostLease__DropsHeldAndNotifies(t *testing.T) {
	store := &leaseFakeStore{available: true, acquireOK: true, renewOK: true}
	metrics := &leaderTestMetrics{}
	lost := make(chan struct{}, 1)
	l := New(store, "instance-d", leaseConfig(), WithMetrics(metrics), WithOnLost(func() {
		select {
		case lost <- struct{}{}:
		default:
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	waitUntil(t, "the lease to be granted", l.Held)
	store.setRenew(false)
	select {
	case <-lost:
	case <-time.After(2 * time.Second):
		t.Fatal("the loss hook was not fired after the renewal failed")
	}
	if l.Held() {
		t.Fatal("Held stayed true after the lease was lost")
	}
	cancel()
	<-done
	results := metrics.snapshot()
	if len(results) != 2 || results[0] != "acquired" || results[1] != "lost" {
		t.Fatalf("lease changes = %v, want [acquired lost]", results)
	}
}

// TestLastInstance__AnswersFromSharedState pins the shutdown gate: only a
// reachable store with exactly this instance's row authorises deregistration.
func TestLastInstance__AnswersFromSharedState(t *testing.T) {
	cases := []struct {
		name      string
		store     *leaseFakeStore
		want      bool
		wantError bool
	}{
		{name: "unreachable store", store: &leaseFakeStore{available: false}, wantError: true},
		{name: "list failure", store: &leaseFakeStore{available: true, listErr: errors.New("outage")}, wantError: true},
		{name: "no liveness rows yet", store: &leaseFakeStore{available: true}, want: true},
		{name: "only this instance", store: &leaseFakeStore{available: true, instances: []string{"self"}}, want: true},
		{name: "another instance alive", store: &leaseFakeStore{available: true, instances: []string{"self", "other"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := New(tc.store, "self", leaseConfig())
			last, err := l.LastInstance(context.Background())
			if tc.wantError {
				if err == nil {
					t.Fatal("LastInstance returned no error for an unprovable instance count")
				}
				return
			}
			if err != nil {
				t.Fatalf("LastInstance: %v", err)
			}
			if last != tc.want {
				t.Fatalf("LastInstance = %v, want %v", last, tc.want)
			}
		})
	}
}

// TestLiveInstances__CountsReachableRows pins the migration gate: a cutover
// reads the reachable live-instance count, and an unanswered list is an error
// rather than a fabricated count.
func TestLiveInstances__CountsReachableRows(t *testing.T) {
	cases := []struct {
		name      string
		store     *leaseFakeStore
		want      int
		wantError bool
	}{
		{name: "unreachable store", store: &leaseFakeStore{available: false}, wantError: true},
		{name: "list failure", store: &leaseFakeStore{available: true, listErr: errors.New("outage")}, wantError: true},
		{name: "row not written yet", store: &leaseFakeStore{available: true}, want: 1},
		{name: "two instances", store: &leaseFakeStore{available: true, instances: []string{"a", "b"}}, want: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := New(tc.store, "self", leaseConfig())
			got, err := l.LiveInstances(context.Background())
			if tc.wantError {
				if err == nil {
					t.Fatal("LiveInstances returned a count although the store could not answer")
				}
				return
			}
			if err != nil {
				t.Fatalf("LiveInstances: %v", err)
			}
			if got != tc.want {
				t.Fatalf("LiveInstances = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestHeartbeatInstance__RefreshesUntilCancelled pins the liveness row: the
// loop writes the row before its first sleep and stops cleanly on shutdown.
func TestHeartbeatInstance__RefreshesUntilCancelled(t *testing.T) {
	store := &leaseFakeStore{available: true}
	l := New(store, "instance-e", Config{LeaseTTL: time.Second, InstanceTTL: 300 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.HeartbeatInstance(ctx) }()

	waitUntil(t, "the first liveness heartbeat", func() bool { return store.heartbeatCount() >= 1 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("HeartbeatInstance returned %v, want nil on cancellation", err)
	}
}

// TestWaitHeld__ReportsGrantOrTimeout pins the startup gate: WaitHeld answers
// true only when the lease is actually held, and a zero timeout never blocks.
func TestWaitHeld__ReportsGrantOrTimeout(t *testing.T) {
	store := &leaseFakeStore{available: true, acquireOK: true, renewOK: true}
	l := New(store, "instance-f", leaseConfig())
	if l.WaitHeld(context.Background(), 0) {
		t.Fatal("WaitHeld returned true before the lease was granted")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	defer func() {
		cancel()
		<-done
	}()
	waitUntil(t, "the lease to be granted", l.Held)
	if !l.WaitHeld(context.Background(), time.Second) {
		t.Fatal("WaitHeld returned false while the lease was held")
	}
}

// TestIdentity__StaysStableAndUnique pins the instance naming contract: the
// configured id is returned unchanged and a seeded id is opaque but stable.
func TestIdentity__StaysStableAndUnique(t *testing.T) {
	l := New(&leaseFakeStore{}, "instance-g", leaseConfig())
	if got := l.InstanceID(); got != "instance-g" {
		t.Fatalf("InstanceID = %q, want instance-g", got)
	}
	if got := InstanceIDFor("boot-123"); got != "boot-123" {
		t.Fatalf("InstanceIDFor(seed) = %q, want the seed unchanged", got)
	}
	first := InstanceIDFor("")
	second := InstanceIDFor("")
	if first == "" || second == "" {
		t.Fatal("InstanceIDFor(\"\") produced an empty id")
	}
	if first == second {
		t.Fatalf("InstanceIDFor(\"\") reused %q for two processes", first)
	}
}
