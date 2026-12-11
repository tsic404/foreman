package lifecycle

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
)

type shutdowntestGate struct {
	last bool
	err  error
}

func (g shutdowntestGate) LastInstance(context.Context) (bool, error) {
	return g.last, g.err
}

type shutdownTestServed struct {
	id     string
	err    error
	order  *[]string
	called *int
}

func (s *shutdownTestServed) WorkspaceID() string { return s.id }

func (s *shutdownTestServed) Deregister(context.Context) error {
	*s.called++
	if s.order != nil {
		*s.order = append(*s.order, "deregister:"+s.id)
	}
	return s.err
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// TestDeregisterOnShutdownWithoutGate__SendsPerIdentity pins the
// single-instance form: with no shared state to consult, every served
// identity sends its own C14, and one failing identity does not stop the rest.
func TestDeregisterOnShutdownWithoutGate__SendsPerIdentity(t *testing.T) {
	order := []string{}
	calls := 0
	served := []Deregisterer{
		&shutdownTestServed{id: "ws-a", order: &order, called: &calls},
		&shutdownTestServed{id: "ws-b", err: errors.New("transport down"), order: &order, called: &calls},
	}
	DeregisterOnShutdown(context.Background(), nil, served, silentLogger())
	if calls != 2 {
		t.Fatalf("deregistered %d identities, want 2 despite the second failing", calls)
	}
	if len(order) != 2 || order[0] != "deregister:ws-a" || order[1] != "deregister:ws-b" {
		t.Fatalf("deregistration order = %v, want each served identity once", order)
	}
}

// TestDeregisterOnShutdownWithGate__SkipsWhenCountUnprovable pins the
// narrowing: an unreachable store and a surviving peer both send nothing, so a
// live instance never loses the logical identity.
func TestDeregisterOnShutdownWithGate__SkipsWhenCountUnprovable(t *testing.T) {
	cases := []struct {
		name string
		gate LastInstanceGate
	}{
		{name: "store unreachable", gate: shutdowntestGate{err: errors.New("shared state unavailable")}},
		{name: "another instance alive", gate: shutdowntestGate{last: false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			served := []Deregisterer{&shutdownTestServed{id: "ws-a", called: &calls}}
			DeregisterOnShutdown(context.Background(), tc.gate, served, silentLogger())
			if calls != 0 {
				t.Fatalf("deregistered %d identities, want 0 when the last-instance verdict is not provable", calls)
			}
		})
	}
}

// TestDeregisterOnShutdownWithGate__DeregistersLastInstance pins the one case
// that narrows inwards: the store answered and this process is the only live
// instance, so each served identity sends its C14.
func TestDeregisterOnShutdownWithGate__DeregistersLastInstance(t *testing.T) {
	calls := 0
	served := []Deregisterer{
		&shutdownTestServed{id: "ws-a", called: &calls},
		&shutdownTestServed{id: "ws-b", called: &calls},
	}
	DeregisterOnShutdown(context.Background(), shutdowntestGate{last: true}, served, silentLogger())
	if calls != 2 {
		t.Fatalf("deregistered %d identities, want 2 for the last live instance", calls)
	}
}

// TestShutdown__StopsLoopsBeforeWaiting pins the production exit order: the
// loops are cancelled first, deregistration happens before Wait so an exit
// never delays C14 behind a claim round, and the returned instant precedes
// every side effect.
func TestShutdown__StopsLoopsBeforeWaiting(t *testing.T) {
	order := []string{}
	calls := 0
	started := Shutdown(context.Background(), ShutdownOptions{
		Cancel: func() { order = append(order, "cancel") },
		Gate:   shutdowntestGate{last: true},
		Served: []Deregisterer{&shutdownTestServed{id: "ws-a", order: &order, called: &calls}},
		Drain:  func(context.Context) { order = append(order, "drain") },
		Wait:   func(context.Context) { order = append(order, "wait") },
		Log:    silentLogger(),
	})
	if started.IsZero() {
		t.Fatal("Shutdown returned a zero start instant")
	}
	want := []string{"cancel", "deregister:ws-a", "drain", "wait"}
	if len(order) != len(want) {
		t.Fatalf("shutdown order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("shutdown order = %v, want %v", order, want)
		}
	}
}

// TestShutdown__ToleratesMissingHooks pins the shutdown face with unset
// callbacks: a process built without a drain or wait hook still deregisters and
// returns, so shutdown cannot panic on a partially wired process.
func TestShutdown__ToleratesMissingHooks(t *testing.T) {
	calls := 0
	Shutdown(context.Background(), ShutdownOptions{
		Gate:   nil,
		Served: []Deregisterer{&shutdownTestServed{id: "ws-a", called: &calls}},
		Log:    silentLogger(),
	})
	if calls != 1 {
		t.Fatalf("deregistered %d identities, want 1", calls)
	}
}
