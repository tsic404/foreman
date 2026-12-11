package proxy

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

// TestNewControlPlane__RendersTheSupervisionOrder pins the assembly contract:
// the loop set carries claim, heartbeat and lease in supervision order, and the
// WS subscriber plus the profile refresher join it only when the subscription
// is enabled.
func TestNewControlPlane__RendersTheSupervisionOrder(t *testing.T) {
	client := NewClient(Config{WorkspaceID: "ws-1"}, "token")

	plain := NewControlPlane(ControlPlaneOptions{
		ProxyConfig: Config{WorkspaceID: "ws-1"},
		Client:      client,
		Logger:      discardLogger(),
		WorkspaceID: "ws-1",
	})
	plain.SetLeaderGate(func() bool { return true })
	plain.SetDeclarationPublisher(func(context.Context, *Client) error { return nil })
	names := componentNames(plain.Components())
	want := []string{"claim", "heartbeat", "lease"}
	if len(names) != len(want) {
		t.Fatalf("components = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("components = %v, want %v", names, want)
		}
	}

	subscribed := NewControlPlane(ControlPlaneOptions{
		ProxyConfig: Config{WorkspaceID: "ws-1"},
		Client:      client,
		Logger:      discardLogger(),
		WorkspaceID: "ws-1",
		WSEnabled:   true,
	})
	subscribed.SetLeaderGate(func() bool { return true })
	names = componentNames(subscribed.Components())
	want = []string{"claim", "heartbeat", "lease", "ws-subscriber", "profile-refresh"}
	if len(names) != len(want) {
		t.Fatalf("subscribed components = %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("subscribed components = %v, want %v", names, want)
		}
	}
	if subscribed.WS == nil {
		t.Fatal("the subscribed plane has no WS subscriber")
	}
}

func componentNames(components []Component) []string {
	out := make([]string, 0, len(components))
	for _, c := range components {
		out = append(out, c.Name)
	}
	return out
}

// TestProfileRefresher__DropsEventsOnANonHolder pins §1.6's degraded face: a
// change event that reaches a follower is dropped instead of running a probe
// Job, and the loop still stops cleanly on shutdown.
func TestProfileRefresher__DropsEventsOnANonHolder(t *testing.T) {
	refresher := NewProfileRefresher(nil,
		WithProfileRefresherLogger(discardLogger()),
		WithProfileRefresherClock(func() time.Time { return time.Unix(0, 0) }))
	refresher.SetLeaderGate(func() bool { return false })
	refresher.Notify()
	refresher.Notify() // a pending signal already schedules the run

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- refresher.Run(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for len(refresher.trigger) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the refresher did not consume the change event")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v, want nil on shutdown", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}
