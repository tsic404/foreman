package lifecycle

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// TestShutdownOrdersCancelThenDrainThenWait pins the exit order: the loops
// stop first, the listener drains next, and the process waits last.
func TestShutdownOrdersCancelThenDrainThenWait(t *testing.T) {
	var order []string
	Shutdown(context.Background(), ShutdownOptions{
		Cancel:   func() { order = append(order, "cancel") },
		Drain:    func(context.Context) { order = append(order, "drain") },
		Wait:     func(context.Context) { order = append(order, "wait") },
		Log:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Inflight: func() int { return 2 },
	})
	want := []string{"cancel", "drain", "wait"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

// TestShutdownLogsInflightAndOutcome covers the observability contract: an
// operator must be able to tell a clean exit from a crash and see how many
// tasks were still live.
func TestShutdownLogsInflightAndOutcome(t *testing.T) {
	var buf bytes.Buffer
	Shutdown(context.Background(), ShutdownOptions{
		Log:      slog.New(slog.NewJSONHandler(&buf, nil)),
		Inflight: func() int { return 3 },
	})
	out := buf.String()
	for _, want := range []string{`"msg":"foreman.shutdown"`, `"inflight":3`, `"msg":"foreman.stopped"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %s in shutdown log:\n%s", want, out)
		}
	}
}

// TestShutdownRespectsDeadline: a Wait that blocks must not hold the exit past
// the caller's budget.
func TestShutdownRespectsDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	done := make(chan struct{})
	go func() {
		Shutdown(ctx, ShutdownOptions{
			Wait: func(c context.Context) { <-c.Done() },
			Log:  slog.New(slog.NewJSONHandler(io.Discard, nil)),
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Shutdown ignored the context deadline")
	}
}
