package jobexec

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/attempt"
)

// TestExitError__KeepsItsCause lets a caller match the wrapped reason without
// losing the explicit status.
func TestExitError__KeepsItsCause(t *testing.T) {
	cause := errors.New("no session was created")
	err := Exit(ExitSessionNotCreated, cause)
	if err.Error() != cause.Error() {
		t.Fatalf("Error = %q, want the wrapped message", err.Error())
	}
	if !errors.Is(err, cause) {
		t.Fatal("ExitError does not unwrap to its cause")
	}
	var exit *ExitError
	if !errors.As(err, &exit) || exit.Code != ExitSessionNotCreated {
		t.Fatalf("ExitError = %+v, want the explicit status", exit)
	}
}

// TestMain__RunsThePhaseFromTheProcessEnvironment pins the process wrapper: the
// phase comes from argv and the request from RequestEnv, and the answer is the
// one JSON document on stdout.
func TestMain__RunsThePhaseFromTheProcessEnvironment(t *testing.T) {
	oldArgs, oldStdout := os.Args, os.Stdout
	t.Cleanup(func() {
		os.Args = oldArgs
		os.Stdout = oldStdout
	})
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	defer func() { _ = reader.Close() }()
	os.Args = []string{"adapter", "answer"}
	os.Stdout = writer
	t.Setenv(RequestEnv, `{"claim_id":"c-1"}`)
	code := Main(map[string]PhaseFunc{
		"answer": func(_ context.Context, request json.RawMessage) (any, error) {
			if string(request) != `{"claim_id":"c-1"}` {
				return nil, errors.New("the wrapper did not pass the request through")
			}
			return map[string]string{"ok": "1"}, nil
		},
	})
	if err := writer.Close(); err != nil {
		t.Fatalf("close stdout: %v", err)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read stdout: %v", err)
	}
	if code != 0 || strings.TrimSpace(string(body)) != `{"ok":"1"}` {
		t.Fatalf("Main = %d %q, want the phase answer", code, body)
	}
}

// TestControl__RefusesBadJobFaceAnswers: a failed or malformed projection is an
// error, never an empty snapshot that reads like a real fact.
func TestControl__RefusesBadJobFaceAnswers(t *testing.T) {
	var mode string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode {
		case "empty-503":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "detail-500":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("projection is down"))
		case "bad-json":
			_, _ = w.Write([]byte("{"))
		case "conflict":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte("stale claim"))
		}
	}))
	t.Cleanup(server.Close)
	control := NewControl(server.URL, "fmj_test")

	mode = "empty-503"
	if _, err := control.Snapshot(context.Background()); err == nil || !strings.Contains(err.Error(), "answered 503") {
		t.Fatalf("empty 503 = %v, want the status-only refusal", err)
	}
	mode = "detail-500"
	if _, err := control.ObserveEnvironment(context.Background()); err == nil || !strings.Contains(err.Error(), "projection is down") {
		t.Fatalf("detailed 500 = %v, want the body", err)
	}
	mode = "bad-json"
	if _, err := control.Snapshot(context.Background()); err == nil || !strings.Contains(err.Error(), "decode the attempt projection") {
		t.Fatalf("bad JSON = %v, want the decode refusal", err)
	}
	mode = "conflict"
	if _, err := control.Slot(context.Background(), "bind", SlotRequest{ClaimID: "c-1"}); err == nil ||
		!strings.Contains(err.Error(), "stale claim") {
		t.Fatalf("conflict = %v, want the ledger refusal", err)
	}
}

// TestRun__AnswersACancelledObservation keeps a cancelled request from being
// read as a delivered or lost dispatch.
func TestRun__AnswersACancelledObservation(t *testing.T) {
	env := adapterEnv(t, probeAwareCarrier)
	server := controlServer(t, func() map[string]any {
		return map[string]any{
			"attempt": map[string]any{"task_id": "task-1"},
			"task":    map[string]any{"state": "running", "sent": true, "delivered": true},
		}
	})
	env[EnvControlURL] = server.URL
	env[EnvDeliveryTimeout] = "5s"
	withEnv(t, env)

	answer, err := phase(t, Ready, readyRequest{Binding: testBinding(t)})
	if err != nil {
		t.Fatalf("Ready: %v", err)
	}
	session := answer.(attempt.Session)
	record, err := resolveSession(mustSettings(t), session)
	if err != nil {
		t.Fatalf("resolve the session record: %v", err)
	}
	t.Cleanup(func() { _ = stopProcess(record.PID, 5*time.Second) })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	body, err := json.Marshal(runRequest{Binding: testBinding(t), Session: session})
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	if _, err := Run(ctx, body); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want the cancellation", err)
	}
}
