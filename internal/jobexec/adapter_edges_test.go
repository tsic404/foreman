package jobexec

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/attempt"
)

// slotLedger records every ledger transition the adapters commit and answers
// with the slot the request named.
type slotLedger struct {
	mu      sync.Mutex
	commits map[string]SlotRequest
}

func newSlotLedger(t *testing.T) (*slotLedger, *httptest.Server) {
	t.Helper()
	ledger := &slotLedger{commits: map[string]SlotRequest{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fmj_test" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var body SlotRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		phase := strings.TrimPrefix(r.URL.Path, ControlPath+"/slots/")
		ledger.mu.Lock()
		ledger.commits[phase] = body
		ledger.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"slot": map[string]any{"exists": true, "state": "active", "claim_id": body.ClaimID},
		})
	}))
	t.Cleanup(server.Close)
	return ledger, server
}

// TestTakeOverAndBind__CommitTheirOwnClaim keeps the fencing and session pin on
// the adapter: each phase posts exactly the ids the request carried.
func TestTakeOverAndBind__CommitTheirOwnClaim(t *testing.T) {
	env := adapterEnv(t, probeAwareCarrier)
	ledger, server := newSlotLedger(t)
	env[EnvControlURL] = server.URL
	withEnv(t, env)

	if _, err := phase(t, TakeOver, slotRequest{
		Binding: testBinding(t), ClaimID: "c-2", ExpectedClaimID: "c-1",
	}); err != nil {
		t.Fatalf("TakeOver: %v", err)
	}
	if _, err := phase(t, Bind, slotRequest{
		Binding: testBinding(t), ClaimID: "c-2",
		Session: &attempt.Session{ID: "sbx-session-1"},
	}); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	ledger.mu.Lock()
	takeover, bound := ledger.commits["takeover"], ledger.commits["bind"]
	ledger.mu.Unlock()
	if takeover.ClaimID != "c-2" || takeover.ExpectedClaimID != "c-1" {
		t.Fatalf("takeover = %+v, want the fencing ids", takeover)
	}
	if bound.ClaimID != "c-2" || bound.SessionID != "sbx-session-1" {
		t.Fatalf("bind = %+v, want the pinned session", bound)
	}
	if _, err := phase(t, Bind, slotRequest{Binding: testBinding(t), ClaimID: "c-2"}); err == nil ||
		!strings.Contains(err.Error(), "bind needs the session") {
		t.Fatalf("Bind without a session = %v, want the refusal", err)
	}
}

// TestRun__MapsTheServerVerdictToTheExitCode: the adapter reports the server's
// own terminal result instead of re-judging the task.
func TestRun__MapsTheServerVerdictToTheExitCode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result string
		want   int
	}{
		{name: "completed", result: "completed", want: 0},
		{name: "failed", result: "failed", want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := adapterEnv(t, probeAwareCarrier)
			server := controlServer(t, func() map[string]any {
				return map[string]any{
					"attempt": map[string]any{"task_id": "task-1"},
					"task":    map[string]any{"state": "terminal", "result": tc.result, "delivered": true},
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

			answer, err = phase(t, Run, runRequest{Binding: testBinding(t), Session: session})
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			result := answer.(runAnswer)
			if !result.Delivered || result.ExitCode != tc.want {
				t.Fatalf("answer = %+v, want delivered with exit %d", result, tc.want)
			}
		})
	}
}

// TestCheckAttemptSocketBudget__JudgesBothRelayPaths: the render-side check
// reaches the same verdict for a healthy root and an over-long one.
func TestCheckAttemptSocketBudget__JudgesBothRelayPaths(t *testing.T) {
	attemptID := "6f1e2b40-5c7a-4d2e-9b3a-1c8d7e6f5a4b-1"
	healthy := Settings{SessionDir: "/run/foreman/state/session"}
	if err := healthy.CheckAttemptSocketBudget(attemptID); err != nil {
		t.Fatalf("healthy root: %v", err)
	}
	overlong := Settings{SessionDir: "/run/foreman/state/session/" + strings.Repeat("x", 60)}
	if err := overlong.CheckAttemptSocketBudget(attemptID); err == nil {
		t.Fatal("the over-long root was accepted: a relay bind would fail later")
	}
}

// TestSessionFailure__ClassifiesTheCarrierLog keeps the one provable "no
// session" failure distinct from every other start-up exit.
func TestSessionFailure__ClassifiesTheCarrierLog(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "session.log")
	if err := os.WriteFile(logPath, []byte("rsbx: daemon unreachable: connection refused\n"), 0o600); err != nil {
		t.Fatalf("write the log: %v", err)
	}
	err := sessionFailure(SessionRecord{LogPath: logPath})
	if !errors.Is(err, ErrDaemonUnreachable) || !strings.Contains(err.Error(), "connection refused") {
		t.Fatalf("unreachable log = %v, want ErrDaemonUnreachable with the detail", err)
	}
	if err := os.WriteFile(logPath, []byte("entry exited early"), 0o600); err != nil {
		t.Fatalf("rewrite the log: %v", err)
	}
	err = sessionFailure(SessionRecord{LogPath: logPath})
	if errors.Is(err, ErrDaemonUnreachable) || !strings.Contains(err.Error(), "entry exited early") {
		t.Fatalf("other log = %v, want the generic start-up failure", err)
	}
	err = sessionFailure(SessionRecord{LogPath: filepath.Join(dir, "missing.log")})
	if !strings.Contains(err.Error(), "log is unreadable") {
		t.Fatalf("missing log = %v", err)
	}
	empty := filepath.Join(dir, "empty.log")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatalf("write the empty log: %v", err)
	}
	if err := sessionFailure(SessionRecord{LogPath: empty}); !strings.Contains(err.Error(), "log is empty") {
		t.Fatalf("empty log = %v", err)
	}
	long := filepath.Join(dir, "long.log")
	if err := os.WriteFile(long, []byte(strings.Repeat("x", 900)), 0o600); err != nil {
		t.Fatalf("write the long log: %v", err)
	}
	if err := sessionFailure(SessionRecord{LogPath: long}); !strings.Contains(err.Error(), strings.Repeat("x", 800)) {
		t.Fatalf("long log = %v, want the bounded tail", err)
	}
}

// TestSessionRecord__TracksItsLifecycle: a later phase reads exactly the record an
// earlier one wrote, and Close's removal forgets it.
func TestSessionRecord__TracksItsLifecycle(t *testing.T) {
	dir := t.TempDir()
	if _, ok, err := loadRecord(dir); err != nil || ok {
		t.Fatalf("loadRecord on an empty dir = %v, %v", ok, err)
	}
	if err := saveRecord(dir, SessionRecord{ID: "sbx-1", AttemptID: "attempt-1", PID: 1234}); err != nil {
		t.Fatalf("saveRecord: %v", err)
	}
	record, ok, err := loadRecord(dir)
	if err != nil || !ok || record.ID != "sbx-1" || record.PID != 1234 {
		t.Fatalf("loadRecord = %+v, %v, %v", record, ok, err)
	}
	removeRecord(dir)
	if _, ok, err := loadRecord(dir); err != nil || ok {
		t.Fatalf("loadRecord after remove = %v, %v", ok, err)
	}
}

// TestLoadSettings__RefusesInvalidEnvironmentValues keeps a malformed adapter
// setting an error instead of a silently defaulted value.
func TestLoadSettings__RefusesInvalidEnvironmentValues(t *testing.T) {
	withEnv(t, adapterEnv(t, probeAwareCarrier))
	for _, tc := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "zero CLI budget", key: EnvCLIBudget, value: "0"},
		{name: "non-numeric CLI budget", key: EnvCLIBudget, value: "many"},
		{name: "zero delivery timeout", key: EnvDeliveryTimeout, value: "0s"},
		{name: "bad register timeout", key: EnvRegisterTimeout, value: "later"},
		{name: "negative settle", key: EnvSessionSettle, value: "-1s"},
		{name: "zero stop grace", key: EnvSessionStop, value: "0s"},
		{name: "zero ready timeout", key: EnvReadyTimeout, value: "0s"},
		{name: "empty entry", key: EnvRsbxEntry, value: "[]"},
		{name: "malformed entry", key: EnvRsbxEntry, value: "not-json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := LoadSettings(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("LoadSettings = %v, want an error naming %s", err, tc.key)
			}
		})
	}
	if _, err := (Settings{}).Control(); err == nil || !strings.Contains(err.Error(), EnvControlURL) {
		t.Fatalf("Control without an address = %v, want the required-address error", err)
	}
}
