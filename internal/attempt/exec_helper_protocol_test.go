package attempt

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	helperProcessEnv = "GO_WANT_HELPER_PROCESS"
	helperSelfEnv    = "FOREMAN_TEST_SELF"
	helperLogEnv     = "FOREMAN_TEST_HELPER_LOG"
	helperExitEnv    = "FOREMAN_TEST_HELPER_EXIT"
	helperStderrEnv  = "FOREMAN_TEST_HELPER_STDERR"
	helperAnswerEnv  = "FOREMAN_TEST_HELPER_ANSWER"
	helperRunErrEnv  = "FOREMAN_TEST_HELPER_RUN_ERROR"
)

// TestHelperProcess__ServesTheRequestedPhase is the deployment-adapter stand-in. The test re-executes
// its own binary through a shell script; the script forwards argv[1], so the
// helper sees exactly the phase protocol the real adapters see.
func TestHelperProcess__ServesTheRequestedPhase(t *testing.T) {
	if os.Getenv(helperProcessEnv) != "1" {
		return
	}
	phase := ""
	if args := flag.Args(); len(args) > 0 {
		phase = args[0]
	}
	request := os.Getenv(requestEnv)
	if path := os.Getenv(helperLogEnv); path != "" {
		_ = os.WriteFile(path, []byte(phase+"\n"+request), 0o600)
	}
	if raw := os.Getenv(helperAnswerEnv); raw != "" {
		fmt.Print(raw)
		os.Exit(0)
	}
	if code := os.Getenv(helperExitEnv); code != "" {
		fmt.Fprint(os.Stderr, os.Getenv(helperStderrEnv))
		exitCode, err := strconv.Atoi(code)
		if err != nil {
			os.Exit(2)
		}
		os.Exit(exitCode)
	}
	answer, err := helperEcho(phase, request)
	if err != nil {
		fmt.Fprint(os.Stderr, err.Error())
		os.Exit(2)
	}
	body, err := json.Marshal(answer)
	if err != nil {
		fmt.Fprint(os.Stderr, err.Error())
		os.Exit(2)
	}
	fmt.Print(string(body))
	os.Exit(0)
}

func helperEcho(phase, request string) (any, error) {
	switch phase {
	case "prepare":
		var cli CLI
		if err := json.Unmarshal([]byte(request), &cli); err != nil {
			return nil, err
		}
		return Artifact{
			Kind: cli.Kind, Backend: cli.Backend, Version: cli.Version,
			Platform: cli.Platform, Digest: cli.Digest, Path: "/verified/" + cli.Kind,
		}, nil
	case "ready":
		var req readyRequest
		if err := json.Unmarshal([]byte(request), &req); err != nil {
			return nil, err
		}
		return Session{
			ID: "rsbx-session-1", EnvironmentID: req.Binding.EnvironmentID,
			Generation: req.Binding.EnvironmentGen, Endpoint: req.Binding.Endpoint,
		}, nil
	case "close":
		return CloseEvidence{Confirmed: true, Detail: "closed by the adapter"}, nil
	case "register":
		var req registerRequest
		if err := json.Unmarshal([]byte(request), &req); err != nil {
			return nil, err
		}
		return Registration{
			DaemonID: req.Binding.DaemonID, RuntimeID: req.Binding.JobRuntimeID,
			Version: "0.11.1", AgentVersion: "19.0.1",
		}, nil
	case "run":
		return runResponse{Delivered: true, ExitCode: 3, Error: os.Getenv(helperRunErrEnv)}, nil
	case "status":
		return SlotStatus{
			Exists: true, State: SlotActive, Phase: SlotPhaseStarted,
			ClaimID: "claim-ledger", SessionID: "rsbx-session-1", Started: true,
		}, nil
	case "begin", "takeover", "bind", "started", "release":
		return struct{}{}, nil
	default:
		return nil, fmt.Errorf("unexpected phase %q", phase)
	}
}

// helperScript writes the indirection script and returns its path plus the
// environment the deployment adapters must carry.
func helperScript(t *testing.T, extra ...string) (string, []string) {
	t.Helper()
	script := filepath.Join(t.TempDir(), "foreman-helper.sh")
	body := "#!/bin/sh\nexec \"$" + helperSelfEnv + "\" -test.run=TestHelperProcess__ServesTheRequestedPhase \"$@\"\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatalf("write the helper script: %v", err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve the test binary: %v", err)
	}
	env := []string{helperProcessEnv + "=1", helperSelfEnv + "=" + self}
	return script, append(env, extra...)
}

func helperLog(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "helper.log")
}

func readHelperLog(t *testing.T, path string) (phase string, request map[string]any) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the helper log: %v", err)
	}
	parts := strings.SplitN(string(body), "\n", 2)
	if len(parts) != 2 {
		t.Fatalf("helper log = %q, want a phase and a request", body)
	}
	if err := json.Unmarshal([]byte(parts[1]), &request); err != nil {
		t.Fatalf("decode the helper request %q: %v", parts[1], err)
	}
	return parts[0], request
}

func TestExecCacheEnsure__SendsOnlyTheFrozenCLIAndReturnsItsArtifact(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	cli := CLI{
		Kind: KindAgent, Backend: "codex", Version: "1.2.3",
		Platform: "linux/amd64", Digest: "sha256:" + strings.Repeat("a", 64),
		DownloadURL: "http://proxy.example.test/cli/agent",
	}

	artifact, err := ExecCache{Path: path, Env: env}.Ensure(context.Background(), cli)
	if err != nil {
		t.Fatalf("Ensure = %v, want the helper's artifact", err)
	}
	if artifact.Kind != KindAgent || artifact.Version != "1.2.3" || artifact.Path != "/verified/agent" {
		t.Fatalf("artifact = %+v, want the helper's verified answer", artifact)
	}
	phase, request := readHelperLog(t, log)
	if phase != "prepare" {
		t.Fatalf("phase = %q, want %q", phase, "prepare")
	}
	if request["kind"] != KindAgent || request["sha256"] != cli.Digest {
		t.Fatalf("request = %+v, want exactly the frozen CLI", request)
	}
}

func TestExecRemoteReady__ReturnsTheSessionTheHelperOpened(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))

	session, err := ExecRemote{Path: path, Env: env}.Ready(context.Background(), binding)
	if err != nil {
		t.Fatalf("Ready = %v, want the adapter's session", err)
	}
	if session.ID != "rsbx-session-1" || session.EnvironmentID != binding.EnvironmentID ||
		session.Generation != binding.EnvironmentGen || session.Endpoint != binding.Endpoint {
		t.Fatalf("session = %+v, want the frozen identity echoed", session)
	}
	phase, request := readHelperLog(t, log)
	if phase != "ready" {
		t.Fatalf("phase = %q, want ready", phase)
	}
	if request["binding"].(map[string]any)["environment_id"] != binding.EnvironmentID {
		t.Fatalf("request = %+v, want the frozen binding", request)
	}
}

func TestExecRemoteReady__MapsTheProvenNoSessionExitToItsSentinel(t *testing.T) {
	path, env := helperScript(t, helperExitEnv+"="+strconv.Itoa(exitSessionNotCreated), helperStderrEnv+"=no session")
	_, err := ExecRemote{Path: path, Env: env}.Ready(context.Background(), Binding{})
	if err == nil {
		t.Fatal("Ready = nil, want the no-session failure")
	}
	if !errors.Is(err, ErrSessionNotCreated) {
		t.Fatalf("err = %v, want ErrSessionNotCreated", err)
	}
	var exit *helperExitError
	if !errors.As(err, &exit) || exit.Code != exitSessionNotCreated {
		t.Fatalf("err = %v, want the helper exit code preserved", err)
	}
	if !strings.Contains(exit.Error(), "no session") {
		t.Fatalf("exit error = %q, want the helper's stderr", exit.Error())
	}
}

func TestExecRemoteReady__ReportsAnyOtherExitAsAnUnknownCreation(t *testing.T) {
	path, env := helperScript(t, helperExitEnv+"=7", helperStderrEnv+"=carrier boot failed")
	_, err := ExecRemote{Path: path, Env: env}.Ready(context.Background(), Binding{})
	if err == nil {
		t.Fatal("Ready = nil, want the adapter failure")
	}
	if errors.Is(err, ErrSessionNotCreated) {
		t.Fatal("an unexplained exit was classed as a proven no-session answer")
	}
	if !strings.Contains(err.Error(), "carrier boot failed") {
		t.Fatalf("err = %v, want the helper's stderr", err)
	}
}

func TestExecRemoteClose__ReturnsTheAdaptersCloseEvidence(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	evidence, err := ExecRemote{Path: path, Env: env}.Close(context.Background(), Session{ID: "rsbx-session-1"})
	if err != nil {
		t.Fatalf("Close = %v, want the adapter evidence", err)
	}
	if !evidence.Confirmed || evidence.Detail != "closed by the adapter" {
		t.Fatalf("evidence = %+v, want the adapter's proven close", evidence)
	}
	phase, request := readHelperLog(t, log)
	if phase != "close" {
		t.Fatalf("phase = %q, want close", phase)
	}
	if request["session"].(map[string]any)["id"] != "rsbx-session-1" {
		t.Fatalf("request = %+v, want the exact session", request)
	}
}

func TestExecRegistrarRegister__SendsTheBindingAndSession(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))

	registration, err := ExecRegistrar{Path: path, Env: env}.Register(context.Background(), binding, Session{ID: "rsbx-session-1"})
	if err != nil {
		t.Fatalf("Register = %v, want the daemon registration", err)
	}
	if registration.DaemonID != binding.DaemonID || registration.RuntimeID != binding.JobRuntimeID {
		t.Fatalf("registration = %+v, want the daemon identity", registration)
	}
	phase, request := readHelperLog(t, log)
	if phase != "register" {
		t.Fatalf("phase = %q, want register", phase)
	}
	if request["session"].(map[string]any)["id"] != "rsbx-session-1" {
		t.Fatalf("request = %+v, want the registration session", request)
	}
}

func TestExecRunnerRun__ReturnsADeliveredResult(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))
	agent := Artifact{Kind: KindAgent, Version: "1.2.3"}

	result, err := ExecRunner{Path: path, Env: env}.Run(context.Background(), binding, Session{ID: "rsbx-session-1"}, agent)
	if err != nil {
		t.Fatalf("Run = %v, want the runner's result", err)
	}
	if !result.Delivered || result.ExitCode != 3 {
		t.Fatalf("result = %+v, want the helper's delivered answer", result)
	}
	phase, request := readHelperLog(t, log)
	if phase != "run" {
		t.Fatalf("phase = %q, want run", phase)
	}
	if request["artifact"].(map[string]any)["kind"] != KindAgent {
		t.Fatalf("request = %+v, want the selected Agent artifact", request)
	}
}

func TestExecRunnerRun__MapsTheNotDeliveredAnswer(t *testing.T) {
	path, env := helperScript(t, helperRunErrEnv+"=not_delivered")
	result, err := ExecRunner{Path: path, Env: env}.Run(context.Background(), Binding{}, Session{}, Artifact{})
	if !errors.Is(err, ErrNotDelivered) {
		t.Fatalf("err = %v, want ErrNotDelivered", err)
	}
	if result.Delivered {
		t.Fatalf("result = %+v, want not delivered", result)
	}
}

func TestExecRunnerRun__ReportsAnotherRunnerFailure(t *testing.T) {
	path, env := helperScript(t, helperRunErrEnv+"=agent exited 2")
	result, err := ExecRunner{Path: path, Env: env}.Run(context.Background(), Binding{}, Session{}, Artifact{})
	if err == nil || !strings.Contains(err.Error(), "agent exited 2") {
		t.Fatalf("err = %v, want the runner's own failure", err)
	}
	if errors.Is(err, ErrNotDelivered) {
		t.Fatal("a generic runner failure was misclassed as not delivered")
	}
	if result.ExitCode != 3 {
		t.Fatalf("result = %+v, want the helper's exit code", result)
	}
}

func TestExecSlots__SendsEveryLedgerPhaseWithItsArguments(t *testing.T) {
	log := helperLog(t)
	path, env := helperScript(t, helperLogEnv+"="+log)
	slots := ExecSlots{Path: path, Env: env}
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))
	session := Session{ID: "rsbx-session-1"}
	ctx := context.Background()

	status, err := slots.Status(ctx, binding)
	if err != nil {
		t.Fatalf("Status = %v", err)
	}
	if !status.Exists || status.ClaimID != "claim-ledger" {
		t.Fatalf("status = %+v, want the ledger reservation", status)
	}
	if err := slots.Begin(ctx, binding, "claim-1"); err != nil {
		t.Fatalf("Begin = %v", err)
	}
	if err := slots.TakeOver(ctx, binding, "claim-2", "claim-1"); err != nil {
		t.Fatalf("TakeOver = %v", err)
	}
	if err := slots.Bind(ctx, binding, "claim-2", session); err != nil {
		t.Fatalf("Bind = %v", err)
	}
	if err := slots.MarkStarted(ctx, binding, "claim-2"); err != nil {
		t.Fatalf("MarkStarted = %v", err)
	}
	if err := slots.Release(ctx, binding, "claim-2", true); err != nil {
		t.Fatalf("Release = %v", err)
	}

	// Each call overwrites the log; run them again one at a time to inspect
	// every phase's payload.
	for _, tc := range []struct {
		name   string
		call   func() error
		phase  string
		assert func(t *testing.T, request map[string]any)
	}{
		{name: "status", call: func() error { _, err := slots.Status(ctx, binding); return err }, phase: "status",
			assert: func(t *testing.T, request map[string]any) {
				if request["binding"].(map[string]any)["attempt_id"] != binding.AttemptID {
					t.Fatalf("status request = %+v, want the binding", request)
				}
			}},
		{name: "begin", call: func() error { return slots.Begin(ctx, binding, "claim-1") }, phase: "begin",
			assert: func(t *testing.T, request map[string]any) {
				if request["claim_id"] != "claim-1" {
					t.Fatalf("begin request = %+v, want the claim", request)
				}
			}},
		{name: "takeover", call: func() error { return slots.TakeOver(ctx, binding, "claim-2", "claim-1") }, phase: "takeover",
			assert: func(t *testing.T, request map[string]any) {
				if request["claim_id"] != "claim-2" || request["expected_claim_id"] != "claim-1" {
					t.Fatalf("takeover request = %+v, want both claim ids", request)
				}
			}},
		{name: "bind", call: func() error { return slots.Bind(ctx, binding, "claim-2", session) }, phase: "bind",
			assert: func(t *testing.T, request map[string]any) {
				if request["session"].(map[string]any)["id"] != "rsbx-session-1" {
					t.Fatalf("bind request = %+v, want the session", request)
				}
			}},
		{name: "started", call: func() error { return slots.MarkStarted(ctx, binding, "claim-2") }, phase: "started",
			assert: func(t *testing.T, request map[string]any) {
				if request["claim_id"] != "claim-2" {
					t.Fatalf("started request = %+v, want the claim", request)
				}
			}},
		{name: "release", call: func() error { return slots.Release(ctx, binding, "claim-2", true) }, phase: "release",
			assert: func(t *testing.T, request map[string]any) {
				if request["claim_id"] != "claim-2" || request["confirmed"] != true {
					t.Fatalf("release request = %+v, want the confirmed settlement", request)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err != nil {
				t.Fatalf("%s = %v", tc.name, err)
			}
			phase, request := readHelperLog(t, log)
			if phase != tc.phase {
				t.Fatalf("phase = %q, want %q", phase, tc.phase)
			}
			tc.assert(t, request)
		})
	}
}

func TestRunHelper__RefusesAnEmptyHelperPath(t *testing.T) {
	err := runHelper(context.Background(), "  ", nil, "status", struct{}{}, &struct{}{})
	if err == nil || !strings.Contains(err.Error(), "helper path is empty") {
		t.Fatalf("err = %v, want the empty-path refusal", err)
	}
}

func TestRunHelper__ReportsAMissingHelperExecutable(t *testing.T) {
	err := runHelper(context.Background(), filepath.Join(t.TempDir(), "absent"), nil, "status", struct{}{}, &struct{}{})
	if err == nil || !strings.Contains(err.Error(), "run the attempt helper") {
		t.Fatalf("err = %v, want the spawn failure", err)
	}
}

func TestRunHelper__ReturnsTheHelperExitStatusAndStderr(t *testing.T) {
	path, env := helperScript(t, helperExitEnv+"=3", helperStderrEnv+"= ledger unavailable ")
	err := runHelper(context.Background(), path, env, "status", struct{}{}, &struct{}{})
	if err == nil {
		t.Fatal("runHelper = nil, want the helper failure")
	}
	var exit *helperExitError
	if !errors.As(err, &exit) {
		t.Fatalf("err = %v, want *helperExitError", err)
	}
	if exit.Code != 3 || exit.Stderr != "ledger unavailable" {
		t.Fatalf("exit = %+v, want the trimmed stderr and code", exit)
	}
	if !strings.Contains(err.Error(), "status 3") {
		t.Fatalf("err = %v, want the exit status named", err)
	}
}

func TestRunHelper__RefusesUnexpectedJSON(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer string
		want   string
	}{
		{name: "not json", answer: "not-json", want: "unexpected JSON"},
		{name: "unknown field", answer: `{"unknown":true}`, want: "unexpected JSON"},
		{name: "trailing document", answer: `{}{}`, want: "trailing JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, env := helperScript(t, helperAnswerEnv+"="+tc.answer)
			err := runHelper(context.Background(), path, env, "status", struct{}{}, &struct{}{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestRunHelper__ReportsACancelledHelperAsContextFailure(t *testing.T) {
	script := filepath.Join(t.TempDir(), "slow-helper.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nsleep 10\n"), 0o755); err != nil {
		t.Fatalf("write the slow helper: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := runHelper(ctx, script, nil, "status", struct{}{}, &struct{}{})
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the cancelled helper reported", err)
	}
}

func TestBoundedBuffer__KeepsOnlyTheConfiguredLimit(t *testing.T) {
	buffer := &boundedBuffer{limit: 4}
	n, err := buffer.Write([]byte("abcdef"))
	if err != nil || n != 6 {
		t.Fatalf("Write = %d, %v, want a full write accepted", n, err)
	}
	if got := buffer.String(); got != "abcd" {
		t.Fatalf("String = %q, want the bounded prefix", got)
	}
	if got := string(buffer.Bytes()); got != "abcd" {
		t.Fatalf("Bytes = %q, want the bounded prefix", got)
	}
	if n, _ := buffer.Write([]byte("gh")); n != 2 {
		t.Fatalf("second Write = %d, want the offered length", n)
	}
	if got := buffer.String(); got != "abcd" {
		t.Fatalf("String = %q, want the limit enforced", got)
	}
}

func TestExecAdapters__PropagateHelperFailures(t *testing.T) {
	path, env := helperScript(t, helperExitEnv+"=3", helperStderrEnv+"=adapter failed")
	ctx := context.Background()
	binding := Binding{}
	session := Session{}

	if _, err := (ExecCache{Path: path, Env: env}).Ensure(ctx, CLI{}); err == nil || !strings.Contains(err.Error(), "adapter failed") {
		t.Fatalf("ExecCache.Ensure err = %v, want the helper failure", err)
	}
	if _, err := (ExecRemote{Path: path, Env: env}).Ready(ctx, binding); err == nil || errors.Is(err, ErrSessionNotCreated) {
		t.Fatalf("ExecRemote.Ready err = %v, want a generic ready failure", err)
	}
	if _, err := (ExecRemote{Path: path, Env: env}).Close(ctx, session); err == nil || !strings.Contains(err.Error(), "adapter failed") {
		t.Fatalf("ExecRemote.Close err = %v, want the helper failure", err)
	}
	if _, err := (ExecRegistrar{Path: path, Env: env}).Register(ctx, binding, session); err == nil || !strings.Contains(err.Error(), "adapter failed") {
		t.Fatalf("ExecRegistrar.Register err = %v, want the helper failure", err)
	}
	if _, err := (ExecRunner{Path: path, Env: env}).Run(ctx, binding, session, Artifact{}); err == nil || !strings.Contains(err.Error(), "adapter failed") {
		t.Fatalf("ExecRunner.Run err = %v, want the helper failure", err)
	}

	slots := ExecSlots{Path: path, Env: env}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{name: "status", call: func() error { _, err := slots.Status(ctx, binding); return err }},
		{name: "begin", call: func() error { return slots.Begin(ctx, binding, "claim-1") }},
		{name: "takeover", call: func() error { return slots.TakeOver(ctx, binding, "claim-1", "claim-0") }},
		{name: "bind", call: func() error { return slots.Bind(ctx, binding, "claim-1", session) }},
		{name: "started", call: func() error { return slots.MarkStarted(ctx, binding, "claim-1") }},
		{name: "release", call: func() error { return slots.Release(ctx, binding, "claim-1", false) }},
	} {
		if err := tc.call(); err == nil || !strings.Contains(err.Error(), "adapter failed") {
			t.Fatalf("ExecSlots.%s err = %v, want the helper failure", tc.name, err)
		}
	}
}
