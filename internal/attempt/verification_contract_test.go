package attempt

import (
	"errors"
	"strings"
	"testing"
)

func TestVerifySession__RequiresTheCompleteFrozenIdentity(t *testing.T) {
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))
	frozen := Session{
		ID:            "rsbx-session-1",
		EnvironmentID: binding.EnvironmentID,
		Generation:    binding.EnvironmentGen,
		Endpoint:      binding.Endpoint,
	}
	if err := verifySession(binding, frozen); err != nil {
		t.Fatalf("verifySession = %v, want the frozen identity accepted", err)
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*Binding, *Session)
		wantErr string
	}{
		{name: "no session id", mutate: func(_ *Binding, s *Session) { s.ID = "" }, wantErr: "no session id"},
		{name: "no environment", mutate: func(_ *Binding, s *Session) { s.EnvironmentID = "" }, wantErr: "no environment id"},
		{name: "other environment", mutate: func(_ *Binding, s *Session) { s.EnvironmentID = "env-other" }, wantErr: "not the frozen"},
		{name: "no generation", mutate: func(_ *Binding, s *Session) { s.Generation = "" }, wantErr: "no tree generation"},
		{name: "other generation", mutate: func(_ *Binding, s *Session) { s.Generation = "gen-other" }, wantErr: "not the frozen"},
		{name: "no endpoint", mutate: func(_ *Binding, s *Session) { s.Endpoint = "" }, wantErr: "no endpoint"},
		{name: "other endpoint", mutate: func(_ *Binding, s *Session) { s.Endpoint = "other.example.test:7443" }, wantErr: "not the frozen"},
		{name: "other frozen session", mutate: func(b *Binding, s *Session) { b.SessionID = "rsbx-session-frozen" }, wantErr: "not the frozen"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotBinding, gotSession := binding, frozen
			tc.mutate(&gotBinding, &gotSession)
			err := verifySession(gotBinding, gotSession)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("verifySession = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestVerifyArtifact__RequiresTheExactFrozenBytes(t *testing.T) {
	cli := CLI{Kind: KindAgent, Version: "1.2.3", Platform: "linux/amd64", Digest: "sha256:" + strings.Repeat("b", 64)}
	artifact := Artifact{
		Kind: KindAgent, Version: "1.2.3", Platform: "linux/amd64",
		Digest: cli.Digest, Path: "/verified/agent",
	}
	if err := verifyArtifact(cli, artifact); err != nil {
		t.Fatalf("verifyArtifact = %v, want the frozen artifact accepted", err)
	}

	for _, tc := range []struct {
		name    string
		mutate  func(*Artifact)
		wantErr string
	}{
		{name: "wrong kind", mutate: func(a *Artifact) { a.Kind = KindMultica }, wantErr: "resolved as"},
		{name: "wrong version", mutate: func(a *Artifact) { a.Version = "9.9.9" }, wantErr: "does not match the frozen"},
		{name: "wrong platform", mutate: func(a *Artifact) { a.Platform = "linux/arm64" }, wantErr: "does not match the frozen"},
		{name: "wrong digest", mutate: func(a *Artifact) { a.Digest = "sha256:" + strings.Repeat("c", 64) }, wantErr: "does not match the frozen"},
		{name: "no local path", mutate: func(a *Artifact) { a.Path = "" }, wantErr: "no local path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := artifact
			tc.mutate(&got)
			err := verifyArtifact(cli, got)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("verifyArtifact = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestBindingAccessors__ReturnTheFrozenCLIsAndProfileIdentity(t *testing.T) {
	binding := testBinding("http://proxy.example.test:8080", executableBody("multica"), executableBody("codex"))

	multica, ok := binding.Multica()
	if !ok || multica.Kind != KindMultica {
		t.Fatalf("Multica = %+v ok=%v, want the frozen Multica CLI", multica, ok)
	}
	agent, ok := binding.Agent()
	if !ok || agent.Kind != KindAgent || agent.Backend != "codex" {
		t.Fatalf("Agent = %+v ok=%v, want the selected Agent CLI", agent, ok)
	}
	if binding.ProfileBound() {
		t.Fatal("a builtin runtime was reported as profile-bound")
	}
	binding.RuntimeProfileID = "profile-1"
	if !binding.ProfileBound() {
		t.Fatal("a custom runtime profile was not reported as profile-bound")
	}

	binding.CLIs = nil
	if _, ok := binding.cli(KindAgent); ok {
		t.Fatal("cli found an Agent CLI in an empty binding")
	}
}

func TestRefusal__CarriesItsStageAndUnwrapsTheCause(t *testing.T) {
	cause := errors.New("the proxy answered 503")
	refusal := &Refusal{Stage: StageConnecting, Reason: "remote_not_ready", Err: cause}
	if got := refusal.Error(); !strings.Contains(got, string(StageConnecting)) || !strings.Contains(got, "remote_not_ready") {
		t.Fatalf("Error = %q, want the stage and reason", got)
	}
	if !errors.Is(refusal, ErrRefused) {
		t.Fatal("a Refusal is not classed as ErrRefused")
	}
	if !errors.Is(refusal, cause) {
		t.Fatal("the refusal cause is not unwrapped")
	}
	if errors.Is(refusal, ErrInterrupted) {
		t.Fatal("a refusal was classed as an interruption")
	}
	if refusal.Unwrap() != cause {
		t.Fatal("Unwrap did not return the cause")
	}
}

func TestInterruptedError__CarriesItsStageAndUnwrapsTheCause(t *testing.T) {
	cause := errors.New("the agent process vanished")
	interruptedErr := &InterruptedError{Stage: StageDispatching, Reason: "dispatch_interrupted", Err: cause}
	if got := interruptedErr.Error(); !strings.Contains(got, string(StageDispatching)) || !strings.Contains(got, "dispatch_interrupted") {
		t.Fatalf("Error = %q, want the stage and reason", got)
	}
	if !errors.Is(interruptedErr, ErrInterrupted) {
		t.Fatal("an InterruptedError is not classed as ErrInterrupted")
	}
	if !errors.Is(interruptedErr, cause) {
		t.Fatal("the interruption cause is not unwrapped")
	}
	if errors.Is(interruptedErr, ErrRefused) {
		t.Fatal("an interruption was classed as a refusal")
	}
	if interruptedErr.Unwrap() != cause {
		t.Fatal("Unwrap did not return the cause")
	}
}

func TestNewClaimID__MintsAFreshOpaqueLease(t *testing.T) {
	first := NewClaimID()
	second := NewClaimID()
	if len(first) != 32 || strings.Trim(first, "0123456789abcdef") != "" {
		t.Fatalf("NewClaimID = %q, want 32 lowercase hex characters", first)
	}
	if first == second {
		t.Fatalf("NewClaimID returned the same lease twice: %q", first)
	}
}
