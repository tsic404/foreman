package attempt

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// releasedBinding is the binding shape the release before the node cache
// projection shipped (d442204). The object is decoded exactly as the released
// renderer and the released Job supervisor decode it: a strict decoder that
// refuses an unknown field. It is the compatibility oracle for the schema
// boundary, not a second implementation of the current binding.
type releasedBinding struct {
	AttemptID      string `json:"attempt_id"`
	TaskID         string `json:"task_id"`
	SourceID       string `json:"source_id,omitempty"`
	WorkspaceID    string `json:"workspace_id"`
	AgentID        string `json:"agent_id"`
	DaemonID       string `json:"daemon_id"`
	JobRuntimeID   string `json:"job_runtime_id"`
	EnvironmentID  string `json:"environment_id"`
	Endpoint       string `json:"endpoint"`
	TLSRef         string `json:"tls_ref,omitempty"`
	StateRoot      string `json:"state_root"`
	EnvironmentGen string `json:"environment_generation,omitempty"`
	// EnvironmentIdentity, SessionID, ResumeSessionID and RuntimeProfileID are
	// the rest of the released field set.
	EnvironmentIdentity string `json:"environment_identity,omitempty"`
	SessionID           string `json:"session_id,omitempty"`
	ResumeSessionID     string `json:"resume_session_id,omitempty"`
	RuntimeProfileID    string `json:"runtime_profile_id,omitempty"`
	SlotID              string `json:"slot_id"`
	Image               string `json:"image"`
	ImageDigest         string `json:"image_digest"`
	Platform            string `json:"platform"`
	ProxyURL            string `json:"proxy_url"`
	CLIBudgetBytes      int64  `json:"cli_budget_bytes,omitempty"`
	CLIs                []CLI  `json:"clis"`
	Config              Config `json:"config"`
}

func releasedDecode(t *testing.T, raw []byte) error {
	t.Helper()
	var released releasedBinding
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(&released)
}

func projectionBinding(t *testing.T) Binding {
	t.Helper()
	binding := Binding{
		AttemptID: "task-1-1", TaskID: "task-1", WorkspaceID: "ws-1", AgentID: "agent-1",
		DaemonID: "fm-task-1", JobRuntimeID: "runtime-1", EnvironmentID: "env-1",
		Endpoint: "unix:///var/run/rsbx/daemon.sock", TLSRef: "ref/env-1", StateRoot: "/srv/rsbx/env-1",
		EnvironmentGen: "gen-1", SlotID: "slot-1",
		Image: "ghcr.io/tsic404/rsbx", ImageDigest: "sha256:" + strings.Repeat("1", 64),
		Platform: "linux/amd64", ProxyURL: "http://foreman.foreman.svc.cluster.local:8080",
		CLIs: []CLI{
			{Kind: KindMultica, Version: "0.6.1", Platform: "linux/amd64",
				Digest:      "sha256:" + strings.Repeat("2", 64),
				DownloadURL: "http://foreman.foreman.svc.cluster.local:8080/cli/multica/0.6.1/linux/amd64"},
			{Kind: KindAgent, Backend: "codex", Version: "0.167.1", Platform: "linux/amd64",
				Digest:      "sha256:" + strings.Repeat("3", 64),
				DownloadURL: "http://foreman.foreman.svc.cluster.local:8080/cli/agent/0.167.1/linux/amd64?backend=codex"},
		},
	}
	return binding
}

// TestSchemaBoundaryTheReleasedDecoderRejectsAProjectedBinding pins the
// boundary the upgrade procedure rests on: the released renderer and supervisor
// decode the binding strictly, so a schema-2 binding cannot be handed to them.
// That is why a new claim may only freeze one after the supervisors are
// upgraded, and why a rollback stops freezing them first (V2-C08).
func TestSchemaBoundaryTheReleasedDecoderRejectsAProjectedBinding(t *testing.T) {
	binding := projectionBinding(t)
	binding.SchemaVersion = 2
	binding.NodeStateRoot = "/var/lib/foreman"
	binding.RuntimeImage = "ghcr.io/tsic404/foreman@sha256:" + strings.Repeat("4", 64)
	if err := binding.Validate(); err != nil {
		t.Fatalf("the projected binding is not valid: %v", err)
	}
	raw, err := json.Marshal(binding)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := releasedDecode(t, raw); err == nil {
		t.Fatal("the released strict decoder accepted a binding that projects the node cache: an old supervisor would run a spec it cannot honour")
	}
}

// TestSchemaBoundaryTheReleasedBytesStayReadable pins the other side with the
// actual bytes the released scheduler froze (testdata/released-binding.json,
// dumped by d442204's fixedAttemptSpec): the current decoder accepts them as a
// pre-upgrade binding, and the released decoder accepts them too, so a
// rollback can still continue those claims.
func TestSchemaBoundaryTheReleasedBytesStayReadable(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "released-binding.json"))
	if err != nil {
		t.Fatalf("read the released binding: %v", err)
	}
	var current Binding
	strict := json.NewDecoder(bytes.NewReader(raw))
	strict.DisallowUnknownFields()
	if err := strict.Decode(&current); err != nil {
		t.Fatalf("the current decoder refused the released binding: %v", err)
	}
	if current.SchemaVersion != 0 || current.NodeStateRoot != "" || current.RuntimeImage != "" {
		t.Fatalf("the released binding grew a projection: %+v", current)
	}
	if err := current.Validate(); err != nil {
		t.Fatalf("the released binding is not valid for the current renderer: %v", err)
	}
	if err := releasedDecode(t, raw); err != nil {
		t.Fatalf("the released decoder refused its own bytes: %v", err)
	}
}

// TestBindingValidateRefusesAMismatchedProjection pins the pairing rule: the
// projection, the schema that names it and the supervisor image that honours it
// are one input. A binding that carries one without the others is refused, not
// completed from the rendering instance's configuration.
func TestBindingValidateRefusesAMismatchedProjection(t *testing.T) {
	cases := map[string]func(*Binding){
		"root without a schema":       func(b *Binding) { b.NodeStateRoot = "/var/lib/foreman" },
		"projection without a root":   func(b *Binding) { b.SchemaVersion = 2; b.RuntimeImage = "ghcr.io/tsic404/foreman:latest" },
		"projection without an image": func(b *Binding) { b.SchemaVersion = 2; b.NodeStateRoot = "/var/lib/foreman" },
	}
	for name, mutate := range cases {
		binding := projectionBinding(t)
		mutate(&binding)
		if err := binding.Validate(); err == nil {
			t.Errorf("%s: Validate accepted a mismatched projection", name)
		}
	}
}
