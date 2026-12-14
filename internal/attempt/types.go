// Package attempt owns the fixed foreman-job's three-stage contract:
// prepare only this attempt's two CLI artifacts, establish and verify the
// frozen rsbx session before registering, then dispatch the selected Agent
// once and settle the remote-side close. It is the Job-side half of
// 02-contracts.md V2-C03/C04 and V2-C08–C12.
package attempt

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// CLI kinds. The fixed Job prepares exactly one of each; any other backend is
// neither downloaded nor mounted (V2-C09).
const (
	KindMultica = "multica"
	KindAgent   = "agent"
)

// Platform is the client container's platform in os/arch form. The two
// artifacts are chosen for this platform, never for the remote machine's.
const platformSeparator = "/"

// CLI is one frozen artifact reference. Version and Digest come from the
// claim-time release snapshot; the Job may only use those exact bytes, fetched
// from the Foreman proxy address frozen with the attempt.
type CLI struct {
	Kind        string `json:"kind"`
	Backend     string `json:"backend,omitempty"`
	Version     string `json:"version"`
	Platform    string `json:"platform"`
	LibC        string `json:"libc,omitempty"`
	Digest      string `json:"sha256"`
	DownloadURL string `json:"download_url"`
}

// Config is the selected Agent configuration projection. The Job mounts only
// this reference; other backends' Secrets are not part of the attempt.
type Config struct {
	SecretRef  string `json:"secret_ref,omitempty"`
	SecretName string `json:"secret_name,omitempty"`
	FileName   string `json:"file_name,omitempty"`
	MountPath  string `json:"mount_path,omitempty"`
	Revision   uint64 `json:"revision,omitempty"`
	Digest     string `json:"sha256,omitempty"`
}

// Binding is the immutable input snapshot one fixed Job starts from. It
// carries references, never Secret values.
type Binding struct {
	AttemptID     string `json:"attempt_id"`
	TaskID        string `json:"task_id"`
	SourceID      string `json:"source_id,omitempty"`
	WorkspaceID   string `json:"workspace_id"`
	AgentID       string `json:"agent_id"`
	DaemonID      string `json:"daemon_id"`
	JobRuntimeID  string `json:"job_runtime_id"`
	EnvironmentID string `json:"environment_id"`
	Endpoint      string `json:"endpoint"`
	TLSRef        string `json:"tls_ref,omitempty"`
	StateRoot     string `json:"state_root"`
	// SchemaVersion is the binding schema this claim froze. Zero is the
	// pre-upgrade binding every released renderer and supervisor accepts; 2
	// adds the node cache projection and the frozen supervisor image, which
	// those older components reject by field. A scheduler crosses the boundary
	// only when the deployment declares the supervisors already upgraded
	// (FOREMAN_FIXED_BINDING_SCHEMA, V2-C08).
	SchemaVersion int `json:"schema_version,omitempty"`
	// NodeStateRoot is the node state root this attempt's Job projects for the
	// shared bare-repo cache and its attempts' worktrees (V2-C31). It is frozen
	// at claim time with the rest of the binding (V2-C08): a persisted attempt
	// re-rendered on another instance or after the deployment moved its root
	// keeps this projection, and only a new attempt takes the new value. It is
	// a separate authorization from StateRoot, the environment's remote root.
	NodeStateRoot string `json:"node_state_root,omitempty"`
	// RuntimeImage is the Job supervisor image this claim froze when the node
	// cache is projected. It is an input, not a rendering-instance setting: a
	// rollback that repoints the deployment cannot make an older supervisor
	// run a spec it does not know.
	RuntimeImage   string `json:"runtime_image,omitempty"`
	EnvironmentGen string `json:"environment_generation,omitempty"`
	// EnvironmentIdentity is the target identity the environment's verification
	// observed. The Job-side ready check must match it against a fresh read of
	// the same verified fact; a parseable TLS bundle alone is not that identity.
	EnvironmentIdentity string `json:"environment_identity,omitempty"`
	// SessionID is the frozen remote rsbx session this attempt must resume.
	// Empty means the claim has no prior remote session; a non-empty value is
	// an exact identity requirement, never an affinity hint.
	SessionID string `json:"session_id,omitempty"`
	// ResumeSessionID is the Multica session path the claim resumes. It is an
	// affinity key on the client side, not an rsbx session identity.
	ResumeSessionID string `json:"resume_session_id,omitempty"`
	// RuntimeProfileID is the custom runtime profile the claim's real runtime
	// belongs to (empty for a builtin runtime). The Job daemon must declare
	// that same profile identity, and the only per-machine lever the frozen
	// CLI exposes for a profile whose command is not on PATH is
	// profile_command_overrides in the daemon's own profile config. Carrying
	// the id here is what lets the adapter write that override for the exact
	// Agent artifact this attempt downloaded.
	RuntimeProfileID string `json:"runtime_profile_id,omitempty"`
	SlotID           string `json:"slot_id"`
	// Image and ImageDigest are the frozen rsbx carrier identity. The render
	// never derives the image from a movable tag: a deployer-selected digest is
	// the only carrier input (V2-C08).
	Image       string `json:"image"`
	ImageDigest string `json:"image_digest"`
	// Platform is the client container's os/arch. Both CLIs must match it.
	Platform string `json:"platform"`
	// ProxyURL is the Foreman proxy origin this attempt may read. Every CLI
	// download address must belong to it (V2-C08).
	ProxyURL string `json:"proxy_url"`
	// CLIBudgetBytes is the finite download budget shared by the attempt's two
	// artifacts and their retries. Zero falls back to DefaultCLIBudgetBytes.
	CLIBudgetBytes int64  `json:"cli_budget_bytes,omitempty"`
	CLIs           []CLI  `json:"clis"`
	Config         Config `json:"config"`
}

// DefaultCLIBudgetBytes is the attempt's default two-artifact download budget.
// It is per attempt and separate from the control-plane budgets (V2-C28).
const DefaultCLIBudgetBytes int64 = 512 << 20

var (
	digestPattern = regexp.MustCompile(`^(?:sha256:)?[0-9a-f]{64}$`)
	secretTag     = regexp.MustCompile(`(?i)^(?:latest|main|stable)$`)
)

// DigestHex returns the bare lowercase hex digest, accepting the optional
// "sha256:" prefix. An empty or malformed value is returned unchanged so the
// caller's validation can name the original input.
func DigestHex(digest string) string {
	value := strings.ToLower(strings.TrimSpace(digest))
	return strings.TrimPrefix(value, "sha256:")
}

// ValidDigest reports whether digest is a SHA-256 digest in either the bare or
// prefixed form.
func ValidDigest(digest string) bool {
	return digestPattern.MatchString(strings.ToLower(strings.TrimSpace(digest)))
}

// Validate checks the closure the fixed Job relies on. The two CLIs are the
// whole preparation set: one Multica CLI and the selected Agent's CLI.
//
// NodeStateRoot is deliberately not required. A binding persisted before the
// node cache projection existed carries none, and V2-C08 freezes inputs rather
// than backfilling them: such an attempt renders the pre-upgrade layout (no
// hostPath, no MULTICA_WORKSPACES_ROOT) instead of being re-frozen with the
// renderer's current configuration. Every newly frozen binding sets it.
func (b Binding) Validate() error {
	for name, value := range map[string]string{
		"attempt id": b.AttemptID, "task id": b.TaskID, "workspace id": b.WorkspaceID,
		"agent id": b.AgentID, "daemon id": b.DaemonID, "job runtime id": b.JobRuntimeID,
		"environment id": b.EnvironmentID, "endpoint": b.Endpoint, "TLS reference": b.TLSRef,
		"state root": b.StateRoot, "environment generation": b.EnvironmentGen,
		"slot id": b.SlotID,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	switch {
	case b.SchemaVersion >= 2 && strings.TrimSpace(b.NodeStateRoot) == "":
		return fmt.Errorf("binding schema %d projects the node cache but names no node state root", b.SchemaVersion)
	case b.SchemaVersion >= 2 && strings.TrimSpace(b.RuntimeImage) == "":
		return fmt.Errorf("binding schema %d projects the node cache but freezes no supervisor image", b.SchemaVersion)
	case b.SchemaVersion < 2 && strings.TrimSpace(b.NodeStateRoot) != "":
		return fmt.Errorf("binding schema %d carries a node state root the released renderer and supervisor reject", b.SchemaVersion)
	}
	if len(b.CLIs) != 2 {
		return fmt.Errorf("exactly two CLI artifacts are required, got %d", len(b.CLIs))
	}
	for name, value := range map[string]string{
		"image": b.Image, "image digest": b.ImageDigest,
		"platform": b.Platform, "proxy url": b.ProxyURL,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	if strings.Contains(b.Image, "@") {
		return fmt.Errorf("image %q must name the repository without a digest; the digest is a separate frozen input", b.Image)
	}
	if name := b.Image[strings.LastIndex(b.Image, "/")+1:]; strings.Contains(name, ":") {
		return fmt.Errorf("image %q must name the repository without a tag; the digest is the only frozen carrier input", b.Image)
	}
	if !ValidDigest(b.ImageDigest) {
		return fmt.Errorf("image digest %q is not a sha256 digest", b.ImageDigest)
	}
	if strings.Count(b.Platform, platformSeparator) != 1 {
		return fmt.Errorf("client platform %q is not os/arch", b.Platform)
	}
	proxy, err := url.Parse(b.ProxyURL)
	if err != nil || proxy.Scheme == "" || proxy.Host == "" {
		return fmt.Errorf("proxy url %q is not an absolute address", b.ProxyURL)
	}
	if proxy.Scheme != "http" && proxy.Scheme != "https" {
		return fmt.Errorf("proxy url %q is not an http(s) address", b.ProxyURL)
	}
	seen := map[string]bool{}
	for _, cli := range b.CLIs {
		if cli.Kind != KindMultica && cli.Kind != KindAgent {
			return fmt.Errorf("unsupported CLI kind %q", cli.Kind)
		}
		if seen[cli.Kind] {
			return fmt.Errorf("CLI kind %q is declared twice", cli.Kind)
		}
		seen[cli.Kind] = true
		if strings.TrimSpace(cli.Version) == "" || strings.TrimSpace(cli.Platform) == "" || strings.TrimSpace(cli.Digest) == "" {
			return fmt.Errorf("%s CLI needs version, platform and digest", cli.Kind)
		}
		if secretTag.MatchString(strings.TrimSpace(cli.Version)) {
			return fmt.Errorf("%s CLI version %q is a movable tag, not a frozen release", cli.Kind, cli.Version)
		}
		if !ValidDigest(cli.Digest) {
			return fmt.Errorf("%s CLI digest %q is not a sha256 digest", cli.Kind, cli.Digest)
		}
		if cli.Platform != b.Platform {
			return fmt.Errorf("%s CLI platform %q is not the client platform %q", cli.Kind, cli.Platform, b.Platform)
		}
		if strings.Count(cli.Platform, platformSeparator) != 1 {
			return fmt.Errorf("%s CLI platform %q is not os/arch", cli.Kind, cli.Platform)
		}
		download, err := url.Parse(cli.DownloadURL)
		if err != nil || download.Scheme == "" || download.Host == "" {
			return fmt.Errorf("%s CLI download address %q is not an absolute address", cli.Kind, cli.DownloadURL)
		}
		if download.Scheme != proxy.Scheme || !strings.EqualFold(download.Host, proxy.Host) {
			return fmt.Errorf("%s CLI download address %q is not on the Foreman proxy %q", cli.Kind, cli.DownloadURL, b.ProxyURL)
		}
	}
	if !seen[KindMultica] || !seen[KindAgent] {
		return errors.New("both the Multica CLI and the selected Agent CLI are required")
	}
	for _, cli := range b.CLIs {
		if cli.Kind == KindAgent && strings.TrimSpace(cli.Backend) == "" {
			return errors.New("the Agent CLI needs its backend identity")
		}
	}
	return nil
}

// Multica returns the frozen Multica CLI reference.
func (b Binding) Multica() (CLI, bool) {
	return b.cli(KindMultica)
}

// Agent returns the frozen selected Agent CLI reference.
func (b Binding) Agent() (CLI, bool) {
	return b.cli(KindAgent)
}

// ProfileBound reports whether the claim was dispatched under a custom
// runtime profile rather than the backend's builtin identity.
func (b Binding) ProfileBound() bool {
	return strings.TrimSpace(b.RuntimeProfileID) != ""
}

func (b Binding) cli(kind string) (CLI, bool) {
	for _, cli := range b.CLIs {
		if cli.Kind == kind {
			return cli, true
		}
	}
	return CLI{}, false
}

// Stage is one observable step of the fixed Job.
type Stage string

const (
	StagePreparing   Stage = "preparing"
	StageConnecting  Stage = "connecting"
	StageRegistering Stage = "registering"
	StageDispatching Stage = "dispatching"
	StageClosing     Stage = "closing"
	StageClosed      Stage = "closed"
	StageIsolated    Stage = "isolated"
	StageRefused     Stage = "refused"
	StageInterrupted Stage = "interrupted"
)

// Artifact is one verified local CLI file.
type Artifact struct {
	Kind     string `json:"kind"`
	Backend  string `json:"backend,omitempty"`
	Version  string `json:"version"`
	Platform string `json:"platform"`
	Digest   string `json:"sha256"`
	Path     string `json:"path"`
}

// Session is the remote rsbx session. Its identity is the stable environment
// and tree generation plus the session id, never the Pod's hostname.
type Session struct {
	ID            string `json:"id"`
	EnvironmentID string `json:"environment_id"`
	Generation    string `json:"generation,omitempty"`
	Endpoint      string `json:"endpoint,omitempty"`
	// TLSFingerprint names the trust material the session was opened with.
	// Empty means the deployment authenticates the carrier through its own
	// channel rather than a Job-mounted bundle.
	TLSFingerprint string `json:"tls_fingerprint,omitempty"`
}

// Registration is the daemon's registration fact. Version is the Multica CLI
// the daemon actually runs — the value the supervisor verifies against the
// frozen Multica artifact. AgentVersion is the selected Agent runtime's own
// version and is recorded, not compared to the daemon's.
type Registration struct {
	DaemonID     string `json:"daemon_id"`
	RuntimeID    string `json:"runtime_id"`
	Version      string `json:"version"`
	AgentVersion string `json:"agent_version,omitempty"`
}

// CloseEvidence is the remote-side close observation. Confirmed is the only
// value that lets the slot return to the pool.
type CloseEvidence struct {
	Confirmed bool   `json:"confirmed"`
	Detail    string `json:"detail,omitempty"`
}

// SlotStatus is the authoritative shared ledger's view of one attempt's
// reservation. A rebuilt Job reads it before preparing anything: a started or
// isolated record means a remote session may already exist, and the original
// session id must be closed before any new session is opened.
type SlotStatus struct {
	Exists bool   `json:"exists"`
	State  string `json:"state,omitempty"`
	Phase  string `json:"phase,omitempty"`
	// ClaimID is the execution lease the ledger currently grants. Recovery
	// names it as the compare-and-swap token for TakeOver.
	ClaimID   string `json:"claim_id,omitempty"`
	SessionID string `json:"session_id,omitempty"`
	Started   bool   `json:"started,omitempty"`
}

// SlotActive and SlotIsolated are the ledger states the fixed Job reads. An
// isolated slot keeps its session id and stays out of the free pool.
const (
	SlotActive   = "active"
	SlotIsolated = "isolated"
)

// Slot phases record how far the attempt got before an interruption. Opening
// without a session id is an unknown remote result and is never retried.
const (
	SlotPhaseIdle      = ""
	SlotPhaseOpening   = "opening"
	SlotPhaseConnected = "connected"
	SlotPhaseStarted   = "started"
)

// RunResult is one dispatch's result. Delivered becomes true only after the
// payload reached the remote Agent; an interrupted call is never retried.
type RunResult struct {
	Delivered bool `json:"delivered"`
	ExitCode  int  `json:"exit_code,omitempty"`
}

// Outcome is the fixed Job's evidence. It is what the acceptance cases read
// to prove zero business execution, an unchanged endpoint and the close state.
type Outcome struct {
	Stage        Stage         `json:"stage"`
	Prepared     []Artifact    `json:"prepared"`
	Session      Session       `json:"session"`
	Registration Registration  `json:"registration"`
	Delivered    bool          `json:"delivered"`
	Close        CloseEvidence `json:"close"`
	Isolated     bool          `json:"isolated"`
	SlotReleased bool          `json:"slot_released"`
	Detail       string        `json:"detail,omitempty"`
}

// ErrRefused marks a refusal before delivery. A refused attempt must have
// executed no business command and must not have fallen back to another
// endpoint.
var ErrRefused = errors.New("attempt refused")

// ErrInterrupted marks an attempt whose dispatch started but did not finish.
// It carries possible business side effects and must not be replayed.
var ErrInterrupted = errors.New("attempt interrupted")

// ErrSessionRelocated marks a restart whose frozen binding names a different
// environment than the session already started on.
var ErrSessionRelocated = errors.New("the attempt session belongs to another environment")

// ErrNotDelivered marks a dispatch that failed before the payload reached the
// remote Agent.
var ErrNotDelivered = errors.New("the task was not delivered")

// ErrSessionNotCreated is the one ready failure that proves no remote session
// exists, so the reservation may return to the pool. Every other ready error
// leaves the creation result unknown and must keep the slot isolated.
var ErrSessionNotCreated = errors.New("the remote session was not created")

// Refusal is one stage-scoped rejection. Stage names the observable step, so
// an operator can tell preparation, readiness and registration failures apart.
type Refusal struct {
	Stage  Stage
	Reason string
	Err    error
}

func (r *Refusal) Error() string {
	if r == nil {
		return ""
	}
	if r.Err != nil {
		return fmt.Sprintf("%v at %s: %s: %v", ErrRefused, r.Stage, r.Reason, r.Err)
	}
	return fmt.Sprintf("%v at %s: %s", ErrRefused, r.Stage, r.Reason)
}

func (r *Refusal) Unwrap() error { return r.Err }

func (r *Refusal) Is(target error) bool { return target == ErrRefused || errors.Is(r.Err, target) }

func refuse(stage Stage, reason string, err error) error {
	return &Refusal{Stage: stage, Reason: reason, Err: err}
}

// InterruptedError carries the stage at which an in-flight attempt stopped.
type InterruptedError struct {
	Stage  Stage
	Reason string
	Err    error
}

func (e *InterruptedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return fmt.Sprintf("%v at %s: %s: %v", ErrInterrupted, e.Stage, e.Reason, e.Err)
	}
	return fmt.Sprintf("%v at %s: %s", ErrInterrupted, e.Stage, e.Reason)
}

func (e *InterruptedError) Unwrap() error { return e.Err }

func (e *InterruptedError) Is(target error) bool {
	return target == ErrInterrupted || errors.Is(e.Err, target)
}

func interrupted(stage Stage, reason string, err error) error {
	return &InterruptedError{Stage: stage, Reason: reason, Err: err}
}
