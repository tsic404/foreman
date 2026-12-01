// Package registry is Foreman's process-local view of the daemons that
// registered to it and the tasks it claimed from the multica server.
//
// The registry is bookkeeping, not a protocol face: every daemon protocol
// request except the claim is forwarded verbatim to the server, so the durable
// truth of a task is the server's own record. The entries here exist only to
// answer two questions: which daemon may receive a claimed task right now, and
// which task keeps a daemon busy. A Foreman restart loses both answers; the
// daemons re-register, heartbeat and claim, and the registry rebuilds itself.
package registry

import (
	"encoding/json"
	"time"
)

// State is the local stage of a claimed task.
type State string

const (
	// StatePending is a claimed task no daemon has been given yet. It waits in
	// the workspace queue for a compatible daemon to claim it.
	StatePending State = "pending"
	// StateAssigned is a task handed to a daemon that has not reported start
	// yet.
	StateAssigned State = "assigned"
	// StateRunning is a task whose start report was observed.
	StateRunning State = "running"
	// StateTerminal is a task whose terminal report was observed. Terminal
	// entries are folded into the settled index and leave the live table.
	StateTerminal State = "terminal"
)

// Result classifies a settled task.
type Result string

const (
	ResultCompleted Result = "completed"
	ResultFailed    Result = "failed"
	ResultCancelled Result = "cancelled"
)

// IsTerminalResult reports whether s is a server-side terminal status.
func IsTerminalResult(s string) bool {
	return s == string(ResultCompleted) || s == string(ResultFailed) || s == string(ResultCancelled)
}

// TaskEntry is one claimed task.
type TaskEntry struct {
	TaskID          string `json:"task_id"`
	WorkspaceID     string `json:"workspace_id"`
	IssueID         string `json:"issue_id"`
	IssueIdentifier string `json:"issue_identifier"`
	// ChatSessionID is the conversation a chat task belongs to. Chat tasks
	// have no issue_id, so the dispatcher keys their affinity by this value.
	ChatSessionID string `json:"chat_session_id,omitempty"`
	AgentID       string `json:"agent_id"`
	// RuntimeID is the runtime the claim named. It is the server's upstream
	// runtime id, the same id the daemon received from its registration
	// response, so no translation is needed on delivery.
	RuntimeID string `json:"runtime_id"`
	// WaitingLocalDir records a forwarded wait-local-directory report: the
	// daemon holds the task while a local-directory lock is busy, so the
	// assign timeout must not release a delivery that is alive.
	WaitingLocalDir bool `json:"waiting_local_dir,omitempty"`
	// Model is the agent's model override from the claim payload (agent.model).
	// Empty means the daemon's provider default; the dispatcher uses it only
	// when observed model discovery says a daemon lacks it.
	Model string `json:"model,omitempty"`
	// DaemonID is the operator identity of the daemon the task was handed to
	// ("" while pending).
	DaemonID string `json:"daemon_id"`
	State    State  `json:"state"`
	Result   Result `json:"result"`

	ClaimedAt      time.Time `json:"claimed_at"`
	AssignedAt     time.Time `json:"assigned_at"`
	StartedAt      time.Time `json:"started_at"`
	CompletedAt    time.Time `json:"completed_at"`
	LeaseKeepUntil time.Time `json:"lease_keep_until"`

	// Payload is the server's claim body, handed to the daemon at delivery.
	Payload json.RawMessage `json:"-"`
}

// Slots is how many tasks the daemon runs at once. An unreported capacity is
// one slot, which is the conservative reading for a daemon that never claimed.
func (d Daemon) Slots() int {
	if d.Capacity > 0 {
		return d.Capacity
	}
	return 1
}

// IsTerminal reports whether e has reached a terminal state.
func (e TaskEntry) IsTerminal() bool { return e.State == StateTerminal }

// Assigned reports whether the task has been handed to a daemon.
func (e TaskEntry) Assigned() bool {
	return e.State == StateAssigned || e.State == StateRunning
}

// Daemon is one long-lived multica daemon registered to Foreman.
//
// ID is the operator identity from the daemon credential set; it is the key
// Foreman schedules by. DeclaredID is the daemon_id the daemon itself sends.
// Both live only in Foreman: every upstream request carries Foreman's own
// daemon identity instead.
type Daemon struct {
	ID           string             `json:"id"`
	DeclaredID   string             `json:"declared_id"`
	WorkspaceID  string             `json:"workspace_id"`
	DeviceName   string             `json:"device_name"`
	Runtimes     []string           `json:"runtimes"`
	Models       map[string][]Model `json:"models,omitempty"` // runtimeID → last observed list
	Capabilities []string           `json:"capabilities,omitempty"`
	// Capacity is how many tasks the daemon runs at once, learned from the
	// max_tasks it asks for on a claim. Zero means "not reported yet" and
	// behaves as one slot.
	Capacity     int       `json:"capacity,omitempty"`
	Online       bool      `json:"online"`
	RegisteredAt time.Time `json:"registered_at"`
	LastSeen     time.Time `json:"last_seen"`
}

// Model is one model entry a daemon reported for a runtime.
type Model struct {
	ID       string `json:"id"`
	Label    string `json:"label,omitempty"`
	Provider string `json:"provider,omitempty"`
	// Authoritative is false for a static fallback catalog: the upstream says
	// it must not be persisted as the runtime's real catalog, so it is shown
	// but never used to constrain dispatch.
	Authoritative bool `json:"authoritative"`
}

// ModelAvailability is one model in the aggregated runtime view: the model
// plus the daemons that advertised it.
type ModelAvailability struct {
	ID            string   `json:"id"`
	Label         string   `json:"label,omitempty"`
	Provider      string   `json:"provider,omitempty"`
	Authoritative bool     `json:"authoritative"`
	Daemons       []string `json:"daemons"`
}

// RuntimeGroup is one upstream runtime row and the daemons behind it. The
// upstream keys a runtime by (workspace, daemon_id, provider, profile_id), so
// this is exactly the aggregation a deploy with one Foreman identity gets.
type RuntimeGroup struct {
	RuntimeID string              `json:"runtime_id"`
	Online    bool                `json:"online"` // true while any backing daemon is online
	Daemons   []string            `json:"daemons"`
	Models    []ModelAvailability `json:"models"`
}

// HoldsRuntime reports whether the daemon registered runtimeID.
func (d Daemon) HoldsRuntime(runtimeID string) bool {
	for _, id := range d.Runtimes {
		if id == runtimeID {
			return true
		}
	}
	return false
}
