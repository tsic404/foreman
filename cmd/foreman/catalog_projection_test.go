package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/registry"
)

// frozenBinding builds the binding-time snapshot the render froze for one
// attempt: the remote identity is part of it, so a later re-verification
// cannot rewrite the row.
func frozenBinding(identity string) json.RawMessage {
	raw, err := json.Marshal(map[string]string{"environment_identity": identity})
	if err != nil {
		panic(err)
	}
	return raw
}

// TestRunningAttemptsProjectTheFrozenRunDetail__CarryTheEnvironmentRemoteNodeAndIssueTitle
// pins the gap V2-C14 registers: the overview's attempt row used to leave the
// environment empty and carried no Issue title, and the carrier Pod's landing
// node is not the remote execution node. The node comes from the binding's
// frozen remote identity; the Pod's node is never used.
func TestRunningAttemptsProjectTheFrozenRunDetail__CarryTheEnvironmentRemoteNodeAndIssueTitle(t *testing.T) {
	at := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	reg := registry.New(func() time.Time { return at })
	payload := json.RawMessage(`{"id":"task-1","agent_id":"agent-1","issue_id":"issue-1","issue_identifier":"TSI-1","issue_title":"补齐运行详情","workspace_id":"ws-core","auth_token":"must-not-leak"}`)
	if err := reg.Put(registry.TaskEntry{
		TaskID: "task-1", SourceID: "atlas", WorkspaceID: "ws-core",
		AgentID: "agent-1", AgentName: "dev",
		IssueID: "issue-1", IssueIdentifier: "TSI-1",
		EnvironmentID: "env-1", NodeName: "carrier-pod-node",
		FixedAttempt: frozenBinding("remote-node-b"),
		State:        registry.StateRunning, StartedAt: at, Payload: payload,
	}); err != nil {
		t.Fatalf("registry Put: %v", err)
	}
	// Queued and finished attempts are not "running": neither may reach the
	// overview's in-progress list.
	for _, entry := range []registry.TaskEntry{
		{TaskID: "task-queued", WorkspaceID: "ws-core", State: registry.StatePending, Payload: payload},
		{TaskID: "task-done", WorkspaceID: "ws-core", State: registry.StateTerminal, StartedAt: at, Payload: payload},
	} {
		if err := reg.Put(entry); err != nil {
			t.Fatalf("registry Put %s: %v", entry.TaskID, err)
		}
	}

	rows := (&catalogRunIndex{registry: reg}).RunningAttempts()
	if len(rows) != 1 {
		t.Fatalf("rows = %+v, want the one running attempt", rows)
	}
	row := rows[0]
	if row.Environment != "env-1" {
		t.Errorf("environment = %q, want the environment the attempt was dispatched to", row.Environment)
	}
	if row.Node != "remote-node-b" {
		t.Errorf("node = %q, want the binding's frozen remote identity", row.Node)
	}
	if row.Node == "carrier-pod-node" {
		t.Error("the carrier Pod's landing node was used as the remote node")
	}
	if row.IssueTitle != "补齐运行详情" {
		t.Errorf("issue title = %q, want the claim's frozen title", row.IssueTitle)
	}
}

// TestRunningAttemptsWithoutAFrozenRemoteIdentity__LeaveTheNodeUnrecorded keeps
// the row honest: the carrier Pod's node, a binding without an identity and an
// unreadable binding all keep a running row whose node is unrecorded. Each row
// carries a distinct agent id, so a projection that drops the row instead of
// leaving one fact empty fails the presence check, not only the emptiness one.
func TestRunningAttemptsWithoutAFrozenRemoteIdentity__LeaveTheNodeUnrecorded(t *testing.T) {
	at := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	reg := registry.New(func() time.Time { return at })
	wantRows := map[string]bool{
		"agent-no-binding":        true,
		"agent-empty-identity":    true,
		"agent-malformed-binding": true,
	}
	for _, entry := range []registry.TaskEntry{
		{TaskID: "task-no-binding", AgentID: "agent-no-binding", WorkspaceID: "ws-core", NodeName: "carrier-pod-node", State: registry.StateRunning, StartedAt: at},
		{TaskID: "task-empty-identity", AgentID: "agent-empty-identity", WorkspaceID: "ws-core", NodeName: "carrier-pod-node", FixedAttempt: frozenBinding(""), State: registry.StateRunning, StartedAt: at},
		{TaskID: "task-malformed-binding", AgentID: "agent-malformed-binding", WorkspaceID: "ws-core", NodeName: "carrier-pod-node", FixedAttempt: json.RawMessage(`{"environment_identity":`), State: registry.StateRunning, StartedAt: at},
	} {
		if err := reg.Put(entry); err != nil {
			t.Fatalf("registry Put %s: %v", entry.TaskID, err)
		}
	}
	seen := map[string]bool{}
	for _, row := range (&catalogRunIndex{registry: reg}).RunningAttempts() {
		if !wantRows[row.AgentID] {
			t.Fatalf("row for unexpected agent %q: %+v", row.AgentID, row)
		}
		seen[row.AgentID] = true
		if row.Node != "" {
			t.Errorf("node = %q for %s, want unrecorded", row.Node, row.AgentID)
		}
	}
	for agent := range wantRows {
		if !seen[agent] {
			t.Errorf("running row for %s is missing: a running attempt keeps its row with an unrecorded node", agent)
		}
	}
}

// TestRunningAttemptsWithoutAFrozenTitle__LeaveTheTitleUnrecorded keeps the
// rebuilt row honest: a projection with no claim payload answers an empty title
// rather than a guessed one, and a malformed body does not break the list. Each
// row carries a distinct agent id, so a row dropped instead of left with an
// empty title fails the presence check, not only the emptiness one.
func TestRunningAttemptsWithoutAFrozenTitle__LeaveTheTitleUnrecorded(t *testing.T) {
	at := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	reg := registry.New(func() time.Time { return at })
	wantRows := map[string]bool{
		"agent-rebuilt":           true,
		"agent-malformed-payload": true,
	}
	for _, entry := range []registry.TaskEntry{
		{TaskID: "task-rebuilt", AgentID: "agent-rebuilt", WorkspaceID: "ws-core", State: registry.StateRunning, StartedAt: at},
		{TaskID: "task-malformed", AgentID: "agent-malformed-payload", WorkspaceID: "ws-core", State: registry.StateRunning, StartedAt: at, Payload: json.RawMessage(`{"issue_title":`)},
	} {
		if err := reg.Put(entry); err != nil {
			t.Fatalf("registry Put %s: %v", entry.TaskID, err)
		}
	}
	seen := map[string]bool{}
	for _, row := range (&catalogRunIndex{registry: reg}).RunningAttempts() {
		if !wantRows[row.AgentID] {
			t.Fatalf("row for unexpected agent %q: %+v", row.AgentID, row)
		}
		seen[row.AgentID] = true
		if row.IssueTitle != "" {
			t.Errorf("issue title = %q for %s, want unrecorded", row.IssueTitle, row.AgentID)
		}
	}
	for agent := range wantRows {
		if !seen[agent] {
			t.Errorf("running row for %s is missing: a rebuilt row keeps its row with an unrecorded title", agent)
		}
	}
}
