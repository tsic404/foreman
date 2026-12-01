package gateway

import (
	"encoding/json"
	"testing"
)

func TestRewriteDaemonIDs(t *testing.T) {
	body := []byte(`{"daemon_id":"node-a","legacy_daemon_ids":["old-a","foreman-ws-1",""],"workspace_id":"ws-1"}`)
	out, changed := rewriteDaemonIDs(body, "foreman-ws-1")
	if !changed {
		t.Fatal("body with a daemon id must be rewritten")
	}
	var fields map[string]any
	if err := json.Unmarshal(out, &fields); err != nil {
		t.Fatalf("rewritten body: %v", err)
	}
	if fields["daemon_id"] != "foreman-ws-1" {
		t.Fatalf("daemon_id = %v", fields["daemon_id"])
	}
	legacy, _ := fields["legacy_daemon_ids"].([]any)
	// The host-derived legacy ids stay verbatim; an entry equal to Foreman's
	// id is dropped because it would merge Foreman's other runtime rows.
	want := []string{"old-a", ""}
	if len(legacy) != len(want) {
		t.Fatalf("legacy_daemon_ids = %v, want %v", legacy, want)
	}
	for i := range want {
		if legacy[i] != want[i] {
			t.Fatalf("legacy_daemon_ids = %v, want %v", legacy, want)
		}
	}
	if fields["workspace_id"] != "ws-1" {
		t.Fatalf("unrelated field changed: %v", fields["workspace_id"])
	}
}

func TestRewriteDaemonIDsLeavesAbsentFieldAbsent(t *testing.T) {
	body := []byte(`{"workspace_id":"ws-1","device_name":"host"}`)
	out, changed := rewriteDaemonIDs(body, "foreman-ws-1")
	if changed {
		t.Fatalf("body without daemon fields changed: %s", out)
	}
	if string(out) != string(body) {
		t.Fatalf("body = %s, want untouched", out)
	}
}

func TestRewriteDaemonIDsLeavesNonJSONUntouched(t *testing.T) {
	body := []byte(`not json`)
	out, changed := rewriteDaemonIDs(body, "foreman-ws-1")
	if changed || string(out) != string(body) {
		t.Fatalf("non-JSON body changed: %s", out)
	}
}
