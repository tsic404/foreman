package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/tsic404/foreman/internal/registry"
)

func fixedBinding(t *testing.T, schema int) []byte {
	t.Helper()
	raw, err := json.Marshal(struct {
		SchemaVersion int    `json:"schema_version,omitempty"`
		DaemonID      string `json:"daemon_id"`
	}{SchemaVersion: schema, DaemonID: "fm-task-1"})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return raw
}

// TestPendingProjectionSeesAClaimWithoutAJob pins the drain check's fact: a
// claim the scheduler persisted before creating its Job is not in the Job list,
// and its schema is what decides whether an old renderer may take it.
func TestPendingProjectionSeesAClaimWithoutAJob(t *testing.T) {
	entries := []registry.TaskEntry{
		{TaskID: "terminal-v2", State: registry.StateTerminal, FixedAttempt: fixedBinding(t, 2)},
		{TaskID: "pending-v2", State: registry.StatePending, FixedAttempt: fixedBinding(t, 2)},
		{TaskID: "running-v2", State: registry.StateRunning, FixedAttempt: fixedBinding(t, 2)},
		{TaskID: "pending-v1", State: registry.StatePending, FixedAttempt: fixedBinding(t, 0)},
		{TaskID: "pending-legacy", State: registry.StatePending},
	}
	rows := pendingProjection(entries)
	if len(rows) != 4 {
		t.Fatalf("rows = %d, want the four non-terminal claims", len(rows))
	}
	schema2 := 0
	for _, row := range rows {
		if row.Schema >= 2 {
			schema2++
		}
	}
	if schema2 != 2 {
		t.Errorf("schema-2 pending claims = %d, want 2 (the claim without a Job included)", schema2)
	}
	for _, row := range rows {
		if row.TaskID == "terminal-v2" {
			t.Error("a terminal claim was reported as pending")
		}
	}
}

// TestPendingCommandReportsTheDecision pins the report shape the rollback
// procedure reads: the count a check can refuse on, and the claims behind it.
func TestPendingCommandReportsTheDecision(t *testing.T) {
	entries := []registry.TaskEntry{
		{TaskID: "pending-v2", State: registry.StatePending, FixedAttempt: fixedBinding(t, 2)},
	}
	var out bytes.Buffer
	report := pendingReport(entries)
	if err := json.NewEncoder(&out).Encode(report); err != nil {
		t.Fatalf("encode: %v", err)
	}
	var decoded struct {
		Pending        int `json:"pending"`
		Schema2Pending int `json:"schema2_pending"`
	}
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Pending != 1 || decoded.Schema2Pending != 1 {
		t.Errorf("report = %+v, want one pending schema-2 claim", decoded)
	}
}

// TestPendingReportRefusesABindingItCannotRead pins the drain rule's failure
// side: a claim whose binding cannot be interpreted is not a schema-1 claim, so
// the rollback check must refuse it rather than read it as compatible. The
// released bytes carry no schema field at all and stay readable.
func TestPendingReportRefusesABindingItCannotRead(t *testing.T) {
	entries := []registry.TaskEntry{
		{TaskID: "released", State: registry.StatePending, FixedAttempt: []byte(`{"daemon_id":"fm-task-1","task_id":"released"}`)},
		{TaskID: "unparsable", State: registry.StatePending, FixedAttempt: []byte(`{not json`)},
		{TaskID: "no-claim-identity", State: registry.StatePending, FixedAttempt: []byte(`{"schema_version":2}`)},
		{TaskID: "another-claim", State: registry.StatePending,
			FixedAttempt: []byte(`{"schema_version":2,"daemon_id":"fm-task-2","task_id":"someone-else"}`)},
		{TaskID: "schema2", State: registry.StatePending, FixedAttempt: fixedBinding(t, 2)},
	}
	rows := pendingProjection(entries)
	byTask := map[string]int{}
	for _, row := range rows {
		byTask[row.TaskID] = row.Schema
	}
	if got := byTask["released"]; got != 1 {
		t.Errorf("released binding schema = %d, want 1: a released claim carries no schema field and stays continuable", got)
	}
	for _, id := range []string{"unparsable", "no-claim-identity", "another-claim"} {
		if got := byTask[id]; got != undecidableSchema {
			t.Errorf("%s schema = %d, want the undecidable marker %d", id, got, undecidableSchema)
		}
	}
	if got := byTask["schema2"]; got != 2 {
		t.Errorf("schema-2 binding schema = %d, want 2", got)
	}
	var out bytes.Buffer
	if err := json.NewEncoder(&out).Encode(pendingReport(entries)); err != nil {
		t.Fatalf("encode: %v", err)
	}
	var decoded struct {
		Schema2Pending int `json:"schema2_pending"`
		Undecidable    int `json:"undecidable"`
	}
	if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Schema2Pending != 1 || decoded.Undecidable != 3 {
		t.Errorf("report = %+v, want one schema-2 claim and three undecidable ones", decoded)
	}
}
