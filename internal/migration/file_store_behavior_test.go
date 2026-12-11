package migration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// migrationRecordFixture builds one record whose every nested slice is
// populated, so a reload proves the whole document round-trips.
func migrationRecordFixture(id string, created time.Time) Record {
	previous := &Configuration{
		Generation: 1, Carrier: testCarrier,
		Environments: []string{"build-a", "build-b"},
		CLIs: []CLISelection{{
			CLIID: "multica", ServerID: "atlas", Version: "0.13.0",
			Platforms: []string{"linux/amd64"},
		}},
		Secrets: []SecretSelection{{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", SecretRef: "old", Revision: 1}},
	}
	active := &Configuration{
		Generation: 2, Carrier: testCarrier,
		Environments: []string{"build-a"},
		CLIs: []CLISelection{{
			CLIID: "multica", ServerID: "atlas", Version: "0.13.0",
			Platforms: []string{"linux/amd64", "linux/arm64"},
		}},
		Secrets: []SecretSelection{{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", SecretRef: "new", Revision: 2}},
	}
	return Record{
		ID: id, Status: StatusCutover, Note: "round-trip", ServerID: "atlas", Actor: "ops",
		CreatedAt: created, UpdatedAt: created.Add(time.Second), Revision: 3,
		Items: []ItemView{{
			Class: ClassCarrier, Name: "carrier", Target: Target{Carrier: testCarrier},
		}},
		Unmapped: []Unmapped{{Class: ClassCLI, Name: "cli", Reason: "missing version"}},
		Previous: previous, Active: active,
		Idle: []SecretSelection{{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp", SecretRef: "old", Revision: 1}},
		Verifications: []Verification{{
			Check: "carrier", Subject: testCarrier, OK: true, ObservedAt: created,
		}},
		History: []AuditEntry{{At: created, Actor: "ops", Action: AuditImport, Result: AuditOK}},
	}
}

// TestFileStore__RoundTripsRecordsAndState persists a fully populated draft and
// the deployment-wide pause verdict, then proves a fresh store reads the same
// values.
func TestFileStore__RoundTripsRecordsAndState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "migration.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	created := time.Unix(1_700_000_000, 0)
	record := migrationRecordFixture("mig-b", created)
	if err := store.PutRecord(context.Background(), record); err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	state := State{
		ClaimsPaused: true, PauseReason: "cutover mig-b", Generation: 2,
		Active: record.Active, UpdatedAt: created,
		History: []AuditEntry{{At: created, Actor: "ops", Action: AuditCutover, Result: AuditOK}},
	}
	if err := store.PutState(context.Background(), state); err != nil {
		t.Fatalf("PutState: %v", err)
	}

	reloaded, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	got, ok, err := reloaded.GetRecord(context.Background(), "mig-b")
	if err != nil || !ok {
		t.Fatalf("GetRecord = %v, %v", ok, err)
	}
	if got.Status != StatusCutover || len(got.Items) != 1 || len(got.Unmapped) != 1 ||
		len(got.Idle) != 1 || len(got.Verifications) != 1 || len(got.History) != 1 {
		t.Fatalf("record = %+v, want every slice persisted", got)
	}
	if got.Previous == nil || got.Previous.Environments[0] != "build-a" ||
		got.Active == nil || len(got.Active.CLIs) != 1 || len(got.Active.CLIs[0].Platforms) != 2 {
		t.Fatalf("configurations = %+v / %+v, want the nested slices persisted", got.Previous, got.Active)
	}
	loaded, err := reloaded.LoadState(context.Background())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if !loaded.ClaimsPaused || loaded.PauseReason != "cutover mig-b" || loaded.Generation != 2 {
		t.Fatalf("state = %+v, want the persisted pause verdict", loaded)
	}
	if loaded.Active == nil || loaded.Active.Generation != 2 || len(loaded.Active.Environments) != 1 {
		t.Fatalf("active = %+v, want the persisted generation", loaded.Active)
	}
	if len(loaded.History) != 1 {
		t.Fatalf("state history = %+v", loaded.History)
	}
}

// TestFileStore__RefusesAnUnreadableOrMalformedRegistry: a malformed document
// refuses startup instead of losing the pause verdict.
func TestFileStore__RefusesAnUnreadableOrMalformedRegistry(t *testing.T) {
	malformed := filepath.Join(t.TempDir(), "migration.json")
	if err := os.WriteFile(malformed, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write malformed registry: %v", err)
	}
	if _, err := NewFileStore(malformed); err == nil || !strings.Contains(err.Error(), "parse the migration registry") {
		t.Fatalf("malformed NewFileStore = %v, want a parse refusal", err)
	}
	if _, err := NewFileStore(t.TempDir()); err == nil || !strings.Contains(err.Error(), "read the migration registry") {
		t.Fatalf("directory NewFileStore = %v, want a read refusal", err)
	}
}

// TestFileStore__ReportsAFailedRewrite: a document that cannot land must not be
// reported as stored.
func TestFileStore__ReportsAFailedRewrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "migration.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove the registry directory: %v", err)
	}
	if err := os.WriteFile(dir, []byte("blocked"), 0o600); err != nil {
		t.Fatalf("block the registry directory: %v", err)
	}
	err = store.PutRecord(context.Background(), migrationRecordFixture("mig-fail", time.Unix(1_700_000_000, 0)))
	if err == nil || !strings.Contains(err.Error(), "create the migration registry directory") {
		t.Fatalf("PutRecord = %v, want the directory refusal", err)
	}
}

// TestMemoryStore__ClonesAndOrdersRecords: callers never share a draft's slices
// with the store, and records come back oldest first with a stable id tie
// break.
func TestMemoryStore__ClonesAndOrdersRecords(t *testing.T) {
	store := NewMemoryStore()
	created := time.Unix(1_700_000_000, 0)
	first := migrationRecordFixture("mig-b", created)
	second := migrationRecordFixture("mig-a", created)
	later := migrationRecordFixture("mig-z", created.Add(time.Second))
	for _, record := range []Record{first, second, later} {
		if err := store.PutRecord(context.Background(), record); err != nil {
			t.Fatalf("PutRecord: %v", err)
		}
	}
	first.Items[0].Name = "mutated after storing"
	records, err := store.ListRecords(context.Background())
	if err != nil {
		t.Fatalf("ListRecords: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("records = %d, want 3", len(records))
	}
	if records[0].ID != "mig-a" || records[1].ID != "mig-b" || records[2].ID != "mig-z" {
		t.Fatalf("order = %s, %s, %s; want the same-second id tie break", records[0].ID, records[1].ID, records[2].ID)
	}
	if records[1].Items[0].Name == "mutated after storing" {
		t.Fatal("the store shared a draft's slice with its caller")
	}
	records[0].Items[0].Name = "mutated the read copy"
	got, ok, err := store.GetRecord(context.Background(), "mig-a")
	if err != nil || !ok {
		t.Fatalf("GetRecord = %v, %v", ok, err)
	}
	if got.Items[0].Name == "mutated the read copy" {
		t.Fatal("GetRecord shared a draft's slice with its caller")
	}

	state := State{ClaimsPaused: true, Active: &Configuration{
		Generation: 1, Environments: []string{"build-a"},
		CLIs:    []CLISelection{{CLIID: "multica", Platforms: []string{"linux/amd64"}}},
		Secrets: []SecretSelection{{Backend: "omp"}},
	}}
	if err := store.PutState(context.Background(), state); err != nil {
		t.Fatalf("PutState: %v", err)
	}
	state.Active.Environments[0] = "mutated"
	loaded, err := store.LoadState(context.Background())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if loaded.Active == nil || loaded.Active.Environments[0] != "build-a" {
		t.Fatalf("state = %+v, want a cloned active configuration", loaded)
	}
	loaded.Active.CLIs[0].Platforms[0] = "mutated the read copy"
	again, err := store.LoadState(context.Background())
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if again.Active.CLIs[0].Platforms[0] == "mutated the read copy" {
		t.Fatal("LoadState shared the active configuration with its caller")
	}
}
