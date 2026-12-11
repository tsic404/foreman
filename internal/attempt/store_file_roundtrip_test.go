package attempt

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMemoryStore__KeepsOneRecordPerAttempt(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	if _, ok, err := store.Load(ctx, "attempt-1"); ok || err != nil {
		t.Fatalf("Load = found=%v err=%v, want an empty store", ok, err)
	}
	first := Record{AttemptID: "attempt-1", EnvironmentID: "env-1", Started: true}
	if err := store.Save(ctx, first); err != nil {
		t.Fatalf("Save = %v", err)
	}
	second := Record{AttemptID: "attempt-2", EnvironmentID: "env-2"}
	if err := store.Save(ctx, second); err != nil {
		t.Fatalf("Save = %v", err)
	}
	if err := store.Save(ctx, Record{AttemptID: "attempt-1", EnvironmentID: "env-1", Closed: true}); err != nil {
		t.Fatalf("Save = %v", err)
	}

	record, ok, err := store.Load(ctx, "attempt-1")
	if err != nil || !ok {
		t.Fatalf("Load = found=%v err=%v, want the saved record", ok, err)
	}
	if !record.Closed || record.Started {
		t.Fatalf("record = %+v, want the latest write", record)
	}
	if _, ok, _ := store.Load(ctx, "attempt-2"); !ok {
		t.Fatal("saving another attempt dropped the first record")
	}
}

func TestMemoryStore__RefusesARecordWithoutAnAttemptID(t *testing.T) {
	err := NewMemoryStore().Save(context.Background(), Record{EnvironmentID: "env-1"})
	if err == nil || !strings.Contains(err.Error(), "attempt id") {
		t.Fatalf("err = %v, want the missing attempt id refusal", err)
	}
}

func TestNewFileStore__RequiresAPath(t *testing.T) {
	if _, err := NewFileStore(""); err == nil || !strings.Contains(err.Error(), "path is required") {
		t.Fatalf("err = %v, want the missing-path refusal", err)
	}
}

func TestFileStore__RoundTripsRecordsAcrossInstances(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	ctx := context.Background()
	record := Record{
		AttemptID: "attempt-1", EnvironmentID: "env-1", Generation: "gen-1",
		Endpoint: "env.example.test:7443", SessionID: "rsbx-session-1",
		Started: true, Delivered: true, Closed: true,
	}
	if err := store.Save(ctx, record); err != nil {
		t.Fatalf("Save = %v", err)
	}

	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the store file: %v", err)
	}
	var onDisk map[string]Record
	if err := json.Unmarshal(body, &onDisk); err != nil {
		t.Fatalf("the store file is not JSON: %v", err)
	}
	if onDisk["attempt-1"] != record {
		t.Fatalf("on disk = %+v, want the saved record", onDisk)
	}

	rebuilt, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	loaded, found, err := rebuilt.Load(ctx, "attempt-1")
	if err != nil || !found {
		t.Fatalf("Load = found=%v err=%v, want the persisted record", found, err)
	}
	if loaded != record {
		t.Fatalf("loaded = %+v, want %+v", loaded, record)
	}
	if _, found, err := rebuilt.Load(ctx, "attempt-absent"); found || err != nil {
		t.Fatalf("Load(absent) = found=%v err=%v, want a clean miss", found, err)
	}
}

func TestFileStore__LoadsAMissingFileAsAnEmptyStore(t *testing.T) {
	store, err := NewFileStore(filepath.Join(t.TempDir(), "attempts.json"))
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	if record, found, err := store.Load(context.Background(), "attempt-1"); found || err != nil {
		t.Fatalf("Load = %+v found=%v err=%v, want a clean miss", record, found, err)
	}
}

func TestFileStore__SucceedsAfterAMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	if err := store.Save(context.Background(), Record{AttemptID: "attempt-1", EnvironmentID: "env-1"}); err != nil {
		t.Fatalf("Save = %v, want the missing file treated as empty", err)
	}
	if record, found, err := store.Load(context.Background(), "attempt-1"); err != nil || !found || record.EnvironmentID != "env-1" {
		t.Fatalf("Load = %+v found=%v err=%v, want the saved record", record, found, err)
	}
}

func TestFileStore__RefusesCorruptContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempts.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write the corrupt store: %v", err)
	}
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	_, _, err = store.Load(context.Background(), "attempt-1")
	if err == nil || !strings.Contains(err.Error(), "decode attempt store") {
		t.Fatalf("Load err = %v, want the decode failure", err)
	}
	err = store.Save(context.Background(), Record{AttemptID: "attempt-1"})
	if err == nil || !strings.Contains(err.Error(), "decode attempt store") {
		t.Fatalf("Save err = %v, want the decode failure kept", err)
	}
	body, _ := os.ReadFile(path)
	if string(body) != "{not json" {
		t.Fatalf("corrupt store rewritten to %q", body)
	}
}

func TestFileStore__ReportsAnUnreadablePath(t *testing.T) {
	dir := t.TempDir()
	store, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	_, _, err = store.Load(context.Background(), "attempt-1")
	if err == nil || !strings.Contains(err.Error(), "read attempt store") {
		t.Fatalf("Load err = %v, want the read failure", err)
	}
}

func TestFileStore__RefusesARecordWithoutAnAttemptID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	err = store.Save(context.Background(), Record{EnvironmentID: "env-1"})
	if err == nil || !strings.Contains(err.Error(), "attempt id") {
		t.Fatalf("err = %v, want the missing attempt id refusal", err)
	}
	if _, statErr := os.Stat(path); statErr == nil {
		t.Fatal("a refused save created the store file")
	}
}

func TestFileStore__ReplacesTheDocumentAtomically(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	ctx := context.Background()
	if err := store.Save(ctx, Record{AttemptID: "attempt-1", EnvironmentID: "env-1"}); err != nil {
		t.Fatalf("Save = %v", err)
	}
	if err := store.Save(ctx, Record{AttemptID: "attempt-2", EnvironmentID: "env-2"}); err != nil {
		t.Fatalf("Save = %v", err)
	}
	// No temporary file may survive a completed replace.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the store directory: %v", err)
	}
	for _, entry := range entries {
		if entry.Name() != "attempts.json" {
			t.Fatalf("leftover store file %q", entry.Name())
		}
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the store: %v", err)
	}
	var records map[string]Record
	if err := json.Unmarshal(body, &records); err != nil {
		t.Fatalf("the replaced store is not JSON: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %+v, want both attempts retained", records)
	}
}

func TestFileStore__RefusesToSaveBelowARegularFile(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the blocker: %v", err)
	}
	store, err := NewFileStore(filepath.Join(blocker, "attempts.json"))
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	err = store.Save(context.Background(), Record{AttemptID: "attempt-1"})
	if err == nil || !strings.Contains(err.Error(), "read attempt store") {
		t.Fatalf("err = %v, want the unreadable path failure", err)
	}
	if body, readErr := os.ReadFile(blocker); readErr != nil || string(body) != "x" {
		t.Fatalf("blocker = %q err=%v, want it untouched", body, readErr)
	}
}

func TestFileStore__ReportsAnUnreadableExistingStoreOnSave(t *testing.T) {
	dir := t.TempDir()
	store, err := NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	err = store.Save(context.Background(), Record{AttemptID: "attempt-1"})
	if err == nil {
		t.Fatal("Save = nil, want the unreadable path reported")
	}
}

func TestFileStore__RefusesToReplaceADestinationThatIsADirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	ctx := context.Background()
	first := Record{AttemptID: "attempt-1", EnvironmentID: "env-1"}
	if err := store.Save(ctx, first); err != nil {
		t.Fatalf("Save = %v", err)
	}
	// A destination that is a directory cannot be replaced; the failed Save
	// must leave it untouched.
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove the store: %v", err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("replace the store with a directory: %v", err)
	}
	if err := store.Save(ctx, Record{AttemptID: "attempt-1", EnvironmentID: "env-2"}); err == nil {
		t.Fatal("Save = nil, want the unwritable destination reported")
	}
	if info, statErr := os.Stat(path); statErr != nil || !info.IsDir() {
		t.Fatalf("destination = %v err=%v, want the directory untouched", info, statErr)
	}
}

func TestMemoryStore__ComparesNoForgedRecordOnLoad(t *testing.T) {
	// A zero-valued store is usable after its first save, which is the shape a
	// Job process gets from a struct literal.
	var store MemoryStore
	ctx := context.Background()
	if err := store.Save(ctx, Record{AttemptID: "attempt-1", EnvironmentID: "env-1"}); err != nil {
		t.Fatalf("Save = %v", err)
	}
	record, found, err := store.Load(ctx, "attempt-1")
	if err != nil || !found || record.EnvironmentID != "env-1" {
		t.Fatalf("Load = %+v found=%v err=%v, want the saved record", record, found, err)
	}
}

func TestFileStore__IsSafeForConcurrentWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempts.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore = %v", err)
	}
	done := make(chan error, 8)
	for i := range 8 {
		go func(i int) {
			done <- store.Save(context.Background(), Record{
				AttemptID:     "attempt-" + string(rune('a'+i)),
				EnvironmentID: "env-" + string(rune('a'+i)),
			})
		}(i)
	}
	for range 8 {
		if err := <-done; err != nil {
			t.Fatalf("concurrent Save = %v", err)
		}
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the store: %v", err)
	}
	var records map[string]Record
	if err := json.Unmarshal(body, &records); err != nil {
		t.Fatalf("the store is not JSON after concurrent writes: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("records = %d, want all eight concurrent writes", len(records))
	}
}
