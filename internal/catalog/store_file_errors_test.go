package catalog_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsic404/foreman/internal/catalog"
)

// TestFileStoreWritesTheRegistrySortedAndAtomically keeps the persisted
// document stable and private: sources are ordered by id, the file is 0600 and
// the temporary name is gone.
func TestFileStore__WritesTheRegistrySortedAndAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state", "catalog-sources.json")
	store, err := catalog.NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	ctx := context.Background()
	for _, src := range []catalog.Source{
		{ID: "zulu", URL: "https://zulu.example.test"},
		{ID: "atlas", URL: "https://atlas.example.test"},
	} {
		if err := store.PutSource(ctx, src); err != nil {
			t.Fatalf("PutSource %s: %v", src.ID, err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	var sources []catalog.Source
	if err := json.Unmarshal(raw, &sources); err != nil {
		t.Fatalf("decode registry: %v", err)
	}
	if len(sources) != 2 || sources[0].ID != "atlas" || sources[1].ID != "zulu" {
		t.Fatalf("registry order = %+v, want atlas before zulu", sources)
	}
	if raw[len(raw)-1] != '\n' {
		t.Fatal("registry document does not end with a newline")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("registry mode = %v, want 0600", info.Mode().Perm())
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("temporary file survived the rename: %v", err)
	}
}

// TestFileStoreReportsAnUnwritableRegistry keeps a failed write visible to the
// registration path instead of answering success.
func TestFileStore__ReportsAnUnwritableRegistry(t *testing.T) {
	ctx := context.Background()

	// The registry path's parent is a file, so the directory cannot be made.
	blocked := filepath.Join(t.TempDir(), "registry")
	if err := os.WriteFile(blocked, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	store, err := catalog.NewFileStore(filepath.Join(blocked, "catalog.json"))
	if err == nil {
		if err := store.PutSource(ctx, catalog.Source{ID: "atlas", URL: "https://atlas.example.test"}); err == nil {
			t.Fatal("PutSource answered success under a file-shaped parent")
		}
	}

	// The temporary name is a directory, so the document cannot be written.
	writeBlocked := filepath.Join(t.TempDir(), "catalog.json")
	writeStore, err := catalog.NewFileStore(writeBlocked)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if err := os.Mkdir(writeBlocked+".tmp", 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := writeStore.PutSource(ctx, catalog.Source{ID: "atlas", URL: "https://atlas.example.test"}); err == nil {
		t.Fatal("PutSource answered success with an unwritable temporary name")
	}

	// The final name is a directory, so the rename cannot replace it.
	renameBlocked := filepath.Join(t.TempDir(), "catalog.json")
	renameStore, err := catalog.NewFileStore(renameBlocked)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if err := os.Mkdir(renameBlocked, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := renameStore.PutSource(ctx, catalog.Source{ID: "atlas", URL: "https://atlas.example.test"}); err == nil {
		t.Fatal("PutSource answered success when the rename could not replace the target")
	}
}
