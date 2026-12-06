package migration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// Store persists import drafts and the deployment-wide cutover state. The
// state is separate from the records because a failed cutover must leave new
// dispatch paused across a restart even when no record is being read.
type Store interface {
	ListRecords(ctx context.Context) ([]Record, error)
	GetRecord(ctx context.Context, id string) (Record, bool, error)
	PutRecord(ctx context.Context, record Record) error
	LoadState(ctx context.Context) (State, error)
	PutState(ctx context.Context, state State) error
}

// MemoryStore is the in-process form used by tests and a deployment without a
// writable state root.
type MemoryStore struct {
	mu      sync.RWMutex
	records map[string]Record
	state   State
}

// NewMemoryStore returns an empty store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{records: map[string]Record{}}
}

// ListRecords returns every draft, oldest first.
func (m *MemoryStore) ListRecords(_ context.Context) ([]Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Record, 0, len(m.records))
	for _, record := range m.records {
		out = append(out, cloneRecord(record))
	}
	slices.SortFunc(out, func(a, b Record) int {
		if a.CreatedAt.Equal(b.CreatedAt) {
			return stringsCompare(a.ID, b.ID)
		}
		if a.CreatedAt.Before(b.CreatedAt) {
			return -1
		}
		return 1
	})
	return out, nil
}

// GetRecord reads one draft.
func (m *MemoryStore) GetRecord(_ context.Context, id string) (Record, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	record, ok := m.records[id]
	if !ok {
		return Record{}, false, nil
	}
	return cloneRecord(record), true, nil
}

// PutRecord upserts one draft.
func (m *MemoryStore) PutRecord(_ context.Context, record Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[record.ID] = cloneRecord(record)
	return nil
}

// LoadState reads the deployment-wide cutover state.
func (m *MemoryStore) LoadState(_ context.Context) (State, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneState(m.state), nil
}

// PutState writes the deployment-wide cutover state.
func (m *MemoryStore) PutState(_ context.Context, state State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = cloneState(state)
	return nil
}

// FileStore persists records and state in one JSON document. A malformed
// document refuses startup instead of silently losing the pause verdict.
type FileStore struct {
	*MemoryStore
	path    string
	writeMu sync.Mutex
}

// NewFileStore loads the document at path, or starts empty when the file does
// not exist yet.
func NewFileStore(path string) (*FileStore, error) {
	store := &FileStore{MemoryStore: NewMemoryStore(), path: path}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the migration registry: %w", err)
	}
	var document struct {
		State   State    `json:"state"`
		Records []Record `json:"records"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, fmt.Errorf("parse the migration registry %s: %w", path, err)
	}
	store.state = cloneState(document.State)
	for _, record := range document.Records {
		store.records[record.ID] = cloneRecord(record)
	}
	return store, nil
}

// PutRecord stores the draft and rewrites the document atomically.
func (f *FileStore) PutRecord(ctx context.Context, record Record) error {
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	if err := f.MemoryStore.PutRecord(ctx, record); err != nil {
		return err
	}
	return f.persistRecords(ctx)
}

// PutState stores the cutover state and rewrites the document atomically.
func (f *FileStore) PutState(ctx context.Context, state State) error {
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	if err := f.MemoryStore.PutState(ctx, state); err != nil {
		return err
	}
	return f.persistRecords(ctx)
}

// persistRecords writes the current in-memory document. A failed write leaves
// the file at its previous version, so a restarted process never reads a
// change that this one reported as stored.
func (f *FileStore) persistRecords(ctx context.Context) error {
	records, err := f.MemoryStore.ListRecords(ctx)
	if err != nil {
		return err
	}
	state, err := f.MemoryStore.LoadState(ctx)
	if err != nil {
		return err
	}
	return f.persist(records, state)
}

func (f *FileStore) persist(records []Record, state State) error {
	raw, err := json.MarshalIndent(struct {
		State   State    `json:"state"`
		Records []Record `json:"records"`
	}{State: state, Records: records}, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if dir := filepath.Dir(f.path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return fmt.Errorf("create the migration registry directory: %w", err)
		}
	}
	tmp := f.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return fmt.Errorf("write the migration registry: %w", err)
	}
	if err := os.Rename(tmp, f.path); err != nil {
		return fmt.Errorf("replace the migration registry: %w", err)
	}
	return nil
}

var _ Store = (*FileStore)(nil)

func cloneRecord(in Record) Record {
	out := in
	out.Items = append([]ItemView(nil), in.Items...)
	out.Unmapped = append([]Unmapped(nil), in.Unmapped...)
	out.Verifications = append([]Verification(nil), in.Verifications...)
	out.History = append([]AuditEntry(nil), in.History...)
	out.Idle = append([]SecretSelection(nil), in.Idle...)
	if in.Previous != nil {
		previous := cloneConfiguration(*in.Previous)
		out.Previous = &previous
	}
	if in.Active != nil {
		active := cloneConfiguration(*in.Active)
		out.Active = &active
	}
	return out
}

func cloneState(in State) State {
	out := in
	out.History = append([]AuditEntry(nil), in.History...)
	if in.Active != nil {
		active := cloneConfiguration(*in.Active)
		out.Active = &active
	}
	return out
}

func cloneConfiguration(in Configuration) Configuration {
	out := in
	out.Environments = append([]string(nil), in.Environments...)
	out.CLIs = make([]CLISelection, 0, len(in.CLIs))
	for _, cli := range in.CLIs {
		copied := cli
		copied.Platforms = append([]string(nil), cli.Platforms...)
		out.CLIs = append(out.CLIs, copied)
	}
	out.Secrets = append([]SecretSelection(nil), in.Secrets...)
	return out
}

func stringsCompare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// newRecordID names one import. The timestamp keeps the list readable and the
// random suffix keeps two imports in the same second distinct.
func newRecordID(now time.Time) (string, error) {
	suffix, err := randomHex(6)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("mig-%d-%s", now.Unix(), suffix), nil
}
