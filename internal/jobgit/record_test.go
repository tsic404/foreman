package jobgit

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsic404/foreman/internal/nodecache"
)

func recordName() string { return nodecache.DomainKey("env-1", "src-1", "ws-1") }

func recordEnv(domain string) map[string]string {
	return map[string]string{
		"FOREMAN_DOMAIN_ROOT":  domain,
		EnvDomainName:          recordName(),
		EnvDomainEnvironmentID: "env-1",
		EnvDomainServerID:      "src-1",
		EnvDomainWorkspaceID:   "ws-1",
		EnvDomainGeneration:    "gen-1",
		EnvDomainOwnerAttempt:  "task-1-1",
		EnvJobIdentity:         "multica-omp",
	}
}

// TestWriteRecordPublishesTheAttemptIdentity pins the record the collector
// rechecks: the partition, the generation and the owner attempt, written from
// the frozen binding rather than inferred later. The domain name is passed
// explicitly because the Pod mounts the directory at a fixed path.
func TestWriteRecordPublishesTheAttemptIdentity(t *testing.T) {
	domain := filepath.Join(t.TempDir(), "workspaces")
	values := recordEnv(domain)
	if err := WriteRecordFromEnv(func(key string) string { return values[key] }); err != nil {
		t.Fatalf("WriteRecordFromEnv: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(domain, nodecache.RecordFile))
	if err != nil {
		t.Fatalf("read the record: %v", err)
	}
	var record nodecache.Record
	if err := json.Unmarshal(body, &record); err != nil {
		t.Fatalf("parse the record: %v", err)
	}
	want := nodecache.Record{
		Schema:                nodecache.RecordSchema,
		EnvironmentID:         "env-1",
		ServerID:              "src-1",
		WorkspaceID:           "ws-1",
		EnvironmentGeneration: "gen-1",
		OwnerAttempt:          "task-1-1",
		JobIdentity:           "multica-omp",
	}
	if record != want {
		t.Errorf("record = %+v, want %+v", record, want)
	}
	// Only the published record remains: no shared temporary file.
	entries, err := os.ReadDir(domain)
	if err != nil {
		t.Fatalf("read the domain: %v", err)
	}
	for _, entry := range entries {
		if entry.Name() != nodecache.RecordFile && entry.Name() != nodecache.WriteLockFile {
			t.Errorf("the init step left %q in the domain", entry.Name())
		}
	}
}

// TestWriteRecordRefusesAnUnverifiableDomain pins the guard that keeps the
// collector from being fed a record it must reject later.
func TestWriteRecordRefusesAnUnverifiableDomain(t *testing.T) {
	valid := nodecache.Record{
		Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1",
		WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
		JobIdentity: "multica-omp",
	}
	cases := map[string]struct {
		root   string
		name   string
		record nodecache.Record
	}{
		"no root":              {"", recordName(), valid},
		"not a partition name": {t.TempDir(), "workspaces", valid},
		"no owner":             {t.TempDir(), recordName(), nodecache.Record{Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1", WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", JobIdentity: "multica-omp"}},
		"no job identity":      {t.TempDir(), recordName(), nodecache.Record{Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1", WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1"}},
		"unknown schema":       {t.TempDir(), recordName(), nodecache.Record{Schema: 9, EnvironmentID: "env-1", ServerID: "src-1", WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp"}},
		"other partition":      {t.TempDir(), recordName(), nodecache.Record{Schema: nodecache.RecordSchema, EnvironmentID: "env-2", ServerID: "src-1", WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp"}},
	}
	for name, test := range cases {
		if err := WriteRecord(test.root, test.name, test.record); err == nil {
			t.Errorf("%s: WriteRecord accepted an unverifiable domain", name)
		}
	}
}

// TestRecordFromEnvUsesTheRenderedNames pins the init container's variable
// contract: the mount path is not the partition, so the name travels beside it.
func TestRecordFromEnvUsesTheRenderedNames(t *testing.T) {
	values := recordEnv("/run/foreman/workspaces")
	record, root, name, err := RecordFromEnv(func(key string) string { return values[key] })
	if err != nil {
		t.Fatalf("RecordFromEnv: %v", err)
	}
	if root != "/run/foreman/workspaces" || name != recordName() {
		t.Fatalf("root=%q name=%q, want the rendered mount and partition", root, name)
	}
	if !record.Valid() || !record.Matches(nodecache.Domain{EnvironmentID: "env-1", ServerID: "src-1", WorkspaceID: "ws-1"}) {
		t.Errorf("record = %+v, want the projected partition", record)
	}
}
