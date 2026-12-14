package jobgit

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/tsic404/foreman/internal/nodecache"
)

// Environment names of the domain record the Job writes before it starts.
// They are the frozen binding's own values, passed to the init container, so
// the record is written from the attempt that owns the domain rather than
// inferred later by the collector.
const (
	EnvDomainEnvironmentID = "FOREMAN_DOMAIN_ENVIRONMENT_ID"
	EnvDomainServerID      = "FOREMAN_DOMAIN_SERVER_ID"
	EnvDomainWorkspaceID   = "FOREMAN_DOMAIN_WORKSPACE_ID"
	EnvDomainGeneration    = "FOREMAN_DOMAIN_GENERATION"
	EnvDomainOwnerAttempt  = "FOREMAN_DOMAIN_OWNER_ATTEMPT"
	// EnvJobIdentity is the identity the deployment gave this Job (its
	// Kubernetes service account). The node's effective record lists the
	// authorized identities, so the value is a claim until that record is read.
	EnvJobIdentity = "FOREMAN_JOB_IDENTITY"
)

// WriteRecord records the attempt that projects the domain. It refuses to
// write a record the collector could not rely on: an incomplete identity, or a
// name that is not the partition the values describe.
//
// The write is serialized by the domain writer mutex and published with an
// atomic rename of a per-process temporary file, because two Pods of one
// domain run this init step at the same time.
func WriteRecord(domainRoot, domainName string, record nodecache.Record) error {
	root := strings.TrimSpace(domainRoot)
	if root == "" {
		return fmt.Errorf("no projected domain to record (%s is empty)", EnvDomainRoot)
	}
	name := strings.TrimSpace(domainName)
	domain, ok := nodecache.ParseDomain(name)
	if !ok {
		return fmt.Errorf("the projected domain name %q is not a node cache partition", name)
	}
	if !record.Valid() {
		return fmt.Errorf("the domain record is incomplete: %+v", record)
	}
	if !record.Matches(domain) {
		return fmt.Errorf("the domain record names another partition than %q", nodecache.DomainKey(domain.EnvironmentID, domain.ServerID, domain.WorkspaceID))
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create the domain root: %w", err)
	}
	fd, err := syscall.Open(filepath.Join(root, nodecache.WriteLockFile), syscall.O_CREAT|syscall.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open the domain writer lock: %w", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock the domain writer mutex: %w", err)
	}
	body, err := json.Marshal(record)
	if err != nil {
		return err
	}
	path := filepath.Join(root, nodecache.RecordFile)
	tmp := path + ".tmp-" + uniqueSuffix()
	if err := os.WriteFile(tmp, append(body, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the domain record: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("publish the domain record: %w", err)
	}
	return nil
}

// RecordFromEnv builds the record and the domain name the init container
// writes. The name is passed explicitly: the Pod mounts the domain directory at
// a fixed path, so its base name is not the partition.
func RecordFromEnv(getenv func(string) string) (nodecache.Record, string, string, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	record := nodecache.Record{
		Schema:                nodecache.RecordSchema,
		EnvironmentID:         strings.TrimSpace(getenv(EnvDomainEnvironmentID)),
		ServerID:              strings.TrimSpace(getenv(EnvDomainServerID)),
		WorkspaceID:           strings.TrimSpace(getenv(EnvDomainWorkspaceID)),
		EnvironmentGeneration: strings.TrimSpace(getenv(EnvDomainGeneration)),
		OwnerAttempt:          strings.TrimSpace(getenv(EnvDomainOwnerAttempt)),
		JobIdentity:           strings.TrimSpace(getenv(EnvJobIdentity)),
	}
	return record, strings.TrimSpace(getenv("FOREMAN_DOMAIN_ROOT")), strings.TrimSpace(getenv(EnvDomainName)), nil
}

// WriteRecordFromEnv is the init container's entry point.
func WriteRecordFromEnv(getenv func(string) string) error {
	record, root, name, err := RecordFromEnv(getenv)
	if err != nil {
		return err
	}
	return WriteRecord(root, name, record)
}
