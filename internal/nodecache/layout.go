// Package nodecache names the node-side task-repo cache layout ADR-065
// option A / V2-C31 freezes: a node state root holding one domain subtree per
// stable (environment, server, workspace) triple, one advisory lock per
// domain shared by the Job that writes the cache and the node collector that
// reclaims it. It is a naming contract only; it performs no I/O.
package nodecache

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"path/filepath"
	"strings"
)

const (
	// WorkspacesSegment is the node root's own segment for the daemon's
	// workspaces tree: <node root>/workspaces/<domain>. The node root itself
	// is the deployment's FOREMAN_STATE_ROOT.
	WorkspacesSegment = "workspaces"

	// DomainPrefix and the two separators make a domain name recognisable
	// without walking its parent: gc tells a fixed-render domain from a
	// legacy template workspace by these markers alone.
	DomainPrefix       = "env="
	ServerSeparator    = "+server="
	WorkspaceSeparator = "+workspace="

	// LockFile is one domain's advisory lock. A Job's session holds the
	// flock for its whole lifetime; the node collector takes the same lock
	// before it deletes anything in the domain (V2-C07's in-lock recheck,
	// applied to the node root).
	LockFile = ".cache.lock"
)

// escapeSegment keeps a field value inside one path component and out of the
// separators: PathEscape leaves '+' alone in a path segment, so it is escaped
// here too. The result can contain neither '/' nor '+', which is what makes
// the joined key unambiguous.
func escapeSegment(value string) string {
	return strings.ReplaceAll(url.PathEscape(value), "+", "%2B")
}

// DomainKey is the stable directory name of one cache partition. It is
// derived from exactly the three identities V2-C31 partitions by, so a change
// to any one of them addresses a different subtree; an empty server id is the
// legacy single-source deployment and stays a distinct field, not a wildcard.
func DomainKey(environmentID, serverID, workspaceID string) string {
	return DomainPrefix + escapeSegment(environmentID) +
		ServerSeparator + escapeSegment(serverID) +
		WorkspaceSeparator + escapeSegment(workspaceID)
}

// IsDomain reports whether name is a domain directory written by DomainKey.
// The markers cannot appear in an escaped field value, so a legacy template
// workspace named by its platform id is not mistaken for a domain.
func IsDomain(name string) bool {
	return strings.HasPrefix(name, DomainPrefix) &&
		strings.Contains(name, ServerSeparator) &&
		strings.Contains(name, WorkspaceSeparator)
}

// WriteLockFile is one domain's writer mutex. Two Pods of one domain must not
// mutate the same bare repo at the same time, and the in-process repo locks of
// the upstream daemon do not cross Pods. The session's own lease (LockFile) is
// shared, so it cannot serialize writers; this file is taken exclusively by
// the daemon's git wrapper around each mutating call and by the collector
// before it deletes a repo. A session holding the shared lease guarantees the
// collector cannot run while a writer exists, so the two files together cover
// V2-C07's "one mutex for writes and reclamation" without serializing two
// read-only sessions.
const WriteLockFile = ".repo-write.lock"

// RecordFile is the domain's identity record, written by the Job before its
// session starts. It is the only node-local evidence of the facts V2-C07 asks
// the collector to recheck in the lock: the stable environment identity, the
// environment generation, the owner attempt, and the schema it was written
// with. A domain without a readable, consistent record is never reclaimed.
const RecordFile = ".foreman-domain.json"

// RecordSchema is the only record schema the collector accepts. A record with
// another value is undecidable, not newer: the collector keeps the domain.
const RecordSchema = 1

// Domain is the parsed form of a domain directory name.
type Domain struct {
	EnvironmentID string
	ServerID      string
	WorkspaceID   string
}

// ParseDomain reverses DomainKey. It reports false for a name DomainKey could
// not have produced, so a hand-made look-alike directory is never treated as a
// partition the collector may delete inside.
func ParseDomain(name string) (Domain, bool) {
	if !IsDomain(name) {
		return Domain{}, false
	}
	rest := strings.TrimPrefix(name, DomainPrefix)
	parts := strings.SplitN(rest, ServerSeparator, 2)
	if len(parts) != 2 {
		return Domain{}, false
	}
	fields := strings.SplitN(parts[1], WorkspaceSeparator, 2)
	if len(fields) != 2 {
		return Domain{}, false
	}
	environment, err := url.PathUnescape(parts[0])
	if err != nil {
		return Domain{}, false
	}
	server, err := url.PathUnescape(fields[0])
	if err != nil {
		return Domain{}, false
	}
	workspace, err := url.PathUnescape(fields[1])
	if err != nil {
		return Domain{}, false
	}
	domain := Domain{EnvironmentID: environment, ServerID: server, WorkspaceID: workspace}
	if DomainKey(domain.EnvironmentID, domain.ServerID, domain.WorkspaceID) != name {
		return Domain{}, false
	}
	return domain, true
}

// Record is the identity a fixed-render Job writes into its domain before it
// starts: the stable partition key, the environment generation the binding
// froze, the attempt that owns the domain, and the schema the record was
// written with. It is the node-local evidence the collector rechecks in the
// lock before it deletes anything (V2-C07).
type Record struct {
	Schema                int    `json:"schema"`
	EnvironmentID         string `json:"environment_id"`
	ServerID              string `json:"server_id"`
	WorkspaceID           string `json:"workspace_id"`
	EnvironmentGeneration string `json:"environment_generation"`
	OwnerAttempt          string `json:"owner_attempt"`
	// JobIdentity is the identity the Job was actually given by the
	// deployment (its Kubernetes service account). The collector accepts a
	// domain only when the node's effective record authorizes it, so a record
	// written by an unauthorized Job authorizes nothing.
	JobIdentity string `json:"job_identity"`
}

// Valid reports whether the record is decidable: a known schema, a complete
// partition key and a generation and owner that can be compared. Anything
// else is undecidable and a collector must keep the domain.
func (r Record) Valid() bool {
	return r.Schema == RecordSchema &&
		strings.TrimSpace(r.EnvironmentID) != "" &&
		strings.TrimSpace(r.WorkspaceID) != "" &&
		strings.TrimSpace(r.EnvironmentGeneration) != "" &&
		strings.TrimSpace(r.OwnerAttempt) != "" &&
		strings.TrimSpace(r.JobIdentity) != ""
}

// Matches reports whether the record describes the domain directory it was
// found in. A record that names another partition was not written by this
// domain's Job and is not evidence about it.
func (r Record) Matches(d Domain) bool {
	return r.EnvironmentID == d.EnvironmentID &&
		r.ServerID == d.ServerID &&
		r.WorkspaceID == d.WorkspaceID
}

// StoreDir is the domain-local hardlink snapshot of a published bare repo. It
// exists so an object the upstream daemon removes through a path it owns stays
// recoverable, and it is not a second lifecycle: the collector removes the entry
// together with the repository it belongs to, so an evicted object is never
// restored from an old copy.
const StoreDir = ".repo-store"

// StorePath maps a published repository under a domain to its snapshot entry.
// The key is the repository's path relative to the domain, so the entry is
// scoped to exactly one partition and one workspace; a path outside the domain
// has no entry.
func StorePath(domainRoot, repoPath string) (string, bool) {
	rel, err := filepath.Rel(domainRoot, repoPath)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	sum := sha256.Sum256([]byte(rel))
	return filepath.Join(domainRoot, StoreDir, hex.EncodeToString(sum[:])), true
}
