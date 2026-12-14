package nodecache

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ChangeGateFile is the root's change gate (V2-C31 node protection order). It
// lives at the authorized root, not at a candidate path, so one root has one
// gate. Job readers and the collector hold it shared; a deployer changing the
// root takes it exclusively.
const ChangeGateFile = ".root-change.lock"

// DeploymentFile is the deployment-effective record: what the authorized node
// configuration side actually loaded for this node and root. It is not the
// desired configuration. The collector refuses to delete without a readable
// record that names this node, this resolved root and the storage identity the
// collector observes.
const DeploymentFile = ".node-deployment.json"

// DeploymentSchema is the only effective-record schema the collector accepts.
const DeploymentSchema = 1

// Deployment is the deployment-effective record the collector reads before it
// treats any candidate as authorized.
type Deployment struct {
	Schema     int    `json:"schema"`
	Node       string `json:"node"`
	Root       string `json:"root"`
	RootDevice uint64 `json:"root_device"`
	RootInode  uint64 `json:"root_inode"`
	// Revision is the non-reusable revision of the effective configuration the
	// node actually loaded. A collector records it with every decision.
	Revision string `json:"revision"`
	// JobIdentities are the Job identities the deployment authorizes to use
	// this root; the collector compares them with the domain record's owner.
	JobIdentities []string `json:"job_identities"`
	// CollectorIdentity is the identity the collector runs as.
	CollectorIdentity string `json:"collector_identity"`
	// RemoteExposureVerified states that the node configuration side verified
	// the two facts V2-C31 requires before remote facts may be treated as not
	// applicable: the objects are not exposed through mounts, exports, shared
	// volumes or path aliases, and sandbox access delivers no independent
	// remote handle. Without it the collector treats remote applicability as
	// unknown and keeps the object.
	RemoteExposureVerified bool   `json:"remote_exposure_verified"`
	ExposureRevision       string `json:"exposure_revision"`
}

// Valid reports whether the record can authorize anything at all.
func (d Deployment) Valid() bool {
	return d.Schema == DeploymentSchema &&
		strings.TrimSpace(d.Node) != "" &&
		strings.TrimSpace(d.Root) != "" &&
		strings.TrimSpace(d.Revision) != "" &&
		strings.TrimSpace(d.CollectorIdentity) != "" &&
		d.AuthorizedJobCount() > 0 &&
		d.RemoteExposureVerified &&
		strings.TrimSpace(d.ExposureRevision) != ""
}

// AuthorizedJobCount counts the usable Job identities. A record that authorizes
// no identity authorizes no Job's objects, so it cannot authorize a deletion.
func (d Deployment) AuthorizedJobCount() int {
	count := 0
	for _, identity := range d.JobIdentities {
		if strings.TrimSpace(identity) != "" {
			count++
		}
	}
	return count
}

// AuthorizesJob reports whether the effective record authorizes one Job
// identity. The comparison is exact: a prefix, a case variant or an empty value
// is not the identity the deployment approved.
func (d Deployment) AuthorizesJob(identity string) bool {
	identity = strings.TrimSpace(identity)
	if identity == "" {
		return false
	}
	for _, authorized := range d.JobIdentities {
		if strings.TrimSpace(authorized) == identity {
			return true
		}
	}
	return false
}

// Describes reports whether the record is about the root the collector resolved:
// the same canonical path and the same persistent storage identity. A re-mounted
// or replaced root at the same path is a different root.
func (d Deployment) Describes(root string, device, inode uint64) bool {
	return filepath.Clean(d.Root) == filepath.Clean(root) && d.RootDevice == device && d.RootInode == inode
}

// ReadDeployment reads and decodes the effective record. Every failure is
// undecidable: a missing, unreadable or unparsable record authorizes nothing.
func ReadDeployment(root string) (Deployment, error) {
	path := filepath.Join(root, DeploymentFile)
	info, err := os.Lstat(path)
	if err != nil {
		return Deployment{}, fmt.Errorf("read the deployment record: %w", err)
	}
	if !info.Mode().IsRegular() {
		return Deployment{}, fmt.Errorf("the deployment record %q is not a regular file", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Deployment{}, fmt.Errorf("read the deployment record: %w", err)
	}
	var record Deployment
	if err := json.Unmarshal(raw, &record); err != nil {
		return Deployment{}, fmt.Errorf("parse the deployment record: %w", err)
	}
	return record, nil
}

// OwnerFile is one domain's ownership record set: the M-3 side publishes one
// entry per object (bare repo or worktree) before the object is reachable by
// another attempt. The collector does not reconstruct ownership from directory
// names, the current remote registration or a previous scan.
const OwnerFile = ".repo-owners.json"

// OwnerSchema is the only ownership schema the collector accepts.
const OwnerSchema = 1

// Owner is one object's ownership record.
type Owner struct {
	// Instance is the object's instance identity (device:inode), which
	// distinguishes a rebuild at the same path from the object itself.
	Instance string `json:"instance"`
	// Type is "bare" or "worktree".
	Type string `json:"type"`
	// Path is the object's path relative to the domain.
	Path string `json:"path"`
	// Generation and Owner are the frozen binding's resource generation and the
	// authorized owner attempt. Identity is the Job identity that published the
	// record; the collector requires the node's effective record to authorize
	// it.
	Generation string `json:"generation"`
	Owner      string `json:"owner"`
	Identity   string `json:"job_identity"`
	// Witness is the projection witness the publisher read back (Pod UID and
	// the mount it observed), which the collector compares with the record.
	Witness string `json:"witness"`
	// UseRevision advances monotonically on every use start and every confirmed
	// use end; LastUsed is the last confirmed use end the publisher recorded.
	UseRevision uint64 `json:"use_revision"`
	LastUsed    int64  `json:"last_used_unix"`
	// Open marks a use whose start advanced the revision but whose end is not
	// confirmed: the call is still running, ended without the end being
	// recorded, or the end could not be persisted. Such a record proves no use
	// end at all, so the collector keeps the object instead of reading the
	// previous end as the last one.
	Open bool `json:"use_open,omitempty"`
}

// Owners is the domain's ownership record set.
type Owners struct {
	Schema  int     `json:"schema"`
	Objects []Owner `json:"objects"`
}

// ReadOwners reads a domain's ownership record set.
func ReadOwners(domain string) (Owners, error) {
	path := filepath.Join(domain, OwnerFile)
	info, err := os.Lstat(path)
	if err != nil {
		return Owners{}, fmt.Errorf("read the ownership record: %w", err)
	}
	if !info.Mode().IsRegular() {
		return Owners{}, fmt.Errorf("the ownership record %q is not a regular file", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Owners{}, fmt.Errorf("read the ownership record: %w", err)
	}
	var owners Owners
	if err := json.Unmarshal(raw, &owners); err != nil {
		return Owners{}, fmt.Errorf("parse the ownership record: %w", err)
	}
	return owners, nil
}

// Find returns the record of one object instance at one path. A record that
// names another instance or another path is not evidence about this object.
func (o Owners) Find(kind, relPath, instance string) (Owner, bool) {
	for _, object := range o.Objects {
		if object.Type == kind && object.Path == relPath && object.Instance == instance {
			return object, true
		}
	}
	return Owner{}, false
}

// Without returns the record set with one object removed, which is what the
// publisher writes after the collector confirms a deletion.
func (o Owners) Without(kind, relPath, instance string) Owners {
	kept := make([]Owner, 0, len(o.Objects))
	for _, object := range o.Objects {
		if object.Type == kind && object.Path == relPath && object.Instance == instance {
			continue
		}
		kept = append(kept, object)
	}
	o.Objects = kept
	return o
}

// WriteOwners replaces a domain's ownership record set. Callers hold the domain
// write mutex: the record and the object it describes change together.
func WriteOwners(domain string, owners Owners) error {
	if owners.Schema == 0 {
		owners.Schema = OwnerSchema
	}
	raw, err := json.Marshal(owners)
	if err != nil {
		return err
	}
	tmp := filepath.Join(domain, OwnerFile+".tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(domain, OwnerFile))
}

// ErrUndecidable marks a fact the collector could not verify. It is never
// treated as "no owner" or "no reference".
var ErrUndecidable = errors.New("undecidable")
