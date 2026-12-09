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

// Deployment environment: the authorized node configuration side publishes the
// record after it has verified the root, the exposure boundary and the
// repository access policy. These are read facts from that side, not the desired
// configuration.
const (
	EnvDeploymentNode     = "FOREMAN_DEPLOYMENT_NODE"
	EnvDeploymentRoot     = "FOREMAN_STATE_ROOT"
	EnvDeploymentRevision = "FOREMAN_DEPLOYMENT_REVISION"
	EnvCollectorIdentity  = "FOREMAN_COLLECTOR_IDENTITY"
	EnvJobIdentities      = "FOREMAN_JOB_IDENTITIES"
	EnvExposureVerified   = "FOREMAN_EXPOSURE_VERIFIED"
	EnvExposureRevision   = "FOREMAN_EXPOSURE_REVISION"
)

// WriteDeploymentFromEnv publishes the deployment-effective record for the
// authorized root. The publisher holds the root's change gate exclusively for
// the write, so no collector judges the root against a half-written record and a
// normal Job cannot observe it mid-change.
func WriteDeploymentFromEnv(getenv func(string) string) error {
	root := strings.TrimSpace(getenv(EnvDeploymentRoot))
	if root == "" {
		return fmt.Errorf("%s is required", EnvDeploymentRoot)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("resolve the root: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return fmt.Errorf("stat the root: %w", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("the root %q has no device/inode", abs)
	}
	gate, err := os.OpenFile(filepath.Join(abs, nodecache.ChangeGateFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open the change gate: %w", err)
	}
	defer func() { _ = gate.Close() }()
	if err := syscall.Flock(int(gate.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("hold the change gate: %w", err)
	}
	var jobs []string
	for _, id := range strings.Split(getenv(EnvJobIdentities), ",") {
		if id = strings.TrimSpace(id); id != "" {
			jobs = append(jobs, id)
		}
	}
	record := nodecache.Deployment{
		Schema:                 nodecache.DeploymentSchema,
		Node:                   strings.TrimSpace(getenv(EnvDeploymentNode)),
		Root:                   abs,
		RootDevice:             uint64(stat.Dev),
		RootInode:              stat.Ino,
		Revision:               strings.TrimSpace(getenv(EnvDeploymentRevision)),
		JobIdentities:          jobs,
		CollectorIdentity:      strings.TrimSpace(getenv(EnvCollectorIdentity)),
		RemoteExposureVerified: strings.TrimSpace(getenv(EnvExposureVerified)) == "true",
		ExposureRevision:       strings.TrimSpace(getenv(EnvExposureRevision)),
	}
	if !record.Valid() {
		return fmt.Errorf("the deployment facts are incomplete: a node, a revision, a collector identity and a verified exposure boundary are required")
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	tmp := filepath.Join(abs, nodecache.DeploymentFile+".tmp")
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return fmt.Errorf("write the deployment record: %w", err)
	}
	return os.Rename(tmp, filepath.Join(abs, nodecache.DeploymentFile))
}
