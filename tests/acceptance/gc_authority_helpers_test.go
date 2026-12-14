package acceptance

import (
	"encoding/json"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/tsic404/foreman/internal/nodecache"
)

// sealNodeRoot publishes the deployment-effective record a deployed node
// provides before its collector may judge or delete anything: the node name, the
// resolved root and the storage identity it observes, a non-reusable revision,
// the collector identity and the verified exposure boundary the deployment
// declares. Every acceptance fixture that runs the real collector stands in for
// a deployed node, so it seals the root here instead of relying on the
// collector's fail-closed default.
func sealNodeRoot(t *testing.T, root string) {
	t.Helper()
	abs, err := filepath.Abs(root)
	if err != nil {
		t.Fatalf("resolve %s: %v", root, err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		t.Fatalf("stat %s: %v", abs, err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has no device/inode on this platform", abs)
	}
	record := nodecache.Deployment{
		Schema:                 nodecache.DeploymentSchema,
		Node:                   "node-1",
		Root:                   abs,
		RootDevice:             uint64(stat.Dev),
		RootInode:              stat.Ino,
		Revision:               "acceptance-rev-1",
		JobIdentities:          []string{"multica-omp"},
		CollectorIdentity:      "acceptance-collector",
		RemoteExposureVerified: true,
		ExposureRevision:       "acceptance-exposure-1",
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode the deployment record: %v", err)
	}
	if err := os.WriteFile(filepath.Join(abs, nodecache.DeploymentFile), raw, 0o644); err != nil {
		t.Fatalf("write the deployment record: %v", err)
	}
}
