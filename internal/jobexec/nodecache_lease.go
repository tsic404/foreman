package jobexec

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/tsic404/foreman/internal/nodecache"
)

// holdNodeCacheLease takes the projected cache domain's shared advisory lock
// and returns the open file, or nil when the deployment projects no domain.
//
// The lock is the node collector's "active reference" fact: the collector
// takes the same flock exclusively before it deletes anything in the domain,
// so a session that holds it can never lose its cache to a concurrent round.
// It is shared, not exclusive: V2-C31 lets two attempts of one domain share
// the bare repo, so a second session of the same domain must reach ready
// while the first still runs. The caller hands the descriptor to the session
// process through ExtraFiles; the kernel releases the lock when that process
// exits, so a Pod that dies without a clean close leaves no stale claim
// behind (V2-C07's in-lock recheck, applied to the node root).
func holdNodeCacheLease(workspacesRoot string) (*os.File, error) {
	root := strings.TrimSpace(workspacesRoot)
	if root == "" {
		return nil, nil
	}
	lock, err := os.OpenFile(filepath.Join(root, nodecache.LockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open the node cache lock under %q: %w", root, err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_SH); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("lock the node cache domain %q: %w", root, err)
	}
	return lock, nil
}
