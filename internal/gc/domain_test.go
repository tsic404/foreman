package gc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/jobgit"
	"github.com/tsic404/foreman/internal/nodecache"
)

// domainRoot lays out one fixed-render domain under root and answers its path.
// The domain carries the record a real Job writes before its session starts:
// without it the collector keeps the tree, which is a separate case below.
func domainRoot(t *testing.T, root string) string {
	t.Helper()
	domain := filepath.Join(root, "workspaces", nodecache.DomainKey("env-1", "src-1", "ws-1"))
	writeDomainRecord(t, domain, nodecache.Record{
		Schema:                nodecache.RecordSchema,
		EnvironmentID:         "env-1",
		ServerID:              "src-1",
		WorkspaceID:           "ws-1",
		EnvironmentGeneration: "gen-1",
		OwnerAttempt:          "task-1-1", JobIdentity: "multica-omp",
	})
	return domain
}

// writeDomainRecord publishes a domain record, creating the domain directory
// when the fixture has not written it yet.
func writeDomainRecord(t *testing.T, domain string, record nodecache.Record) {
	t.Helper()
	if err := os.MkdirAll(domain, 0o755); err != nil {
		t.Fatalf("create the domain: %v", err)
	}
	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode the domain record: %v", err)
	}
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), append(body, '\n'), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
}

// relTo turns an absolute fixture path into the relative key makeTree expects.
func relTo(t *testing.T, root, path string) string {
	t.Helper()
	rel, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatalf("rel %s: %v", path, err)
	}
	return rel
}

// TestRunOnceReclaimsAFixedRenderDomain__DomainTreesAndLegacyTreesCoexist pins
// the layout split: the collector walks one fixed-render domain's own .repos,
// task directories, orphan task roots and skill cache, and leaves the legacy
// template trees (and every other domain) untouched.
func TestRunOnceReclaimsAFixedRenderDomain__DomainTreesAndLegacyTreesCoexist(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	other := filepath.Join(root, "workspaces", nodecache.DomainKey("env-2", "src-1", "ws-1"))
	makeTree(t, root, map[string]string{
		"workspaces/legacy-ws/task-old/workdir/file.txt":                                   "old",
		"workspaces/.repos/legacy-ws/repo-old.git/HEAD":                                    "old",
		relTo(t, root, filepath.Join(domain, "ws-1/task-old/workdir/f.txt")):               "old",
		relTo(t, root, filepath.Join(domain, ".repos/ws-1/repo-old.git/HEAD")):             "old",
		relTo(t, root, filepath.Join(domain, ".task_roots/hash-old/work/f.txt")):           "old",
		relTo(t, root, filepath.Join(domain, ".skill-cache/v1/ws-1/src/id/h/bundle.json")): "old",
	})
	ageTree(t, root, 400*24*time.Hour)
	// The other domain is written after the aging pass: it is a live tree this
	// round must leave alone.
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(other, ".repos/ws-1/kept.git/HEAD")): "kept",
	})

	st, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if st.TaskDirs != 2 || st.BareRepos != 2 || st.TaskRoots != 1 || st.SkillCache != 1 {
		t.Errorf("stats = %+v, want both containers' task dirs, repos, task root and skill entry reclaimed", st)
	}
	for _, gone := range []string{
		filepath.Join(domain, "ws-1", "task-old"),
		filepath.Join(domain, ".repos", "ws-1", "repo-old.git"),
		filepath.Join(domain, ".task_roots", "hash-old"),
		filepath.Join(domain, ".skill-cache", "v1", "ws-1", "src", "id", "h"),
		filepath.Join(root, "workspaces", "legacy-ws", "task-old"),
	} {
		if exists(gone) {
			t.Errorf("%s survived an idle round", gone)
		}
	}
	if !exists(filepath.Join(other, ".repos", "ws-1", "kept.git", "HEAD")) {
		t.Error("another domain's cache was reclaimed by this domain's rules")
	}
}

// TestRunOnceSkipsALockedDomain__ReferenceHoldBlocksTTLAndCapacity pins the
// reference recheck: while a live Job session holds the domain's flock, a
// round neither expires an idle repo by TTL nor evicts it to satisfy the size
// cap, and the byte total is reported unmeasured. Once the lock is free, the
// same round reclaims it.
func TestRunOnceSkipsALockedDomain__ReferenceHoldBlocksTTLAndCapacity(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo-old.git", "HEAD")
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(domain, ".repos/ws-1/repo-old.git/HEAD")): "old",
	})
	ageTree(t, root, 400*24*time.Hour)

	lock, err := os.OpenFile(filepath.Join(domain, nodecache.LockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the domain lock: %v", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("hold the domain lock: %v", err)
	}

	cfg := testConfig(root)
	cfg.CacheMaxBytes = 0 // force the capacity pass as well
	st, err := newTestCollector(t, cfg).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce with a live domain: %v", err)
	}
	if !exists(repo) {
		t.Fatal("a locked domain's cache was reclaimed: the session lost the object it holds")
	}
	if !st.Skipped {
		t.Errorf("stats = %+v, want the locked domain reported as skipped", st)
	}
	if st.CacheMeasured {
		t.Error("the byte total was reported measured although the domain was skipped")
	}

	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("release the domain lock: %v", err)
	}
	if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after release: %v", err)
	}
	if exists(repo) {
		t.Error("the unlocked domain's expired cache survived the next round")
	}
}

// TestRunOnceRechecksTheReferenceInsideTheLock__CapacityVictimIsMeasuredUnderIt
// pins the in-lock recheck itself, not just the skip: the capacity pass takes
// the domain lock before it re-measures a victim, so a concurrent session
// cannot start writing between the measurement and the delete. The test hooks
// the re-measure and fails if another process could still take the lock.
func TestRunOnceRechecksTheReferenceInsideTheLock__CapacityVictimIsMeasuredUnderIt(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(domain, ".repos/ws-1/repo-old.git/HEAD")): "old",
	})
	ageTree(t, root, time.Hour)

	cfg := testConfig(root)
	cfg.CacheMaxBytes = 0
	c := newTestCollector(t, cfg)
	c.remeasure = func(ctx context.Context, path string) (time.Time, int64, error) {
		probe, err := os.OpenFile(filepath.Join(domain, nodecache.LockFile), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return time.Time{}, 0, fmt.Errorf("open the domain lock during re-measure: %w", err)
		}
		defer probe.Close()
		if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
			return time.Time{}, 0, fmt.Errorf("the capacity pass re-measured %q without holding the domain lock", path)
		}
		return measure(ctx, path)
	}
	if _, err := c.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if exists(filepath.Join(domain, ".repos", "ws-1", "repo-old.git")) {
		t.Error("the capacity pass did not reclaim the over-limit domain cache")
	}
}

// TestRunOnceStaysInsideTheAuthorizedRoot__ASymlinkedWorkspacesTreeIsNotWalked
// pins the boundary V2-C07 draws: reclamation is judged from the authorized
// node state root, not from the container it happens to walk. A symbolic link
// at <root>/workspaces would otherwise hand the round another filesystem, and
// the same-named tree beyond it would be deleted as if it were node cache.
func TestRunOnceStaysInsideTheAuthorizedRoot__ASymlinkedWorkspacesTreeIsNotWalked(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	makeTree(t, outside, map[string]string{
		"legacy-ws/task-old/workdir/file.txt":            "old",
		".repos/legacy-ws/repo-old.git/HEAD":             "old",
		".task_roots/hash-old/work/f.txt":                "old",
		".skill-cache/v1/legacy-ws/src/id/h/bundle.json": "old",
	})
	ageTree(t, outside, 400*24*time.Hour)
	if err := os.Symlink(outside, filepath.Join(root, "workspaces")); err != nil {
		t.Fatalf("symlink the workspaces tree: %v", err)
	}

	st, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if st.TaskDirs != 0 || st.BareRepos != 0 || st.TaskRoots != 0 || st.SkillCache != 0 {
		t.Errorf("stats = %+v, want no unit reclaimed through a symlinked container", st)
	}
	for _, kept := range []string{
		"legacy-ws/task-old/workdir/file.txt",
		".repos/legacy-ws/repo-old.git/HEAD",
		".task_roots/hash-old/work/f.txt",
		".skill-cache/v1/legacy-ws/src/id/h/bundle.json",
	} {
		if !exists(filepath.Join(outside, kept)) {
			t.Errorf("%s was deleted outside the authorized root", kept)
		}
	}
}

// TestReclaimKeepsADomainRebuiltSinceTheScan__StaleIdentityIsNotDeleted pins
// the in-lock identity recheck: the scan's domain directory may be replaced
// while another round holds the lock. A victim measured in a different tree is
// kept, and the same entry is deleted when the identity still matches.
func TestReclaimKeepsADomainRebuiltSinceTheScan__StaleIdentityIsNotDeleted(t *testing.T) {
	newVictim := func(t *testing.T) (string, string, cacheEntry, *Collector) {
		t.Helper()
		root := t.TempDir()
		domain := domainRoot(t, root)
		makeTree(t, root, map[string]string{
			relTo(t, root, filepath.Join(domain, ".repos/ws-1/repo-old.git/HEAD")): "old",
		})
		victim := filepath.Join(domain, ".repos/ws-1/repo-old.git")
		agePath(t, victim, 400*24*time.Hour)
		identity, err := statDomainIdentity(domain)
		if err != nil {
			t.Fatalf("identify the domain: %v", err)
		}
		usedAt, bytes, err := measure(context.Background(), victim)
		if err != nil {
			t.Fatalf("measure the victim: %v", err)
		}
		entry := cacheEntry{
			path:     victim,
			unit:     filepath.Join(domain, ".repos/ws-1"),
			usedAt:   usedAt,
			bytes:    bytes,
			domain:   domain,
			identity: identity,
		}
		return root, victim, entry, newTestCollector(t, testConfig(root))
	}

	t.Run("stale identity is kept", func(t *testing.T) {
		root, victim, entry, collector := newVictim(t)
		entry.identity.ino++ // the domain directory the scan measured is gone
		deleted, _, _, err := collector.reclaimToLimit(context.Background(), root, []cacheEntry{entry}, 0, "test", deploymentFor(t, collector, root))
		if err != nil {
			t.Fatalf("reclaimToLimit: %v", err)
		}
		if deleted != 0 {
			t.Errorf("deleted = %d, want the rebuilt domain kept", deleted)
		}
		if !exists(victim) {
			t.Error("the victim was deleted after its domain was rebuilt")
		}
	})

	t.Run("matching identity is deleted", func(t *testing.T) {
		root, victim, entry, collector := newVictim(t)
		deleted, _, _, err := collector.reclaimToLimit(context.Background(), root, []cacheEntry{entry}, 0, "test", deploymentFor(t, collector, root))
		if err != nil {
			t.Fatalf("reclaimToLimit: %v", err)
		}
		if deleted != 1 {
			t.Errorf("deleted = %d, want the measured victim reclaimed", deleted)
		}
		if exists(victim) {
			t.Error("the unchanged victim was not reclaimed")
		}
	})
}

// TestRunOnceNeverCreatesLocksOutsideTheAuthorizedRoot__ASymlinkedWorkspaces
// TreeIsNotEntered pins the authorization boundary at the point where the
// collector acts rather than where it scans: a link at <root>/workspaces makes
// every domain below it another filesystem. The round must not enumerate that
// tree and must not create either lock file (the session lock or the writer
// mutex) inside it, even though a real domain-shaped directory with an expired
// cache exists there (V2-C07).
func TestRunOnceNeverCreatesLocksOutsideTheAuthorizedRoot__ASymlinkedWorkspacesTreeIsNotEntered(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	domain := filepath.Join(outside, nodecache.DomainKey("env-1", "src-1", "ws-1"))
	// The outside tree is a real domain, record included: only the authorized
	// root may stop the round, not a missing record.
	writeDomainRecord(t, domain, nodecache.Record{
		Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1",
		WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp",
	})
	if err := os.MkdirAll(filepath.Join(domain, ".repos", "ws-1", "repo-old.git"), 0o755); err != nil {
		t.Fatalf("create the outside domain: %v", err)
	}
	if err := os.WriteFile(filepath.Join(domain, ".repos", "ws-1", "repo-old.git", "HEAD"), []byte("old"), 0o644); err != nil {
		t.Fatalf("write the outside cache: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "workspaces")); err != nil {
		t.Fatalf("symlink the workspaces tree: %v", err)
	}

	if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	for _, lock := range []string{nodecache.LockFile, nodecache.WriteLockFile} {
		if exists(filepath.Join(domain, lock)) {
			t.Errorf("the collector created %s outside the authorized root", lock)
		}
	}
	if !exists(filepath.Join(domain, ".repos", "ws-1", "repo-old.git", "HEAD")) {
		t.Error("the collector deleted a cache outside the authorized root")
	}
}

// TestRunOnceKeepsDomainsItCannotVerify__UndecidableRecord pins which facts the
// collector must be able to judge before it deletes anything in a domain: the
// stable environment identity, the generation and the owner of the attempt
// that wrote it. Every undecidable shape keeps the tree, and the same fixture
// is reclaimed once a consistent record exists.
func TestRunOnceKeepsDomainsItCannotVerify__UndecidableRecord(t *testing.T) {
	cases := map[string]func(t *testing.T, root, domain string){
		"missing record": func(t *testing.T, root, domain string) {
			if err := os.MkdirAll(domain, 0o755); err != nil {
				t.Fatalf("create the domain: %v", err)
			}
		},
		"unparsable record": func(t *testing.T, root, domain string) {
			if err := os.MkdirAll(domain, 0o755); err != nil {
				t.Fatalf("create the domain: %v", err)
			}
			if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte("{not json"), 0o644); err != nil {
				t.Fatalf("write the record: %v", err)
			}
		},
		"unknown schema": func(t *testing.T, root, domain string) {
			writeDomainRecord(t, domain, nodecache.Record{
				Schema: nodecache.RecordSchema + 1, EnvironmentID: "env-1", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp",
			})
		},
		"record of another partition": func(t *testing.T, root, domain string) {
			writeDomainRecord(t, domain, nodecache.Record{
				Schema: nodecache.RecordSchema, EnvironmentID: "env-2", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp",
			})
		},
		"record without an owner": func(t *testing.T, root, domain string) {
			writeDomainRecord(t, domain, nodecache.Record{
				Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1",
			})
		},
		"record is a link": func(t *testing.T, root, domain string) {
			if err := os.MkdirAll(domain, 0o755); err != nil {
				t.Fatalf("create the domain: %v", err)
			}
			other := filepath.Join(t.TempDir(), "record.json")
			body, err := json.Marshal(nodecache.Record{
				Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp",
			})
			if err != nil {
				t.Fatalf("encode the record: %v", err)
			}
			if err := os.WriteFile(other, body, 0o644); err != nil {
				t.Fatalf("write the record target: %v", err)
			}
			if err := os.Symlink(other, filepath.Join(domain, nodecache.RecordFile)); err != nil {
				t.Fatalf("link the record: %v", err)
			}
		},
	}
	for name, layout := range cases {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			domain := filepath.Join(root, "workspaces", nodecache.DomainKey("env-1", "src-1", "ws-1"))
			layout(t, root, domain)
			repo := filepath.Join(domain, ".repos", "ws-1", "repo-old.git")
			makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "old"})
			ageTree(t, root, 400*24*time.Hour)

			if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if !exists(repo) {
				t.Error("the collector deleted a domain whose identity it could not verify")
			}

			// The same tree is reclaimable once the record is consistent. A
			// record that was a link has to be replaced, not written through.
			_ = os.Remove(filepath.Join(domain, nodecache.RecordFile))
			writeDomainRecord(t, domain, nodecache.Record{
				Schema: nodecache.RecordSchema, EnvironmentID: "env-1", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1", JobIdentity: "multica-omp",
			})
			ageTree(t, root, 400*24*time.Hour)
			if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce after recording: %v", err)
			}
			if exists(repo) {
				t.Error("a consistent record did not make the domain reclaimable")
			}
		})
	}
}

// TestRunOnceKeepsADomainWithAnActiveWriter__WriteMutexBlocksTheDelete pins the
// writer/reclamation pairing V2-C07 names: the collector takes the same writer
// mutex the daemon's git takes. A domain with a writer that outlives its
// session (the only way one can exist) is kept, not deleted underneath it.
func TestRunOnceKeepsADomainWithAnActiveWriter__WriteMutexBlocksTheDelete(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo-old.git")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "old"})
	ageTree(t, root, 400*24*time.Hour)

	lock, err := os.OpenFile(filepath.Join(domain, nodecache.WriteLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the writer mutex: %v", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("hold the writer mutex: %v", err)
	}

	st, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) {
		t.Error("the collector deleted a domain whose writer mutex it could not take")
	}
	if !st.Skipped {
		t.Errorf("stats = %+v, want the domain reported as skipped", st)
	}

	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("release the writer mutex: %v", err)
	}
	if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after release: %v", err)
	}
	if exists(repo) {
		t.Error("the domain was not reclaimed after its writer released the mutex")
	}
}

// lruRound drives the capacity pass the way RunOnce does: the TTL pass scans,
// then the LRU pass evicts. The entry points are the collector's own, so these
// cases judge the delete path, not a helper.
func lruRound(t *testing.T, c *Collector, root, domain string) (cacheScan, int, int64, error) {
	t.Helper()
	dep := deploymentFor(t, c, root)
	scan, _, _, err := c.expireRepos(context.Background(), root, domain, filepath.Join(domain, reposDir), domain, dep)
	if err != nil {
		return scan, 0, 0, err
	}
	deleted, freed, _, lruErr := c.enforceCacheLimit(context.Background(), root, scan.entries, dep)
	return scan, deleted, freed, lruErr
}

// TestLRUKeepsTheCopyWhileADomainWriterHoldsTheLock pins the C07 rule at the
// capacity pass: the LRU takes the same write mutex every writer takes, so a
// writer in the domain keeps its repository and its recovery copy.
func TestLRUKeepsTheCopyWhileADomainWriterHoldsTheLock(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo.git")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "ref: refs/heads/main\n"})
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("the repo has no snapshot entry")
	}
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(store, "HEAD")): "ref: refs/heads/main\n"})
	lock, err := os.OpenFile(filepath.Join(domain, nodecache.WriteLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the writer lock: %v", err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("hold the writer lock: %v", err)
	}
	cfg := testConfig(root)
	cfg.CacheMaxBytes = 0
	_, deleted, _, err := lruRound(t, newTestCollector(t, cfg), root, domain)
	if err != nil {
		t.Fatalf("lru round: %v", err)
	}
	if deleted != 0 || !exists(repo) || !exists(store) {
		t.Errorf("deleted=%d repo_exists=%v store_exists=%v, want the writer's objects kept", deleted, exists(repo), exists(store))
	}
}

// TestLRUKeepsTheRepoWhenTheCopyCannotBeRemoved pins the failure side at the
// capacity entry: a copy that cannot be removed keeps the repository and frees
// nothing.
func TestLRUKeepsTheRepoWhenTheCopyCannotBeRemoved(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo.git")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "ref: refs/heads/main\n"})
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("the repo has no snapshot entry")
	}
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(store, "HEAD")): "ref: refs/heads/main\n"})
	storeDir := filepath.Join(domain, nodecache.StoreDir)
	if err := os.Chmod(storeDir, 0o500); err != nil {
		t.Fatalf("make the store read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(storeDir, 0o700) })
	cfg := testConfig(root)
	cfg.CacheMaxBytes = 0
	_, deleted, freed, err := lruRound(t, newTestCollector(t, cfg), root, domain)
	if err == nil {
		t.Errorf("the capacity pass reported no failure although the copy could not be removed")
	}
	if deleted != 0 || freed != 0 {
		t.Errorf("deleted=%d freed=%d, want nothing reclaimed for an object that is still there", deleted, freed)
	}
	if !exists(repo) {
		t.Error("the repository was removed although its copy survived")
	}
}

// TestRunOnceSweepsCopiesWhenNoReposRemain pins the leftover path through the
// real round: with no .repos directory at all, an orphan whose ownership record
// confirms it and which is silent is reclaimed and counted.
func TestRunOnceSweepsCopiesWhenNoReposRemain(t *testing.T) {
	root, _, orphan := orphanNode(t, nil)
	ageTree(t, root, 800*time.Hour)
	st, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if exists(orphan) {
		t.Error("a copy with no repository survived the pass: a later call could restore it")
	}
	if st.FreedBytes == 0 {
		t.Errorf("stats = %+v, want the swept bytes counted", st)
	}
}

// TestRunOnceKeepsCopiesWhenARepositorySetIsUnreadable pins the undecidable
// case: a workspace whose repositories cannot be read does not prove its copies
// are ownerless, so they stay.
func TestRunOnceKeepsCopiesWhenARepositorySetIsUnreadable(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo.git")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "ref: refs/heads/main\n"})
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("the repo has no snapshot entry")
	}
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(store, "HEAD")): "ref: refs/heads/main\n"})
	ageTree(t, root, 400*24*time.Hour)
	wsDir := filepath.Join(domain, ".repos", "ws-1")
	if err := os.Chmod(wsDir, 0o000); err != nil {
		t.Fatalf("make the workspace unreadable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(wsDir, 0o700) })
	if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err == nil {
		t.Errorf("RunOnce reported no failure although a repository set was unreadable")
	}
	if !exists(store) {
		t.Error("the copy of an unreadable repository set was swept: ownership was not decidable")
	}
}

// newUnsealedCollector builds a collector without the deployment or ownership
// records, for the cases that study an undecidable node.
func newUnsealedCollector(t *testing.T, cfg Config) *Collector {
	t.Helper()
	return New(cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
}

// itemFourNode builds one fixed domain with one expired bare repo and returns
// the paths the cases judge.
func itemFourNode(t *testing.T) (root, domain, repo, store string) {
	t.Helper()
	root = t.TempDir()
	domain = domainRoot(t, root)
	repo = filepath.Join(domain, ".repos", "ws-1", "repo.git")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(repo, "HEAD")): "ref: refs/heads/main\n"})
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("the repo has no snapshot entry")
	}
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(store, "HEAD")): "ref: refs/heads/main\n"})
	ageTree(t, root, 800*time.Hour)
	return root, domain, repo, store
}

// TestTTLKeepsTheObjectWithoutADeploymentRecord pins the first authorization
// fact: without a readable deployment-effective record the collector has no
// deletion authority at all.
func TestTTLKeepsTheObjectWithoutADeploymentRecord(t *testing.T) {
	root, _, repo, store := itemFourNode(t)
	c := newUnsealedCollector(t, testConfig(root))
	// Drive the real round: it must refuse before any judgement.
	st, err := c.RunOnce(context.Background())
	if err == nil {
		t.Errorf("RunOnce reported no failure although the deployment record is missing")
	}
	if !st.Skipped || st.FreedBytes != 0 {
		t.Errorf("stats = %+v, want a skipped round and nothing freed", st)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept", exists(repo), exists(store))
	}
}

// TestTTLKeepsTheObjectWhenTheDeploymentNamesAnotherRoot pins the root identity:
// a record whose storage identity no longer matches the observed root authorizes
// nothing, even when its path string is unchanged.
func TestTTLKeepsTheObjectWhenTheDeploymentNamesAnotherRoot(t *testing.T) {
	root, _, repo, store := itemFourNode(t)
	sealNode(t, root)
	path := filepath.Join(root, nodecache.DeploymentFile)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the deployment record: %v", err)
	}
	var record nodecache.Deployment
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("decode: %v", err)
	}
	record.RootInode++
	stale, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := os.WriteFile(path, stale, 0o644); err != nil {
		t.Fatalf("write the stale record: %v", err)
	}
	st, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background())
	if err == nil || !st.Skipped {
		t.Errorf("stats=%+v err=%v, want a skipped round", st, err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept", exists(repo), exists(store))
	}
}

// TestTTLKeepsTheObjectWhenTheExposureIsUnverified pins the remote-applicability
// rule: without the verified exposure evidence the collector cannot treat remote
// facts as not applicable, so it keeps the object.
func TestTTLKeepsTheObjectWhenTheExposureIsUnverified(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	path := filepath.Join(root, nodecache.DeploymentFile)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the deployment record: %v", err)
	}
	var record nodecache.Deployment
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("decode: %v", err)
	}
	record.RemoteExposureVerified = false
	unverified, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := os.WriteFile(path, unverified, 0o644); err != nil {
		t.Fatalf("write the unverified record: %v", err)
	}
	st, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background())
	if err == nil || !st.Skipped {
		t.Errorf("stats=%+v err=%v, want a skipped round", st, err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept", exists(repo), exists(store))
	}
	_ = domain
}

// TestTTLKeepsTheObjectWhileADeployerHoldsTheChangeGate pins the protection
// order: a deployer changing the root holds the change gate exclusively, and the
// round must skip instead of judging.
func TestTTLKeepsTheObjectWhileADeployerHoldsTheChangeGate(t *testing.T) {
	root, _, repo, store := itemFourNode(t)
	gate, err := os.OpenFile(filepath.Join(root, nodecache.ChangeGateFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the change gate: %v", err)
	}
	defer gate.Close()
	if err := syscall.Flock(int(gate.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("hold the change gate: %v", err)
	}
	st, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !st.Skipped || st.FreedBytes != 0 {
		t.Errorf("stats = %+v, want a skipped round and nothing freed", st)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept during a deployer change", exists(repo), exists(store))
	}
}

// TestTTLKeepsTheObjectWithoutAnOwnershipRecord pins the candidate rule: the
// object, its record and the effective revision must agree before anything is
// deleted, and a rebuild at the same path is a different instance.
func TestTTLKeepsTheObjectWithoutAnOwnershipRecord(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	// Drop the record: the collector cannot confirm the object's owner.
	if err := nodecache.WriteOwners(domain, nodecache.Owners{Schema: nodecache.OwnerSchema}); err != nil {
		t.Fatalf("clear the ownership record: %v", err)
	}
	// The collector must not re-seal the record: this case judges what it finds.
	if _, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept without an ownership record", exists(repo), exists(store))
	}
}

// TestTTLKeepsARebuiltObjectWhoseRecordNamesAnotherInstance pins the instance
// identity: a record left by an object that no longer exists at that path does
// not authorize deleting the object now there. The record is rewritten with
// another instance, which is what a rebuild leaves behind.
func TestTTLKeepsARebuiltObjectWhoseRecordNamesAnotherInstance(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record: %v", err)
	}
	for i := range owners.Objects {
		owners.Objects[i].Instance = "0:0"
	}
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("write the stale record: %v", err)
	}
	if _, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want the rebuilt object and its copy kept", exists(repo), exists(store))
	}
}

// TestTTLDeletesTheOwnedObjectAndDropsItsRecord pins the positive side: a
// confirmed object is reclaimed and its record is withdrawn under the same pass.
func TestTTLDeletesTheOwnedObjectAndDropsItsRecord(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	if _, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if exists(repo) || exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want the owned object and its copy reclaimed", exists(repo), exists(store))
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record: %v", err)
	}
	if len(owners.Objects) != 0 {
		t.Errorf("owners = %+v, want the reclaimed object's record withdrawn", owners.Objects)
	}
}

// linkRepo publishes one stored object under the name the daemon addresses,
// which is the layout jobgit writes: the object is the store entry and the
// published name is a symbolic link to it.
// unquietConfig turns the quiesce probe off: a freshly created published name
// carries a fresh mtime of its own, which the probe would read as a write in
// progress even after the object was aged.
func unquietConfig(root string) Config {
	cfg := testConfig(root)
	cfg.Quiesce = 0
	return cfg
}

func linkRepo(t *testing.T, root, domain, name string) (repo, store string) {
	t.Helper()
	repo = filepath.Join(domain, ".repos", "ws-1", name)
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("%s has no store entry", name)
	}
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(store, "HEAD")):                    "ref: refs/heads/main\n",
		relTo(t, root, filepath.Join(store, "objects", "info", "pack")): "packed\n",
	})
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := os.Symlink(store, repo); err != nil {
		t.Fatalf("publish %s: %v", name, err)
	}
	return repo, store
}

// TestTTLReclaimsTheStoredObjectAndItsPublishedName pins the fix on the real
// entry: the object's bytes and its published name are one lease, so the TTL
// pass frees the store entry and drops the link. A surviving object would be
// restorable by the next cold-cache call, and a surviving link would be a name
// the collector reported reclaimed.
func TestTTLReclaimsTheStoredObjectAndItsPublishedName(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo, store := linkRepo(t, root, domain, "repo.git")
	ageTree(t, root, 800*time.Hour)
	st, err := newTestCollector(t, unquietConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if exists(store) {
		t.Error("the store object survived the TTL pass: a later clone would restore it")
	}
	if _, err := os.Lstat(repo); !os.IsNotExist(err) {
		t.Errorf("the published name survived its object (lstat: %v)", err)
	}
	if st.FreedBytes == 0 {
		t.Errorf("stats = %+v, want the object's bytes counted as freed", st)
	}
}

// TestLRUKeepsTheObjectWhenItsStoreCannotBeRemoved pins the failure side on the
// capacity entry: the object goes first, so a store entry that cannot be removed
// keeps the repository and the pass reports the failure instead of the bytes.
func TestLRUKeepsTheObjectWhenItsStoreCannotBeRemoved(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo, store := linkRepo(t, root, domain, "repo.git")
	storeDir := filepath.Join(domain, nodecache.StoreDir)
	if err := os.Chmod(storeDir, 0o500); err != nil {
		t.Fatalf("make the store read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(storeDir, 0o700) })
	cfg := unquietConfig(root)
	cfg.CacheMaxBytes = 0
	_, deleted, freed, err := lruRound(t, newTestCollector(t, cfg), root, domain)
	if err == nil {
		t.Error("the capacity pass reported no failure although the object could not be removed")
	}
	if deleted != 0 || freed != 0 {
		t.Errorf("deleted=%d freed=%d, want nothing reclaimed for an object that is still there", deleted, freed)
	}
	if !exists(store) || !exists(repo) {
		t.Error("the object or its published name was removed although the store entry survived")
	}
}

// TestTTLKeepsAPublishedNameThatPointsOutsideTheStore pins the boundary: a name
// that links anywhere else is undecidable, so neither the name nor the tree it
// addresses is measured or deleted.
func TestTTLKeepsAPublishedNameThatPointsOutsideTheStore(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo.git")
	elsewhere := filepath.Join(root, "elsewhere")
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(elsewhere, "HEAD")): "ref: refs/heads/main\n",
	})
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := os.Symlink(elsewhere, repo); err != nil {
		t.Fatalf("write the foreign link: %v", err)
	}
	ageTree(t, root, 800*time.Hour)
	if _, err := newTestCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(elsewhere) {
		t.Error("the collector followed a published name outside the store and removed its target")
	}
	if _, err := os.Lstat(repo); err != nil {
		t.Errorf("the undecidable name was removed: %v", err)
	}
}

// TestTTLRemovesADanglingPublishedName pins the leftover path: when the object
// is gone the name holds nothing, so the pass drops it and can publish into the
// same path again.
func TestTTLRemovesADanglingPublishedName(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo, store := linkRepo(t, root, domain, "repo.git")
	if err := os.RemoveAll(store); err != nil {
		t.Fatalf("remove the object: %v", err)
	}
	if _, err := newTestCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if _, err := os.Lstat(repo); !os.IsNotExist(err) {
		t.Errorf("the dangling published name survived (lstat: %v)", err)
	}
}

// TestTTLKeepsTheObjectWhileAWorktreeIsRegistered pins the node reference rule:
// a bare object that still carries a linked-worktree registration is not
// reclaimed, even when its own age passes the retention; the registration lives
// inside the object, so deleting it would strand the checkout that names it.
// Removing the last registration makes the same object reclaimable.
func TestTTLKeepsTheObjectWhileAWorktreeIsRegistered(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo, store := linkRepo(t, root, domain, "repo.git")
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(store, "worktrees", "wt-1", "gitdir")): "/run/foreman/workspaces/ws-ab12/t1-aa11/workdir/repo.git/.git\n",
	})
	ageTree(t, root, 800*time.Hour)
	cfg := unquietConfig(root)
	if _, err := newTestCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) || !exists(repo) {
		t.Errorf("store_exists=%v repo_exists=%v, want both kept while a worktree is registered", exists(store), exists(repo))
	}
	// The last reference goes: the registration is what a worktree removal
	// prunes out of the object.
	if err := os.RemoveAll(filepath.Join(store, "worktrees")); err != nil {
		t.Fatalf("remove the registration: %v", err)
	}
	ageTree(t, root, 800*time.Hour)
	if _, err := newTestCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the last reference: %v", err)
	}
	if exists(store) {
		t.Error("the object survived after its last worktree registration was removed")
	}
	if _, err := os.Lstat(repo); !os.IsNotExist(err) {
		t.Errorf("the published name survived its object (lstat: %v)", err)
	}
}

// TestLRUKeepsTheObjectWhileAWorktreeIsRegistered pins the capacity entry: the
// same reference recheck runs inside the victim's writer lock, so a worktree
// registration keeps the object from being evicted for space.
func TestLRUKeepsTheObjectWhileAWorktreeIsRegistered(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo, store := linkRepo(t, root, domain, "repo.git")
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(store, "worktrees", "wt-1", "gitdir")): "/run/foreman/workspaces/ws-ab12/t1-aa11/workdir/repo.git/.git\n",
	})
	ageTree(t, root, 800*time.Hour)
	cfg := unquietConfig(root)
	cfg.CacheMaxBytes = 0
	if _, err := newTestCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) || !exists(repo) {
		t.Errorf("store_exists=%v repo_exists=%v, want both kept while a worktree is registered", exists(store), exists(repo))
	}
	if err := os.RemoveAll(filepath.Join(store, "worktrees")); err != nil {
		t.Fatalf("remove the registration: %v", err)
	}
	ageTree(t, root, 800*time.Hour)
	if _, err := newTestCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the last reference: %v", err)
	}
	if exists(store) {
		t.Error("the capacity pass kept the object after its last reference was removed")
	}
}

// TestTTLKeepsTheObjectWhenTheDeploymentNamesAnotherNode pins the node column of
// the deployment evidence: a record for another node authorizes nothing here,
// even at the same root path and storage identity.
func TestTTLKeepsTheObjectWhenTheDeploymentNamesAnotherNode(t *testing.T) {
	root, _, repo, store := itemFourNode(t)
	sealNode(t, root)
	record, err := nodecache.ReadDeployment(root)
	if err != nil {
		t.Fatalf("read the deployment record: %v", err)
	}
	record.Node = "node-b"
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("encode the record: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, nodecache.DeploymentFile), raw, 0o644); err != nil {
		t.Fatalf("write the record: %v", err)
	}
	if _, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background()); err == nil {
		t.Errorf("RunOnce reported no failure although the record names another node")
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept for another node's record", exists(repo), exists(store))
	}
}

// TestTTLKeepsTheObjectWhenTheJobIdentityIsNotAuthorized pins the identity
// column: a domain written by a Job the deployment did not authorize is not
// judged at all, and neither is any object in it.
func TestTTLKeepsTheObjectWhenTheJobIdentityIsNotAuthorized(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	writeDomainRecord(t, domain, nodecache.Record{
		Schema:                nodecache.RecordSchema,
		EnvironmentID:         "env-1",
		ServerID:              "src-1",
		WorkspaceID:           "ws-1",
		EnvironmentGeneration: "gen-1",
		OwnerAttempt:          "task-1-1",
		JobIdentity:           "unlisted-job",
	})
	// An expired task directory in the same domain: the identity check skips
	// the whole domain, so a rule that does not consult ownership records (the
	// task TTL) must not run either.
	taskDir := filepath.Join(domain, "ws-1", "task-old")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(taskDir, "work", "file")): "x"})
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept for an unauthorized Job identity", exists(repo), exists(store))
	}
	if !exists(taskDir) {
		t.Error("the task directory was reclaimed although the domain's Job identity is not authorized")
	}
}

// TestRunOnceReadsTheRecordAfterItHoldsTheGate pins the ordering fix: the change
// gate is taken before the effective record is read. The seam runs at the
// earliest instant after the gate, and the record it writes is an unauthorized
// one for another node; the round must read that result rather than an
// authorization obtained before the gate, so nothing is reclaimed.
func TestRunOnceReadsTheRecordAfterItHoldsTheGate(t *testing.T) {
	root, _, repo, store := itemFourNode(t)
	sealNode(t, root)
	c := newUnsealedCollector(t, testConfig(root))
	rewritten := false
	c.afterGate = func() {
		record, err := nodecache.ReadDeployment(root)
		if err != nil {
			t.Fatalf("read the deployment record under the gate: %v", err)
		}
		record.Node = "node-b"
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatalf("encode the rewritten record: %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, nodecache.DeploymentFile), raw, 0o644); err != nil {
			t.Fatalf("rewrite the deployment record under the gate: %v", err)
		}
		rewritten = true
	}
	st, err := c.RunOnce(context.Background())
	if !rewritten {
		t.Fatal("the seam did not run: the gate is not held before the authorization read")
	}
	if err == nil {
		t.Errorf("RunOnce accepted the authorization that had already been replaced")
	}
	if !st.Skipped || st.FreedBytes != 0 {
		t.Errorf("stats = %+v, want a skipped round and nothing freed", st)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept after the replaced authorization", exists(repo), exists(store))
	}
}

// TestTTLKeepsTheObjectWhenTheOwnershipIdentityIsNotAuthorized pins the object
// side of the identity check: a record whose publishing Job is not in the
// deployment's authorized list does not confirm the object, even when its
// instance, path, generation and owner all match.
func TestTTLKeepsTheObjectWhenTheOwnershipIdentityIsNotAuthorized(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record: %v", err)
	}
	for i := range owners.Objects {
		owners.Objects[i].Identity = "unlisted-job"
	}
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("rewrite the ownership record: %v", err)
	}
	if _, err := newUnsealedCollector(t, testConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept for an unauthorized object identity", exists(repo), exists(store))
	}
}

// TestOrphanSnapshotsKeepARegisteredWorktree pins the sweep's reference check:
// a store entry whose published name is gone can still carry a live
// linked-worktree registration (the upstream daemon removes names on its own
// error paths). Sweeping it would delete the registration and leave the
// checkout without its common directory; removing the last registration makes
// the entry an orphan a later round may reclaim.
func TestOrphanSnapshotsKeepARegisteredWorktree(t *testing.T) {
	root, _, store := orphanNode(t, nil)
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(store, "worktrees", "wt-1", "gitdir")): "/run/foreman/workspaces/ws-ab12/t1-aa11/workdir/repo.git/.git\n",
	})
	ageTree(t, root, 800*time.Hour)
	cfg := unquietConfig(root)
	if _, err := newUnsealedCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Fatal("the sweep removed a store entry a linked worktree still registers in")
	}
	if err := os.RemoveAll(filepath.Join(store, "worktrees")); err != nil {
		t.Fatalf("remove the registration: %v", err)
	}
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the last reference: %v", err)
	}
	if exists(store) {
		t.Error("the orphan entry survived after its last worktree registration was removed")
	}
}

// TestOrphanSnapshotsKeepAnUnreadableWorktreeSet pins the undecidable side: a
// registration set the collector cannot read does not prove the entry is
// ownerless, so the entry stays.
func TestOrphanSnapshotsKeepAnUnreadableWorktreeSet(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("an unreadable registration set cannot fail a root-owned read")
	}
	root := t.TempDir()
	domain := domainRoot(t, root)
	repo := filepath.Join(domain, ".repos", "ws-1", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("the repository has no store entry")
	}
	makeTree(t, root, map[string]string{
		relTo(t, root, filepath.Join(store, "HEAD")):                        "ref: refs/heads/main\n",
		relTo(t, root, filepath.Join(store, "worktrees", "wt-1", "gitdir")): "/run/foreman/workspaces/ws-ab12/t1-aa11/workdir/repo.git/.git\n",
	})
	ageTree(t, root, 800*time.Hour)
	worktrees := filepath.Join(store, "worktrees")
	if err := os.Chmod(worktrees, 0); err != nil {
		t.Fatalf("make the registration set unreadable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(worktrees, 0o755) })
	if _, err := newTestCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("the sweep did not keep an unreadable registration set (it must be a keep, not a failed removal): %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an entry whose registration set it could not read")
	}
}

// writeStoreOwner publishes the ownership record an M-3 publisher leaves for a
// store object whose published name is already gone: the record names the path
// the object was published under, its instance identity, and the domain
// record's generation, owner attempt and Job identity.
func writeStoreOwner(t *testing.T, domain, repoRel, storeEntry string, mutate func(*nodecache.Owner)) {
	t.Helper()
	record, err := readDomainRecord(domain)
	if err != nil {
		t.Fatalf("read the domain record: %v", err)
	}
	info, err := os.Stat(storeEntry)
	if err != nil {
		t.Fatalf("stat the store entry: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("the store entry has no device/inode")
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		owners = nodecache.Owners{Schema: nodecache.OwnerSchema}
	}
	owner := nodecache.Owner{
		Instance:    fmt.Sprintf("%d:%d", stat.Dev, stat.Ino),
		Type:        "bare",
		Path:        filepath.ToSlash(repoRel),
		Generation:  record.EnvironmentGeneration,
		Owner:       record.OwnerAttempt,
		Identity:    record.JobIdentity,
		Witness:     "pod-uid-test",
		UseRevision: 1,
		LastUsed:    time.Now().Add(-1000 * time.Hour).Unix(),
	}
	if mutate != nil {
		mutate(&owner)
	}
	owners.Objects = append(owners.Objects, owner)
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("write the ownership record: %v", err)
	}
}

// orphanNode lays out one domain whose only store entry has no published name,
// with an ownership record the caller may adjust. sealNode publishes the
// deployment record first; the store owner is written afterwards because the
// live scan cannot see a name that is gone.
func orphanNode(t *testing.T, mutate func(*nodecache.Owner)) (root, domain, store string) {
	t.Helper()
	root = t.TempDir()
	domain = domainRoot(t, root)
	repoRel := filepath.Join(reposDir, "ws-1", "gone.git")
	store, ok := nodecache.StorePath(domain, filepath.Join(domain, repoRel))
	if !ok {
		t.Fatal("the repository has no store entry")
	}
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(store, "HEAD")): "ref: refs/heads/main\n"})
	sealNode(t, root)
	writeStoreOwner(t, domain, repoRel, store, mutate)
	return root, domain, store
}

// TestOrphanSweepReclaimsAnOwnedSilentObject pins the positive side of the
// sweep's authority: an object whose ownership record matches its instance,
// generation, owner and authorized Job identity, which is silent and holds no
// worktree registration, is reclaimed and counted.
func TestOrphanSweepReclaimsAnOwnedSilentObject(t *testing.T) {
	root, _, store := orphanNode(t, nil)
	ageTree(t, root, 800*time.Hour)
	st, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if exists(store) {
		t.Error("an owned, silent, unreferenced orphan survived the sweep")
	}
	if st.FreedBytes == 0 {
		t.Errorf("stats = %+v, want the swept bytes counted", st)
	}
}

// TestOrphanSweepKeepsAnObjectWithoutOwnership pins the negative side: the
// domain and writer locks are held, but they are not proof that the object was
// ever owned. Without an ownership record naming this instance the object is
// kept.
func TestOrphanSweepKeepsAnObjectWithoutOwnership(t *testing.T) {
	root, domain, store := orphanNode(t, nil)
	if err := nodecache.WriteOwners(domain, nodecache.Owners{Schema: nodecache.OwnerSchema}); err != nil {
		t.Fatalf("clear the ownership record: %v", err)
	}
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object no ownership record names")
	}
}

// TestOrphanSweepKeepsARecordWithoutAnIdentity pins one undecidable shape: a
// record whose Job identity the deployment did not authorize.
func TestOrphanSweepKeepsARecordWithoutAnIdentity(t *testing.T) {
	root, _, store := orphanNode(t, func(o *nodecache.Owner) { o.Identity = "unlisted-job" })
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object whose Job identity is not authorized")
	}
}

// TestOrphanSweepKeepsAYoungObject pins the silence condition: an owned orphan
// younger than the cache retention is kept for a later round.
func TestOrphanSweepKeepsAYoungObject(t *testing.T) {
	root, _, store := orphanNode(t, nil)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object that is not silent yet")
	}
}

// TestOrphanSweepKeepsARecordOfAnotherGeneration pins the frozen generation
// column: an object whose record names another environment generation than the
// domain's is not the object this domain created, so it stays.
func TestOrphanSweepKeepsARecordOfAnotherGeneration(t *testing.T) {
	root, _, store := orphanNode(t, func(o *nodecache.Owner) { o.Generation = "gen-old" })
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object whose record names another generation")
	}
}

// TestOrphanSweepKeepsAnObjectWhenTheDomainRecordIsUnreadable pins the sweep's
// own first column: the round already refuses a domain whose record it cannot
// read, but the sweep is also a reclamation entry point, so it checks the
// record itself. Without one it cannot compare any ownership fact and keeps
// the object.
func TestOrphanSweepKeepsAnObjectWhenTheDomainRecordIsUnreadable(t *testing.T) {
	root, domain, store := orphanNode(t, nil)
	ageTree(t, root, 800*time.Hour)
	if err := os.Remove(filepath.Join(domain, nodecache.RecordFile)); err != nil {
		t.Fatalf("remove the domain record: %v", err)
	}
	c := newUnsealedCollector(t, unquietConfig(root))
	if _, err := c.orphanSnapshots(context.Background(), domain, deploymentFor(t, c, root)); err != nil {
		t.Fatalf("orphanSnapshots: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object although the domain record is unreadable")
	}
}

// setOwnerUse rewrites the recorded use evidence of every bare object in the
// domain, which is what the M-3 publisher advances on each successful node-side
// Git call.
func setOwnerUse(t *testing.T, domain string, lastUsed time.Time, revision uint64) {
	t.Helper()
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record: %v", err)
	}
	for i := range owners.Objects {
		if owners.Objects[i].Type == "bare" {
			owners.Objects[i].LastUsed = lastUsed.Unix()
			owners.Objects[i].UseRevision = revision
		}
	}
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("write the ownership record: %v", err)
	}
}

// TestRunOnceKeepsAnObjectUsedByAReadOnlyCall pins the silence source: a
// read-only Git call advances the recorded use end without touching the bare
// tree's mtime. An object whose tree is older than the retention but whose use
// ended inside it is kept; once the recorded use end ages past the whole
// window, the next round reclaims it.
func TestRunOnceKeepsAnObjectUsedByAReadOnlyCall(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	setOwnerUse(t, domain, time.Now().Add(-time.Minute), 9)
	ageTree(t, root, 800*time.Hour)
	c := newUnsealedCollector(t, unquietConfig(root))
	if _, err := c.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept while the recorded use is inside the window", exists(repo), exists(store))
	}
	setOwnerUse(t, domain, time.Now().Add(-1000*time.Hour), 10)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the window: %v", err)
	}
	if exists(repo) || exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both reclaimed after the recorded use ended outside the window", exists(repo), exists(store))
	}
}

// TestLRUKeepsAnObjectUsedByAReadOnlyCall pins the same source at the capacity
// entry: the victim's tree may be the oldest, but a use recorded inside the
// retention window keeps it.
func TestLRUKeepsAnObjectUsedByAReadOnlyCall(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	setOwnerUse(t, domain, time.Now().Add(-time.Minute), 4)
	ageTree(t, root, 800*time.Hour)
	cfg := unquietConfig(root)
	cfg.CacheMaxBytes = 0
	if _, err := newUnsealedCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept while the recorded use is inside the window", exists(repo), exists(store))
	}
}

// TestOrphanSweepKeepsAnObjectUsedByAReadOnlyCall pins the same source on the
// orphan path: a store entry without a published name is kept while its
// recorded use end is inside the retention window, even though its tree is old.
func TestOrphanSweepKeepsAnObjectUsedByAReadOnlyCall(t *testing.T) {
	root, domain, store := orphanNode(t, nil)
	setOwnerUse(t, domain, time.Now().Add(-time.Minute), 6)
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object whose recorded use is inside the retention window")
	}
}

// TestRunOnceKeepsAnObjectWithoutUseEvidence pins the missing-evidence side: a
// record with no use revision or no use instant cannot prove silence, so the
// object is kept.
func TestRunOnceKeepsAnObjectWithoutUseEvidence(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	setOwnerUse(t, domain, time.Unix(0, 0), 0)
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept without use evidence", exists(repo), exists(store))
	}
}

// linkedNode builds one domain in the production layout the router writes: the
// published name inside .repos is a link to the object in the store, and the
// sealed record carries an ownership entry whose use end is old.
func linkedNode(t *testing.T) (root, domain, repo, store string) {
	t.Helper()
	root = t.TempDir()
	domain = domainRoot(t, root)
	repo, store = linkRepo(t, root, domain, "repo.git")
	ageTree(t, root, 800*time.Hour)
	sealNode(t, root)
	return root, domain, repo, store
}

// failedNodeCall drives the router the daemon calls as one failing node-side
// Git call. The lock, the object resolution and the failure recording are the
// production ones; only the child is a stub, so the use end it records is the
// evidence a real failed call leaves behind.
func failedNodeCall(t *testing.T, domain, repo string) {
	t.Helper()
	router := jobgit.Router{
		DomainRoot: domain,
		RealGit:    "/nonexistent/git",
		RunChild:   func(string, []string, []string) error { return errors.New("the node-side git call failed") },
	}
	if err := router.Run([]string{"--git-dir=" + repo, "fetch", "--prune"}); err == nil {
		t.Fatal("the failing node-side call reported success")
	}
}

// TestRunOnceKeepsAnObjectWhoseLastCallFailed pins the failure side on the TTL
// entry: a call that fails still used the object, so its end is the recorded
// use, and an object whose tree is older than the retention is kept. Once that
// recorded use end is outside the window the next round reclaims it, so the
// assertion separates the evidence from the object's own age.
func TestRunOnceKeepsAnObjectWhoseLastCallFailed(t *testing.T) {
	root, domain, repo, store := linkedNode(t)
	failedNodeCall(t, domain, repo)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept while the failed call's use end is inside the window", exists(repo), exists(store))
	}
	setOwnerUse(t, domain, time.Now().Add(-1000*time.Hour), 12)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the window: %v", err)
	}
	if exists(repo) || exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both reclaimed once the recorded use ended outside the window", exists(repo), exists(store))
	}
}

// TestLRUKeepsAnObjectWhoseLastCallFailed pins the same evidence at the
// capacity entry: the victim's tree is the oldest, but the failed call's use
// end is inside the retention window, so the pass must leave it in place.
func TestLRUKeepsAnObjectWhoseLastCallFailed(t *testing.T) {
	root, domain, repo, store := linkedNode(t)
	failedNodeCall(t, domain, repo)
	cfg := unquietConfig(root)
	cfg.CacheMaxBytes = 0
	if _, err := newUnsealedCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept: the failed call's use end is inside the window", exists(repo), exists(store))
	}
}

// TestOrphanSweepKeepsAnObjectWhoseLastCallFailed pins the same evidence on the
// orphan path: the daemon removes the published name after a call, the store
// entry stays, and the failed call's recorded use end keeps the sweep from
// deleting an object that was just in use.
func TestOrphanSweepKeepsAnObjectWhoseLastCallFailed(t *testing.T) {
	root, domain, repo, store := linkedNode(t)
	failedNodeCall(t, domain, repo)
	// The upstream daemon's own cleanup of the name, outside any lock here.
	if err := os.Remove(repo); err != nil {
		t.Fatalf("remove the published name: %v", err)
	}
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object whose failed call recorded a use end inside the window")
	}
}

// setOwnerOpen marks every bare record as a use whose end is not confirmed, the
// state a call leaves behind when its end could not be persisted (see
// TestUseEndThatCannotBeWrittenKeepsTheRecordOpen).
func setOwnerOpen(t *testing.T, domain string, open bool) {
	t.Helper()
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record: %v", err)
	}
	for i := range owners.Objects {
		if owners.Objects[i].Type == "bare" {
			owners.Objects[i].Open = open
		}
	}
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("write the ownership record: %v", err)
	}
}

// TestRunOnceKeepsAnObjectWhoseUseEndIsUnconfirmed pins the fail-closed end on
// the TTL entry: a record whose use started and whose end was never confirmed
// proves no use end, so the collector cannot read the previous end as the last
// one and must keep the object. Once the end is confirmed and that end is
// outside the window, the next round reclaims it.
func TestRunOnceKeepsAnObjectWhoseUseEndIsUnconfirmed(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	setOwnerOpen(t, domain, true)
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept while the use end is unconfirmed", exists(repo), exists(store))
	}
	setOwnerOpen(t, domain, false)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce after the confirmation: %v", err)
	}
	if exists(repo) || exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both reclaimed once the confirmed end is outside the window", exists(repo), exists(store))
	}
}

// TestLRUKeepsAnObjectWhoseUseEndIsUnconfirmed pins the same state at the
// capacity entry: the object may be the victim, but an unconfirmed end is not
// silence and it stays.
func TestLRUKeepsAnObjectWhoseUseEndIsUnconfirmed(t *testing.T) {
	root, domain, repo, store := itemFourNode(t)
	sealNode(t, root)
	setOwnerOpen(t, domain, true)
	ageTree(t, root, 800*time.Hour)
	cfg := unquietConfig(root)
	cfg.CacheMaxBytes = 0
	if _, err := newUnsealedCollector(t, cfg).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(repo) || !exists(store) {
		t.Errorf("repo_exists=%v store_exists=%v, want both kept while the use end is unconfirmed", exists(repo), exists(store))
	}
}

// TestOrphanSweepKeepsAnObjectWhoseUseEndIsUnconfirmed pins the same state on
// the orphan path: a store entry whose use end was never confirmed is kept.
func TestOrphanSweepKeepsAnObjectWhoseUseEndIsUnconfirmed(t *testing.T) {
	root, domain, store := orphanNode(t, nil)
	setOwnerOpen(t, domain, true)
	ageTree(t, root, 800*time.Hour)
	if _, err := newUnsealedCollector(t, unquietConfig(root)).RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !exists(store) {
		t.Error("the sweep removed an object whose use end is unconfirmed")
	}
}
