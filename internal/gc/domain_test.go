package gc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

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
		OwnerAttempt:          "task-1-1",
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
		deleted, _, _, err := collector.reclaimToLimit(context.Background(), root, []cacheEntry{entry}, 0, "test")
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
		deleted, _, _, err := collector.reclaimToLimit(context.Background(), root, []cacheEntry{entry}, 0, "test")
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
		WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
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
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
			})
		},
		"record of another partition": func(t *testing.T, root, domain string) {
			writeDomainRecord(t, domain, nodecache.Record{
				Schema: nodecache.RecordSchema, EnvironmentID: "env-2", ServerID: "src-1",
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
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
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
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
				WorkspaceID: "ws-1", EnvironmentGeneration: "gen-1", OwnerAttempt: "task-1-1",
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
	scan, _, _, err := c.expireRepos(context.Background(), root, domain, filepath.Join(domain, reposDir), domain)
	if err != nil {
		return scan, 0, 0, err
	}
	deleted, freed, _, lruErr := c.enforceCacheLimit(context.Background(), root, scan.entries)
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

// TestRunOnceSweepsCopiesWhenNoReposRemain pins the leftover path: with no
// .repos directory at all, the TTL pass still finds the store and removes the
// entries no repository owns.
func TestRunOnceSweepsCopiesWhenNoReposRemain(t *testing.T) {
	root := t.TempDir()
	domain := domainRoot(t, root)
	orphan := filepath.Join(domain, nodecache.StoreDir, "0000000000000000000000000000000000000000000000000000000000000000")
	makeTree(t, root, map[string]string{relTo(t, root, filepath.Join(orphan, "HEAD")): "ref: refs/heads/main\n"})
	ageTree(t, root, 400*24*time.Hour)
	st, err := newTestCollector(t, testConfig(root)).RunOnce(context.Background())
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
