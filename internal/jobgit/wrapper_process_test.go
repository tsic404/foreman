package jobgit

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/tsic404/foreman/internal/nodecache"
)

// buildWrapper builds the Job's git entry point, so these cases run the actual
// artifact a Pod executes rather than an in-process stub.
func buildWrapper(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "foreman-job-git")
	cmd := exec.Command("go", "build", "-o", out, "../../cmd/foreman-job-git")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build foreman-job-git: %v\n%s", err, body)
	}
	return out
}

func gitPath(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is required for the wrapper's process-level cases")
	}
	return path
}

// TestWrapperProcessClonesIntoTheNodeCache runs the built wrapper against the
// real git with the same environments a Pod sets: the clone target is inside
// the projected domain, so the object is created on the node and the domain
// writer mutex exists afterwards. Two concurrent cold-cache clones of one repo
// both succeed: the mutex serializes the publication and the loser syncs the
// published bare repo.
func TestWrapperProcessClonesIntoTheNodeCache(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	source := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command(gitBin, args...)
		cmd.Dir = source
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test")
		if body, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, body)
		}
	}
	runGit("init", "-q")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("x\n"), 0o644); err != nil {
		t.Fatalf("write the source file: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-qm", "init")
	domain := filepath.Join(t.TempDir(), "workspaces")
	if err := os.MkdirAll(domain, 0o755); err != nil {
		t.Fatalf("create the domain: %v", err)
	}
	outside := t.TempDir()
	env := []string{
		"MULTICA_WORKSPACES_ROOT=" + domain,
		"FOREMAN_JOB_GIT_REAL=" + gitBin,
		"FOREMAN_JOB_GIT_REMOTE=" + gitBin,
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + t.TempDir(),
	}
	for _, name := range []string{"one", "two"} {
		dest := filepath.Join(domain, ".repos", "ws", name+".git")
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cmd := exec.Command(bin, "clone", "--bare", source, dest)
				cmd.Dir, cmd.Env = outside, env
				if body, err := cmd.CombinedOutput(); err != nil {
					errs[i] = err
					t.Logf("clone %d: %v\n%s", i, err, body)
				}
			}()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				t.Fatalf("%s: a concurrent cold-cache clone failed: %v", name, err)
			}
		}
		if !validBareRepo(dest) {
			t.Errorf("%s: the bare repo is not on the node domain", name)
		}
		leftovers, _ := filepath.Glob(dest + ".tmp-*")
		if len(leftovers) != 0 {
			t.Errorf("%s: temporary clone trees left behind: %v", name, leftovers)
		}
	}
	if _, err := os.Stat(filepath.Join(domain, nodecache.WriteLockFile)); err != nil {
		t.Errorf("the wrapper did not take the domain writer mutex: %v", err)
	}
}

// TestWrapperProcessSendsBusinessGitToTheRemoteEntry runs the built wrapper for
// a call that names no node path. The remote entry records its own
// environment: it must be a different program and must not carry the node
// tree's GIT_EXEC_PATH or LD_LIBRARY_PATH.
func TestWrapperProcessSendsBusinessGitToTheRemoteEntry(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := filepath.Join(t.TempDir(), "workspaces")
	if err := os.MkdirAll(domain, 0o755); err != nil {
		t.Fatalf("create the domain: %v", err)
	}
	remoteDir := t.TempDir()
	marker := filepath.Join(remoteDir, "ran")
	stub := filepath.Join(remoteDir, "git-remote")
	script := "#!/bin/sh\nprintf 'GIT_EXEC_PATH=%s\\nLD_LIBRARY_PATH=%s\\n' \"${GIT_EXEC_PATH-}\" \"${LD_LIBRARY_PATH-}\" > " + marker + "\n"
	if err := os.WriteFile(stub, []byte(script), 0o755); err != nil {
		t.Fatalf("write the remote entry: %v", err)
	}
	remotetree := t.TempDir()
	cmd := exec.Command(bin, "status", "--short")
	cmd.Dir = remotetree
	cmd.Env = []string{
		"MULTICA_WORKSPACES_ROOT=" + domain,
		"FOREMAN_JOB_GIT_REAL=" + gitBin,
		"FOREMAN_JOB_GIT_REMOTE=" + stub,
		"FOREMAN_JOB_GIT_EXEC_PATH=/node/tree/libexec",
		"FOREMAN_JOB_GIT_LIBDIR=/node/tree/lib",
		"LD_LIBRARY_PATH=/node/tree/lib",
		"GIT_EXEC_PATH=/node/tree/libexec",
	}
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("business call: %v\n%s", err, body)
	}
	body, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("the business call did not run the remote entry: %v", err)
	}
	if strings.Contains(string(body), "/node/tree") {
		t.Errorf("the remote entry inherited the node tree's environment: %s", body)
	}
	if _, err := os.Stat(filepath.Join(domain, nodecache.WriteLockFile)); !os.IsNotExist(err) {
		t.Errorf("a business call created the domain writer mutex: %v", err)
	}
}

// TestWrapperProcessKeepsARemoteRepoBusinessCallRemoteFromANodeWorktree is the
// counterexample the previous revision missed: the call runs from a worktree
// inside the projected domain, but its repository target is an explicit remote
// one. The real wrapper binary must run the remote entry and must not touch the
// node cache writer mutex.
func TestWrapperProcessKeepsARemoteRepoBusinessCallRemoteFromANodeWorktree(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := filepath.Join(t.TempDir(), "workspaces")
	worktree := filepath.Join(domain, "ws", "task-1", "repo")
	if err := os.MkdirAll(worktree, 0o755); err != nil {
		t.Fatalf("create the node worktree: %v", err)
	}
	remoteRepo := filepath.Join(t.TempDir(), "remote.git")
	if body, err := exec.Command(gitBin, "init", "-q", "--bare", remoteRepo).CombinedOutput(); err != nil {
		t.Fatalf("init the remote repo: %v\n%s", err, body)
	}
	marker := filepath.Join(t.TempDir(), "ran")
	stub := filepath.Join(t.TempDir(), "git-remote")
	script := "#!/bin/sh\nprintf 'remote\\n' > " + marker + "\n"
	if err := os.WriteFile(stub, []byte(script), 0o755); err != nil {
		t.Fatalf("write the remote entry: %v", err)
	}
	cmd := exec.Command(bin, "-C", worktree, "--git-dir="+remoteRepo, "status", "--short")
	cmd.Dir = worktree
	cmd.Env = []string{
		"MULTICA_WORKSPACES_ROOT=" + domain,
		"FOREMAN_JOB_GIT_REAL=" + gitBin,
		"FOREMAN_JOB_GIT_REMOTE=" + stub,
		"FOREMAN_JOB_GIT_EXEC_PATH=/node/tree/libexec",
		"FOREMAN_JOB_GIT_LIBDIR=/node/tree/lib",
		"PATH=" + os.Getenv("PATH"),
	}
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("business call: %v\n%s", err, body)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("the explicit remote repository did not run the remote entry: %v", err)
	}
	if _, err := os.Stat(filepath.Join(domain, nodecache.WriteLockFile)); !os.IsNotExist(err) {
		t.Errorf("the business call took the node cache writer mutex: %v", err)
	}
}

// TestWrapperProcessRefreshesTheSnapshotAfterARealFetch pins the refresh at the
// real entry point: the binary runs git as a child, so it survives to update the
// recovery copy, and the copy follows deletions too. A ref created by the fetch
// is in the snapshot, and a ref the fetch deletes is gone from it.
func TestWrapperProcessKeepsOneObjectThroughFetchesAndRefTypeChanges(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := t.TempDir()
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	source := t.TempDir()
	env := append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test")
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command(gitBin, args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	wrapper := func(args ...string) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		cmd.Env = append(os.Environ(), "FOREMAN_JOB_GIT_REAL="+gitBin, "MULTICA_WORKSPACES_ROOT="+domain)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("wrapper %v: %v\n%s", args, err, out)
		}
	}
	run(source, "init", "-q", "--initial-branch=main")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("one\n"), 0o644); err != nil {
		t.Fatalf("write the source file: %v", err)
	}
	run(source, "add", "README.md")
	run(source, "commit", "-qm", "one")
	first := run(source, "rev-parse", "HEAD")
	run(source, "branch", "gone")
	wrapper("clone", "--bare", source, repo)
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	// The real fetch the daemon runs: an updated branch, a new branch and a
	// pruned one, all through the published name.
	run(source, "checkout", "-q", "-b", "feature")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("two\n"), 0o644); err != nil {
		t.Fatalf("update the source file: %v", err)
	}
	run(source, "commit", "-qam", "two")
	feature := run(source, "rev-parse", "HEAD")
	run(source, "checkout", "-q", "main")
	run(source, "branch", "-D", "gone")
	wrapper("-C", repo, "fetch", "--prune", source, "+refs/heads/*:refs/heads/*")
	if got := run(store, "rev-parse", "refs/heads/feature"); got != feature {
		t.Errorf("stored feature = %s, want the fetched %s", got, feature)
	}
	if out, err := exec.Command(gitBin, "--git-dir="+store, "rev-parse", "--verify", "refs/heads/gone").CombinedOutput(); err == nil {
		t.Errorf("the pruned branch survived: %s", out)
	}
	// A ref-type change, both directions: loose refs become one packed file,
	// then a new ref is written loose again. The published name must keep
	// resolving to the one object through both.
	wrapper("--git-dir="+repo, "pack-refs", "--all")
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "feature")); !os.IsNotExist(err) {
		t.Fatalf("pack-refs did not move the loose ref (stat: %v)", err)
	}
	if got := run(store, "rev-parse", "refs/heads/feature"); got != feature {
		t.Errorf("after pack-refs the stored feature = %s, want %s", got, feature)
	}
	run(source, "checkout", "-q", "-b", "loose")
	run(source, "commit", "-q", "--allow-empty", "-m", "loose")
	loose := run(source, "rev-parse", "HEAD")
	run(source, "checkout", "-q", "main")
	wrapper("--git-dir="+repo, "fetch", source, "+refs/heads/loose:refs/heads/loose")
	if got := run(store, "rev-parse", "refs/heads/loose"); got != loose {
		t.Errorf("the ref written after pack-refs = %s, want %s", got, loose)
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "loose")); err != nil {
		t.Errorf("a write through the published name did not land in the object: %v", err)
	}
	if got := run(store, "rev-parse", "refs/heads/main"); got != first {
		t.Errorf("stored main = %s, want the fetched %s", got, first)
	}
	// The daemon's cleanup, then the next cold-cache call: the same object is
	// linked back, with every ref above still in place.
	if err := os.RemoveAll(repo); err != nil {
		t.Fatalf("remove the published name: %v", err)
	}
	wrapper("clone", "--bare", source, repo)
	if got := run(store, "rev-parse", "refs/heads/feature"); got != feature {
		t.Errorf("after the relink the stored feature = %s, want %s", got, feature)
	}
	object, ok := testRouter(t, domain).objectFor(repo)
	if !ok || object != store {
		t.Errorf("the restored name resolves to (%q, %v), want %q", object, ok, store)
	}
}

// TestWrapperProcessKeepsAWorktreeUsableAfterThePublishedPathIsRemoved pins the
// abnormal path the upstream daemon owns: after a successful call it may remove
// the clone destination outside any lock this process can take. The worktree the
// wrapper created names the stored object, so it keeps working through that
// removal, and the next cold-cache call links the same object back.
func TestWrapperProcessKeepsAWorktreeUsableAfterThePublishedPathIsRemoved(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := t.TempDir()
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	source := t.TempDir()
	env := append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test")
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command(gitBin, args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run(source, "init", "-q", "--initial-branch=main")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("x\n"), 0o644); err != nil {
		t.Fatalf("write the source file: %v", err)
	}
	run(source, "add", "README.md")
	run(source, "commit", "-q", "-m", "one")
	base := run(source, "rev-parse", "HEAD")
	wrapper := func(args ...string) {
		t.Helper()
		cmd := exec.Command(bin, args...)
		cmd.Env = append(os.Environ(), "FOREMAN_JOB_GIT_REAL="+gitBin, "MULTICA_WORKSPACES_ROOT="+domain)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("wrapper %v: %v\n%s", args, err, out)
		}
	}
	wrapper("clone", "--bare", source, repo)
	worktree := filepath.Join(domain, "ws", "task-1", "workdir", "repo")
	if err := os.MkdirAll(filepath.Dir(worktree), 0o755); err != nil {
		t.Fatalf("create the task workdir: %v", err)
	}
	// The daemon's call: `<worktreePath> <baseRef>`.
	wrapper("--git-dir="+repo, "worktree", "add", worktree, base)
	store, _ := nodecache.StorePath(domain, repo)
	entry := filepath.Join(store, "worktrees")
	entries, err := os.ReadDir(entry)
	if err != nil || len(entries) != 1 {
		t.Fatalf("the worktree registration = %v (err=%v), want exactly one under the object", entries, err)
	}
	body, err := os.ReadFile(filepath.Join(worktree, ".git"))
	if err != nil {
		t.Fatalf("read the worktree's .git: %v", err)
	}
	if !strings.Contains(string(body), filepath.Join(store, "worktrees", entries[0].Name())) {
		t.Errorf("the worktree points at %q, want the stored object's registration", body)
	}
	// The upstream daemon's post-return cleanup, outside every lock we hold.
	if err := os.RemoveAll(repo); err != nil {
		t.Fatalf("remove the published path: %v", err)
	}
	status := exec.Command(gitBin, "-C", worktree, "status", "--porcelain")
	status.Env = env
	if out, err := status.CombinedOutput(); err != nil {
		t.Fatalf("the worktree is unusable after the published path was removed: %v\n%s", err, out)
	}
	log := exec.Command(gitBin, "-C", worktree, "log", "--oneline")
	log.Env = env
	if out, err := log.CombinedOutput(); err != nil {
		t.Fatalf("the worktree lost its history after the published path was removed: %v\n%s", err, out)
	}
	// A later cold-cache call links the same object back under the old name.
	wrapper("clone", "--bare", source, repo)
	if _, err := os.Stat(filepath.Join(repo, "objects")); err != nil {
		t.Errorf("the next cold-cache call did not relink the object: %v", err)
	}
	if err := exec.Command(gitBin, "-C", worktree, "status", "--porcelain").Run(); err != nil {
		t.Errorf("the worktree broke after the name was restored: %v", err)
	}
}

// TestWrapperProcessPublishesTheObjectOwnershipRecord pins the M-3 publisher at
// the real entry point: the wrapper writes the object's ownership record under
// the domain write mutex, with the domain record's generation and owner, so the
// collector has a record to compare before it may delete anything.
func TestWrapperProcessPublishesTheObjectOwnershipRecord(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := t.TempDir()
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	source := t.TempDir()
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command(gitBin, args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test",
			"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run(source, "init", "-q")
	if err := os.WriteFile(filepath.Join(source, "README.md"), []byte("x\n"), 0o644); err != nil {
		t.Fatalf("write the source file: %v", err)
	}
	run(source, "add", "README.md")
	run(source, "commit", "-q", "-m", "one")
	run(source, "clone", "-q", "--bare", source, repo)
	// The init container's domain record, which the publisher reads.
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1","job_identity":"multica-omp"}`
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte(record), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
	cmd := exec.Command(bin, "--git-dir="+repo, "fetch", "--prune")
	cmd.Env = append(os.Environ(), "FOREMAN_JOB_GIT_REAL="+gitBin, "MULTICA_WORKSPACES_ROOT="+domain, "HOSTNAME=pod-a", "FOREMAN_POD_UID=uid-a")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wrapper: %v\n%s", err, out)
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("the wrapper published no ownership record: %v", err)
	}
	info, err := os.Lstat(repo)
	if err != nil {
		t.Fatalf("stat the repo: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("the repo has no device/inode")
	}
	owner, found := owners.Find("bare", ".repos/ws/repo.git", syscallInstance(stat))
	if !found {
		t.Fatalf("owners = %+v, want one record for the object's instance", owners.Objects)
	}
	if owner.Generation != "gen-1" || owner.Owner != "task-1-1" {
		t.Errorf("owner = %+v, want the domain record's generation and owner", owner)
	}
	if owner.Witness != "pod-a/uid-a" {
		t.Errorf("witness = %q, want the pod's projection witness", owner.Witness)
	}
	if owner.UseRevision == 0 {
		t.Errorf("use revision = %d, want it advanced on publication", owner.UseRevision)
	}
}

// syscallInstance formats a stat's device and inode the way the ownership record
// keys an object instance.
func syscallInstance(stat *syscall.Stat_t) string {
	return fmt.Sprintf("%d:%d", stat.Dev, stat.Ino)
}
