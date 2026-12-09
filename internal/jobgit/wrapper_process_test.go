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
func TestWrapperProcessRefreshesTheSnapshotAfterARealFetch(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := t.TempDir()
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if out, err := exec.Command(gitBin, "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	// Two refs exist before the wrapper runs; the "fetch" deletes one and adds
	// another, which is what a real fetch does to a stale ref.
	writeRef := func(name, sha string) {
		t.Helper()
		path := filepath.Join(repo, "refs", "heads", name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create ref dir: %v", err)
		}
		if err := os.WriteFile(path, []byte(sha+"\n"), 0o644); err != nil {
			t.Fatalf("write ref: %v", err)
		}
	}
	writeRef("keep", "1111111111111111111111111111111111111111")
	writeRef("gone", "2222222222222222222222222222222222222222")
	router := testRouter(t, domain)
	if err := router.snapshotPublished(repo); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	script := filepath.Join(t.TempDir(), "fetch.sh")
	body := "#!/bin/sh\nset -e\nrm -f '" + filepath.Join(repo, "refs/heads/gone") + "'\n" +
		"printf '3333333333333333333333333333333333333333\\n' > '" + filepath.Join(repo, "refs/heads/added") + "'\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatalf("write the fetch stand-in: %v", err)
	}
	cmd := exec.Command(bin, "--git-dir="+repo, "fetch", "--prune")
	cmd.Env = append(os.Environ(),
		"FOREMAN_JOB_GIT_REAL="+script,
		"MULTICA_WORKSPACES_ROOT="+domain,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wrapper: %v\n%s", err, out)
	}
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatalf("no snapshot entry for the repo")
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "added")); err != nil {
		t.Errorf("the snapshot missed the ref the fetch created: %v", err)
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "gone")); !os.IsNotExist(err) {
		t.Errorf("the snapshot still holds the ref the fetch deleted (stat: %v): a restore would resurrect it", err)
	}
}

// TestWrapperProcessKeepsAWorktreeUsableAfterThePublishedPathIsRemoved pins the
// abnormal path the upstream daemon owns: after a successful call it may remove
// the clone destination outside any lock this process can take. The worktree the
// wrapper created is linked to the domain's durable copy, so it keeps working
// through that removal instead of being stranded.
func TestWrapperProcessKeepsAWorktreeUsableAfterThePublishedPathIsRemoved(t *testing.T) {
	bin := buildWrapper(t)
	gitBin := gitPath(t)
	domain := t.TempDir()
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	source := t.TempDir()
	env := append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test")
	run := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command(gitBin, args...)
		cmd.Dir = dir
		cmd.Env = env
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
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	run(source, "clone", "-q", "--bare", source, repo)
	worktree := filepath.Join(domain, "workdir", "repo")
	cmd := exec.Command(bin, "--git-dir="+repo, "worktree", "add", worktree)
	cmd.Env = append(os.Environ(), "FOREMAN_JOB_GIT_REAL="+gitBin, "MULTICA_WORKSPACES_ROOT="+domain)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wrapper worktree add: %v\n%s", err, out)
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
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1"}`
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
