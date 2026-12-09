package jobgit

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/nodecache"
)

func testRouter(t *testing.T, domain string) Router {
	t.Helper()
	return Router{
		DomainRoot: domain,
		RealGit:    "/runtime/git/bin/git.real",
		RemoteGit:  "/usr/bin/git",
		ExecPath:   "/runtime/git/libexec/git-core",
		LibDir:     "/runtime/git/lib",
		Cwd:        func() (string, error) { return "/remote/tree", nil },
		Exec:       func(path string, argv, env []string) error { return nil },
		RunChild:   func(path string, argv, env []string) error { return nil },
	}
}

// TestRunRoutesANodeCacheCallThroughTheWriterLock pins the first half of
// V2-C31's routing rule: a call that addresses a path inside the projected
// domain is the daemon maintaining the node cache. It runs the node-side git
// while holding the domain's writer mutex, so a second Pod cannot write the
// same bare repo at the same time.
func TestRunRoutesANodeCacheCallThroughTheWriterLock(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	var ranPath string
	router.Exec = func(path string, argv, env []string) error {
		ranPath = path
		lock := filepath.Join(domain, nodecache.WriteLockFile)
		fd, err := syscall.Open(lock, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC, 0o600)
		if err != nil {
			t.Fatalf("open the writer lock: %v", err)
		}
		defer func() { _ = syscall.Close(fd) }()
		if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			_ = syscall.Flock(fd, syscall.LOCK_UN)
			t.Error("git ran without the domain writer mutex: a second Pod could write the same bare repo")
		}
		return nil
	}
	bare := filepath.Join(domain, ".repos", "ws", "repo.git")
	router.RunChild = router.Exec
	if err := router.Run([]string{"--git-dir=" + bare, "fetch", "--prune"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ranPath != "/runtime/git/bin/git.real" {
		t.Errorf("ran %q, want the node-side git", ranPath)
	}
	fd, err := syscall.Open(filepath.Join(domain, nodecache.WriteLockFile), syscall.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the writer lock: %v", err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Errorf("the writer mutex stayed held after git exited: %v", err)
	}
}

// TestRunSendsABusinessCallToTheCarrierGit pins the other half: a call that
// names no node cache path belongs to the selected remote tree, so it runs the
// carrier image's git — whose path the carrier routes remotely — and it must
// not inherit the node tree's git library paths.
func TestRunSendsABusinessCallToTheCarrierGit(t *testing.T) {
	domain := t.TempDir()
	t.Setenv("GIT_EXEC_PATH", "/runtime/git/libexec/git-core")
	t.Setenv("LD_LIBRARY_PATH", "/runtime/git/lib")
	router := testRouter(t, domain)
	var ranPath string
	var ranEnv []string
	router.Exec = func(path string, argv, env []string) error {
		ranPath, ranEnv = path, env
		return nil
	}
	if err := router.Run([]string{"status", "--short"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ranPath != "/usr/bin/git" {
		t.Errorf("ran %q, want the carrier git routed to the remote tree", ranPath)
	}
	for _, entry := range ranEnv {
		if strings.HasPrefix(entry, "GIT_EXEC_PATH=") || strings.HasPrefix(entry, "LD_LIBRARY_PATH=") {
			t.Errorf("the remote git inherited the node tree's %q", entry)
		}
	}
	if _, err := os.Stat(filepath.Join(domain, nodecache.WriteLockFile)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a business call created the node cache writer lock: %v", err)
	}
}

// TestRunTreatsAnotherTreesPathAsRemote pins the boundary's other side: a call
// that addresses an absolute path outside the domain stays remote even when it
// runs from a shell inside the Pod.
func TestRunTreatsAnotherTreesPathAsRemote(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	var ranPath string
	router.Exec = func(path string, argv, env []string) error {
		ranPath = path
		return nil
	}
	if err := router.Run([]string{"-C", "/remote/tree", "status"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ranPath != "/usr/bin/git" {
		t.Errorf("ran %q, want the carrier git for a path outside the domain", ranPath)
	}
}

// TestRunSerializesTwoNodeCacheCallsInOneDomain pins the cross-Pod write
// mutex with a bounded wait: the second writer must not reach git while the
// first holds the domain, and must proceed once it releases.
func TestRunSerializesTwoNodeCacheCallsInOneDomain(t *testing.T) {
	domain := t.TempDir()
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondEntered := make(chan struct{})

	router := testRouter(t, domain)
	router.Exec = func(path string, argv, env []string) error {
		switch {
		case contains(argv, "first"):
			close(firstEntered)
			<-releaseFirst
		case contains(argv, "second"):
			close(secondEntered)
		}
		return nil
	}
	router.RunChild = router.Exec
	bare := filepath.Join(domain, ".repos", "ws", "repo.git")
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := router.Run([]string{"--git-dir=" + bare, "first"}); err != nil {
			t.Errorf("first Run: %v", err)
		}
	}()
	<-firstEntered
	go func() {
		defer wg.Done()
		if err := router.Run([]string{"--git-dir=" + bare, "second"}); err != nil {
			t.Errorf("second Run: %v", err)
		}
	}()
	select {
	case <-secondEntered:
		t.Fatal("the second writer entered git while the first still held the domain mutex")
	case <-time.After(200 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-secondEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("the second writer never entered git after the first released the mutex")
	}
	wg.Wait()
}

// TestRunClonesAColdRepoOnceAndFetchesTheSecondTime pins the cold-cache race
// the daemon's own decision cannot serialize: two Pods both find the bare repo
// missing. The first publishes it atomically; the second, inside the same
// mutex, finds the published repo and syncs it instead of cloning over it.
func TestRunClonesAColdRepoOnceAndFetchesTheSecondTime(t *testing.T) {
	domain := t.TempDir()
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	router := testRouter(t, domain)
	var wg sync.WaitGroup
	var mu sync.Mutex
	clones, fetches := 0, 0
	router.RunChild = func(path string, argv, env []string) error {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case contains(argv, "clone"):
			clones++
			target := argv[len(argv)-1]
			// A clone only ever creates its own temporary tree.
			if err := os.MkdirAll(filepath.Join(target, "objects"), 0o755); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(target, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644)
		case contains(argv, "fetch"):
			fetches++
		}
		return nil
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := router.Run([]string{"clone", "--bare", "https://example.test/repo", dest}); err != nil {
				t.Errorf("clone Run: %v", err)
			}
		}()
	}
	wg.Wait()
	if clones != 1 {
		t.Errorf("clones = %d, want exactly one publication for a cold cache", clones)
	}
	if fetches != 1 {
		t.Errorf("fetches = %d, want the second Pod to sync the published repo", fetches)
	}
	if !validBareRepo(dest) {
		t.Error("the published bare repo is not there")
	}
	leftovers, err := filepath.Glob(dest + ".tmp-*")
	if err != nil {
		t.Fatalf("glob temporaries: %v", err)
	}
	if len(leftovers) != 0 {
		t.Errorf("temporary clone trees left behind: %v", leftovers)
	}
}

// TestRunCloneFailureRemovesOnlyItsOwnTree pins the failure path: a clone that
// fails while another attempt already produced something at the destination
// removes its own temporary tree and leaves the destination alone.
func TestRunCloneFailureRemovesOnlyItsOwnTree(t *testing.T) {
	domain := t.TempDir()
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	// A half-written destination from another attempt must survive our failure.
	if err := os.MkdirAll(filepath.Join(dest, "objects"), 0o755); err != nil {
		t.Fatalf("create the destination: %v", err)
	}
	router := testRouter(t, domain)
	router.RunChild = func(path string, argv, env []string) error {
		target := argv[len(argv)-1]
		if err := os.MkdirAll(filepath.Join(target, "objects"), 0o755); err != nil {
			return err
		}
		return errors.New("clone failed")
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo", dest}); err == nil {
		t.Fatal("the failing clone reported success")
	}
	if _, err := os.Stat(filepath.Join(dest, "objects")); err != nil {
		t.Errorf("the failed clone removed another attempt's destination: %v", err)
	}
	leftovers, err := filepath.Glob(dest + ".tmp-*")
	if err != nil {
		t.Fatalf("glob temporaries: %v", err)
	}
	if len(leftovers) != 0 {
		t.Errorf("the failed clone left its temporary tree behind: %v", leftovers)
	}
}

// TestRunWithoutAProjectionKeepsThePlainGit pins the pre-upgrade layout: no
// projected domain means no routing decision and no node git environment.
func TestRunWithoutAProjectionKeepsThePlainGit(t *testing.T) {
	router := Router{RealGit: "/usr/bin/git", RemoteGit: "/usr/bin/git"}
	var ranPath string
	router.Exec = func(path string, argv, env []string) error {
		ranPath = path
		return nil
	}
	if err := router.Run([]string{"version"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if ranPath != "/usr/bin/git" {
		t.Errorf("ran %q, want the deployment's git", ranPath)
	}
}

// TestFromEnvReadsTheRenderedNames pins the variable names the render and the
// wrapper share.
func TestFromEnvReadsTheRenderedNames(t *testing.T) {
	values := map[string]string{
		EnvDomainRoot: "/run/foreman/workspaces",
		EnvRealGit:    "/run/foreman/runtime/git/bin/git.real",
		EnvRemoteGit:  "/usr/bin/git",
		EnvExecPath:   "/run/foreman/runtime/git/libexec/git-core",
		EnvLibDir:     "/run/foreman/runtime/git/lib",
	}
	router := FromEnv(func(key string) string { return values[key] })
	if router.DomainRoot != values[EnvDomainRoot] || router.RealGit != values[EnvRealGit] ||
		router.RemoteGit != values[EnvRemoteGit] || router.ExecPath != values[EnvExecPath] ||
		router.LibDir != values[EnvLibDir] {
		t.Fatalf("FromEnv = %+v, want the rendered values", router)
	}
}

func contains(argv []string, want string) bool {
	for _, arg := range argv {
		if arg == want {
			return true
		}
	}
	return false
}

// TestRunDecidesByTheRepositoryTarget__NotByAnOperandOrTheCwd pins the rule
// against the two ways a path can appear: an ordinary operand under the node
// cache does not make a business call local, and a call from a node worktree
// that names a remote repository with --git-dir stays remote.
func TestRunDecidesByTheRepositoryTarget__NotByAnOperandOrTheCwd(t *testing.T) {
	domain := t.TempDir()
	worktree := filepath.Join(domain, "ws", "task-1", "repo")
	if err := os.MkdirAll(worktree, 0o755); err != nil {
		t.Fatalf("create the worktree: %v", err)
	}
	cases := map[string]struct {
		cwd     string
		args    []string
		wantRun string
	}{
		"business git from a node worktree to a remote repository": {
			cwd:     worktree,
			args:    []string{"-C", worktree, "--git-dir=/remote/tree/.git", "status"},
			wantRun: "/usr/bin/git",
		},
		"node cache target from a remote cwd": {
			cwd:     "/remote/tree",
			args:    []string{"--git-dir=" + filepath.Join(domain, ".repos", "ws", "repo.git"), "fetch"},
			wantRun: "/runtime/git/bin/git.real",
		},
		"operand under the node cache does not make it local": {
			cwd:     "/remote/tree",
			args:    []string{"add", filepath.Join(domain, "ws", "file.txt")},
			wantRun: "/usr/bin/git",
		},
		"worktree target under the node cache is local": {
			cwd:     "/remote/tree",
			args:    []string{"-C", worktree, "worktree", "add", "/tmp/wt2"},
			wantRun: "/runtime/git/bin/git.real",
		},
	}
	for name, test := range cases {
		router := testRouter(t, domain)
		router.Cwd = func() (string, error) { return test.cwd, nil }
		var ranPath string
		router.Exec = func(path string, argv, env []string) error {
			ranPath = path
			return nil
		}
		router.RunChild = router.Exec
		if err := router.Run(test.args); err != nil {
			t.Fatalf("%s: Run: %v", name, err)
		}
		if ranPath != test.wantRun {
			t.Errorf("%s: ran %q, want %q", name, ranPath, test.wantRun)
		}
	}
}

// TestRunSwallowsTheCompensationFetchFailure pins the contract with the
// upstream caller: once another Pod published the repository, this call's fetch
// is our own compensation. Its failure must not look like the clone's, because
// the daemon removes the destination when its clone fails.
func TestRunSwallowsTheCompensationFetchFailure(t *testing.T) {
	domain := t.TempDir()
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Join(dest, "objects"), 0o755); err != nil {
		t.Fatalf("create the published repo: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dest, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	router := testRouter(t, domain)
	router.RunChild = func(path string, argv, env []string) error {
		return errors.New("fetch failed")
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo", dest}); err != nil {
		t.Fatalf("Run reported the compensation failure to the clone caller: %v", err)
	}
	if !validBareRepo(dest) {
		t.Error("the published repository is gone")
	}
}

// TestRunRestoresAPublishedRepoAfterAnUnlockedRemoval pins the hardlink
// snapshot: the upstream daemon removes the clone destination on its own error
// paths outside any lock we hold. The published object survives in the domain's
// snapshot and the next cold-cache call restores it instead of cloning again.
func TestRunRestoresAPublishedRepoAfterAnUnlockedRemoval(t *testing.T) {
	domain := t.TempDir()
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	router := testRouter(t, domain)
	clones := 0
	router.RunChild = func(path string, argv, env []string) error {
		if contains(argv, "clone") {
			clones++
			target := argv[len(argv)-1]
			if err := os.MkdirAll(filepath.Join(target, "objects"), 0o755); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(target, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644)
		}
		return nil
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo", dest}); err != nil {
		t.Fatalf("first clone: %v", err)
	}
	if clones != 1 || !validBareRepo(dest) {
		t.Fatalf("fixture did not publish: clones=%d valid=%v", clones, validBareRepo(dest))
	}
	// The upstream daemon's unlocked RemoveAll on a later attempt's failure.
	if err := os.RemoveAll(dest); err != nil {
		t.Fatalf("remove the destination: %v", err)
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo", dest}); err != nil {
		t.Fatalf("restore clone: %v", err)
	}
	if clones != 1 {
		t.Errorf("clones = %d, want the published object restored without a new clone", clones)
	}
	if !validBareRepo(dest) {
		t.Error("the published repository was not restored")
	}
}

// TestRepositoryTargetConsumesAConfigValueAndNamesTheClone pins the two shapes
// the daemon actually produces: an extra-CA clone carries `-c <key>=<value>`
// before the subcommand, and an operand that happens to be called clone is not
// the subcommand. Reading the value as the subcommand would send a real clone
// of a node cache path to the remote tree.
func TestRepositoryTargetConsumesAConfigValueAndNamesTheClone(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	remote := t.TempDir() // a directory outside the node cache
	router.Cwd = func() (string, error) { return remote, nil }
	bare := filepath.Join(domain, ".repos", "ws", "repo.git")
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "clone with an ssl CA override",
			args: []string{"-c", "http.sslCAInfo=/etc/foreman/ca.pem", "clone", "--bare", "https://gitea.example/repo.git", bare},
			want: bare,
		},
		{
			name: "config value is not a subcommand",
			args: []string{"-c", "http.sslCAInfo=/etc/foreman/ca.pem", "status"},
			want: remote,
		},
		{
			name: "an operand named clone is not the subcommand",
			args: []string{"log", "--grep", "clone"},
			want: remote,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := router.repositoryTarget(tc.args)
			if !ok || got != tc.want {
				t.Errorf("repositoryTarget(%v) = (%q, %v), want %q", tc.args, got, ok, tc.want)
			}
		})
	}
	if isClone([]string{"log", "--grep", "clone"}) {
		t.Error("isClone read an operand as the subcommand: a business log would be treated as a clone")
	}
	if !isClone([]string{"-c", "http.sslCAInfo=/ca.pem", "clone", "--bare", "https://x/y.git", bare}) {
		t.Error("isClone missed a clone preceded by a config option")
	}
}

// TestSnapshotTracksWorktreesAndRefsAddedAfterPublication pins the recovery
// copy's freshness: a snapshot taken once at publication would restore a repo
// without the refs and worktree registrations later attempts created. The sync
// runs after every successful local call, so restore keeps them.
func TestSnapshotTracksWorktreesAndRefsAddedAfterPublication(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build a bare repo")
	}
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if out, err := exec.Command("git", "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	if err := router.snapshotPublished(repo); err != nil {
		t.Fatalf("snapshotPublished: %v", err)
	}
	// A later attempt: the daemon runs a fetch through this entry point, which
	// writes a loose ref and registers a worktree. The snapshot must follow it.
	router.RunChild = func(string, []string, []string) error {
		refs := filepath.Join(repo, "refs", "heads")
		if err := os.MkdirAll(refs, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(refs, "feature"), []byte("0123456789012345678901234567890123456789\n"), 0o644); err != nil {
			return err
		}
		worktree := filepath.Join(repo, "worktrees", "repo")
		if err := os.MkdirAll(worktree, 0o755); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(worktree, "gitdir"), []byte("/run/foreman/workdir/repo/.git\n"), 0o644)
	}
	if err := router.Run([]string{"--git-dir=" + repo, "fetch", "--prune"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if err := os.RemoveAll(repo); err != nil {
		t.Fatalf("remove the published repo: %v", err)
	}
	if !router.restorePublished(repo) {
		t.Fatal("the published repo was not restored from its snapshot")
	}
	body, err := os.ReadFile(filepath.Join(repo, "worktrees", "repo", "gitdir"))
	if err != nil {
		t.Fatalf("the restored repo lost the worktree registration: %v", err)
	}
	if !strings.Contains(string(body), "/run/foreman/workdir/repo/.git") {
		t.Errorf("the restored registration = %q, want the one the later attempt wrote", body)
	}
	if _, err := os.Stat(filepath.Join(repo, "refs", "heads", "feature")); err != nil {
		t.Errorf("the restored repo lost the ref a later fetch created: %v", err)
	}
}

// TestSyncSnapshotHandlesARefThatChangesType pins the shape a fetch produces
// when a branch becomes a directory of branches: the copy must drop the old
// loose file before creating the directory, and the reverse too. A copy-first
// pass fails here and leaves a copy a restore would accept.
func TestSyncSnapshotHandlesARefThatChangesType(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	makeBare := func(files map[string]string) {
		if err := os.MkdirAll(repo, 0o755); err != nil {
			t.Fatalf("create the repo: %v", err)
		}
		for name, body := range files {
			path := filepath.Join(repo, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
			if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}
	}
	makeBare(map[string]string{"HEAD": "ref: refs/heads/main\n", "refs/heads/x": "1111111111111111111111111111111111111111\n"})
	if err := router.snapshotPublished(repo); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	// x becomes a directory holding x/y, which is what a fetch of that branch
	// layout produces.
	if err := os.Remove(filepath.Join(repo, "refs/heads/x")); err != nil {
		t.Fatalf("drop the loose ref: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "refs/heads/x"), 0o755); err != nil {
		t.Fatalf("create the ref directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repo, "refs/heads/x/y"), []byte("2222222222222222222222222222222222222222\n"), 0o644); err != nil {
		t.Fatalf("write the nested ref: %v", err)
	}
	if err := router.snapshotPublished(repo); err != nil {
		t.Fatalf("snapshot after the type change: %v", err)
	}
	store, _ := nodecache.StorePath(domain, repo)
	info, err := os.Lstat(filepath.Join(store, "refs/heads/x"))
	if err != nil || !info.IsDir() {
		t.Fatalf("the copy still holds a file where the repo has a directory (stat=%v)", err)
	}
	if _, err := os.Stat(filepath.Join(store, "refs/heads/x/y")); err != nil {
		t.Errorf("the copy missed the nested ref: %v", err)
	}
}

// TestCompensatingFetchRefreshesTheCopy pins the second writer path: a clone
// that finds a published repo syncs it, and the copy must follow that fetch.
func TestCompensatingFetchRefreshesTheCopy(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Join(repo, "refs", "heads"), 0o755); err != nil {
		t.Fatalf("create the repo: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repo, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := router.snapshotPublished(repo); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	router.RunChild = func(_ string, argv, _ []string) error {
		ref := filepath.Join(repo, "refs", "heads", "compensated")
		if err := os.MkdirAll(filepath.Dir(ref), 0o755); err != nil {
			return err
		}
		return os.WriteFile(ref, []byte("3333333333333333333333333333333333333333\n"), 0o644)
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo.git", repo}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	store, _ := nodecache.StorePath(domain, repo)
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "compensated")); err != nil {
		t.Errorf("the copy missed the ref the compensating fetch wrote: %v", err)
	}
}
