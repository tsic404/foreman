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

// TestPublishedNameLinksTheStoredObject pins the one-object layout: the name the
// daemon addresses is a symbolic link to the store entry, a write through either
// name reaches the same refs, and removing the name (what the upstream daemon's
// error cleanup does) leaves the object and its registrations intact.
func TestPublishedNameLinksTheStoredObject(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build a bare repo")
	}
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	incoming := filepath.Join(domain, "incoming.git")
	if out, err := exec.Command("git", "init", "-q", "--bare", incoming, "--initial-branch=main").CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	if err := router.publish(repo, incoming); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if !validBareRepo(store) {
		t.Fatal("the object is not in the store")
	}
	info, err := os.Lstat(repo)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("the published path is not a symbolic link (stat=%v, err=%v)", info, err)
	}
	object, ok := router.objectFor(repo)
	if !ok || object != store {
		t.Fatalf("objectFor(%q) = (%q, %v), want the stored object %q", repo, object, ok, store)
	}
	// A write through the published name reaches the stored object.
	if err := os.MkdirAll(filepath.Join(repo, "refs", "heads"), 0o755); err != nil {
		t.Fatalf("write through the link: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repo, "refs", "heads", "feature"), []byte(strings.Repeat("1", 40)+"\n"), 0o644); err != nil {
		t.Fatalf("write the ref through the link: %v", err)
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "feature")); err != nil {
		t.Errorf("a write through the published name did not reach the object: %v", err)
	}
	// The upstream daemon's post-return cleanup.
	if err := os.RemoveAll(repo); err != nil {
		t.Fatalf("remove the published name: %v", err)
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "feature")); err != nil {
		t.Errorf("removing the published name destroyed the object: %v", err)
	}
	if !router.restorePublished(repo) {
		t.Fatal("restorePublished did not recreate the published name")
	}
	object, ok = router.objectFor(repo)
	if !ok || object != store {
		t.Errorf("the restored name resolves to (%q, %v), want the same object %q", object, ok, store)
	}
}

// TestCompensatingFetchKeepsTheOneObject pins the second writer path: a clone
// that finds a published object syncs it, and the write lands in the object the
// worktrees and the collector read. There is no second copy to fall behind.
func TestCompensatingFetchKeepsTheOneObject(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(repo, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}
	router.RunChild = func(_ string, argv, _ []string) error {
		if !contains(argv, "fetch") {
			return errors.New("the published repo was cloned again")
		}
		ref := filepath.Join(store, "refs", "heads", "compensated")
		if err := os.MkdirAll(filepath.Dir(ref), 0o755); err != nil {
			return err
		}
		return os.WriteFile(ref, []byte(strings.Repeat("3", 40)+"\n"), 0o644)
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo.git", repo}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, err := os.Stat(filepath.Join(store, "refs", "heads", "compensated")); err != nil {
		t.Errorf("the compensating fetch's ref is not in the shared object: %v", err)
	}
}

// TestCompensatingFetchFailureRecordsTheUseEnd pins the same failure evidence
// on the clone entry: a cold-cache clone that finds the published object syncs
// it, and when that fetch fails the object was still used. The failure is not
// reported as the clone's (the daemon deletes the destination on its own error
// path), but the use end it left behind keeps the collector from reading the
// previous use as the last one.
func TestCompensatingFetchFailureRecordsTheUseEnd(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1","job_identity":"multica-omp"}`
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte(record), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(repo, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}
	if err := router.Run([]string{"--git-dir=" + repo, "rev-parse", "HEAD"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	published, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the published record: %v", err)
	}
	published.Objects[0].LastUsed = time.Now().Add(-1000 * time.Hour).Unix()
	published.Objects[0].UseRevision = 3
	if err := nodecache.WriteOwners(domain, published); err != nil {
		t.Fatalf("age the published record: %v", err)
	}
	router.RunChild = func(_ string, argv, _ []string) error {
		if !contains(argv, "fetch") {
			return errors.New("the published repo was cloned again")
		}
		return errors.New("fetch failed")
	}
	if err := router.Run([]string{"clone", "--bare", "https://example.test/repo.git", repo}); err != nil {
		t.Fatalf("Run reported the compensation failure to the clone caller: %v", err)
	}
	if !validBareRepo(store) {
		t.Fatal("the shared object is gone")
	}
	after, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	if len(after.Objects) != 1 {
		t.Fatalf("owners = %+v, want the one record the failure advanced", after.Objects)
	}
	got := after.Objects[0]
	if got.UseRevision != 5 || got.LastUsed <= published.Objects[0].LastUsed {
		t.Errorf("record = %+v, want the failed fetch's use end and revision 5", got)
	}
	if got.Open {
		t.Error("the record is still marked open after the failed fetch's end was recorded")
	}
	if got.Instance != published.Objects[0].Instance || got.Generation != "gen-1" || got.Owner != "task-1-1" || got.Identity != "multica-omp" {
		t.Errorf("record = %+v, want the publisher's instance, generation, owner and Job identity", got)
	}
}

// TestWorktreeAddNamesTheFirstPositionalAsTheWorktree pins the daemon's call
// shape: `worktree add <worktreePath> <baseRef>`. The last argument is the base
// ref, so reading it as the path would leave the created worktree unretargeted.
func TestWorktreeAddNamesTheFirstPositionalAsTheWorktree(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"the daemon's shape", []string{"worktree", "add", "/cache/ws/t/workdir/repo", "0123456789abcdef"}, "/cache/ws/t/workdir/repo"},
		{"a branch option before the path", []string{"worktree", "add", "-b", "topic", "/cache/ws/t/workdir/repo", "main"}, "/cache/ws/t/workdir/repo"},
		{"after -C", []string{"-C", "/cache/.repos/ws/repo.git", "worktree", "add", "/cache/ws/t/workdir/repo", "main"}, "/cache/ws/t/workdir/repo"},
		{"not a worktree add", []string{"worktree", "list"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := worktreeAddPath(tc.args, "/"); got != tc.want {
				t.Errorf("worktreeAddPath(%v) = %q, want %q", tc.args, got, tc.want)
			}
		})
	}
}

// TestWorktreeAddRewritesTheRegistrationToTheStoredObject pins the retarget at
// the wrapper's own entry: a git that leaves the worktree's .git naming the
// published path must be rewritten to the stored object, so removing that path
// (the upstream daemon's cleanup) cannot strand the checkout.
func TestWorktreeAddRewritesTheRegistrationToTheStoredObject(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, dest)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(dest, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}
	worktree := filepath.Join(domain, "ws-ab12", "t2-ef56", "workdir", "repo.git")
	router.RunChild = func(_ string, argv, _ []string) error {
		entry := filepath.Join(dest, "worktrees", "wt-1")
		if err := os.MkdirAll(entry, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(entry, "commondir"), []byte("../..\n"), 0o644); err != nil {
			return err
		}
		if err := os.MkdirAll(worktree, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(worktree, ".git"), []byte("gitdir: "+dest+"/worktrees/wt-1\n"), 0o644); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(entry, "gitdir"), []byte(worktree+"/.git\n"), 0o644)
	}
	if err := router.Run([]string{"--git-dir=" + dest, "worktree", "add", worktree, "main"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(worktree, ".git"))
	if err != nil {
		t.Fatalf("read the worktree's .git: %v", err)
	}
	want := "gitdir: " + filepath.Join(store, "worktrees", "wt-1")
	if strings.TrimSpace(string(body)) != want {
		t.Errorf("the worktree points at %q, want the stored object %q", strings.TrimSpace(string(body)), want)
	}
	back, err := os.ReadFile(filepath.Join(store, "worktrees", "wt-1", "gitdir"))
	if err != nil {
		t.Fatalf("read the registration's gitdir: %v", err)
	}
	if strings.TrimSpace(string(back)) != filepath.Join(worktree, ".git") {
		t.Errorf("the registration points at %q, want the worktree's .git", strings.TrimSpace(string(back)))
	}
}

// TestWorktreeOwnershipTracksCreationAndRemoval pins the worktree lifecycle the
// collector consults: a created worktree gets its own record, owned by the
// attempt and carrying the Job identity, and a removed checkout's record is
// withdrawn on the next write, so a stale record cannot make a dead worktree
// look like a reference.
func TestWorktreeOwnershipTracksCreationAndRemoval(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1","job_identity":"multica-omp"}`
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte(record), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, dest)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(dest, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}
	worktree := filepath.Join(domain, "ws-ab12", "t2-ef56", "workdir", "repo.git")
	router.RunChild = func(_ string, argv, _ []string) error {
		if !contains(argv, "worktree") {
			return nil
		}
		entry := filepath.Join(dest, "worktrees", "wt-1")
		if err := os.MkdirAll(entry, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(entry, "commondir"), []byte("../..\n"), 0o644); err != nil {
			return err
		}
		if err := os.MkdirAll(worktree, 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(worktree, ".git"), []byte("gitdir: "+dest+"/worktrees/wt-1\n"), 0o644); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(entry, "gitdir"), []byte(worktree+"/.git\n"), 0o644)
	}
	if err := router.Run([]string{"--git-dir=" + dest, "worktree", "add", worktree, "main"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	rel, err := filepath.Rel(domain, worktree)
	if err != nil {
		t.Fatalf("relate the worktree to the domain: %v", err)
	}
	found := false
	for _, object := range owners.Objects {
		if object.Type == "worktree" && object.Path == filepath.ToSlash(rel) {
			found = true
			if object.Identity != "multica-omp" || object.Owner != "task-1-1" || object.Generation != "gen-1" {
				t.Errorf("worktree record = %+v, want the attempt, generation and Job identity", object)
			}
			if object.Instance == "" {
				t.Error("the worktree record carries no instance identity")
			}
		}
	}
	if !found {
		t.Fatalf("owners = %+v, want one worktree record at %q", owners.Objects, rel)
	}
	if err := os.RemoveAll(worktree); err != nil {
		t.Fatalf("remove the checkout: %v", err)
	}
	if err := router.Run([]string{"--git-dir=" + dest, "fetch", "--prune"}); err != nil {
		t.Fatalf("Run after removal: %v", err)
	}
	owners, err = nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set after removal: %v", err)
	}
	for _, object := range owners.Objects {
		if object.Type == "worktree" {
			t.Errorf("the removed worktree's record survived: %+v", object)
		}
	}
}

// TestFailedNodeSideCallRecordsTheUseEnd pins the failure side of the use
// evidence (V2-C31): a call that fails still opened the object, so the
// collector must not read the previous use end as the object's last one. The
// record's instance, generation, owner and Job identity stay the publisher's,
// because a failed call cannot confirm an identity the collector checks.
func TestFailedNodeSideCallRecordsTheUseEnd(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1","job_identity":"multica-omp"}`
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte(record), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
	dest := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, dest)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(dest, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}

	// A failure before any publication writes nothing: with no record the
	// collector cannot confirm ownership, so it keeps the object either way.
	router.RunChild = func(string, []string, []string) error { return errors.New("the node-side git call failed") }
	if err := router.Run([]string{"--git-dir=" + dest, "fetch", "--prune"}); err == nil {
		t.Fatal("the failing node-side call reported success")
	}
	if _, err := nodecache.ReadOwners(domain); err == nil {
		t.Error("a failed call published an ownership record it cannot confirm")
	}

	// A successful call publishes the record; the failure after it advances
	// the use end and the revision, and nothing else.
	router.RunChild = func(string, []string, []string) error { return nil }
	if err := router.Run([]string{"--git-dir=" + dest, "rev-parse", "HEAD"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	published, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the published record: %v", err)
	}
	if len(published.Objects) != 1 {
		t.Fatalf("owners = %+v, want one published bare record", published.Objects)
	}
	published.Objects[0].LastUsed = time.Now().Add(-1000 * time.Hour).Unix()
	published.Objects[0].UseRevision = 7
	if err := nodecache.WriteOwners(domain, published); err != nil {
		t.Fatalf("age the published record: %v", err)
	}
	router.RunChild = func(string, []string, []string) error { return errors.New("the node-side git call failed") }
	if err := router.Run([]string{"--git-dir=" + dest, "fetch", "--prune"}); err == nil {
		t.Fatal("the failing node-side call reported success")
	}
	after, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	if len(after.Objects) != 1 {
		t.Fatalf("owners = %+v, want the one record the failure advanced", after.Objects)
	}
	got := after.Objects[0]
	if got.UseRevision != 9 {
		t.Errorf("use_revision = %d, want the start and the end to advance it to 9", got.UseRevision)
	}
	if got.Open {
		t.Error("the record is still marked open after the failed call's end was recorded")
	}
	if got.LastUsed <= published.Objects[0].LastUsed {
		t.Errorf("last_used_unix = %d, want the failed call's end, later than %d", got.LastUsed, published.Objects[0].LastUsed)
	}
	if got.Instance != published.Objects[0].Instance || got.Generation != "gen-1" || got.Owner != "task-1-1" || got.Identity != "multica-omp" {
		t.Errorf("record = %+v, want the publisher's instance, generation, owner and Job identity", got)
	}
}

// publishedOwnedRepo lays out one domain whose published name links to a store
// object, has the router publish the ownership record, and ages that record's
// confirmed end so the next use's advance is visible.
func publishedOwnedRepo(t *testing.T) (Router, string, string, nodecache.Owner) {
	t.Helper()
	domain := t.TempDir()
	router := testRouter(t, domain)
	record := `{"schema":1,"environment_id":"env-1","server_id":"src-1","workspace_id":"ws-1","environment_generation":"gen-1","owner_attempt":"task-1-1","job_identity":"multica-omp"}`
	if err := os.WriteFile(filepath.Join(domain, nodecache.RecordFile), []byte(record), 0o644); err != nil {
		t.Fatalf("write the domain record: %v", err)
	}
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	if err := os.MkdirAll(filepath.Join(store, "objects"), 0o755); err != nil {
		t.Fatalf("create the object store: %v", err)
	}
	if err := os.WriteFile(filepath.Join(store, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if err := router.linkPublished(repo, store); err != nil {
		t.Fatalf("linkPublished: %v", err)
	}
	router.RunChild = func(string, []string, []string) error { return nil }
	if err := router.Run([]string{"--git-dir=" + repo, "rev-parse", "HEAD"}); err != nil {
		t.Fatalf("publish the record: %v", err)
	}
	owners, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	if len(owners.Objects) != 1 {
		t.Fatalf("owners = %+v, want one published bare record", owners.Objects)
	}
	owners.Objects[0].LastUsed = time.Now().Add(-1000 * time.Hour).Unix()
	owners.Objects[0].UseRevision = 2
	owners.Objects[0].Open = false
	if err := nodecache.WriteOwners(domain, owners); err != nil {
		t.Fatalf("age the published record: %v", err)
	}
	return router, domain, repo, owners.Objects[0]
}

// TestUseStartAdvancesTheRevisionAndOpensTheRecord pins the start half of
// V2-C31's use evidence: before the child runs, the revision has advanced and the
// record is marked open, so a use whose end is never confirmed cannot be read as
// the previous confirmed end. The confirmed end advances again and closes it.
func TestUseStartAdvancesTheRevisionAndOpensTheRecord(t *testing.T) {
	router, domain, repo, published := publishedOwnedRepo(t)
	var during nodecache.Owner
	var seen bool
	router.RunChild = func(string, []string, []string) error {
		owners, err := nodecache.ReadOwners(domain)
		if err != nil || len(owners.Objects) != 1 {
			return errors.New("the record is not readable during the call")
		}
		during = owners.Objects[0]
		seen = true
		return nil
	}
	if err := router.Run([]string{"--git-dir=" + repo, "rev-parse", "HEAD"}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !seen {
		t.Fatal("the child never ran")
	}
	if during.UseRevision != published.UseRevision+1 {
		t.Errorf("use_revision during the call = %d, want the start to advance it to %d", during.UseRevision, published.UseRevision+1)
	}
	if !during.Open {
		t.Error("the record is not marked open while the call runs: an unconfirmed end would read as the previous end")
	}
	if during.LastUsed != published.LastUsed {
		t.Errorf("last_used_unix during the call = %d, want the previous confirmed end %d until the end is confirmed", during.LastUsed, published.LastUsed)
	}
	after, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	got := after.Objects[0]
	if got.UseRevision != published.UseRevision+2 {
		t.Errorf("use_revision after the call = %d, want the end to advance it to %d", got.UseRevision, published.UseRevision+2)
	}
	if got.Open {
		t.Error("the record is still marked open after the confirmed end")
	}
	if got.LastUsed <= published.LastUsed {
		t.Errorf("last_used_unix = %d, want the confirmed end, later than %d", got.LastUsed, published.LastUsed)
	}
}

// TestNodeSideCallDoesNotRunWithoutARecordedUseStart pins the fail-closed start:
// when the record cannot be advanced, the call is not run, because running it
// would use the object with no evidence while the record on disk kept describing
// the previous end.
func TestNodeSideCallDoesNotRunWithoutARecordedUseStart(t *testing.T) {
	router, domain, repo, published := publishedOwnedRepo(t)
	ran := false
	router.RunChild = func(string, []string, []string) error {
		ran = true
		return nil
	}
	if err := os.Chmod(domain, 0o500); err != nil {
		t.Fatalf("make the domain unwritable: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(domain, 0o700) })
	if err := router.Run([]string{"--git-dir=" + repo, "rev-parse", "HEAD"}); err == nil {
		t.Error("the call ran although its use start could not be recorded")
	}
	if ran {
		t.Error("the child ran although its use start could not be recorded")
	}
	if err := os.Chmod(domain, 0o700); err != nil {
		t.Fatalf("restore the domain: %v", err)
	}
	after, err := nodecache.ReadOwners(domain)
	if err != nil {
		t.Fatalf("read the ownership record set: %v", err)
	}
	got := after.Objects[0]
	if got.UseRevision != published.UseRevision || got.Open || got.LastUsed != published.LastUsed {
		t.Errorf("record = %+v, want the previous confirmed record unchanged", got)
	}
}

// TestUseEndThatCannotBeWrittenKeepsTheRecordOpen pins the end side: the start
// leaves the record open, and an end whose write fails leaves it open still. The
// collector reads that mark as "no confirmed end" and keeps the object instead of
// falling back to the previous, expired end.
func TestUseEndThatCannotBeWrittenKeepsTheRecordOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  error
	}{
		{"a call that failed", errors.New("the node-side git call failed")},
		{"a call that succeeded", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router, domain, repo, published := publishedOwnedRepo(t)
			router.RunChild = func(string, []string, []string) error {
				// The end cannot be persisted: only the start's open mark
				// survives on disk.
				if err := os.Chmod(domain, 0o500); err != nil {
					return err
				}
				return tc.end
			}
			t.Cleanup(func() { _ = os.Chmod(domain, 0o700) })
			_ = router.Run([]string{"--git-dir=" + repo, "rev-parse", "HEAD"})
			if err := os.Chmod(domain, 0o700); err != nil {
				t.Fatalf("restore the domain: %v", err)
			}
			after, err := nodecache.ReadOwners(domain)
			if err != nil {
				t.Fatalf("read the ownership record set: %v", err)
			}
			got := after.Objects[0]
			if !got.Open {
				t.Error("the record is not open after an end that could not be written: the collector would read the expired end")
			}
			if got.UseRevision != published.UseRevision+1 || got.LastUsed != published.LastUsed {
				t.Errorf("record = %+v, want the start's revision and the previous confirmed end", got)
			}
		})
	}
}

// storeTree lays out a bare repository tree the way a finished clone leaves it,
// including the packed objects and a linked-worktree registration the collector
// reads, so a publication that copies it can be judged on content.
func storeTree(t *testing.T, path string) {
	t.Helper()
	files := map[string]string{
		"HEAD":                       "ref: refs/heads/main\n",
		"config":                     "[core]\n\trepositoryformatversion = 0\n",
		"refs/heads/main":            strings.Repeat("1", 40) + "\n",
		"objects/pack/pack-abc.pack": "packed\n",
		"worktrees/wt-1/commondir":   "../..\n",
		"worktrees/wt-1/gitdir":      "/cache/ws-ab12/t2-ef56/workdir/repo/.git\n",
	}
	for name, body := range files {
		target := filepath.Join(path, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if err := os.WriteFile(target, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
}

// TestPublishCopiesACloneTheFilesystemWillNotRename pins the publication on a
// filesystem that refuses the directory move even though the store is inside the
// domain: overlayfs answers EXDEV for a directory it cannot redirect. The bytes
// still have to become the store entry — the daemon's fetch and worktree calls
// address the published name, and a publication that only fails here leaves the
// node cache empty for every attempt.
func TestPublishCopiesACloneTheFilesystemWillNotRename(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	tmp := repo + ".tmp-fixed"
	storeTree(t, tmp)
	router.Rename = func(oldpath, newpath string) error {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EXDEV}
	}
	if err := router.publish(repo, tmp); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if !validBareRepo(store) {
		t.Fatal("the filesystem's refusal left no store entry")
	}
	for _, name := range []string{"refs/heads/main", "objects/pack/pack-abc.pack", "worktrees/wt-1/gitdir"} {
		if _, err := os.Stat(filepath.Join(store, filepath.FromSlash(name))); err != nil {
			t.Errorf("the copied entry lost %s: %v", name, err)
		}
	}
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) {
		t.Errorf("the clone's own tree survived the publication (lstat: %v)", err)
	}
	object, ok := router.objectFor(repo)
	if !ok || object != store {
		t.Errorf("the published name resolves to (%q, %v), want the store entry %q", object, ok, store)
	}
}

// TestPublishRefusesARenameFailureThatIsNotTheFilesystemsRefusal pins the other
// side: only the filesystem's own refusal (EXDEV) is answered with a copy. Any
// other rename failure is a real error and leaves no entry.
func TestPublishRefusesARenameFailureThatIsNotTheFilesystemsRefusal(t *testing.T) {
	domain := t.TempDir()
	router := testRouter(t, domain)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	store, ok := nodecache.StorePath(domain, repo)
	if !ok {
		t.Fatal("no store entry for the published path")
	}
	tmp := repo + ".tmp-fixed"
	storeTree(t, tmp)
	router.Rename = func(oldpath, newpath string) error {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EACCES}
	}
	if err := router.publish(repo, tmp); err == nil {
		t.Fatal("publish reported success although the tree could not be moved")
	}
	if validBareRepo(store) {
		t.Error("a rename failure that is not the filesystem's refusal still published an entry")
	}
	if _, err := os.Lstat(repo); !os.IsNotExist(err) {
		t.Errorf("the published name exists without an entry (lstat: %v)", err)
	}
}
