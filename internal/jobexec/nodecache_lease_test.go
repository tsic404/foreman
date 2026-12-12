package jobexec

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/nodecache"
)

// TestRenderSessionConfigLocalizesTheNodeCacheRoot__BusinessStaysRemote pins
// the daemon's side of V2-C31: the projected node cache domain is a client-side
// writable path, so the worktree and .repos cache are created on the node root
// instead of being routed to the remote host by path. Business commands stay
// remote: the domain is not a local program, and neither the registered remote
// state root nor a business path is named anywhere in the local policy.
func TestRenderSessionConfigLocalizesTheNodeCacheRoot__BusinessStaysRemote(t *testing.T) {
	settings := Settings{
		CLIDir:         "/run/foreman/clis",
		Home:           "/run/foreman/home",
		WorkspacesRoot: "/run/foreman/workspaces",
	}
	settings.SessionDir = t.TempDir()
	binding := testBinding(t)
	binding.StateRoot = "/srv/rsbx/build-a"
	config := renderSessionConfig(binding, settings, sessionTarget{
		Transport: "unix", Socket: "/run/rsbx/daemon.sock",
	})

	wantPaths := `paths = ["/run/foreman/home", "/run/foreman/workspaces"]`
	if !strings.Contains(config, wantPaths) {
		t.Errorf("rendered config lacks %q:\n%s", wantPaths, config)
	}
	for _, remote := range []string{binding.StateRoot, "/srv/rsbx"} {
		if strings.Contains(config, remote) {
			t.Errorf("the remote tree %q is named in the local policy:\n%s", remote, config)
		}
	}
	// The node cache domain is data, not an executable: naming it in allow
	// would be a different, wrong claim (the carrier snapshots programs).
	allow := renderedAllowList(t, config)
	if strings.Contains(allow, settings.WorkspacesRoot) {
		t.Errorf("the node cache root was added to the local program allow list: %s", allow)
	}
	if strings.Contains(config, "read_only_paths = [\""+settings.WorkspacesRoot) {
		t.Errorf("the node cache root is read-only, so the daemon could not create a worktree:\n%s", config)
	}
}

// TestRenderSessionConfigWithoutAProjectedDomain__KeepsOnlyHome pins the
// non-fixed layout: an empty MULTICA_WORKSPACES_ROOT adds no path, so the
// legacy carrier policy is unchanged.
func TestRenderSessionConfigWithoutAProjectedDomain__KeepsOnlyHome(t *testing.T) {
	settings := Settings{CLIDir: "/run/foreman/clis", Home: "/run/foreman/home"}
	settings.SessionDir = t.TempDir()
	config := renderSessionConfig(testBinding(t), settings, sessionTarget{
		Transport: "unix", Socket: "/run/rsbx/daemon.sock",
	})
	if !strings.Contains(config, `paths = ["/run/foreman/home"]`) {
		t.Errorf("rendered config lacks the home-only writable set:\n%s", config)
	}
}

// TestStartSessionHoldsTheNodeCacheLock__LiveDomainIsNotReclaimed pins the
// collector's reference fact: the session process inherits the domain's lock
// descriptor and holds the flock for its lifetime, so a collector round that
// takes the same lock sees it busy and skips the domain. The lock is released
// by the kernel when the process exits, so a crashed Pod leaves no stale claim.
func TestStartSessionHoldsTheNodeCacheLock__LiveDomainIsNotReclaimed(t *testing.T) {
	domain := t.TempDir()
	env := adapterEnv(t, recordingSessionCarrier)
	env["MULTICA_WORKSPACES_ROOT"] = domain
	gitTree, gitPath := fakeJobGit(t)
	env["FOREMAN_JOB_GIT_TREE"] = gitTree
	env["FOREMAN_JOB_GIT_PATH"] = gitPath
	withEnv(t, env)

	settings, err := LoadSettings()
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if settings.WorkspacesRoot != domain {
		t.Fatalf("WorkspacesRoot = %q, want %q", settings.WorkspacesRoot, domain)
	}
	binding := testBinding(t)
	target, err := resolveSessionTarget(binding, settings)
	if err != nil {
		t.Fatalf("resolveSessionTarget: %v", err)
	}
	record, started, err := startSession(binding, settings, target, "generation-1")
	if err != nil || !started {
		t.Fatalf("startSession: started=%v err=%v", started, err)
	}
	t.Cleanup(func() { _ = stopProcess(record.PID, 5*time.Second) })

	lockPath := filepath.Join(domain, nodecache.LockFile)
	probe, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the domain lock: %v", err)
	}
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
		_ = probe.Close()
		t.Fatal("the live session did not hold the node cache domain lock: a collector round could delete its cache")
	}
	_ = probe.Close()

	if err := stopProcess(record.PID, 5*time.Second); err != nil {
		t.Fatalf("stop the session: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		recheck, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("reopen the domain lock: %v", err)
		}
		err = syscall.Flock(int(recheck.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		_ = syscall.Flock(int(recheck.Fd()), syscall.LOCK_UN)
		_ = recheck.Close()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the domain lock stayed held after the session exited; the collector could never reclaim it")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestRenderSessionConfigRunsGitOnTheClientSide__FetchStaysOnTheNodeRoot pins
// the fetch half of V2-C31: the daemon prepares the bare repo and the worktree
// by exec'ing git, and the carrier routes an unlisted program to the selected
// remote tree. Naming the resolved git in the local program set is what makes
// the fetch write <node root>/workspaces/<domain> instead of a same-named path
// on the remote host. Business programs stay unnamed and therefore remote.
func TestRenderSessionConfigRunsGitOnTheClientSide__FetchStaysOnTheNodeRoot(t *testing.T) {
	settings := Settings{
		CLIDir:         "/run/foreman/clis",
		Home:           "/run/foreman/home",
		WorkspacesRoot: "/run/foreman/workspaces",
		GitPath:        "/usr/bin/git",
	}
	settings.SessionDir = t.TempDir()
	config := renderSessionConfig(testBinding(t), settings, sessionTarget{
		Transport: "unix", Socket: "/run/rsbx/daemon.sock",
	})
	allow := renderedAllowList(t, config)
	if !strings.Contains(allow, settings.GitPath) {
		t.Errorf("git %q is not in the local program allow list: %s", settings.GitPath, allow)
	}
	for _, remote := range []string{"/usr/bin/go", "/usr/bin/make", "/usr/bin/curl"} {
		if strings.Contains(allow, remote) {
			t.Errorf("business program %q was localized; business commands must stay on the remote tree", remote)
		}
	}

	// A non-fixed layout projects no node cache, so git keeps its old routing.
	settings.WorkspacesRoot = ""
	config = renderSessionConfig(testBinding(t), settings, sessionTarget{
		Transport: "unix", Socket: "/run/rsbx/daemon.sock",
	})
	if allow := renderedAllowList(t, config); strings.Contains(allow, settings.GitPath) {
		t.Errorf("a session without a projected node cache localized git: %s", allow)
	}
}

// TestStartSessionRefusesAProjectedCacheWithoutALocalGit__NoRemoteFallback
// pins the boundary of the same rule: when the Job image carries no git, the
// session must not start and silently fetch on the remote tree. It fails
// before the carrier runs, naming the missing program.
func TestStartSessionRefusesAProjectedCacheWithoutALocalGit__NoRemoteFallback(t *testing.T) {
	domain := t.TempDir()
	env := adapterEnv(t, recordingSessionCarrier)
	env["MULTICA_WORKSPACES_ROOT"] = domain
	env[EnvGitPath] = ""
	env["PATH"] = t.TempDir() // no git anywhere on PATH
	withEnv(t, env)

	settings, err := LoadSettings()
	if err != nil {
		t.Fatalf("LoadSettings: %v", err)
	}
	if settings.GitPath != "" {
		t.Fatalf("GitPath = %q, want none with an empty PATH and no override", settings.GitPath)
	}
	binding := testBinding(t)
	target, err := resolveSessionTarget(binding, settings)
	if err != nil {
		t.Fatalf("resolveSessionTarget: %v", err)
	}
	record, started, err := startSession(binding, settings, target, "generation-1")
	if err == nil || started {
		_ = stopProcess(record.PID, 5*time.Second)
		t.Fatalf("startSession started=%v err=%v, want a refusal before the carrier runs", started, err)
	}
	if !strings.Contains(err.Error(), "git") || !strings.Contains(err.Error(), EnvGitPath) {
		t.Errorf("error = %v, want the missing-git refusal naming %s", err, EnvGitPath)
	}
}

// TestTwoSessionsOfOneDomainShareTheCache__CollectorWaitsForEveryReference
// pins the concurrency half of V2-C31: two attempts of one domain must both
// reach ready, so the session lease is shared. The collector still sees every
// reference: its exclusive lock is refused while either session lives, and a
// Pod that exits releases only its own reference.
func TestTwoSessionsOfOneDomainShareTheCache__CollectorWaitsForEveryReference(t *testing.T) {
	domain := t.TempDir()
	first, err := holdNodeCacheLease(domain)
	if err != nil || first == nil {
		t.Fatalf("first lease: file=%v err=%v", first, err)
	}
	defer func() { _ = first.Close() }()

	// The second same-domain session must not block on the first one. The
	// acquisition runs in its own goroutine with a bound: a blocking exclusive
	// lock would hang here, which is exactly the old whole-session
	// serialization this test exists to reject.
	type leaseResult struct {
		file *os.File
		err  error
	}
	secondCh := make(chan leaseResult, 1)
	go func() {
		file, err := holdNodeCacheLease(domain)
		secondCh <- leaseResult{file: file, err: err}
	}()
	var second *os.File
	select {
	case got := <-secondCh:
		if got.err != nil || got.file == nil {
			t.Fatalf("second lease of the same domain was refused: file=%v err=%v", got.file, got.err)
		}
		second = got.file
	case <-time.After(2 * time.Second):
		t.Fatal("a second same-domain session blocked on the domain lease: the whole-session exclusive lock is back")
	}

	probe, err := os.OpenFile(filepath.Join(domain, nodecache.LockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatalf("open the domain lock: %v", err)
	}
	defer func() { _ = probe.Close() }()
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
		t.Fatal("the collector could lock a domain two live sessions reference")
	}

	// Releasing one session leaves the other reference in place.
	if err := second.Close(); err != nil {
		t.Fatalf("close the second lease: %v", err)
	}
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
		_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
		t.Fatal("the collector locked a domain whose first session is still live")
	}

	if err := first.Close(); err != nil {
		t.Fatalf("close the first lease: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			_ = syscall.Flock(int(probe.Fd()), syscall.LOCK_UN)
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the domain stayed locked after every session released it")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fakeJobGit creates the tree and entry point the render installs, so a test
// that only needs a startable session does not depend on a git binary.
func fakeJobGit(t *testing.T) (tree, entry string) {
	t.Helper()
	tree = t.TempDir()
	bin := filepath.Join(tree, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatalf("create the git tree: %v", err)
	}
	entry = filepath.Join(bin, "git")
	if err := os.WriteFile(entry, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write the git entry point: %v", err)
	}
	return tree, entry
}
