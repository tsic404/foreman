// TC09's node-side carrier under a fake kubectl/curl/date: the
// creation instant is the carrier's own mark inside the cache object, written
// after the first task settled and read against the second pod's start. The
// cases pin all three verdicts — a mark inside the object before the pod
// started passes, a mark after it blocks (the upper bound places nothing), and
// a mark the harness wrote but the object no longer carries fails (the object
// was rebuilt inside the window, which AC-12 calls a failure). Only the round
// that never wrote a mark blocks: there nothing separates reuse from a rebuild.
//
// The judgement object is the witness's, never REPO_GIT's: the mark names
// exactly one repository (an unnamed multi-repo workspace, or a name matching
// none or several, blocks), and check only requires REPO_GIT to agree with that
// witness. Otherwise a sibling's stale mark would pass a rebuilt object, and an
// object the mark never touched would fail as a rebuild.
package acceptance

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func cacheReuseCarrierPath(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the carrier from the test source")
	}
	return filepath.Join(filepath.Dir(file), "cache_reuse_cluster.sh")
}

func cacheReuseWriteExecutable(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// writeTaskRoot records the environment root the upstream daemon freezes for
// a task: <domain>/.task_roots/<key>/root.json with the task id and the relative
// path it resolved. The Pod-side collection reads this record, so the fixture
// has to write it the way the daemon does — the directory name alone is a
// readable prefix plus a short id and is never an identity.
func writeTaskRoot(t *testing.T, domainRoot, taskID, taskRel string) {
	t.Helper()
	key := sha256.Sum256([]byte("ws\x00" + taskID))
	dir := filepath.Join(domainRoot, ".task_roots", hex.EncodeToString(key[:16]))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("create the task-root index: %v", err)
	}
	record := `{"workspace_id":"ws","task_id":"` + taskID + `","relative_path":"` + taskRel + `"}`
	if err := os.WriteFile(filepath.Join(dir, "root.json"), []byte(record), 0o644); err != nil {
		t.Fatalf("write the task-root record: %v", err)
	}
}

// linkDetachedWorktree writes only the Pod side: a worktree that names a bare
// repo the node does not hold. It is how a round whose fetch landed elsewhere
// looks, without also creating the object on the node.
func linkDetachedWorktree(t *testing.T, state, pod, taskID, taskRel, repoName, bareRel string) {
	t.Helper()
	domainRoot := cacheReuseDomain(state)
	root := filepath.Join(state, pod, "run", "foreman", "workspaces")
	if err := os.MkdirAll(filepath.Dir(root), 0o755); err != nil {
		t.Fatalf("create the pod mount parent: %v", err)
	}
	if _, err := os.Lstat(root); err != nil {
		if err := os.Symlink(domainRoot, root); err != nil {
			t.Fatalf("mount the domain in the pod view: %v", err)
		}
	}
	workdir := filepath.Join(domainRoot, filepath.FromSlash(taskRel), "workdir", repoName)
	if err := os.MkdirAll(workdir, 0o755); err != nil {
		t.Fatalf("create the pod workdir: %v", err)
	}
	writeTaskRoot(t, domainRoot, taskID, taskRel)
	body := "gitdir: /run/foreman/workspaces/" + bareRel + "/worktrees/wt-" + pod + "\n"
	if err := os.WriteFile(filepath.Join(workdir, ".git"), []byte(body), 0o644); err != nil {
		t.Fatalf("write the worktree .git: %v", err)
	}
}

// linkWorktree builds the layout the fixed Job actually presents: the domain
// directory is mounted at /run/foreman/workspaces, the daemon freezes the task
// root in .task_roots and creates the linked worktree at
// <env root>/workdir/<repo>. Its .git names <bare>/worktrees/<entry>, the entry's
// gitdir points back at the worktree and its commondir at the bare repo. The pod
// view is a real tree, so the carrier's collection runs on actual files.
func linkWorktree(t *testing.T, state, pod, domainRoot, taskID, taskRel, repoName string) {
	t.Helper()
	podMount := filepath.Join(state, pod, "run", "foreman", "workspaces")
	if err := os.MkdirAll(filepath.Dir(podMount), 0o755); err != nil {
		t.Fatalf("create the pod mount parent: %v", err)
	}
	if _, err := os.Lstat(podMount); err != nil {
		if err := os.Symlink(domainRoot, podMount); err != nil {
			t.Fatalf("mount the domain in the pod view: %v", err)
		}
	}
	workdir := filepath.Join(domainRoot, filepath.FromSlash(taskRel), "workdir", repoName)
	if err := os.MkdirAll(workdir, 0o755); err != nil {
		t.Fatalf("create the task workdir: %v", err)
	}
	writeTaskRoot(t, domainRoot, taskID, taskRel)
	repoRel := filepath.ToSlash(filepath.Join(".repos", "ws", repoName))
	entry := "wt-" + pod
	entryDir := filepath.Join(domainRoot, ".repos", "ws", repoName, "worktrees", entry)
	if err := os.MkdirAll(entryDir, 0o755); err != nil {
		t.Fatalf("create the worktree entry: %v", err)
	}
	podWorktree := "/run/foreman/workspaces/" + taskRel + "/workdir/" + repoName
	if err := os.WriteFile(filepath.Join(entryDir, "gitdir"), []byte(podWorktree+"/.git\n"), 0o644); err != nil {
		t.Fatalf("write the entry gitdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(entryDir, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatalf("write the entry commondir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(entryDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write the entry HEAD: %v", err)
	}
	body := "gitdir: /run/foreman/workspaces/" + repoRel + "/worktrees/" + entry + "\n"
	if err := os.WriteFile(filepath.Join(workdir, ".git"), []byte(body), 0o644); err != nil {
		t.Fatalf("write the worktree .git: %v", err)
	}
}

// cacheReuseFakeBin writes the commands the carrier calls. The debug shell runs
// against a per-node directory standing in for the node filesystem (the same
// substitution the cache-03 carrier test uses); date is the node clock the mark
// is written on, so a case can place it before or after the pod's start.
func cacheReuseFakeBin(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	cacheReuseWriteExecutable(t, filepath.Join(bin, "kubectl"), `#!/bin/sh
set -u
case " $* " in
*" get pods "*)
	cat "${FAKE_PODS:?}"
	exit 0 ;;
*" get jobs "*)
	cat "${FAKE_JOBS:?}"
	exit 0 ;;
*" exec "*)
	pod=''
	seen=no
	for a in "$@"; do
		if [ "$a" = exec ] && [ "$seen" = no ]; then seen=yes; continue; fi
		if [ "$seen" = yes ] && [ "${a#-}" = "$a" ]; then pod=$a; break; fi
	done
	[ -n "$pod" ] || { echo "fake kubectl: no pod in: $*" >&2; exit 99; }
	cmd=''
	while [ $# -gt 0 ]; do
		case $1 in
		-c) [ $# -ge 2 ] || exit 99; cmd=$2; shift 2; break ;;
		esac
		shift
	done
	[ -n "$cmd" ] || { echo "fake kubectl: no -c in: $*" >&2; exit 99; }
	root="$FAKE_STATE/$pod"
	[ -d "$root" ] || exit 1
	cmd=$(printf '%s' "$cmd" | sed "s#/run/foreman#$root/run/foreman#g")
	# The Pod does not carry the harness's task ids: the carrier has to pass
	# them as arguments, and a script that reads them from the environment
	# fails here instead of passing on an inherited value.
	if [ -n "${FAKE_EXEC_FAIL:-}" ]; then
		env -u TASK1 -u TASK2 sh -c "$cmd" "$@"
		exit 1
	fi
	exec env -u TASK1 -u TASK2 sh -c "$cmd" "$@" ;;
*" debug "*)
	node=''
	for a in "$@"; do
		case "$a" in
		node/*) node=${a#node/} ;;
		esac
	done
	[ -n "$node" ] || { echo "fake kubectl: no node in: $*" >&2; exit 99; }
	# The container command is the argument after -c; arguments following it
	# are that command's own argv (the carrier passes REPO_GIT this way, so it
	# must stay out of the script text).
	cmd=''
	while [ $# -gt 0 ]; do
		case $1 in
		-c)
			[ $# -ge 2 ] || { echo "fake kubectl: -c without a command: $*" >&2; exit 99; }
			cmd=$2
			shift 2
			break
			;;
		esac
		shift
	done
	[ -n "$cmd" ] || { echo "fake kubectl: no -c in: $*" >&2; exit 99; }
	root="$FAKE_STATE/$node/host"
	cmd=$(printf '%s' "$cmd" | sed "s#/host#$root#g")
	exec sh -c "$cmd" "$@" ;;
*)
	echo "fake kubectl: unexpected call: $*" >&2
	exit 99 ;;
esac
`)
	cacheReuseWriteExecutable(t, filepath.Join(bin, "curl"), `#!/bin/sh
set -u
for a; do url=$a; done
id=${url##*/}
cat "$FAKE_TASKS/$id.json"
`)
	cacheReuseWriteExecutable(t, filepath.Join(bin, "date"), `#!/bin/sh
printf '%s\n' "${FAKE_NOW:?}"
`)
	return bin
}

func cacheReuseEnv(bin string, overrides map[string]string) []string {
	merged := map[string]string{}
	for _, kv := range os.Environ() {
		if i := strings.IndexByte(kv, '='); i > 0 {
			merged[kv[:i]] = kv[i+1:]
		}
	}
	merged["PATH"] = bin + string(os.PathListSeparator) + merged["PATH"]
	for key, value := range overrides {
		merged[key] = value
	}
	env := make([]string, 0, len(merged))
	for key, value := range merged {
		env = append(env, key+"="+value)
	}
	sort.Strings(env)
	return env
}

// cacheReuseRun drives one carrier action and returns its output and exit code.
func cacheReuseRun(t *testing.T, bin, state string, overrides map[string]string, args ...string) (string, int) {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required to drive the carrier")
	}
	env := map[string]string{
		"TASK1":                 "t1",
		"TASK2":                 "t2",
		"FOREMAN_URL":           "http://foreman",
		"FOREMAN_OPS_TOKEN":     "test-ops-token",
		"FOREMAN_JOB_NAMESPACE": "multica-agents",
		"FOREMAN_STATE_ROOT":    "/var/lib/foreman",
		"NODE_DEBUG_IMAGE":      "fake",
		"FAKE_STATE":            state,
		"FAKE_TASKS":            filepath.Join(state, "tasks"),
		"FAKE_PODS":             filepath.Join(state, "pods.json"),
		"FAKE_JOBS":             filepath.Join(state, "jobs.json"),
		"FAKE_NOW":              "1000",
		// The partition the attempt projected, captured from its Job while it
		// stood. The carrier never derives it from the disk.
		"DOMAIN":                "/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws",
		"FOREMAN_CACHE_WITNESS": filepath.Join(state, "witness"),
	}
	for key, value := range overrides {
		env[key] = value
	}
	cmd := exec.Command("sh", append([]string{cacheReuseCarrierPath(t)}, args...)...)
	cmd.Env = cacheReuseEnv(bin, env)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return string(out), exitErr.ExitCode()
	}
	t.Fatalf("run carrier: %v", err)
	return "", 0
}

// cacheReuseState builds one node's cache tree, the first task's projection and
// the second task's pod. The pod's startTime is fixed; a case moves the mark
// around it.
// cacheReuseDomain is the partition directory the fixed Job mounts.
func cacheReuseDomain(state string) string {
	return filepath.Join(state, "node-a", "host", "var", "lib", "foreman", "workspaces", "env=env-a+server=+workspace=ws")
}

func cacheReuseState(t *testing.T, startEpoch int64) (state, repo string) {
	t.Helper()
	state = t.TempDir()
	repo = filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws", ".repos", "ws", "repo.git")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatalf("create the cache object: %v", err)
	}
	// Another workspace's object on the same node: the mark must never land
	// there — it is not this task's cache, and its mtime drives the selection
	// this carrier falls back to.
	other := filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws-other", ".repos", "ws-other", "other.git")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatalf("create the other workspace's cache: %v", err)
	}
	tasks := filepath.Join(state, "tasks")
	if err := os.MkdirAll(tasks, 0o755); err != nil {
		t.Fatalf("create the task dir: %v", err)
	}
	task := `{"task_id":"t1","state":"terminal","result":"completed","node_name":"node-a","workspace_id":"ws"}`
	if err := os.WriteFile(filepath.Join(tasks, "t1.json"), []byte(task), 0o644); err != nil {
		t.Fatalf("write the first task: %v", err)
	}
	pods := `{"items":[{"metadata":{"name":"pod2"},"spec":{"nodeName":"node-a","volumes":[` +
		`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws"}}]},` +
		`"status":{"startTime":"` + time.Unix(startEpoch, 0).UTC().Format(time.RFC3339) + `"}}]}`
	if err := os.WriteFile(filepath.Join(state, "pods.json"), []byte(pods), 0o644); err != nil {
		t.Fatalf("write the second pod: %v", err)
	}
	// A settled Job may already be deleted, so the carrier derives the
	// partition from the task's stable keys: an empty job list is the shape it
	// must still judge.
	if err := os.WriteFile(filepath.Join(state, "jobs.json"), []byte(`{"items":[]}`), 0o644); err != nil {
		t.Fatalf("write the empty Job list: %v", err)
	}
	return state, repo
}

// cacheReuseAddRepo creates another bare repository in the first task's
// workspace on the fake node — the "several caches per workspace" case.
func cacheReuseAddRepo(t *testing.T, state, name string) string {
	t.Helper()
	repo := filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws", ".repos", "ws", name)
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatalf("create %s: %v", repo, err)
	}
	return repo
}

func TestCacheReuseCarrierMarkBeforeTheSecondPodPasses(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, repo := cacheReuseState(t, 1200)

	out, code := cacheReuseRun(t, bin, state, nil, "mark")
	if code != 0 {
		t.Fatalf("mark exit = %d, want 0:\n%s", code, out)
	}
	mark, err := os.ReadFile(filepath.Join(repo, ".foreman-cache-mark"))
	if err != nil {
		t.Fatalf("the mark is not inside the cache object: %v", err)
	}
	if got := strings.TrimSpace(string(mark)); got != "1000 t1" {
		t.Errorf("the mark is %q, want the node clock and the first task", got)
	}
	witness, err := os.ReadFile(filepath.Join(state, "witness"))
	if err != nil {
		t.Fatalf("the harness kept no witness: %v", err)
	}
	// The witness names the object as the debug container saw it, so `check`
	// judges the repository the harness marked and no other. In this harness the
	// fake node root replaces /host.
	info, err := os.Stat(repo)
	if err != nil {
		t.Fatalf("stat the marked repo: %v", err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("the marked repo has no device/inode on this platform")
	}
	wantWitness := "t1 1000 ws " + "/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws" + " " + repo +
		" " + strconv.FormatUint(uint64(stat.Dev), 10) + ":" + strconv.FormatUint(stat.Ino, 10)
	if got := strings.TrimSpace(string(witness)); got != wantWitness {
		t.Errorf("the witness is %q, want %q", got, wantWitness)
	}
	// Another workspace is another partition, not a sibling directory under
	// one .repos: the mark must not reach it either way. The object itself must
	// exist first, or "not written" would be trivially true of a path the
	// fixture never created.
	otherRepo := filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws-other", ".repos", "ws-other", "other.git")
	if _, err := os.Stat(otherRepo); err != nil {
		t.Fatalf("the sibling partition's object does not exist: %v", err)
	}
	other := filepath.Join(otherRepo, ".foreman-cache-mark")
	if _, err := os.Stat(other); !os.IsNotExist(err) {
		t.Errorf("the mark reached another workspace's cache object (stat: %v)", err)
	}

	// TASK2 fetched this object: its worktree is registered in the repo, which
	// is what makes the survival a reuse rather than a mark left on a repo the
	// attempt never touched.
	linkWorktree(t, state, "pod2", cacheReuseDomain(state), "t2", "ws-ab12cd34/t2-ef567890", "repo.git")
	out, code = cacheReuseRun(t, bin, state, nil, "check")
	if code != 0 {
		t.Fatalf("check exit = %d, want 0:\n%s", code, out)
	}
	if !strings.Contains(out, "PASS: TC09") {
		t.Errorf("the carrier does not report a pass:\n%s", out)
	}

	// A name that agrees with the witness changes nothing: the witness already
	// decided the object.
	out, code = cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": "repo.git"}, "check")
	if code != 0 {
		t.Fatalf("check exit = %d with REPO_GIT agreeing with the witness, want 0:\n%s", code, out)
	}
	if !strings.Contains(out, "PASS: TC09") {
		t.Errorf("the agreeing name does not report a pass:\n%s", out)
	}
}

func TestCacheReuseCarrierMarkAfterTheSecondPodBlocks(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 900) // the pod starts before the mark is written
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d, want 0:\n%s", code, out)
	}
	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 2 {
		t.Fatalf("check exit = %d, want the blocked code 2:\n%s", code, out)
	}
	if !strings.Contains(out, "upper bound") {
		t.Errorf("the block does not say the upper bound places nothing:\n%s", out)
	}
}

// TestCacheReuseCarrierRebuildInsideTheWindowFails is the failure face AC-12 asks
// for: the harness wrote a mark, and the object no longer carries it (or
// carries another task's) — the object was rebuilt during this task, which the
// design makes a failure rather than an undecidable case.
func TestCacheReuseCarrierRebuildInsideTheWindowFails(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	for _, tc := range []struct {
		name string
		mark string
		want string
	}{
		{name: "the object lost the mark", mark: "", want: "was rebuilt during this task"},
		{name: "another task rebuilt it", mark: "1000 t9\n", want: "was rebuilt during this task"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, repo := cacheReuseState(t, 1200)
			if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
				t.Fatalf("mark exit = %d, want 0:\n%s", code, out)
			}
			// The rebuild: the mark the harness wrote is gone or replaced.
			if err := os.Remove(filepath.Join(repo, ".foreman-cache-mark")); err != nil {
				t.Fatalf("remove the mark: %v", err)
			}
			if tc.mark != "" {
				if err := os.WriteFile(filepath.Join(repo, ".foreman-cache-mark"), []byte(tc.mark), 0o644); err != nil {
					t.Fatalf("write the foreign mark: %v", err)
				}
			}
			out, code := cacheReuseRun(t, bin, state, nil, "check")
			if code != 1 {
				t.Fatalf("check exit = %d, want the failure code 1:\n%s", code, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("the failure does not say %q:\n%s", tc.want, out)
			}
		})
	}
}

// TestCacheReuseCarrierWithoutWitnessBlocks keeps the undecidable case out of the
// verdict: this round never wrote a mark, so neither reuse nor a rebuild can
// be claimed.
func TestCacheReuseCarrierWithoutWitnessBlocks(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 1200)
	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 2 {
		t.Fatalf("check exit = %d, want the blocked code 2:\n%s", code, out)
	}
	if !strings.Contains(out, "no harness witness") {
		t.Errorf("the block does not say the witness is missing:\n%s", out)
	}
}

// TestCacheReuseCarrierMarkNamesOneRepository pins the rule that keeps the
// judgement on the object the task actually used: with several repositories in
// the workspace the mark must not be written blindly (a rebuilt object judged
// by a surviving sibling would pass), so an unnamed mark blocks and a named one
// touches only that repository.
func TestCacheReuseCarrierMarkNamesOneRepository(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, repo := cacheReuseState(t, 1200)
	sibling := cacheReuseAddRepo(t, state, "sibling.git")

	out, code := cacheReuseRun(t, bin, state, nil, "mark")
	if code != 2 {
		t.Fatalf("mark exit = %d, want the blocked code 2 for an unnamed multi-repo workspace:\n%s", code, out)
	}
	if !strings.Contains(out, "holds 2 cache repositories") {
		t.Errorf("the block does not say the workspace holds several repositories:\n%s", out)
	}

	out, code = cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": "repo.git"}, "mark")
	if code != 0 {
		t.Fatalf("mark exit = %d with REPO_GIT naming one repository:\n%s", code, out)
	}
	if _, err := os.Stat(filepath.Join(repo, ".foreman-cache-mark")); err != nil {
		t.Errorf("the named repository carries no mark: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sibling, ".foreman-cache-mark")); !os.IsNotExist(err) {
		t.Errorf("the mark reached a repository the task did not name (stat: %v)", err)
	}
}

// TestCacheReuseCarrierMarkRefusesAnAmbiguousName pins the invariant the mark
// carries: it names one object. A name selecting two repositories must block —
// writing both leaves the survivor answering for a rebuilt object, and the
// witness would then name only the first line it read.
func TestCacheReuseCarrierMarkRefusesAnAmbiguousName(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	for _, tc := range []struct {
		name     string
		siblings []string
		repoGit  string
		want     string
	}{
		{
			name:     "a partial name selecting two repositories",
			siblings: []string{"ab.git", "ac.git"},
			repoGit:  "a",
			want:     "no cache repository matching REPO_GIT=a",
		},
		{
			name:     "a suffix shared by two repositories",
			siblings: []string{"sibling.git"},
			repoGit:  "git",
			want:     "matches 2 cache repositories",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, repo := cacheReuseState(t, 1200)
			repos := []string{repo}
			for _, name := range tc.siblings {
				repos = append(repos, cacheReuseAddRepo(t, state, name))
			}
			out, code := cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": tc.repoGit}, "mark")
			if code != 2 {
				t.Fatalf("mark exit = %d, want the blocked code 2 for an ambiguous name:\n%s", code, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("the block does not say %q:\n%s", tc.want, out)
			}
			if _, err := os.Stat(filepath.Join(state, "witness")); !os.IsNotExist(err) {
				t.Errorf("a blocked mark kept a witness (stat: %v)", err)
			}
			for _, addr := range repos {
				if _, err := os.Stat(filepath.Join(addr, ".foreman-cache-mark")); !os.IsNotExist(err) {
					t.Errorf("a blocked mark wrote %s (stat: %v)", filepath.Join(addr, ".foreman-cache-mark"), err)
				}
			}
		})
	}
}

// TestCacheReuseCarrierCheckRefusesANameTheWitnessDidNotMark closes one direction
// of a false verdict: judging the repository REPO_GIT names instead of the
// witness's would read an object the mark never touched and call the missing
// mark a rebuild.
func TestCacheReuseCarrierCheckRefusesANameTheWitnessDidNotMark(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 1200)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d, want 0:\n%s", code, out)
	}
	cacheReuseAddRepo(t, state, "sibling.git") // appeared after the mark, never marked

	out, code := cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": "sibling.git"}, "check")
	if code != 1 {
		t.Fatalf("check exit = %d, want the failure code 1 when the name and the witness disagree:\n%s", code, out)
	}
	if !strings.Contains(out, "does not name the object the harness marked") {
		t.Errorf("the failure does not name the disagreement:\n%s", out)
	}
	if strings.Contains(out, "was rebuilt during this task") {
		t.Errorf("an object the mark never touched was judged as a rebuild:\n%s", out)
	}
}

// TestCacheReuseCarrierCheckNeverReadsAStaleSiblingMark closes the other
// direction: marking B and then A leaves B's old mark in place, so a check that
// followed REPO_GIT=B would read that stale mark and pass while A — the object
// the task used — was rebuilt inside the window.
func TestCacheReuseCarrierCheckNeverReadsAStaleSiblingMark(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, repoA := cacheReuseState(t, 1200)
	cacheReuseAddRepo(t, state, "sibling.git")
	if out, code := cacheReuseRun(t, bin, state,
		map[string]string{"REPO_GIT": "sibling.git", "FAKE_NOW": "900"}, "mark"); code != 0 {
		t.Fatalf("mark of the sibling exit = %d, want 0:\n%s", code, out)
	}
	if out, code := cacheReuseRun(t, bin, state,
		map[string]string{"REPO_GIT": "repo.git", "FAKE_NOW": "1000"}, "mark"); code != 0 {
		t.Fatalf("mark of the task's repository exit = %d, want 0:\n%s", code, out)
	}
	// The object the task used was rebuilt inside the window; the sibling still
	// carries the mark of the earlier round, written before the pod started.
	if err := os.Remove(filepath.Join(repoA, ".foreman-cache-mark")); err != nil {
		t.Fatalf("remove the task object's mark: %v", err)
	}

	out, code := cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": "sibling.git"}, "check")
	if code == 0 || strings.Contains(out, "PASS: TC09") {
		t.Fatalf("check exit = %d: the stale sibling mark passed the criterion:\n%s", code, out)
	}
	if !strings.Contains(out, "does not name the object the harness marked") {
		t.Errorf("the failure does not name the disagreement:\n%s", out)
	}
}

// TestCacheReuseCarrierKeepsTheRepositoryNameOutOfTheNodeScript: REPO_GIT travels
// as an argument to the node-side shell, so characters that shell would read as
// syntax stay data. Spliced into the script text they would be executed.
func TestCacheReuseCarrierKeepsTheRepositoryNameOutOfTheNodeScript(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 1200)
	pwned := filepath.Join(state, "pwned")
	payload := "x; touch " + pwned

	out, code := cacheReuseRun(t, bin, state, map[string]string{"REPO_GIT": payload}, "mark")
	if code != 2 {
		t.Fatalf("mark exit = %d, want the blocked code 2 for a name that matches nothing:\n%s", code, out)
	}
	if !strings.Contains(out, "no cache repository matching REPO_GIT="+payload) {
		t.Errorf("the name did not travel as data:\n%s", out)
	}
	if _, err := os.Stat(pwned); !os.IsNotExist(err) {
		t.Errorf("the repository name was executed as shell syntax (stat: %v)", err)
	}
}

// TestCacheReuseRefusesAPodOnAnotherPartitionThanTheJobs pins the discriminator
// the reuse claim needs: the first attempt's Job and the second attempt's pod
// must name one partition. A pod that ran on a different one is not evidence of
// reuse, whichever of the two is easier to read.
func TestCacheReuseRefusesAPodOnAnotherPartitionThanTheJobs(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 900)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d:\n%s", code, out)
	}
	// The pod ran on a different partition than the one the mark was written
	// into.
	pods := `{"items":[{"metadata":{"name":"pod2"},"spec":{"nodeName":"node-a","volumes":[` +
		`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-b+server=+workspace=ws"}}]},` +
		`"status":{"startTime":"1970-01-01T00:15:00Z"}}]}`
	if err := os.WriteFile(filepath.Join(state, "pods.json"), []byte(pods), 0o644); err != nil {
		t.Fatalf("write the other partition's pod: %v", err)
	}

	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 2 {
		t.Fatalf("check exit = %d, want 2 (partition mismatch):\n%s", code, out)
	}
	if !strings.Contains(out, "did not share a node cache partition") {
		t.Errorf("the block does not name the partition mismatch:\n%s", out)
	}
}

// TestCacheReuseRefusesToGuessThePartition pins the removal of the disk
// heuristic: with no Job and no captured DOMAIN the mark has no authoritative
// partition, and a look-alike directory on the node must not supply one.
func TestCacheReuseRefusesToGuessThePartition(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 900)
	if err := os.WriteFile(filepath.Join(state, "jobs.json"), []byte(`{"items":[]}`), 0o644); err != nil {
		t.Fatalf("clear the Job list: %v", err)
	}
	out, code := cacheReuseRun(t, bin, state, map[string]string{"DOMAIN": ""}, "mark")
	if code != 2 {
		t.Fatalf("mark exit = %d, want 2 (no authoritative partition):\n%s", code, out)
	}
	if !strings.Contains(out, "partition is unknown") {
		t.Errorf("the block does not name the missing partition:\n%s", out)
	}
}

// TestCacheReuseFailsWhenOnlyAnOldMarkSurvived pins the fetch attribution: a
// mark that survived on an object this attempt never fetched is not reuse: the
// attempt's own Pod names the repository it fetched.
func TestCacheReuseFailsWhenOnlyAnOldMarkSurvived(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	// The mark (1000) is before the pod's start (1200); the object survives, but
	// the second attempt's own worktree names another repository.
	state, _ := cacheReuseState(t, 1200)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d:\n%s", code, out)
	}
	// The second attempt's own Pod points at another repository: the marked
	// object survived, but this attempt never fetched it.
	linkDetachedWorktree(t, state, "pod2", "t2", "ws-ab12cd34/t2-ef567890", "other.git", ".repos/ws/other.git")
	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 1 {
		t.Fatalf("check exit = %d, want the failure code 1 (another object fetched):\n%s", code, out)
	}
	if !strings.Contains(out, "never point at the marked repository") {
		t.Errorf("the failure does not name the wrong object:\n%s", out)
	}
}

// TestCacheReuseJudgesTheAttemptsOwnRegistration pins the per-attempt check: an
// object may hold several registrations whose commondir resolves to it, and the
// one that matters is the registration TASK2 itself reported. A first valid
// entry must not answer for the attempt.
func TestCacheReuseJudgesTheAttemptsOwnRegistration(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, repo := cacheReuseState(t, 1200)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d:\n%s", code, out)
	}
	linkWorktree(t, state, "pod2", cacheReuseDomain(state), "t2", "ws-ab12cd34/t2-ef567890", "repo.git")
	// A sibling attempt's registration sorts first and is valid on its own.
	other := filepath.Join(repo, "worktrees", "wt-older")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatalf("create the sibling registration: %v", err)
	}
	if err := os.WriteFile(filepath.Join(other, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatalf("write the sibling commondir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(other, "gitdir"), []byte("/run/foreman/workspaces/ws-ab12cd34/t0-00000000/workdir/repo.git/.git\n"), 0o644); err != nil {
		t.Fatalf("write the sibling gitdir: %v", err)
	}
	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 0 {
		t.Fatalf("check exit = %d, want 0 (the attempt's own registration is the one that counts):\n%s", code, out)
	}
	// The attempt's own registration is what the verdict reads: breaking it
	// must fail even though the sibling entry is still valid.
	if err := os.WriteFile(filepath.Join(repo, "worktrees", "wt-pod2", "commondir"), []byte("../../..\n"), 0o644); err != nil {
		t.Fatalf("break the attempt's commondir: %v", err)
	}
	out, code = cacheReuseRun(t, bin, state, nil, "check")
	if code != 1 {
		t.Fatalf("check exit = %d, want 1 (the attempt's registration does not resolve to the object):\n%s", code, out)
	}
	if !strings.Contains(out, "commondir") {
		t.Errorf("the failure does not name the broken registration:\n%s", out)
	}
}

// TestCacheReuseBlocksWhenTheCollectionFails pins the read path: a fetch whose
// output is incomplete is not evidence, so the carrier blocks instead of
// judging the partial text.
func TestCacheReuseBlocksWhenTheCollectionFails(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 1200)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d:\n%s", code, out)
	}
	linkWorktree(t, state, "pod2", cacheReuseDomain(state), "t2", "ws-ab12cd34/t2-ef567890", "repo.git")
	out, code := cacheReuseRun(t, bin, state, map[string]string{"FAKE_EXEC_FAIL": "1"}, "check")
	if code != 2 {
		t.Fatalf("check exit = %d, want 2 (a failed read is not evidence):\n%s", code, out)
	}
	if !strings.Contains(out, "cannot read TASK2's own environment") {
		t.Errorf("the block does not name the failed read:\n%s", out)
	}
}

// TestCacheReuseBlocksWithoutTheDaemonsTaskRoot pins the identity source: the
// attempt's environment is read from the daemon's frozen record, never guessed
// from the task id, so a domain without the index cannot answer the question.
func TestCacheReuseBlocksWithoutTheDaemonsTaskRoot(t *testing.T) {
	bin := cacheReuseFakeBin(t)
	state, _ := cacheReuseState(t, 1200)
	if out, code := cacheReuseRun(t, bin, state, nil, "mark"); code != 0 {
		t.Fatalf("mark exit = %d:\n%s", code, out)
	}
	linkWorktree(t, state, "pod2", cacheReuseDomain(state), "t2", "ws-ab12cd34/t2-ef567890", "repo.git")
	if err := os.RemoveAll(filepath.Join(cacheReuseDomain(state), ".task_roots")); err != nil {
		t.Fatalf("remove the task-root index: %v", err)
	}
	out, code := cacheReuseRun(t, bin, state, nil, "check")
	if code != 2 {
		t.Fatalf("check exit = %d, want 2 (no formal task root):\n%s", code, out)
	}
	if !strings.Contains(out, "task-root index") {
		t.Errorf("the block does not name the missing index:\n%s", out)
	}
}
