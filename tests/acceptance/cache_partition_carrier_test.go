// TC11's live carrier under a fake kubectl/curl/date: the window is
// constructed by the pin (both tasks on one node) and the case's own criterion
// is 任务全部成功. The cases pin the verdicts:
//
//   - a task that settled failed after the window held ⇒ FAIL, carrying the
//     failed task's projection, the Job pod's container exit code and the pod
//     log (the daemon's refusal line), and never "unconstructible"/blocked;
//   - tasks on different nodes, or windows that do not overlap ⇒ blocked (the
//     case's precondition was not constructed);
//   - both completed with a clean fsck ⇒ PASS.
//
// The refused daemon is the product's shared-profile exclusion (ADR-059 裁定
// A): the carrier exists to make that observable, not to hide it as a block.
package acceptance

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

func cachePartitionCarrierPath(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate the carrier from the test source")
	}
	return filepath.Join(filepath.Dir(file), "cache_partition_fsck_cluster.sh")
}

func cachePartitionWriteExecutable(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// cachePartitionFakeBin writes the commands the carrier calls. The debug shell runs
// against a per-node directory standing in for the node filesystem.
func cachePartitionFakeBin(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	cachePartitionWriteExecutable(t, filepath.Join(bin, "kubectl"), `#!/bin/sh
set -u
case " $* " in
*" get pods "*)
	id=''
	for a in "$@"; do
		case "$a" in
		*foreman.tsic.top/task-id=*) id=${a##*task-id=} ;;
		esac
	done
	[ -n "$id" ] || { echo "fake kubectl: no task id in: $*" >&2; exit 99; }
	cat "$FAKE_PODS/$id.json" 2>/dev/null || echo '{"items":[]}'
	exit 0 ;;
*" logs deploy/foreman "*)
	cat "${FAKE_FOREMAN_LOG}"
	exit 0 ;;
*" logs "*)
	cat "${FAKE_POD_LOG}"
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
	cachePartitionWriteExecutable(t, filepath.Join(bin, "curl"), `#!/bin/sh
set -u
for a; do url=$a; done
id=${url##*/}
cat "$FAKE_TASKS/$id.json"
`)
	cachePartitionWriteExecutable(t, filepath.Join(bin, "date"), `#!/bin/sh
printf '%s\n' "${FAKE_NOW:-1000}"
`)
	return bin
}

// cachePartitionFakeCLI stands in for the fixture's multica wrapper: the carrier
// asks it for the failed task's server-side run, and an empty list is a clean
// "no record" answer.
func cachePartitionFakeCLI(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "multica-test")
	cachePartitionWriteExecutable(t, path, "#!/bin/sh\nprintf '[]\\n'\n")
	return path
}

func cachePartitionEnv(bin string, overrides map[string]string) []string {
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

// cachePartitionRun drives the carrier and returns its combined output and exit
// code. WAIT_SECONDS is zero so a case that never settles blocks immediately
// instead of sleeping through the budget.
func cachePartitionRun(t *testing.T, bin, state string, overrides map[string]string) (string, int) {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required to drive the carrier")
	}
	env := map[string]string{
		"TASK1":                  "t1",
		"TASK2":                  "t2",
		"FOREMAN_URL":            "http://foreman",
		"FOREMAN_OPS_TOKEN":      "test-ops-token",
		"FOREMAN_JOB_NAMESPACE":  "multica-agents",
		"FOREMAN_STATE_ROOT":     "/var/lib/foreman",
		"NODE_DEBUG_IMAGE":       "fake",
		"FAKE_STATE":             state,
		"FAKE_TASKS":             filepath.Join(state, "tasks"),
		"FAKE_PODS":              filepath.Join(state, "pods"),
		"FAKE_FOREMAN_LOG":       filepath.Join(state, "foreman.log"),
		"FAKE_POD_LOG":           filepath.Join(state, "pod.log"),
		"FAKE_NOW":               "1000",
		"WAIT_SECONDS":           "0",
		"POLL_SECONDS":           "0",
		"FOREMAN_CACHE_EVIDENCE": filepath.Join(state, "evidence"),
		"FOREMAN_MULTICA_TEST":   cachePartitionFakeCLI(t, state),
	}
	for key, value := range overrides {
		env[key] = value
	}
	cmd := exec.Command("sh", cachePartitionCarrierPath(t))
	cmd.Env = cachePartitionEnv(bin, env)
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

// cachePartitionState writes the projections and the Foreman log: both tasks
// terminal on node-a, TASK1 started at 10:00:00 and settled at 10:00:20,
// TASK2's Job created at 10:00:05 and settled at 10:00:07. The values a case
// moves are the results and, for the failed one, the begin fact.
func cachePartitionState(t *testing.T, task2 string) string {
	t.Helper()
	state := t.TempDir()
	for _, dir := range []string{"tasks", "pods"} {
		if err := os.MkdirAll(filepath.Join(state, dir), 0o755); err != nil {
			t.Fatalf("create %s: %v", dir, err)
		}
	}
	task1 := `{"task_id":"t1","agent_id":"a1","workspace_id":"ws","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:00Z",` +
		`"job_created_at":"2026-01-01T09:59:58Z"}`
	if err := os.WriteFile(filepath.Join(state, "tasks", "t1.json"), []byte(task1), 0o644); err != nil {
		t.Fatalf("write t1: %v", err)
	}
	if err := os.WriteFile(filepath.Join(state, "tasks", "t2.json"), []byte(task2), 0o644); err != nil {
		t.Fatalf("write t2: %v", err)
	}
	log := `{"msg":"task.terminal","task_id":"t1","ts":"2026-01-01T10:00:20Z"}` + "\n" +
		`{"msg":"task.terminal","task_id":"t2","ts":"2026-01-01T10:00:07Z"}` + "\n"
	if err := os.WriteFile(filepath.Join(state, "foreman.log"), []byte(log), 0o644); err != nil {
		t.Fatalf("write the Foreman log: %v", err)
	}
	if err := os.WriteFile(filepath.Join(state, "pod.log"),
		[]byte("daemon profile \"foreman-job\" is already running or starting\n"), 0o644); err != nil {
		t.Fatalf("write the pod log: %v", err)
	}
	return state
}

// cachePartitionRefusedPod is the second Job's pod: its agent container ended with
// exit 1, which is what the refused daemon leaves behind.
const cachePartitionRefusedPod = `{"items":[{"metadata":{"name":"fm-t2-abcde"},` +
	`"spec":{"containers":[{"name":"agent"}]},` +
	`"status":{"startTime":"2026-01-01T10:00:05Z","containerStatuses":[` +
	`{"name":"agent","state":{"terminated":{"exitCode":1,"reason":"Error"}}}]}}]}`

func TestCachePartitionCarrierFailsWhenTheSecondJobIsRefused(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"failed",` +
		`"failure_reason":"job_failed","node_name":"node-a","started_at":"",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	if err := os.WriteFile(filepath.Join(state, "pods", "t2.json"), []byte(cachePartitionRefusedPod), 0o644); err != nil {
		t.Fatalf("write the pod: %v", err)
	}
	// A failure Foreman judged itself is logged as task.failed_compensated,
	// not task.terminal: the refused daemon's Job takes that path, and the
	// carrier must read the same terminal instant from it.
	log := `{"msg":"task.terminal","task_id":"t1","ts":"2026-01-01T10:00:20Z"}` + "\n" +
		`{"msg":"task.failed_compensated","task_id":"t2","ts":"2026-01-01T10:00:07Z","failure_reason":"job_failed"}` + "\n"
	if err := os.WriteFile(filepath.Join(state, "foreman.log"), []byte(log), 0o644); err != nil {
		t.Fatalf("write the compensated terminal line: %v", err)
	}

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 1 {
		t.Fatalf("carrier exit = %d, want 1 (a decidable FAIL):\n%s", code, out)
	}
	for _, want := range []string{
		"FAIL:",
		"任务全部成功",
		"TASK2=failed",
		`daemon profile "foreman-job" is already running or starting`,
		"container=agent exit=1",
		`"result":"failed"`,
		`"failure_reason":"job_failed"`,
		"server_run:",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the FAIL does not carry %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "QA_BLOCKED") {
		t.Errorf("a constructed window and a failed task were reported as blocked:\n%s", out)
	}
}

func TestCachePartitionCarrierBlocksWhenTheTasksDidNotShareANode(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"failed",` +
		`"failure_reason":"job_failed","node_name":"node-b","started_at":"",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 2 {
		t.Fatalf("carrier exit = %d, want 2 (precondition not constructed):\n%s", code, out)
	}
	if !strings.Contains(out, "did not share a node") {
		t.Errorf("the block does not name the missing precondition:\n%s", out)
	}
}

func TestCachePartitionCarrierBlocksWhenTheWindowsDidNotOverlap(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	// TASK2's Job was created after TASK1 had already settled: the two were
	// never in flight together, so a failure would not be this case's window.
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"failed",` +
		`"failure_reason":"job_failed","node_name":"node-a","started_at":"",` +
		`"job_created_at":"2026-01-01T10:00:30Z"}`
	state := cachePartitionState(t, task2)

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 2 {
		t.Fatalf("carrier exit = %d, want 2 (window never constructed):\n%s", code, out)
	}
	if !strings.Contains(out, "not in flight together") {
		t.Errorf("the block does not name the missing window:\n%s", out)
	}
}

func TestCachePartitionCarrierPassesWhenBothCompletedAndTheCacheIsClean(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:05Z",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build the fake bare cache")
	}
	// Both attempts' pods name the partition they projected: the case joins the
	// two tasks by that fact, so a fixture with one side only could not tell a
	// shared partition from a lucky path.
	for _, id := range []string{"t1", "t2"} {
		pod := `{"items":[{"metadata":{"name":"fm-` + id + `"},"spec":{"nodeName":"node-a","volumes":[` +
			`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws"}}]},` +
			`"status":{"startTime":"2026-01-01T10:00:05Z"}}]}`
		if err := os.WriteFile(filepath.Join(state, "pods", id+".json"), []byte(pod), 0o644); err != nil {
			t.Fatalf("write %s's pod: %v", id, err)
		}
	}
	repo := filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws", ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if out, err := exec.Command("git", "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	// Both attempts fetched this repository: each registration names one of the
	// tasks the case judged, which is what attributes the object to the window.
	linkWorktree(t, state, "fm-t1", cacheReuseDomain(state), "t1", "ws-ab12cd34/t1-aa112233", "repo.git")
	linkWorktree(t, state, "fm-t2", cacheReuseDomain(state), "t2", "ws-ab12cd34/t2-bb445566", "repo.git")

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 0 {
		t.Fatalf("carrier exit = %d, want 0:\n%s", code, out)
	}
	if !strings.Contains(out, "PASS: TC11") {
		t.Errorf("the carrier does not report a pass:\n%s", out)
	}
}

// The refused pod can vanish between two looks: the first capture may hold the
// pod while its container has not written anything, the next one the exit code
// and the refusal. No capture may overwrite another, or the evidence the FAIL
// exists for would be lost to whichever look happened to be last.
func TestCachePartitionCarrierUnionsPodCapturesAcrossPolls(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"failed",` +
		`"failure_reason":"job_failed","node_name":"node-a","started_at":"",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	evidence := filepath.Join(state, "evidence")
	if err := os.MkdirAll(evidence, 0o755); err != nil {
		t.Fatalf("create the evidence dir: %v", err)
	}
	first := "pod=fm-t2-abcde\ncontainer=agent exit= reason=\nlog agent:\n"
	second := "pod=fm-t2-abcde\ncontainer=agent exit=1 reason=Error\nlog agent:\n" +
		"daemon profile \"foreman-job\" is already running or starting\n"
	if err := os.WriteFile(filepath.Join(evidence, "t2.pod.0000000001"), []byte(first), 0o644); err != nil {
		t.Fatalf("write the first capture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(evidence, "t2.pod.0000000002"), []byte(second), 0o644); err != nil {
		t.Fatalf("write the second capture: %v", err)
	}
	// The pod is gone by the time the carrier judges, so no new capture is made.
	if err := os.WriteFile(filepath.Join(state, "pods", "t2.json"), []byte(`{"items":[]}`), 0o644); err != nil {
		t.Fatalf("write the empty pod list: %v", err)
	}

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 1 {
		t.Fatalf("carrier exit = %d, want 1:\n%s", code, out)
	}
	for _, want := range []string{
		"container=agent exit=1",
		`daemon profile "foreman-job" is already running or starting`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the FAIL lost %q from an earlier capture:\n%s", want, out)
		}
	}
}

// TestCachePartitionRefusesTwoAttemptsOnDifferentPartitions pins the discriminator the
// case needs to be meaningful: two completed tasks that projected different
// node-cache partitions did not share a cache, and judging either one would
// report a pass for a window that never happened.
func TestCachePartitionRefusesTwoAttemptsOnDifferentPartitions(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:05Z",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	for id, domain := range map[string]string{
		"t1": "env=env-a+server=+workspace=ws",
		"t2": "env=env-b+server=+workspace=ws",
	} {
		pod := `{"items":[{"metadata":{"name":"fm-` + id + `"},"spec":{"nodeName":"node-a","volumes":[` +
			`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/` + domain + `"}}]},` +
			`"status":{"startTime":"2026-01-01T10:00:05Z"}}]}`
		if err := os.WriteFile(filepath.Join(state, "pods", id+".json"), []byte(pod), 0o644); err != nil {
			t.Fatalf("write %s's pod: %v", id, err)
		}
	}

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 2 {
		t.Fatalf("carrier exit = %d, want 2 (different partitions):\n%s", code, out)
	}
	if !strings.Contains(out, "did not share one node cache partition") {
		t.Errorf("the block does not name the partition mismatch:\n%s", out)
	}
}

// TestCachePartitionBlocksWhenTheObjectWasFetchedByAnotherRound pins the
// attribution rule: a clean repo this window's attempts never fetched (their
// Pods point at another repository) must not satisfy the case, whatever its
// directory time says.
func TestCachePartitionBlocksWhenTheObjectWasFetchedByAnotherRound(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:05Z",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	for _, id := range []string{"t1", "t2"} {
		pod := `{"items":[{"metadata":{"name":"fm-` + id + `"},"spec":{"nodeName":"node-a","volumes":[` +
			`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws"}}]},` +
			`"status":{"startTime":"2026-01-01T10:00:05Z"}}]}`
		if err := os.WriteFile(filepath.Join(state, "pods", id+".json"), []byte(pod), 0o644); err != nil {
			t.Fatalf("write %s's pod: %v", id, err)
		}
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build the fake bare cache")
	}
	repo := filepath.Join(state, "node-a", "host", "var", "lib", "foreman",
		"workspaces", "env=env-a+server=+workspace=ws", ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if out, err := exec.Command("git", "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	// Another round fetched this object: neither attempt of this window
	// registered a worktree in it.
	// Both attempts' Pods point at a repository the node does not hold: the
	// clean repo under this partition belongs to another round.
	// The attempts fetched a repository this node does not hold: the clean repo
	// under the partition belongs to another round.
	linkDetachedWorktree(t, state, "fm-t1", "t1", "ws-ab12cd34/t1-aa112233", "other.git", ".repos/ws/other.git")
	linkDetachedWorktree(t, state, "fm-t2", "t2", "ws-ab12cd34/t2-bb445566", "other.git", ".repos/ws/other.git")
	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 2 {
		t.Fatalf("carrier exit = %d, want 2 (no object attributed to this window):\n%s", code, out)
	}
	if !strings.Contains(out, "match this window's observed worktrees") {
		t.Errorf("the block does not name the unattributed object:\n%s", out)
	}
}

// TestCachePartitionRefusesTwoAttemptsWhoseWorktreesNameDifferentObjects pins the
// per-side attribution: two clean repositories on the node are not a shared
// cache, so the pass must read each attempt's own registration and compare the
// objects, not union the paths and fsck whichever one it finds.
func TestCachePartitionRefusesTwoAttemptsWhoseWorktreesNameDifferentObjects(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:05Z",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	for _, id := range []string{"t1", "t2"} {
		pod := `{"items":[{"metadata":{"name":"fm-` + id + `"},"spec":{"nodeName":"node-a","volumes":[` +
			`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws"}}]},` +
			`"status":{"startTime":"2026-01-01T10:00:05Z"}}]}`
		if err := os.WriteFile(filepath.Join(state, "pods", id+".json"), []byte(pod), 0o644); err != nil {
			t.Fatalf("write %s's pod: %v", id, err)
		}
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build the fake bare cache")
	}
	domain := cacheReuseDomain(state)
	for _, name := range []string{"repo.git", "other.git"} {
		repo := filepath.Join(domain, ".repos", "ws", name)
		if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
			t.Fatalf("create the cache tree: %v", err)
		}
		if out, err := exec.Command("git", "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
			t.Fatalf("git init --bare %s: %v\n%s", name, err, out)
		}
	}
	linkWorktree(t, state, "fm-t1", domain, "t1", "ws-ab12cd34/t1-aa112233", "repo.git")
	linkWorktree(t, state, "fm-t2", domain, "t2", "ws-ab12cd34/t2-bb445566", "other.git")

	out, code := cachePartitionRun(t, bin, state, nil)
	if code == 0 {
		t.Fatalf("two attempts on different objects passed as a shared cache:\n%s", out)
	}
	if !strings.Contains(out, "different objects") {
		t.Errorf("the verdict does not name the split objects:\n%s", out)
	}
}

// TestCachePartitionBlocksWhenOneAttemptReportsTwoWorktrees pins the per-attempt
// count: one attempt with two registrations cannot show that both attempts share
// one object, so it blocks rather than picking one.
func TestCachePartitionBlocksWhenOneAttemptReportsTwoWorktrees(t *testing.T) {
	bin := cachePartitionFakeBin(t)
	task2 := `{"task_id":"t2","agent_id":"a1","state":"terminal","result":"completed",` +
		`"node_name":"node-a","started_at":"2026-01-01T10:00:05Z",` +
		`"job_created_at":"2026-01-01T10:00:05Z"}`
	state := cachePartitionState(t, task2)
	for _, id := range []string{"t1", "t2"} {
		pod := `{"items":[{"metadata":{"name":"fm-` + id + `"},"spec":{"nodeName":"node-a","volumes":[` +
			`{"name":"workspaces","hostPath":{"path":"/var/lib/foreman/workspaces/env=env-a+server=+workspace=ws"}}]},` +
			`"status":{"startTime":"2026-01-01T10:00:05Z"}}]}`
		if err := os.WriteFile(filepath.Join(state, "pods", id+".json"), []byte(pod), 0o644); err != nil {
			t.Fatalf("write %s's pod: %v", id, err)
		}
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required to build the fake bare cache")
	}
	domain := cacheReuseDomain(state)
	repo := filepath.Join(domain, ".repos", "ws", "repo.git")
	if err := os.MkdirAll(filepath.Dir(repo), 0o755); err != nil {
		t.Fatalf("create the cache tree: %v", err)
	}
	if out, err := exec.Command("git", "init", "-q", "--bare", repo).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v\n%s", err, out)
	}
	linkWorktree(t, state, "fm-t1", domain, "t1", "ws-ab12cd34/t1-aa112233", "repo.git")
	linkWorktree(t, state, "fm-t2", domain, "t2", "ws-ab12cd34/t2-bb445566", "repo.git")
	// A second checkout in the same attempt environment.
	second := filepath.Join(domain, "ws-ab12cd34", "t2-bb445566", "workdir", "second.git")
	if err := os.MkdirAll(second, 0o755); err != nil {
		t.Fatalf("create the second worktree: %v", err)
	}
	if err := os.WriteFile(filepath.Join(second, ".git"),
		[]byte("gitdir: /run/foreman/workspaces/.repos/ws/repo.git/worktrees/wt-second\n"), 0o644); err != nil {
		t.Fatalf("write the second worktree: %v", err)
	}

	out, code := cachePartitionRun(t, bin, state, nil)
	if code != 2 {
		t.Fatalf("carrier exit = %d, want 2 (one attempt reports two registrations):\n%s", code, out)
	}
	if !strings.Contains(out, "want exactly one") {
		t.Errorf("the block does not name the per-attempt count:\n%s", out)
	}
}
