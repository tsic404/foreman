// wire.sh has two jobs the earlier preflight test cannot see: it must remove
// every legacy workspace input (including valueFrom-backed entries) and it
// must carry the instance's emptyDir facts across its own scale-to-zero. The
// stubs below keep the patch body and the snapshot bytes so the two runs a
// cold-start then a rerun are judged by what actually crossed the boundary.
package testinfra

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

const wireKubectlStub = `#!/bin/sh
set -eu
printf '%s\n' "$*" >>"$STUB_KUBECTL_CALLS"
case " $* " in
*" get deploy $TEST_MULTICA_INSTANCE -o name "*)
	printf 'deployment.apps/%s\n' "$TEST_MULTICA_INSTANCE"
	;;
*" get deploy $TEST_MULTICA_INSTANCE -o jsonpath={.spec.template.spec.containers[0].name} "*)
	printf '%s' "$TEST_MULTICA_INSTANCE"
	;;
*" get deploy $TEST_MULTICA_INSTANCE -o jsonpath={.spec.replicas} "*)
	printf '1'
	;;
*" get deploy $TEST_MULTICA_INSTANCE -o json "*)
	printf '{"spec":{"selector":{"matchLabels":{"app.kubernetes.io/name":"foreman"}}}}'
	;;
*" get deploy $TEST_MULTICA_INSTANCE -o jsonpath={.spec.selector.matchLabels} "*)
	printf '{"app.kubernetes.io/name":"foreman"}'
	;;
*" get pod -l app.kubernetes.io/name=foreman -o name "*)
	if [ -f "$STUB_STATE/started" ]; then
		printf 'pod/foreman-new\n'
	else
		printf 'pod/foreman-old\n'
	fi
	;;
*" exec pod/foreman-old -- cat /var/lib/foreman/catalog-sources.json"*)
	printf '[{"ID":"test-multica","URL":"http://test-multica-server.multica-test.svc:8080","CredentialRef":"test-multica"}]'
	;;
*" exec pod/foreman-old -- sh -c "*|*" exec pod/foreman-new -- sh -c "*)
	# Run the probe script for real against a stub state root, so the case
	# judges the script's exit status (the bug: a missing last entry decided
	# it) and not a canned answer.
	root="$STUB_STATE/root/var/lib/foreman"
	mkdir -p "$root"
	if [ "${STUB_STATE_FILES+x}" = x ]; then
		for name in $STUB_STATE_FILES; do touch "$root/$name"; done
	else
		for name in catalog-sources.json cli-releases.json agent-configs.json; do touch "$root/$name"; done
	fi
	script=
	for arg in "$@"; do
		case $arg in
		*"catalog-sources.json"*) script=$arg ;;
		esac
	done
	[ -n "$script" ] || exit 1
	printf '%s' "$script" | sed "s#/var/lib/foreman#$root#g" >"$STUB_STATE/probe.sh"
	sh "$STUB_STATE/probe.sh"
	;;
*" exec pod/foreman-old -- tar "*|*" exec pod/foreman-new -- tar "*)
	cat "$STUB_STATE/snapshot.tar"
	;;
*" exec -i pod/foreman-new -- tar "*)
	cat >"$STUB_STATE/restored"
	;;
*" get secret $TEST_MULTICA_INSTANCE_SECRET -o jsonpath={.data.FOREMAN_OPS_TOKEN} "*)
	printf 'b3BzLXRva2Vu'
	;;
*" get secret $TEST_MULTICA_INSTANCE_SECRET -o name "*)
	printf 'secret/%s\n' "$TEST_MULTICA_INSTANCE_SECRET"
	;;
*" scale deploy $TEST_MULTICA_INSTANCE --replicas=0 "*)
	;;
*" scale deploy $TEST_MULTICA_INSTANCE --replicas=1 "*)
	: >"$STUB_STATE/started"
	;;
*" rollout status deploy $TEST_MULTICA_INSTANCE "*)
	;;
*" wait --for=delete pod -l app.kubernetes.io/name=foreman "*|*" wait --for=condition=Ready pod -l app.kubernetes.io/name=foreman "*)
	;;
*" patch deploy $TEST_MULTICA_INSTANCE "*)
	while [ $# -gt 0 ]; do
		case $1 in
		-p) printf '%s' "$2" >"$STUB_STATE/patch.json"; shift 2 ;;
		*) shift ;;
		esac
	done
	;;
*" patch secret $TEST_MULTICA_INSTANCE_SECRET "*)
	while [ $# -gt 0 ]; do
		case $1 in
		--patch-file) cat "$2" >"$STUB_STATE/secret-patch.json"; shift 2 ;;
		*) shift ;;
		esac
	done
	;;
*" get pod -l app.kubernetes.io/name=foreman -o jsonpath={.items[0].status.containerStatuses[0].restartCount}"*)
	cat "$STUB_STATE/restart-count" 2>/dev/null || printf '0'
	;;
*" exec deploy/$TEST_MULTICA_INSTANCE -- sh -c kill 1 "*)
	count=$(cat "$STUB_STATE/restart-count" 2>/dev/null || printf '0')
	printf '%s' "$((count + 1))" >"$STUB_STATE/restart-count"
	;;
*" port-forward pod/foreman-new "*|*" port-forward pod/foreman-old "*)
	# The stub answers like a confirmed tunnel only when the case wants one;
	# the failure case leaves the log empty and exits, which is what a busy
	# loopback port or a refused forward looks like.
	if [ "${STUB_TUNNEL_FAILS:-}" = 1 ]; then
		printf 'Unable to listen on port 18081: bind: address already in use\n'
		exit 1
	fi
	: >"$STUB_STATE/tunnel-open"
	printf 'Forwarding from 127.0.0.1:18081 -> 8081\n' >>"$TEST_MULTICA_TUNNEL_LOG"
	printf 'Forwarding from [::1]:18081 -> 8081\n' >>"$TEST_MULTICA_TUNNEL_LOG"
	printf '%s\n' "$$" >"$STUB_STATE/tunnel-pid"
	# A loss after confirmation must kill the run-owned forward; otherwise
	# subsequent curl calls would still reach a port this run no longer owns.
	if [ "${STUB_TUNNEL_DROPS:-}" = 1 ]; then
		while [ ! -f "$STUB_STATE/agent-config.json" ]; do sleep 0.1; done
		rm -f "$STUB_STATE/tunnel-pid"
		exit 0
	fi
	if [ -f "$STUB_STATE/tunnel-open" ]; then
		: >"$STUB_STATE/tunnel-open"
		sleep 60
	fi
	if [ "${STUB_TUNNEL_SILENT:-}" = 1 ]; then
		# The forward is confirmed and its listener stays ours, but it never
		# logs a connection: the bearer would go somewhere else.
		sleep 60
	fi
	if [ "${STUB_TUNNEL_DROPS:-}" != 1 ]; then
		while [ ! -f "$STUB_STATE/stop-tunnel" ]; do sleep 0.05; done
	fi
	;;
*)
	printf 'wire kubectl stub: unexpected call: %s\n' "$*" >&2
	exit 1
	;;
esac
`

const wireCurlStub = `#!/bin/sh
set -eu
printf '%s\n' "$*" >>"$STUB_CURL_CALLS"
method=GET
url=
out=
write=
body=
_raw="$*"
while [ $# -gt 0 ]; do
	case $1 in
	-X) method=$2; shift 2 ;;
	--config|-H|-m) shift 2 ;;
	--proxy|--max-redirs|--noproxy) shift 2 ;;
	--no-location) shift ;;
	-q) shift ;;
	-d) body=$2; shift 2 ;;
	-o) out=$2; shift 2 ;;
	-w) write=$2; shift 2 ;;
	*://*) url=$1; shift ;;
	*) shift ;;
	esac
done
case "$_raw" in
*127.0.0.1*)
	if [ "${STUB_TUNNEL_SILENT:-}" != 1 ]; then
		printf 'Handling connection for 18081\n' >>"$STUB_TUNNEL_LOG"
	fi
	;;
esac
case "$method $url" in
*"/api/me")
	if [ -n "$write" ]; then printf '200'; fi
	;;
*"/admin/servers")
	if [ "$out" = /dev/null ]; then
		if [ -n "$write" ]; then printf '200'; fi
	else
		printf '[{"server_id":"test-multica","url":"http://test-multica-server.multica-test.svc:8080"}]'
	fi
	;;
*"/admin/agent-configs/test-multica/workspace-1/omp?profile="*)
	printf '{"revision":3}'
	;;
*"/admin/agent-configs/"*)
	printf '%s' "$body" >"$STUB_STATE/agent-config.json"
	if [ "${STUB_TUNNEL_DROPS:-}" = 1 ]; then
		sleep 1
	fi
	if [ "$out" = /dev/null ]; then
		if [ -n "$write" ]; then printf '200'; fi
	fi
	;;
*"/api/runtimes?workspace_id=workspace-1")
	# A rerun's readback must reject the row the previous pass left: that row
	# is offline and carries the last_seen_at wire.sh already saw. Until this
	# round's second restart (the one that loads the revision) the stub keeps
	# reporting it, so a readback that only matched the row key would stop here
	# and be wrong. The row id is reused on purpose: the upsert keeps it, so
	# the freshness proof has to be the heartbeat, not a new id.
	count=$(cat "$STUB_STATE/restart-count" 2>/dev/null || printf '0')
	if [ "${STUB_STALE_BOUNDARY:-}" = 1 ]; then
		count=0
	fi
	seen=$(date -u -d "+$count seconds" +%Y-%m-%dT%H:%M:%SZ)
	if [ "$count" -ge 2 ] && [ $((count % 2)) -eq 0 ]; then
		printf '[{"id":"runtime-1","workspace_id":"workspace-1","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online","last_seen_at":"%s"}]' "$seen"
	else
		printf '[{"id":"runtime-1","workspace_id":"workspace-1","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"offline","last_seen_at":"%s"}]' "$seen"
	fi
	;;
*)
	printf 'wire curl stub: unexpected call: %s %s\n' "$method" "$url" >&2
	exit 1
	;;
esac
`

type wireRun struct {
	err      error
	stderr   string
	patch    map[string]any
	agentCfg map[string]any
	restored string
	curlArgs string
	restarts string
}

// TestWireColdStartAndRerunInTheSameEnvironment is the two-pass case the
// reviewer asked for: one sandbox, one snapshot file, one stub state, wired
// twice. The first pass is the cold start (no prior runtime row). The second
// pass runs against exactly what the first left — the same snapshot path, the
// same prior row — so the rerun branch and the freshness requirement are
// exercised against real leftovers instead of a fresh t.TempDir().
func TestWireColdStartAndRerunInTheSameEnvironment(t *testing.T) {
	dir := t.TempDir()

	first := runWire(t, dir)
	if first.err != nil {
		t.Fatalf("first wire.sh did not finish: %v\n--- stderr ---\n%s", first.err, first.stderr)
	}
	if !strings.Contains(first.restored, "catalog-sources.json") || !strings.Contains(first.restored, "test-multica") {
		t.Errorf("restored state does not carry the saved catalog: %q", first.restored)
	}
	if first.agentCfg["profile"] != "44444444-4444-4444-8444-444444444444" {
		t.Errorf("agent-config profile = %v, want the profile id\n--- curl calls ---\n%s", first.agentCfg["profile"], first.curlArgs)
	}
	if !strings.Contains(first.stderr, "runtime registered upstream") {
		t.Errorf("wire.sh did not read the runtime back:\n%s", first.stderr)
	}
	// Both restarts must have happened: the first makes the restored catalog
	// readable to the admin surface, the second loads the revision it just
	// accepted. One restart leaves the second half of the path unproven.
	if first.restarts != "2" {
		t.Errorf("container restarted %s times, want 2 (restored facts, then the revision)", first.restarts)
	}
	if !strings.Contains(first.curlArgs, "/api/runtimes?workspace_id=workspace-1") {
		t.Errorf("wire.sh did not read the runtime list for the fixture workspace:\n%s", first.curlArgs)
	}
	if strings.Contains(first.curlArgs, "b3BzLXRva2Vu") || strings.Contains(first.curlArgs, "ops-token") {
		t.Errorf("the operations token appears in curl argv:\n%s", first.curlArgs)
	}
	// The authenticated calls must have disabled the host's proxy and default
	// config, or a .curlrc/http_proxy could redirect the bearer elsewhere.
	if !strings.Contains(first.curlArgs, "--noproxy") {
		t.Errorf("wire.sh did not disable proxies on its authenticated calls:\n%s", first.curlArgs)
	}
	assertLegacyDeletes(t, first.patch)
	// The tunnel must have been confirmed before the first credential-bearing
	// request: the stub only writes this marker from its port-forward branch.
	if _, err := os.Stat(filepath.Join(dir, "state", "tunnel-open")); err != nil {
		t.Errorf("wire.sh never confirmed the operations tunnel: %v", err)
	}

	second := runWire(t, dir)
	if second.err != nil {
		t.Fatalf("rerun wire.sh did not finish: %v\n--- stderr ---\n%s", second.err, second.stderr)
	}
	if !strings.Contains(second.restored, "catalog-sources.json") || !strings.Contains(second.restored, "test-multica") {
		t.Errorf("rerun restored state does not carry the first pass's catalog: %q", second.restored)
	}
	if second.agentCfg["profile"] != "44444444-4444-4444-8444-444444444444" {
		t.Errorf("rerun wrote profile %v, want the fixture profile", second.agentCfg["profile"])
	}
	if !strings.Contains(second.stderr, "runtime registered upstream") {
		t.Errorf("rerun did not read the runtime back:\n%s", second.stderr)
	}
	// The rerun must have rejected the offline prior row and waited for the
	// fresh online one; the stub only serves that after the rerun's second
	// restart. The counter is cumulative in this sandbox, so the rerun adds
	// exactly two restarts to the two the cold start already made.
	if second.restarts != "4" {
		t.Errorf("restart count after rerun = %s, want 4 (two per pass)", second.restarts)
	}
	assertLegacyDeletes(t, second.patch)
}

// TestWireRefusesToSendCredentialsBeforeTheTunnelConfirms: when the forward
// cannot bind, the run must stop with no authenticated request at all. A
// harness that fell through would hand the deployment-wide bearer to whatever
// answered on the port.
func TestWireRefusesToSendCredentialsBeforeTheTunnelConfirms(t *testing.T) {
	dir := t.TempDir()
	run := runWireWithEnv(t, dir, map[string]string{"STUB_TUNNEL_FAILS": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh finished with a failed tunnel:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "never confirmed") {
		t.Errorf("wire.sh did not report the unconfirmed tunnel:\n%s", run.stderr)
	}
	if strings.Contains(run.curlArgs, "/admin/") || strings.Contains(run.curlArgs, "18081") {
		t.Errorf("wire.sh sent an operations request without a confirmed tunnel:\n%s", run.curlArgs)
	}
}

// TestWireStopsAfterTheTunnelDrops: the tunnel is confirmed, the PUT succeeds,
// then the forward exits. Every later authenticated call must be refused
// before it is sent, so the stale loopback port can never receive the bearer.
func TestWireStopsAfterTheTunnelDrops(t *testing.T) {
	dir := t.TempDir()
	run := runWireWithEnv(t, dir, map[string]string{"STUB_TUNNEL_DROPS": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh finished after its tunnel was lost:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "tunnel") || !strings.Contains(run.stderr, "no longer owns") {
		t.Errorf("wire.sh did not report the lost tunnel:\n%s", run.stderr)
	}
	if strings.Contains(run.curlArgs, "?profile=") {
		t.Errorf("wire.sh sent the revision read-back after the tunnel died:\n%s", run.curlArgs)
	}
}

// TestWireRejectsAnEntryRowWithoutABaseline: a prior row with no heartbeat
// cannot be treated as a cold start. The check must fail at wire.sh entry,
// before the snapshot, stop or any state is touched.
func TestWireRejectsAnEntryRowWithoutABaseline(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "restart-count"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWireWithEnv(t, dir, map[string]string{"STUB_BASELINE_MISSING": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh accepted a prior row with no baseline:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "no usable baseline") {
		t.Errorf("wire.sh did not report the missing baseline:\n%s", run.stderr)
	}
	if strings.Contains(run.stderr, "saved instance state") || strings.Contains(run.stderr, "stopped foreman") {
		t.Errorf("wire.sh touched state before rejecting the baseline:\n%s", run.stderr)
	}
}

// TestWireRefusesAPortOwnedByAnotherProcess: the forward is confirmed and its
// process is still alive, but by the time curl would connect the loopback port
// is held by someone else. The bearer must not leave this run's channel: no
// authenticated request may be sent.
func TestWireRefusesAPortOwnedByAnotherProcess(t *testing.T) {
	dir := t.TempDir()
	run := runWireWithEnv(t, dir, map[string]string{"STUB_TUNNEL_PORT_STOLEN": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh sent credentials through a foreign port:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "no longer owns") {
		t.Errorf("wire.sh did not report the foreign port owner:\n%s", run.stderr)
	}
	if strings.Contains(run.curlArgs, "/admin/") || strings.Contains(run.curlArgs, "18081") {
		t.Errorf("an authenticated request left the run's channel:\n%s", run.curlArgs)
	}
}

// TestWireRefusesAConfirmedTunnelThatNeverCarriesTheRequest: the forward is
// confirmed and the loopback port is still owned by this run's pid, but the
// kubectl log records no Handling connection for the request. The bearer must
// not be accepted from another channel.
func TestWireRefusesAConfirmedTunnelThatNeverCarriesTheRequest(t *testing.T) {
	dir := t.TempDir()
	run := runWireWithEnv(t, dir, map[string]string{"STUB_TUNNEL_SILENT": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh accepted a response from a tunnel that carried no request:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "did not carry this request") {
		t.Errorf("wire.sh did not report the unconfirmed request channel:\n%s", run.stderr)
	}
}

// TestWireRejectsAStaleHeartbeatInTheBoundarySecond: the final restart leaves
// the old heartbeat in the same second as the boundary, and no new process
// heartbeat arrives. A >= comparison would report success for the old row.
func TestWireRejectsAStaleHeartbeatInTheBoundarySecond(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "restart-count"), []byte("2"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWireWithEnv(t, dir, map[string]string{"STUB_STALE_BOUNDARY": "1"})
	if run.err == nil {
		t.Fatalf("wire.sh accepted a heartbeat from the boundary second:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "unique fresh online") {
		t.Errorf("wire.sh did not report the stale heartbeat:\n%s", run.stderr)
	}
}

// TestWireSnapshotsAnEmptyOrPartialState: a round that has written no facts,
// or wrote only some of them, is a legal state. The probe reports what exists
// and still exits 0 — a missing last entry must not be read as a failed
// backup. The empty case takes no snapshot at all; the partial case does.
func TestWireSnapshotsAnEmptyOrPartialState(t *testing.T) {
	empty := runWireWithEnv(t, t.TempDir(), map[string]string{"STUB_STATE_FILES": ""})
	if empty.err != nil {
		t.Fatalf("wire.sh failed on an empty state root: %v\n--- stderr ---\n%s", empty.err, empty.stderr)
	}
	if strings.Contains(empty.stderr, "saved instance state") {
		t.Errorf("wire.sh reported a snapshot for an empty state root:\n%s", empty.stderr)
	}

	partial := runWireWithEnv(t, t.TempDir(), map[string]string{
		"STUB_STATE_FILES": "catalog-sources.json agent-configs.json",
	})
	if partial.err != nil {
		t.Fatalf("wire.sh failed on a partial state root: %v\n--- stderr ---\n%s", partial.err, partial.stderr)
	}
	if !strings.Contains(partial.stderr, "saved instance state") {
		t.Errorf("wire.sh did not snapshot a partial state root:\n%s", partial.stderr)
	}
	if !strings.Contains(partial.restored, "catalog-sources.json") {
		t.Errorf("restored %q, want the partial snapshot catalog", partial.restored)
	}
}

// TestWirePatchRemovesValueFromAndManifestInputs applies the captured patch
// through the same strategic-merge implementation kubectl uses. A base
// Deployment carries every legacy spelling, including a ConfigMap valueFrom;
// the merged result must contain none of them.
func TestWirePatchRemovesValueFromAndManifestInputs(t *testing.T) {
	run := runWire(t, t.TempDir())
	if run.err != nil {
		t.Fatalf("wire.sh did not finish: %v\n--- stderr ---\n%s", run.err, run.stderr)
	}
	base := appsv1.Deployment{
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "foreman",
						Env: []corev1.EnvVar{
							{Name: "FOREMAN_WORKSPACES", ValueFrom: &corev1.EnvVarSource{
								ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
									LocalObjectReference: corev1.LocalObjectReference{Name: "legacy-workspaces"},
									Key:                  "workspaces.json",
								},
							}},
							{Name: "FOREMAN_WORKSPACES_FILE", Value: "/legacy/workspaces.json"},
							{Name: "FOREMAN_WORKSPACES_MANIFEST", Value: `["legacy"]`},
							{Name: "FOREMAN_WORKSPACES_MANIFEST_FILE", Value: "/legacy/manifest.json"},
						},
					}},
				},
			},
		},
	}
	baseJSON, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	patchJSON, err := json.Marshal(run.patch)
	if err != nil {
		t.Fatal(err)
	}
	mergedJSON, err := strategicpatch.StrategicMergePatch(baseJSON, patchJSON, appsv1.Deployment{})
	if err != nil {
		t.Fatalf("apply the strategic merge: %v", err)
	}
	var merged appsv1.Deployment
	if err := json.Unmarshal(mergedJSON, &merged); err != nil {
		t.Fatalf("decode the merged Deployment: %v", err)
	}
	env := merged.Spec.Template.Spec.Containers[0].Env
	byName := map[string]corev1.EnvVar{}
	for _, entry := range env {
		byName[entry.Name] = entry
	}
	for _, name := range []string{
		"FOREMAN_WORKSPACES", "FOREMAN_WORKSPACES_FILE",
		"FOREMAN_WORKSPACES_MANIFEST", "FOREMAN_WORKSPACES_MANIFEST_FILE",
	} {
		if _, ok := byName[name]; ok {
			t.Errorf("%s survived the strategic merge: %+v", name, byName[name])
		}
	}
	if got := byName["MULTICA_WORKSPACE_ID"].Value; got != "workspace-1" {
		t.Errorf("MULTICA_WORKSPACE_ID = %q, want the test workspace", got)
	}
	if got := byName["FOREMAN_DAEMON_ID"].Value; got != "foreman-test-multica" {
		t.Errorf("FOREMAN_DAEMON_ID = %q, want the fixture daemon", got)
	}
}

func assertLegacyDeletes(t *testing.T, patch map[string]any) {
	t.Helper()
	spec, _ := patch["spec"].(map[string]any)
	template, _ := spec["template"].(map[string]any)
	podSpec, _ := template["spec"].(map[string]any)
	containers, _ := podSpec["containers"].([]any)
	if len(containers) != 1 {
		t.Fatalf("patch carries %d containers, want 1: %v", len(containers), patch)
	}
	container, _ := containers[0].(map[string]any)
	env, _ := container["env"].([]any)
	seen := map[string]bool{}
	for _, raw := range env {
		entry := raw.(map[string]any)
		name, _ := entry["name"].(string)
		if patchValue, ok := entry["$patch"]; ok {
			seen[name] = patchValue == "delete"
			if _, hasValue := entry["value"]; hasValue {
				t.Errorf("%s carries both $patch and value: %v", name, entry)
			}
		}
	}
	for _, name := range []string{
		"FOREMAN_WORKSPACES", "FOREMAN_WORKSPACES_FILE",
		"FOREMAN_WORKSPACES_MANIFEST", "FOREMAN_WORKSPACES_MANIFEST_FILE",
	} {
		if !seen[name] {
			t.Errorf("%s is not removed with $patch: delete", name)
		}
	}
}

func runWire(t *testing.T, dir string) wireRun {
	return runWireWithEnv(t, dir, nil)
}

func runWireWithEnv(t *testing.T, dir string, extra map[string]string) wireRun {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	binDir := filepath.Join(dir, "bin")
	entryDir := filepath.Join(dir, "test-multica")
	homeDir := filepath.Join(dir, "home")
	stateDir := filepath.Join(dir, "state")
	profileDir := filepath.Join(homeDir, ".multica", "profiles", "test-multica")
	for _, d := range []string{binDir, entryDir, stateDir, profileDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("create %s: %v", d, err)
		}
	}
	writeExecutable(t, filepath.Join(binDir, "kubectl"), wireKubectlStub)
	writeExecutable(t, filepath.Join(binDir, "curl"), wireCurlStub)
	// ss reports the listener owner. The stub answers for this run's pid unless
	// the case drops the forward before connect, when the port has no owner.
	writeExecutable(t, filepath.Join(binDir, "ss"), `#!/bin/sh
set -eu
if [ "${STUB_TUNNEL_PORT_STOLEN:-}" = 1 ]; then
	exit 0
fi
owner=$(cat "$STUB_STATE/tunnel-pid" 2>/dev/null || printf 0)
printf 'LISTEN 0 4096 127.0.0.1:18081 0.0.0.0:* users:(("kubectl",pid=%s,fd=3))\n' "$owner"
`)
	for _, name := range []string{"wire.sh", "lib.sh"} {
		body, err := os.ReadFile(filepath.Join(libDir, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		writeExecutable(t, filepath.Join(entryDir, name), string(body))
	}
	writeExecutable(t, filepath.Join(entryDir, "selfcheck.sh"), "#!/bin/sh\nexit 0\n")
	writeExecutable(t, filepath.Join(entryDir, "pin-node.sh"), "#!/bin/sh\nexit 0\n")
	// The CLI answers the prior-row probe with the row an earlier pass left:
	// wire.sh must then demand a different id, not just a matching key.
	writeExecutable(t, filepath.Join(entryDir, "multica-test"), `#!/bin/sh
case "$*" in
*'runtime list'*)
	count=$(cat "$STUB_STATE/restart-count" 2>/dev/null || printf '0')
	if [ "$count" -eq 0 ]; then printf '[]'; exit 0; fi
	if [ "${STUB_BASELINE_MISSING:-}" = 1 ]; then
		printf '[{"id":"runtime-1","workspace_id":"workspace-1","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]'
		exit 0
	fi
	printf '[{"id":"runtime-1","workspace_id":"workspace-1","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"offline","last_seen_at":"2020-11-29T00:00:%02dZ"}]' "$count"
	;;
*) exit 0 ;;
esac
`)
	profile := `{"server_url":"http://server.test.local:8080","app_url":"http://entry.test.local:30300","token":"test-token","workspace_id":"workspace-1"}`
	if err := os.WriteFile(filepath.Join(profileDir, "config.json"), []byte(profile+"\n"), 0o600); err != nil {
		t.Fatalf("write the CLI profile: %v", err)
	}
	fixturePath := filepath.Join(dir, "agent-config.json")
	fixture := `{"server_url":"http://test-multica-server.multica-test.svc:8080/","workspace_id":"workspace-1","profile":"44444444-4444-4444-8444-444444444444"}`
	if err := os.WriteFile(fixturePath, []byte(fixture), 0o600); err != nil {
		t.Fatalf("write the agent-config fixture: %v", err)
	}
	snapshotPath := filepath.Join(dir, "state.tar")
	// The snapshot helper repacks the pod's tar, so the stub must serve a real
	// tar with the registered source instead of a canned byte string.
	sourceDir := filepath.Join(dir, "source")
	if err := os.MkdirAll(sourceDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourceDir, "catalog-sources.json"),
		[]byte(`[{"ID":"test-multica","URL":"http://test-multica-server.multica-test.svc:8080","CredentialRef":"test-multica"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	cmdTar := exec.Command("tar", "-C", sourceDir, "-cf", filepath.Join(stateDir, "snapshot.tar"), "catalog-sources.json")
	if out, err := cmdTar.CombinedOutput(); err != nil {
		t.Fatalf("build the stub snapshot: %v\n%s", err, out)
	}
	// The snapshot helper publishes a manifest with a digest of every archived
	// file. Build it here too, so the restore verifies the same bytes it saved.
	catalogBytes, err := os.ReadFile(filepath.Join(sourceDir, "catalog-sources.json"))
	if err != nil {
		t.Fatal(err)
	}
	catalogSum := sha256.Sum256(catalogBytes)
	manifest := fmt.Sprintf(
		`{"namespace":"foreman","instance":"foreman","access_url":"http://test-multica-server.multica-test.svc:8080","source_ids":["test-multica"],"digests":%q}`,
		hex.EncodeToString(catalogSum[:])+"  catalog-sources.json\n")
	if err := os.WriteFile(filepath.Join(dir, "state.tar.meta"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	curlCalls := filepath.Join(dir, "curl.calls")
	cmd := exec.Command("sh", filepath.Join(entryDir, "wire.sh"))
	cmd.Dir = dir
	stubEnv := map[string]string{
		"STUB_STATE":                        stateDir,
		"TEST_MULTICA_TUNNEL_LOG":           filepath.Join(stateDir, "tunnel.log"),
		"STUB_TUNNEL_LOG":                   filepath.Join(stateDir, "tunnel.log"),
		"STUB_KUBECTL_CALLS":                filepath.Join(dir, "kubectl.calls"),
		"STUB_CURL_CALLS":                   curlCalls,
		"TEST_MULTICA_PROFILE":              "test-multica",
		"TEST_MULTICA_SERVER_URL":           "http://server.test.local:8080",
		"TEST_MULTICA_ACCESS_URL":           "http://test-multica-server.multica-test.svc:8080/",
		"TEST_MULTICA_INSTANCE_NS":          "foreman",
		"TEST_MULTICA_INSTANCE":             "foreman",
		"TEST_MULTICA_INSTANCE_SECRET":      "foreman-secret",
		"TEST_MULTICA_FOREMAN_DAEMON_ID":    "foreman-test-multica",
		"TEST_MULTICA_AGENT_CONFIG_FIXTURE": fixturePath,
		"TEST_MULTICA_STATE_SNAPSHOT":       snapshotPath,
		"TEST_MULTICA_KUBECTL_RETRIES":      "1",
	}
	for k, v := range extra {
		stubEnv[k] = v
	}
	cmd.Env = envWith(
		map[string]string{
			"PATH":   binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"HOME":   homeDir,
			"TMPDIR": dir,
		},
		stubEnv,
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	run := wireRun{err: cmd.Run()}
	_ = os.WriteFile(filepath.Join(stateDir, "stop-tunnel"), nil, 0o600)
	run.stderr = stderr.String()
	if body, err := os.ReadFile(filepath.Join(stateDir, "patch.json")); err == nil {
		if err := json.Unmarshal(body, &run.patch); err != nil {
			t.Errorf("decode the Deployment patch: %v\n%s", err, body)
		}
	}
	if body, err := os.ReadFile(filepath.Join(stateDir, "agent-config.json")); err == nil {
		_ = json.Unmarshal(body, &run.agentCfg)
	}
	if body, err := os.ReadFile(filepath.Join(stateDir, "restored")); err == nil {
		run.restored = string(body)
	}
	if body, err := os.ReadFile(filepath.Join(stateDir, "restart-count")); err == nil {
		run.restarts = string(body)
	}
	if body, err := os.ReadFile(curlCalls); err == nil {
		run.curlArgs = string(body)
	}
	return run
}
