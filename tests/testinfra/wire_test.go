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
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

const wireKubectlStub = `#!/bin/sh
set -eu
_listener_pid=
cleanup_listener() {
	if [ -n "$_listener_pid" ]; then
		kill "$_listener_pid" 2>/dev/null || true
		wait "$_listener_pid" 2>/dev/null || true
		_listener_pid=
	fi
}
trap cleanup_listener EXIT
trap 'cleanup_listener; exit 0' TERM INT HUP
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
*" get deploy $TEST_MULTICA_INSTANCE -o jsonpath="*FOREMAN_AGENT_CONFIG_STATE_FILE*)
	printf '/var/lib/foreman/agent-configs.json'
	;;
*" get deploy $TEST_MULTICA_INSTANCE -o jsonpath="*FOREMAN_STATE_ROOT*)
	printf '/var/lib/foreman'
	;;
*" get deploy test-multica-scripted -o jsonpath="*)
	printf 'fixture:deterministic'
	;;
*" create secret generic "*)
	secret_name= secret_ns= from= dry_run=0
	while [ $# -gt 0 ]; do
		case $1 in
		-n) secret_ns=$2; shift 2 ;;
		--from-file=*) from=${1#--from-file=}; shift ;;
		--dry-run=client) dry_run=1; shift ;;
		-o) shift 2 ;;
		create|secret|generic) shift ;;
		-*) shift ;;
		*) secret_name=$1; shift ;;
		esac
	done
	if [ "$dry_run" -ne 1 ]; then
		marker="$STUB_STATE/created-secret-$secret_ns-$secret_name"
		if [ -f "$marker" ]; then
			printf 'Error from server (AlreadyExists): secrets "%s" already exists\n' "$secret_name" >&2
			exit 1
		fi
		: >"$marker"
		printf 'secret/%s created\n' "$secret_name"
		exit 0
	fi
	key=${from%%=*}
	path=${from#*=}
	cp "$path" "$STUB_STATE/projected-secret-document"
	printf '%s' "$secret_name" >"$STUB_STATE/projected-secret-name"
	printf '%s' "$secret_ns" >"$STUB_STATE/projected-secret-namespace"
	printf '%s' "$key" >"$STUB_STATE/projected-secret-key"
	printf 'apiVersion: v1\nkind: Secret\nmetadata:\n  name: %s\n  namespace: %s\ntype: Opaque\ndata:\n  %s: %s\n' \
		"$secret_name" "$secret_ns" "$key" "$(base64 -w0 "$path")"
	;;
*" apply -f "*)
	prev=
	for arg in "$@"; do
		if [ "$prev" = -f ]; then cp "$arg" "$STUB_STATE/projected-secret-manifest"; fi
		prev=$arg
	done
	;;
*" get pod -l app.kubernetes.io/name=foreman -o name "*)
	if [ -f "$STUB_STATE/started" ]; then
		printf 'pod/foreman-new\n'
	else
		printf 'pod/foreman-old\n'
	fi
	;;
*" get jobs -l foreman.tsic.top/task-id="*)
	if [ -f "$STUB_STATE/jobs.json" ]; then
		cat "$STUB_STATE/jobs.json"
	else
		printf '{"items":[]}'
	fi
	;;
*" exec pod/foreman-old -- cat /var/lib/foreman/catalog-sources.json"*)
	printf '[{"ID":"test-multica","URL":"http://test-multica-server.multica-test.svc:8080","CredentialRef":"test-multica"}]'
	;;
*" exec pod/foreman-new -- cat /var/lib/foreman/agent-configs.json"*|*" exec pod/foreman-old -- cat /var/lib/foreman/agent-configs.json"*)
	if [ -f "$STUB_STATE/agent-config-state.json" ]; then
		cat "$STUB_STATE/agent-config-state.json"
	else
		printf '{"revisions":[],"attempts":[]}'
	fi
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
*" get secret "*"-o json"*)
	if [ -f "$STUB_STATE/job-credential-secret.json" ]; then
		cat "$STUB_STATE/job-credential-secret.json"
	else
		printf '{}'
	fi
	;;
*" scale deploy $TEST_MULTICA_INSTANCE --replicas=0 "*)
	;;
*" scale deploy $TEST_MULTICA_INSTANCE --replicas=1 "*)
	: >"$STUB_STATE/started"
	;;
*" rollout status deploy $TEST_MULTICA_INSTANCE "*)
	;;
*" rollout restart "*)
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
	if [ -n "${STUB_OPS_RECEIVER_PORT:-}" ]; then
		python3 "$STUB_RECEIVER_STATE/tunnel.py" "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" "$STUB_OPS_RECEIVER_PORT" "$STUB_STATE" &
	else
		python3 "$STUB_STATE/stub-server.py" "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" "$STUB_STATE" &
	fi
	_listener_pid=$!
	printf 'Forwarding from 127.0.0.1:%s -> 8081\n' "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" >>"$TEST_MULTICA_TUNNEL_LOG"
	printf 'Forwarding from [::1]:%s -> 8081\n' "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" >>"$TEST_MULTICA_TUNNEL_LOG"
	printf '%s\n' "$$" >"$STUB_STATE/tunnel-pid"
	printf '%s\n' "$$" >>"$STUB_STATE/tunnel-pids"
	# A loss after confirmation must kill the run-owned forward; otherwise
	# subsequent curl calls would still reach a port this run no longer owns.
	if [ "${STUB_TUNNEL_DROPS:-}" = 1 ]; then
		while [ ! -f "$STUB_STATE/agent-config.json" ]; do sleep 0.1; done
		rm -f "$STUB_STATE/tunnel-pid"
		exit 0
	fi
	if [ -f "$STUB_STATE/tunnel-open" ]; then
		: >"$STUB_STATE/tunnel-open"
	fi
	_stop="$STUB_STATE/stop-tunnel.$$"
	while [ ! -f "$_stop" ]; do sleep 0.05; done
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
	--config) curl_config=$2; shift 2 ;;
	-H|-m) shift 2 ;;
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
	printf 'wire curl stub: authenticated requests must not use curl: %s\n' "$_raw" >&2
	exit 1
	;;
esac
case "$method $url" in
*"/api/me")
	if [ -n "$write" ]; then printf '200'; fi
	;;
*"/admin/servers")
	if [ -n "$write" ]; then printf '200'; fi
	if [ -n "$out" ] && [ "$out" != /dev/null ]; then
		printf '[{"server_id":"test-multica","url":"http://test-multica-server.multica-test.svc:8080"}]' >"$out"
	elif [ "$out" != /dev/null ]; then
		printf '[{"server_id":"test-multica","url":"http://test-multica-server.multica-test.svc:8080"}]'
	fi
	;;
*"/projection?profile="*)
	if [ -f "$STUB_STATE/agent-config-projection.json" ]; then
		if [ -n "$out" ] && [ "$out" != /dev/null ]; then
			cat "$STUB_STATE/agent-config-projection.json" >"$out"
		else
			cat "$STUB_STATE/agent-config-projection.json"
		fi
	else
		printf '{"error":"agent configuration is not registered"}'
		if [ -n "$write" ]; then printf '404'; fi
	fi
	;;
*"/admin/agent-configs/test-multica/workspace-1/omp?profile="*)
	if [ -n "$out" ] && [ "$out" != /dev/null ]; then
		if [ -f "$STUB_STATE/agent-config-view.json" ]; then
			cat "$STUB_STATE/agent-config-view.json" >"$out"
		else
			printf '{"revision":3}' >"$out"
		fi
	else
		if [ -f "$STUB_STATE/agent-config-view.json" ]; then
			cat "$STUB_STATE/agent-config-view.json"
		else
			printf '{"revision":3}'
		fi
	fi
	;;
*"/admin/agent-configs/"*)
	printf '%s' "$body" >"$STUB_STATE/agent-config.json"
	if [ "${STUB_TUNNEL_DROPS:-}" = 1 ]; then
		sleep 1
	fi
	if [ -n "$write" ]; then printf '200'; fi
	;;
*"/api/runtimes?workspace_id=workspace-1")
	# A rerun's readback must reject the row the previous pass left: that row
	# is offline and carries the last_seen_at wire.sh already saw. Until this
	# round's second restart (the one that loads the revision) the stub keeps
	# reporting it, so a readback that only matched the row key would stop here
	# and be wrong. The row id is reused on purpose: the upsert keeps it, so
	# the freshness proof has to be the heartbeat, not a new id.
	count=$(cat "$STUB_STATE/restart-count" 2>/dev/null || printf '0')
	if [ -n "${STUB_FIXED_EPOCH:-}" ]; then
		seen=$(date -u -d "@$((STUB_FIXED_EPOCH + ${STUB_HEARTBEAT_OFFSET:-0}))" +%Y-%m-%dT%H:%M:%SZ)
	else
		seen=$(date -u -d "+$count seconds" +%Y-%m-%dT%H:%M:%SZ)
	fi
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

const wireSSStub = `#!/bin/sh
set -eu
if [ "${STUB_TUNNEL_FAIL_AFTER_PREFLIGHT:-}" = 1 ]; then
	if [ ! -f "$STUB_STATE/ss-preflight" ]; then
		: >"$STUB_STATE/ss-preflight"
	else
		exit 0
	fi
fi
if [ "${STUB_TUNNEL_PORT_STOLEN:-}" = 1 ]; then
	exit 0
fi
owner=$(cat "$STUB_STATE/tunnel-pid" 2>/dev/null || printf 0)
case " $* " in
*" -lt "*)
	printf 'LISTEN 0 4096 127.0.0.1:%s 0.0.0.0:* users:(("kubectl",pid=%s,fd=3))\n' "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" "$owner"
	;;
*)
	peer=40000
	for arg in "$@"; do
		case $arg in
		*"dport = :"*) peer=${arg#*dport = :}; peer=${peer%% *} ;;
		esac
	done
	if [ "${STUB_TUNNEL_DECOY_CONNECTION:-}" = 1 ]; then
		if [ "$peer" = 40000 ]; then
			peer=40001
		else
			peer=40000
		fi
	fi
	printf 'ESTAB 0 0 127.0.0.1:%s 127.0.0.1:%s users:(("kubectl",pid=%s,fd=4))\n' "${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}" "$peer" "$owner"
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
	port     int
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
	config, ok := first.agentCfg["config"].(map[string]any)
	if !ok {
		t.Error("agent-config PUT carries no JSON object config")
	} else if providers, ok := config["providers"].(map[string]any); !ok || providers["scripted"] == nil {
		t.Error("agent-config PUT does not register the round's model provider")
	}
	rawAgentCfg, err := os.ReadFile(filepath.Join(dir, "state", "agent-config.json"))
	if err != nil {
		t.Fatalf("read the wire agent-config PUT body: %v", err)
	}
	assertWireRegistrationSupportsProjection(t, dir, rawAgentCfg)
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

func TestWireKeepsFileCredentialOutOfArgv(t *testing.T) {
	dir := t.TempDir()
	sentinel := "sk-wire-sentinel-4d8e6b1a"
	keyPath := filepath.Join(dir, "model-api-key")
	if err := os.WriteFile(keyPath, []byte(sentinel), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWireWithEnv(t, dir, map[string]string{
		"TEST_MULTICA_MODEL_BASE_URL":     "http://gateway.test/v1",
		"TEST_MULTICA_MODEL_ID":           "model-wire",
		"TEST_MULTICA_MODEL_API_KEY":      "",
		"TEST_MULTICA_MODEL_API_KEY_FILE": keyPath,
	})
	if run.err != nil {
		t.Fatalf("wire.sh failed with a file credential: %v\n--- stderr ---\n%s", run.err, redact(run.stderr, sentinel))
	}
	raw, err := os.ReadFile(filepath.Join(dir, "state", "agent-config.json"))
	if err != nil {
		t.Fatal("wire.sh did not store the agent-config PUT body")
	}
	if !bytes.Contains(raw, []byte(sentinel)) {
		t.Fatal("wire PUT document does not carry the file credential")
	}
	var put struct {
		Config json.RawMessage `json:"config"`
	}
	if err := json.Unmarshal(raw, &put); err != nil {
		t.Fatal("wire PUT body is not valid JSON")
	}
	var doc modelsDocument
	if err := json.Unmarshal(put.Config, &doc); err != nil {
		t.Fatal("wire PUT config is not a valid model document")
	}
	if doc.Providers["foreman-test"].APIKey != sentinel {
		t.Fatal("wire PUT does not carry the file credential verbatim")
	}
	for _, name := range []string{"external-argv.log", "kubectl.calls", "curl.calls"} {
		body, _ := os.ReadFile(filepath.Join(dir, name))
		if bytes.Contains(body, []byte(sentinel)) {
			t.Fatalf("an external command argv in %s contained the file credential", name)
		}
	}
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
	if !strings.Contains(run.stderr, "channel was lost") {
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
	if !strings.Contains(run.stderr, "channel was lost") {
		t.Errorf("wire.sh did not report the foreign port owner:\n%s", run.stderr)
	}
	if strings.Contains(run.curlArgs, "/admin/") || strings.Contains(run.curlArgs, "18081") {
		t.Errorf("an authenticated request left the run's channel:\n%s", run.curlArgs)
	}
}

const receiverScript = `import socket, sys, os
listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
listener.listen(8)
out, rules = sys.argv[1:3]
open(os.path.join(out, "port"), "w").write(str(listener.getsockname()[1]))
connections = 0
while True:
    conn, peer = listener.accept()
    connections += 1
    with open(os.path.join(out, "connections"), "a") as fh:
        fh.write("%s %s\n" % (connections, peer[1]))
    body = b""
    while b"\r\n\r\n" not in body:
        chunk = conn.recv(8192)
        if not chunk:
            break
        body += chunk
    head, _, rest = body.partition(b"\r\n\r\n")
    first = head.split(b"\r\n", 1)[0].decode("ascii", "replace")
    target = first.split()[1] if len(first.split()) > 1 else ""
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.lower() == b"content-length":
            length = int(value.strip())
    while len(rest) < length:
        chunk = conn.recv(8192)
        if not chunk:
            break
        rest += chunk
    request = head + b"\r\n\r\n" + rest[:length]
    name = "credential" if b"Authorization: Bearer" in request else "connection"
    with open(os.path.join(out, name), "ab") as fh:
        fh.write(request)
    with open(os.path.join(out, "requests"), "ab") as fh:
        fh.write(("request %d %s %s %s\n" % (connections, name, target, "%x" % id(conn))).encode())
    status = "200"
    first_probe_only = False
    chunked = False
    response_body = b"[]"
    if target.startswith("/admin/servers"):
        response_body = b'[{"server_id":"test-multica","url":"http://test-multica-server.multica-test.svc:8080"}]'
    elif "profile=" in target:
        response_body = b'{"revision":3}'
    elif target.startswith("/admin/agent-configs/"):
        response_body = b"{}"
    if os.path.isfile(rules):
        rule_lines = open(rules).read().splitlines()
        for rule in rule_lines:
            kind, value = rule.split("=", 1)
            if kind == "status" and value in target:
                status = "500"
            if kind == "first-probe" and value in target:
                first_probe_only = True
            if kind == "chunked" and value in target:
                chunked = True
        if first_probe_only:
            if connections == 1:
                status = "500"
            else:
                status = "200"
            if connections >= 2:
                open(rules, "w").close()
        elif status == "500":
            os.remove(rules)
    with open(os.path.join(out, "statuses"), "a") as fh:
        fh.write("%d %s\n" % (connections, status))
    if chunked:
        payload = ("HTTP/1.1 %s OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n" % status).encode()
        for part in (response_body[:12], response_body[12:]):
            if part:
                payload += ("%x\r\n" % len(part)).encode() + part + b"\r\n"
        payload += b"0\r\n\r\n"
    else:
        payload = ("HTTP/1.1 %s OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(response_body))).encode() + response_body
    conn.sendall(payload)
    conn.close()
`

const stubServerScript = `import socket, sys, os, threading, json
port, state = int(sys.argv[1]), sys.argv[2]
listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
try:
    listener.bind(("127.0.0.1", port))
    listener.listen(8)
except OSError:
    raise SystemExit(0)
def serve(conn):
    body = b""
    while b"\r\n\r\n" not in body:
        chunk = conn.recv(8192)
        if not chunk:
            break
        body += chunk
    head, _, rest = body.partition(b"\r\n\r\n")
    first = head.split(b"\r\n", 1)[0].decode("ascii", "replace")
    target = first.split()[1] if len(first.split()) > 1 else ""
    method = first.split()[0] if first.split() else ""
    length = 0
    for line in head.split(b"\r\n")[1:]:
        name, _, value = line.partition(b":")
        if name.lower() == b"content-length":
            length = int(value.strip())
    while len(rest) < length:
        chunk = conn.recv(8192)
        if not chunk:
            break
        rest += chunk
    def record(name):
        with open(os.path.join(state, name), "w", encoding="utf-8") as handle:
            json.dump({"method": method, "target": target, "body": rest[:length].decode("utf-8", "replace")}, handle)
    response = b"[]"
    status = "200"
    if target.startswith("/admin/servers"):
        response = b'[{"server_id":"test-multica","url":"http://test-multica-server.multica-test.svc:8080"}]'
    elif "/projection?profile=" in target:
        record("projection-request.json")
        projection_path = os.path.join(state, "agent-config-projection.json")
        if os.path.exists(projection_path):
            response = open(projection_path, "rb").read()
        else:
            status = "404"
            response = b'{"error":"agent configuration is not registered"}'
    elif "profile=" in target:
        view_path = os.path.join(state, "agent-config-view.json")
        response = open(view_path, "rb").read() if os.path.exists(view_path) else b'{"revision":3}'
    elif target.startswith("/admin/agent-configs/"):
        record("put-agent-config-request.json")
        with open(os.path.join(state, "agent-config.json"), "wb") as handle:
            handle.write(rest[:length])
        response = b"{}"
    elif target.startswith("/api/runtimes"):
        count = int(open(os.path.join(state, "restart-count")).read() or "0") if os.path.exists(os.path.join(state, "restart-count")) else 0
        if os.environ.get("STUB_FIXED_EPOCH"):
            seen = int(os.environ["STUB_FIXED_EPOCH"]) + int(os.environ.get("STUB_HEARTBEAT_OFFSET", "0"))
        else:
            seen = 0
        import datetime
        stamp = datetime.datetime.utcfromtimestamp(seen).strftime("%Y-%m-%dT%H:%M:%SZ")
        status_name = "online" if count >= 2 and count % 2 == 0 else "offline"
        response = ('[{"id":"runtime-1","workspace_id":"workspace-1","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"%s","last_seen_at":"%s"}]' % (status_name, stamp)).encode()
    payload = ("HTTP/1.1 %s OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n" % (status, len(response))).encode() + response
    conn.sendall(payload)
    conn.close()
    if os.environ.get("STUB_TUNNEL_DROPS") == "1" and target.startswith("/admin/agent-configs/"):
        os._exit(0)
while True:
    connection, _ = listener.accept()
    threading.Thread(target=serve, args=(connection,), daemon=True).start()
`

const tunnelScript = `import socket, sys, threading
port, receiver_port, state = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", port))
listener.listen(8)
def relay(source):
    try:
        with socket.create_connection(("127.0.0.1", receiver_port), timeout=5) as target:
            def pump(reader, writer):
                try:
                    while True:
                        chunk = reader.recv(65536)
                        if not chunk:
                            break
                        writer.sendall(chunk)
                except OSError:
                    pass
                try:
                    writer.shutdown(socket.SHUT_WR)
                except OSError:
                    pass
            forward = threading.Thread(target=pump, args=(source, target), daemon=True)
            backward = threading.Thread(target=pump, args=(target, source), daemon=True)
            forward.start()
            backward.start()
            backward.join()
    except OSError:
        pass
    finally:
        source.close()
while True:
    connection, _ = listener.accept()
    threading.Thread(target=relay, args=(connection,), daemon=True).start()
`

// startOpsReceiver starts an independent loopback HTTP observer and returns its
// port and state directory. The forwarder reads the private curl config itself
// so the credential never appears in argv.
func startOpsReceiver(t *testing.T, dir string) (string, string) {
	t.Helper()
	state := filepath.Join(dir, "receiver")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	logDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	receiverPath := filepath.Join(state, "receiver.py")
	if err := os.WriteFile(receiverPath, []byte(receiverScript), 0o600); err != nil {
		t.Fatal(err)
	}
	tunnelPath := filepath.Join(state, "tunnel.py")
	if err := os.WriteFile(tunnelPath, []byte(tunnelScript), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", receiverPath, state, filepath.Join(state, "rules"))
	if err := cmd.Start(); err != nil {
		t.Skipf("no python3 for the independent receiver: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if body, err := os.ReadFile(filepath.Join(state, "port")); err == nil {
			return strings.TrimSpace(string(body)), state
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the independent receiver never published its port")
	return "", ""
}

// TestWireUsesTheIndependentReceiverForTheFirstProbe: a normal first probe
// must reach the independent receiver with its bearer and be followed by the
// later authenticated calls. This is the positive control for the failure case.
func TestWireUsesTheIndependentReceiverForTheFirstProbe(t *testing.T) {
	dir := t.TempDir()
	port, receiver := startOpsReceiver(t, dir)
	run := runWireWithEnv(t, dir, map[string]string{
		"STUB_OPS_RECEIVER_PORT": port,
		"STUB_RECEIVER_STATE":    receiver,
	})
	if run.err != nil {
		t.Fatalf("wire.sh failed with a working receiver: %v\n%s", run.err, run.stderr)
	}
	credential, err := os.ReadFile(filepath.Join(receiver, "credential"))
	if err != nil {
		t.Fatalf("the first probe never carried a credential to the receiver: %v", err)
	}
	for _, want := range []string{
		"/admin/servers",
		"PUT /admin/agent-configs/",
		"/admin/agent-configs/",
		"?profile=",
	} {
		if !bytes.Contains(credential, []byte(want)) {
			t.Errorf("the independent receiver never saw %q:\n%s", want, credential)
		}
	}
	if strings.Contains(run.curlArgs, "/admin/") {
		t.Errorf("an authenticated request still used curl:\n%s", run.curlArgs)
	}
}

// TestWireStopsWhenOwnershipIsLostAfterPreflight: the port is owned when the
// script preflights it, then the forward dies before the request is sent. The
// independent receiver must never see the bearer and the run must stop without
// retrying through a foreign endpoint.
func TestWireStopsWhenOwnershipIsLostAfterPreflight(t *testing.T) {
	dir := t.TempDir()
	port, receiver := startOpsReceiver(t, dir)
	run := runWireWithEnv(t, dir, map[string]string{
		"STUB_TUNNEL_FAIL_AFTER_PREFLIGHT": "1",
		"STUB_OPS_RECEIVER_PORT":           port,
		"STUB_RECEIVER_STATE":              receiver,
		"TEST_MULTICA_OPS_PROBE_RETRIES":   "2",
	})
	if _, err := os.Stat(filepath.Join(receiver, "credential")); !os.IsNotExist(err) {
		t.Fatalf("the bearer reached the foreign receiver: %v", err)
	}
	if run.err == nil {
		t.Fatalf("wire.sh retried after the channel was lost:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "channel was lost") {
		t.Errorf("wire.sh did not report the lost channel:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "not accepted by the run's forward") {
		t.Errorf("wire.sh did not detect the post-connect channel loss:\n%s", run.stderr)
	}
}

// TestWireRetriesAnHttpFailureOnTheVerifiedChannel: a 500 from the same
// receiver is a normal HTTP failure, not a channel loss. The probe must retry
// on that verified path and succeed with the second response.
func TestWireRetriesAnHttpFailureOnTheVerifiedChannel(t *testing.T) {
	dir := t.TempDir()
	port, receiver := startOpsReceiver(t, dir)
	rules := filepath.Join(receiver, "rules")
	if err := os.WriteFile(rules, []byte("first-probe=/admin/servers\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWireWithEnv(t, dir, map[string]string{
		"STUB_OPS_RECEIVER_PORT":         port,
		"STUB_RECEIVER_STATE":            receiver,
		"TEST_MULTICA_OPS_PROBE_RETRIES": "3",
	})
	if run.err != nil {
		t.Fatalf("wire.sh did not retry a transient HTTP failure:\n%s", run.stderr)
	}
	requests, err := os.ReadFile(filepath.Join(receiver, "requests"))
	if err != nil {
		t.Fatalf("the verified receiver saw no requests: %v", err)
	}
	assertRequestSequence(t, string(requests),
		"request 1 credential /admin/servers",
		"request 2 credential /admin/servers",
		"request 3 credential /admin/servers",
	)
	statuses, err := os.ReadFile(filepath.Join(receiver, "statuses"))
	if err != nil {
		t.Fatalf("the receiver did not record response statuses: %v", err)
	}
	assertRequestSequence(t, string(statuses), "1 500", "2 200", "3 200")
	if !strings.Contains(run.stderr, "registered") {
		t.Errorf("wire.sh did not continue after the retry:\n%s", run.stderr)
	}
}

// TestWireRefusesCredentialsForAnUnrelatedOwnedConnection: the forward owns an
// unrelated established connection on the same port, but not this request's
// connection. The bearer must not be sent and the receiver must see nothing.
func TestWireRefusesCredentialsForAnUnrelatedOwnedConnection(t *testing.T) {
	dir := t.TempDir()
	port, receiver := startOpsReceiver(t, dir)
	run := runWireWithEnv(t, dir, map[string]string{
		"STUB_TUNNEL_DECOY_CONNECTION":   "1",
		"STUB_OPS_RECEIVER_PORT":         port,
		"STUB_RECEIVER_STATE":            receiver,
		"TEST_MULTICA_OPS_PROBE_RETRIES": "2",
	})
	if _, err := os.Stat(filepath.Join(receiver, "credential")); !os.IsNotExist(err) {
		t.Fatalf("the bearer reached the receiver on an unrelated connection: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(receiver, "credential")); !os.IsNotExist(err) {
		t.Fatalf("the bearer reached the receiver on an unrelated connection: %v\n%s", err, body)
	}
	if body, err := os.ReadFile(filepath.Join(receiver, "requests")); err == nil && strings.Contains(string(body), "credential") {
		t.Fatalf("an authenticated request reached the receiver on an unrelated connection:\n%s", body)
	}
	connections, err := os.ReadFile(filepath.Join(receiver, "connections"))
	if err != nil || len(strings.Fields(string(connections))) != 2 {
		t.Fatalf("unexpected independent receiver connections: %v\n%s", err, connections)
	}
	if run.err == nil {
		t.Fatalf("wire.sh accepted an unrelated owned connection:\n%s", run.stderr)
	}
	if !strings.Contains(run.stderr, "not accepted by the run's forward") {
		t.Errorf("wire.sh did not identify the current connection:\n%s", run.stderr)
	}
}

func assertRequestSequence(t *testing.T, requests string, prefixes ...string) {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(requests), "\n")
	if len(lines) < len(prefixes) {
		t.Fatalf("receiver saw %d requests, want at least %d:\n%s", len(lines), len(prefixes), requests)
	}
	for index, prefix := range prefixes {
		if !strings.HasPrefix(lines[index], prefix) {
			t.Fatalf("request %d was %q, want prefix %q:\n%s", index+1, lines[index], prefix, requests)
		}
	}
}

// TestWireDecodesAChunkedSourceList: the verified channel may answer with
// Transfer-Encoding: chunked. The decoded body must reach the source lookup
// unchanged, and wire.sh must finish rather than handing frames to jq.
func TestWireDecodesAChunkedSourceList(t *testing.T) {
	dir := t.TempDir()
	port, receiver := startOpsReceiver(t, dir)
	rules := filepath.Join(receiver, "rules")
	if err := os.WriteFile(rules, []byte("chunked=/admin/servers\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := runWireWithEnv(t, dir, map[string]string{
		"STUB_OPS_RECEIVER_PORT": port,
		"STUB_RECEIVER_STATE":    receiver,
	})
	if run.err != nil {
		t.Fatalf("wire.sh failed on a chunked source list: %v\n%s", run.err, run.stderr)
	}
	credential, err := os.ReadFile(filepath.Join(receiver, "credential"))
	if err != nil || !bytes.Contains(credential, []byte("/admin/servers")) {
		t.Fatalf("the chunked source list did not come from the receiver: %v\n%s", err, credential)
	}
}

// TestWireLeavesNoListenerAfterSuccessOrFailure: killing the outer kubectl
// shell must also reap the listener it started, on both a successful run and a
// channel failure.
func TestWireLeavesNoListenerAfterSuccessOrFailure(t *testing.T) {
	successDir := t.TempDir()
	successPort, successReceiver := startOpsReceiver(t, successDir)
	success := runWireWithEnv(t, successDir, map[string]string{
		"STUB_OPS_RECEIVER_PORT": successPort,
		"STUB_RECEIVER_STATE":    successReceiver,
	})
	if success.err != nil {
		t.Fatalf("successful run failed: %v\n%s", success.err, success.stderr)
	}
	assertNoListener(t, success.port)

	failureDir := t.TempDir()
	failurePort, failureReceiver := startOpsReceiver(t, failureDir)
	failure := runWireWithEnv(t, failureDir, map[string]string{
		"STUB_TUNNEL_DECOY_CONNECTION": "1",
		"STUB_OPS_RECEIVER_PORT":       failurePort,
		"STUB_RECEIVER_STATE":          failureReceiver,
	})
	if failure.err == nil {
		t.Fatalf("failed run unexpectedly succeeded:\n%s", failure.stderr)
	}
	assertNoListener(t, failure.port)
}

func assertNoListener(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			listener.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("listener on 127.0.0.1:%d survived the run: %v", port, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestWireRejectsAStaleHeartbeatInTheBoundarySecond drives the final readback
// with one fixed clock: a heartbeat in the boundary second must be rejected,
// while the next second is a valid fresh row. A >= comparison would accept the
// stale row.
func TestWireRejectsAStaleHeartbeatInTheBoundarySecond(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "restart-count"), []byte("2"), 0o600); err != nil {
		t.Fatal(err)
	}
	boundary := time.Now().UTC().Add(2 * time.Second).Truncate(time.Second)
	baseEnv := map[string]string{
		"STUB_FIXED_EPOCH":               strconv.FormatInt(boundary.Unix(), 10),
		"TEST_MULTICA_BOUNDARY_EPOCH":    strconv.FormatInt(boundary.Unix(), 10),
		"TEST_MULTICA_OPS_PROBE_RETRIES": "2",
		"TEST_MULTICA_RUNTIME_RETRIES":   "2",
	}
	staleDir := t.TempDir()
	staleState := filepath.Join(staleDir, "state")
	if err := os.MkdirAll(staleState, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staleState, "restart-count"), []byte("2"), 0o600); err != nil {
		t.Fatal(err)
	}
	staleEnv := map[string]string{"STUB_HEARTBEAT_OFFSET": "0"}
	for key, value := range baseEnv {
		staleEnv[key] = value
	}
	stale := runWireWithEnv(t, staleDir, staleEnv)
	if stale.err == nil {
		t.Fatalf("wire.sh accepted a heartbeat from the boundary second:\n%s", stale.stderr)
	}

	freshDir := t.TempDir()
	freshState := filepath.Join(freshDir, "state")
	if err := os.MkdirAll(freshState, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(freshState, "restart-count"), []byte("2"), 0o600); err != nil {
		t.Fatal(err)
	}
	freshEnv := map[string]string{"STUB_HEARTBEAT_OFFSET": "1"}
	for key, value := range baseEnv {
		freshEnv[key] = value
	}
	fresh := runWireWithEnv(t, freshDir, freshEnv)
	if fresh.err != nil {
		t.Fatalf("wire.sh rejected a heartbeat one second after the boundary:\n%s", fresh.stderr)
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

func freeLoopbackPort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port, nil
}

func runWire(t *testing.T, dir string) wireRun {
	return runWireWithEnv(t, dir, nil)
}

func runWireWithEnv(t *testing.T, dir string, extra map[string]string) wireRun {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	realJQ, err := exec.LookPath("jq")
	if err != nil {
		t.Skipf("host has no jq: %v", err)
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
	argvLog := filepath.Join(dir, "external-argv.log")
	writeExecutable(t, filepath.Join(binDir, "jq"), fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$*\" >>\"$STUB_ARGV_LOG\"\nexec %s \"$@\"\n", shellQuote(realJQ)))
	// ss reports the listener owner. The stub answers for this run's pid unless
	// the case drops the forward before connect, when the port has no owner.
	writeExecutable(t, filepath.Join(binDir, "ss"), wireSSStub)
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
	if err := os.WriteFile(filepath.Join(stateDir, "stub-server.py"), []byte(stubServerScript), 0o600); err != nil {
		t.Fatal(err)
	}
	port, err := freeLoopbackPort()
	if err != nil {
		t.Fatalf("reserve a loopback port: %v", err)
	}
	cmd := exec.Command("sh", filepath.Join(entryDir, "wire.sh"))
	cmd.Dir = dir
	stubEnv := map[string]string{
		"STUB_STATE":                        stateDir,
		"TEST_MULTICA_TUNNEL_LOG":           filepath.Join(stateDir, "tunnel.log"),
		"STUB_TUNNEL_LOG":                   filepath.Join(stateDir, "tunnel.log"),
		"STUB_KUBECTL_CALLS":                filepath.Join(dir, "kubectl.calls"),
		"STUB_CURL_CALLS":                   curlCalls,
		"STUB_ARGV_LOG":                     argvLog,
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
		"TEST_MULTICA_FOREMAN_OPS_PORT":     strconv.Itoa(port),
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
	run := wireRun{err: cmd.Run(), port: port}
	defer func() {
		if body, err := os.ReadFile(filepath.Join(stateDir, "tunnel-pids")); err == nil {
			for _, pid := range strings.Fields(string(body)) {
				_ = os.WriteFile(filepath.Join(stateDir, "stop-tunnel."+pid), nil, 0o600)
			}
		}
	}()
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
