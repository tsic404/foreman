#!/bin/sh
# Wire the instance under test to the test multica cluster — the wiring step of
# the test environment (`README.md`), between ./reset.sh and
# ./bind-agent.sh.
#
#   ./wire.sh [--no-agent-config]
#
# What it does, in order:
#
#   1. stop — scale Deployment foreman to 0: gate ② is a pre-start assertion
#      (an empty runtime list on a cold round; on a rerun in the same
#      environment, only the one row this fixture left), and patching a
#      running instance would roll it before that assertion could run;
#   2. wire — MULTICA_SERVER_URL := the access point (never the production
#      address), MULTICA_WORKSPACE_ID := the test workspace, and the
#      Deployment's MULTICA_TOKEN := the credential the test server minted for
#      that workspace (the profile's). The legacy FOREMAN_WORKSPACES keys are
#      removed at the same time: they take precedence over MULTICA_* and would
#      otherwise keep a rebuilt round pointed at the old workspace/token. The
#      daemon identity is set to the one the runtime profile is bound to;
#   3. self-check — ./selfcheck.sh, the environment gate ①②③④⑤, while the
#      instance is still stopped;
#   4. start — scale back to 1 and wait for the rollout;
#   5. verify — if a stopped-instance ./pin-node.sh left a policy witness, the
#      started instance's log must carry the expected line (the policy file is
#      read once at startup, so this is the only moment it can be checked).
#
# --no-agent-config stops after step 4: the instance is running at the test
# access point, but no runtime profile config has been registered yet. Use it
# on an empty deployment so ./publish-cli.sh can register the catalog source
# and publish both CLI lines while the instance is up; a second ./wire.sh
# then snapshots those facts, applies the agent-config and waits for the
# provider=omp runtime.
#
# The Deployment object itself is not created here: it comes from
# `kubectl apply -f deploy/` (deploy/README.md), whose MULTICA_SERVER_URL is
# the production address — this entry is what points it at the test cluster.
# Idempotent: re-running it re-asserts the same wiring and restarts the
# instance.

set -eu

. "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)/lib.sh"

need kubectl
need curl
need jq
need base64

agent_config=1
for arg in "$@"; do
	case $arg in
	-h | --help)
		sed -n '2,33p' "$0" | sed 's/^# \{0,1\}//'
		exit 0
		;;
	--no-agent-config) agent_config=0 ;;
	*) die "unknown argument: $arg" ;;
	esac
done

[ -r "$PROFILE_CONFIG" ] ||
	die "no CLI profile at $PROFILE_CONFIG — run ./reset.sh first (it mints the test server credential)"

ws=$(workspace_id)
token=$(pat)

# The credential travels through files, never arguments: process arguments are
# readable on this host (ps) and end up in retry diagnostics. mktemp -d is 0700,
# and it is removed on exit.
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
printf 'header = "Authorization: Bearer %s"\n' "$token" >"$work/curlrc"
printf '%s' "$token" >"$work/token"

# The credential is the test server's, for the test workspace: check
# it before the instance is touched, so a stale profile (a rebuilt test cluster
# leaves the old one behind) fails here instead of as a crash loop.
status=$(curl -sS -m 30 -o /dev/null -w '%{http_code}' --config "$work/curlrc" "$SERVER_URL/api/me") ||
	die "cannot reach $SERVER_URL"
[ "$status" = 200 ] ||
	die "the profile token is rejected by $SERVER_URL (HTTP $status) — run ./reset.sh to re-issue it"

instance_object_present deploy "$INSTANCE" ||
	die "Deployment $INSTANCE_NS/$INSTANCE does not exist — deploy the instance under test first (deploy/README.md)"
container=$(k -n "$INSTANCE_NS" get deploy "$INSTANCE" -o jsonpath='{.spec.template.spec.containers[0].name}') ||
	die "cannot read Deployment $INSTANCE_NS/$INSTANCE"
[ -n "$container" ] || die "Deployment $INSTANCE_NS/$INSTANCE has no containers"

# --- 1. stop -----------------------------------------------------------------

# A rerun's baseline must be captured at the entry, before this round restarts
# the instance and the upstream row's heartbeat moves. Waiting until after the
# first restart lets the new process's heartbeat be mistaken for the prior
# round's, which disables the freshness comparison. A row without a parseable
# heartbeat is a failed baseline, not a cold start.
prior_rows=$(mcli runtime list --output json) ||
	die "cannot read the runtime list at wire.sh entry — refusing to guess whether this is a cold start"
prior_runtime_seen=$(runtime_baseline_seen "$prior_rows") ||
	die "the runtime list at wire.sh entry has no usable baseline — a row without a heartbeat is not a cold start"
export WIRE_BASELINE_SEEN=$prior_runtime_seen

snapshot_instance_state
stop_instance

# --- 2. wire -----------------------------------------------------------------

# A strategic merge: `env` merges by name, so the keys below are replaced and
# every other env key stays as deployed. The legacy workspace keys are deleted
# whole (`$patch: delete`), including any `valueFrom` source; nulling only the
# entry's `value` would leave the old ConfigMap/Secret reference active. The
# manifest forms are deleted too: either one combined with MULTICA_WORKSPACE_ID
# makes LoadDeployment refuse the deployment.
patch=$(jq -n --arg name "$container" --arg url "$ACCESS_URL" --arg ws "$ws" --arg daemon "$FOREMAN_DAEMON_ID" \
	'{spec:{template:{spec:{containers:[{name:$name,env:[
		{name:"MULTICA_SERVER_URL",value:$url},
		{name:"MULTICA_WORKSPACE_ID",value:$ws},
		{name:"FOREMAN_DAEMON_ID",value:$daemon},
		{name:"FOREMAN_WORKSPACES","$patch":"delete"},
		{name:"FOREMAN_WORKSPACES_FILE","$patch":"delete"},
		{name:"FOREMAN_WORKSPACES_MANIFEST","$patch":"delete"},
		{name:"FOREMAN_WORKSPACES_MANIFEST_FILE","$patch":"delete"}]}]}}}}')
k -n "$INSTANCE_NS" patch deploy "$INSTANCE" --type=strategic -p "$patch" >/dev/null
info "wired $INSTANCE_NS/$INSTANCE → $ACCESS_URL (workspace $ws, daemon $FOREMAN_DAEMON_ID, legacy workspace env cleared)"

# A merge patch, never `apply`: a three-way merge sends the keys the rendered
# manifest omits (FOREMAN_JOB_TOKEN_KEY) as deletions and takes the signing key
# with them; a merge patch replaces exactly the keys it names.
instance_object_present secret "$INSTANCE_SECRET" ||
	die "Secret $INSTANCE_NS/$INSTANCE_SECRET does not exist — deploy the instance under test first (deploy/README.md)"
jq -n --rawfile token "$work/token" '{data:{MULTICA_TOKEN:($token|@base64)}}' >"$work/patch.json"
k -n "$INSTANCE_NS" patch secret "$INSTANCE_SECRET" --type=merge --patch-file "$work/patch.json" >/dev/null
info "credential: MULTICA_TOKEN ← profile $PROFILE (minted by the test server)"

# --- 3. the environment gate, while the instance is stopped ------------------

TEST_MULTICA_GATE_MODE=wire "$TEST_MULTICA_DIR/selfcheck.sh"

# --- 4. start ----------------------------------------------------------------

k -n "$INSTANCE_NS" scale deploy "$INSTANCE" --replicas=1 >/dev/null
k -n "$INSTANCE_NS" rollout status deploy "$INSTANCE" --timeout=180s >/dev/null
info "started $INSTANCE_NS/$INSTANCE"

# The agent-config revision reset.sh recorded has to exist before startup
# discovery runs, so apply it now and restart once. This is also the only point
# the ops surface is reachable (the reset step runs with the instance stopped).
if [ "$agent_config" -eq 1 ]; then
	apply_agent_config
fi

# A pin written while the instance was stopped could not be verified then; the
# startup log is the evidence that the file was loaded, and this is the first
# moment it exists. No witness = nothing pending (the entry is a no-op).
"$TEST_MULTICA_DIR/pin-node.sh" --verify

printf '\n'
printf 'access point: %s\n' "$ACCESS_URL"
printf 'workspace:    %s\n' "$ws"
printf 'token:        profile %s\n' "$PROFILE"
if [ "$agent_config" -eq 1 ]; then
	printf 'next:         ./bind-agent.sh   # binds the test agent to the runtime the instance registered\n'
else
	printf 'next:         ./publish-cli.sh   # registers the source and publishes both CLI lines\n'
fi
