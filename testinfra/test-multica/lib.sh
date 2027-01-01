#!/bin/sh
# Shared settings and helpers for the test multica cluster scripts.
#
# Everything is overridable from the environment so one checkout can drive more
# than one test cluster; the defaults are the ones this repository's test
# cluster uses.

set -eu

TEST_MULTICA_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
export TEST_MULTICA_DIR

# --- Environment identity ----------------------------------------------------
NS=${TEST_MULTICA_NS:-multica-test}
PROFILE=${TEST_MULTICA_PROFILE:-test-multica}
# Addresses of the two faces (the node ports in deploy.yaml). The node shares
# the test host's network namespace, so both are reachable on the host itself:
# loopback is the stable form, and the default. The node's InternalIP is the
# host's own address and changes underneath a running deployment (it is
# whatever the host was given when it booted) — deploy.sh bakes the entry
# origin into the server's config, so that address would go stale without
# anyone touching the cluster. TEST_MULTICA_HOST (or the two *_URL overrides)
# is for consumers that are not on this host.
HOST=${TEST_MULTICA_HOST:-127.0.0.1}
SERVER_URL=${TEST_MULTICA_SERVER_URL:-http://$HOST:30080}
ENTRY_URL=${TEST_MULTICA_ENTRY_URL:-http://$HOST:30300}
# The stable access point: the test server itself, nothing in front of it.
# It has one face per consumer — in-cluster consumers (the instance under test)
# resolve the Service name, host-side ones (the CLI profile, self-check ③) use
# SERVER_URL above. Both are that one server, and neither is the production one.
ACCESS_URL=${TEST_MULTICA_ACCESS_URL:-http://test-multica-server.$NS.svc:8080}
# The instance under test: the Deployment the wiring and self-check entries
# read and re-point. It comes from deploy/ (deploy/README.md); the
# test cluster only decides where it points.
INSTANCE_NS=${TEST_MULTICA_INSTANCE_NS:-foreman}
INSTANCE=${TEST_MULTICA_INSTANCE:-foreman}
INSTANCE_SECRET=${TEST_MULTICA_INSTANCE_SECRET:-foreman-secret}
# Foreman creates the task Jobs in this namespace; the project script writes
# the per-attempt agent-config Secret where the Job's kubelet can mount it.
JOB_NAMESPACE=${TEST_MULTICA_JOB_NAMESPACE:-multica-agents}
# Names of the test workspace's objects. The reset entry rebuilds these.
WORKSPACE_NAME=${TEST_MULTICA_WORKSPACE_NAME:-Foreman Test}
WORKSPACE_SLUG=${TEST_MULTICA_WORKSPACE_SLUG:-foreman-test}
ACCOUNT_EMAIL=${TEST_MULTICA_EMAIL:-acceptance@test.local}
AGENT_NAME=${TEST_MULTICA_AGENT:-foreman-test-agent}

# The control plane's daemon identity when it registers a runtime. Upstream
# binds a custom runtime profile to one machine; a profile owned by the harness
# host would be invisible to this daemon and the registration would be refused.
FOREMAN_DAEMON_ID=${TEST_MULTICA_FOREMAN_DAEMON_ID:-foreman-test-multica}
RUNTIME_PROFILE_DISPLAY_NAME=${TEST_MULTICA_RUNTIME_PROFILE_DISPLAY_NAME:-Foreman test omp}

# The admin surface is a separate, token-protected port on the instance under
# test; it is the only place Foreman accepts an agent-config revision. The
# harness reaches it through a short-lived port-forward, so no credential is
# baked into the scripts.
FOREMAN_OPS_PORT=${TEST_MULTICA_FOREMAN_OPS_PORT:-18081}
FOREMAN_OPS_URL=http://127.0.0.1:$FOREMAN_OPS_PORT
# reset.sh creates the runtime profile and records this fixture; wire.sh applies
# it to the admin surface once the instance is running.
AGENT_CONFIG_FIXTURE=${TEST_MULTICA_AGENT_CONFIG_FIXTURE:-$HOME/.foreman-test-agent-config.json}
# Source, release and Agent-config revision facts live on the instance Pod's
# emptyDir. Both reset.sh and wire.sh scale the Deployment to zero, so the
# facts must be saved before that scale-down and restored before the process
# reads them again. The file is private: the release state names artifact URLs
# and the source registry names credential references.
STATE_SNAPSHOT=${TEST_MULTICA_STATE_SNAPSHOT:-$HOME/.foreman-test-state.tar}
# The failure agent: the same runtime as the test agent, carrying a model
# selector no round can resolve, so every task dispatched to it ends in a
# failed terminal. It is the fixture's deterministic way to build the failure
# side of the lifecycle and observability cases (README §The failure agent).
FAULT_AGENT_NAME=${TEST_MULTICA_FAULT_AGENT:-foreman-test-agent-failing}
# The selector that guarantees the failure. An empty selector is not a failure:
# omp then resolves a model by itself from the registration in the Job's home —
# the workspace home every agent of the workspace mounts — and the failure
# agent would run the test agent's model. This provider is registered by no
# round, so the refusal is decided before the first turn whatever the round's
# model source is; reset.sh refuses a round whose own registration claims it.
FAULT_MODEL_SELECTOR=foreman-failing/absent
AUTOPILOT_TITLE=${TEST_MULTICA_AUTOPILOT:-foreman-test-autopilot}
CHAT_TITLE=${TEST_MULTICA_CHAT:-foreman-test-chat}
# The prompt text the short shape asks for. The scripted backend ignores it and
# declares the same call itself (SCRIPTED_WARMUP): the prompt is what a human
# reads on the board, not what drives the model.
AGENT_INSTRUCTIONS=${TEST_MULTICA_AGENT_INSTRUCTIONS:-"Run this shell command exactly once, then reply with OK only: multica issue list --output json. Do not modify any repository."}
TASK_PROMPT=${TEST_MULTICA_TASK_PROMPT:-"Run this shell command exactly once, then reply with OK only: multica issue list --output json"}
# The long shape: the task's in-flight window is the fixture's declaration —
# SCRIPTED_SLEEP × SCRIPTED_HOLD_TURNS (see README §Task shapes) — not the
# prompt. It is what the deadline, cancel and in-flight-fault cases need: a task
# that settles in seconds cannot be cancelled mid-flight or outlive a budget.
LONG_AUTOPILOT_TITLE=${TEST_MULTICA_LONG_AUTOPILOT:-foreman-test-autopilot-long}
TASK_PROMPT_LONG=${TEST_MULTICA_LONG_TASK_PROMPT:-"Stay in flight until this task's window ends, then reply with DONE only. Do not modify any repository."}
REPO_URL=${TEST_MULTICA_REPO:-https://github.com/tsic404/foreman}
# Development login code (MULTICA_DEV_VERIFICATION_CODE in the Secret).
VERIFICATION_CODE=${TEST_MULTICA_VERIFICATION_CODE:-888888}
# The keyless local model backend (ollama) the test agent runs against: a test
# task must produce a real result and non-zero token usage, which a model-less
# agent cannot. No credential is involved — the engine is the test cluster's
# own, reached only on the in-cluster network. ./deploy.sh installs it only
# when no endpoint is configured (model-backend.yaml); with an endpoint there
# is no such Deployment, which is why local_model_backend treats NotFound as
# "this round has no local source".
MODEL_BACKEND_DEPLOY=${TEST_MULTICA_MODEL_DEPLOY:-test-multica-ollama}
# The Service is resolved from the Job pods (namespace multica-agents), so the
# name is namespace-qualified; `svc` rather than `svc.cluster.local` keeps it
# resolvable on a cluster whose domain is not the default one.
MODEL_BACKEND_URL="http://$MODEL_BACKEND_DEPLOY.$NS.svc:11434"
# The model the backend serves, rendered into model-backend.yaml by ./deploy.sh.
# The model writer reads it back from the Deployment instead of reusing this
# value, so the agent's selector always names what is actually served. It is a
# full tag: an untagged name gets the implicit `latest`, which is the row the
# backend's list reports and the gate compares.
MODEL_NAME=${TEST_MULTICA_MODEL:-qwen2.5:0.5b}
case $MODEL_NAME in
*:*) ;;
*) MODEL_NAME="$MODEL_NAME:latest" ;;
esac

# --- The model endpoint (a deployment parameter) -----------------------------
# The test agent needs a model source: the deployment-supplied endpoint when
# its triple is set (base URL, model id and credential), else the keyless local
# backend ./deploy.sh installs. The triple arrives from the environment — the
# credential may instead come from a file named by
# TEST_MULTICA_MODEL_API_KEY_FILE — and nothing of it belongs in this
# repository. The registration is written where the Job pods read provider
# configuration from (`${FOREMAN_STATE_ROOT}/home/<workspace>`, 02-contracts
# §8.7) and the test agent's model points at the selector it declares.
#
# An endpoint that accepts a connection and never answers only lengthens the
# agent's life; it is a diagnostic for the long-window cases, produces no
# completion terminal, and is never a default or an acceptance substitute.
MODEL_BASE_URL=${TEST_MULTICA_MODEL_BASE_URL:-}
MODEL_ID=${TEST_MULTICA_MODEL_ID:-}
MODEL_API_KEY=${TEST_MULTICA_MODEL_API_KEY:-}
MODEL_API_KEY_FILE=${TEST_MULTICA_MODEL_API_KEY_FILE:-}
# Provider identity in the registration; the agent points at
# `<provider>/<model id>`. `api` is the omp wire dialect of the endpoint
# (openai-completions for OpenAI-compatible gateways, anthropic-messages for
# Anthropic-compatible ones).
MODEL_PROVIDER=${TEST_MULTICA_MODEL_PROVIDER:-foreman-test}
MODEL_API=${TEST_MULTICA_MODEL_API:-openai-completions}
# The node-side state root the Job home is mounted from (deploy/README.md
# §Node-local state); it must equal the instance under test's
# FOREMAN_STATE_ROOT, which is why the Deployment's value wins when readable.
STATE_ROOT=${TEST_MULTICA_STATE_ROOT:-/var/lib/foreman}
# Carrier objects for the registration: one Secret (the declarative copy) and
# one one-shot Pod per node (the file omp actually reads). Pod names are
# prefixed so a stale one is recognisable, and the Secret is applied in place
# so a second reset changes nothing.
MODEL_SECRET=${TEST_MULTICA_MODEL_SECRET:-test-multica-model-provider}
MODEL_POD_PREFIX=${TEST_MULTICA_MODEL_POD_PREFIX:-test-multica-model-provider}
# How long one carrier Pod may take (image pull included) before the entry
# fails instead of leaving a half-registered environment behind.
MODEL_WAIT=${TEST_MULTICA_MODEL_WAIT:-600}
# The shell image the carrier Pods run. Alpine's busybox has everything the
# carrier does (cp/chown/chmod/mkdir/rm), and the image is small and public —
# a slow test-network pull costs seconds, where the carriers' node-observation
# image costs a minute per node.
MODEL_IMAGE=${TEST_MULTICA_MODEL_IMAGE:-alpine:3.20}

# --- The local model source (a round without an endpoint triple) --------------
# The deployment-supplied endpoint wins over both local sources; with no triple
# the round runs one of these:
#
#   scripted (default) — the fixture's own served backend (scripted-agent.py,
#     scripted-backend.yaml). It declares the task's window itself: one warmup
#     call, then `sleep` holds, so the Job's agent has a process that can be
#     observed, cancelled or deadlined. Deterministic by construction, no
#     inference, no credential.
#   ollama — the keyless real engine model-backend.yaml declares. Kept for a
#     round that wants genuine model output; its small model answers in prose,
#     so a task settles in seconds and cannot hold a window.
#
# The scripted backend's model id is rendered into its manifest and read back
# from the applied Deployment, so the server and the agent's selector cannot
# disagree about what is served.
MODEL_LOCAL_SOURCE=${TEST_MULTICA_MODEL_LOCAL_SOURCE:-scripted}
SCRIPTED_BACKEND_DEPLOY=${TEST_MULTICA_SCRIPTED_DEPLOY:-test-multica-scripted}
SCRIPTED_MODEL_PROVIDER=${TEST_MULTICA_SCRIPTED_PROVIDER:-scripted}
SCRIPTED_MODEL_ID=${TEST_MULTICA_SCRIPTED_MODEL:-fixture:deterministic}
SCRIPTED_MODEL_API=${TEST_MULTICA_SCRIPTED_API:-openai-completions}
# The scripted server ignores the credential; the provider document requires a
# value, and a fixture key keeps a real one out of this repository.
SCRIPTED_MODEL_TOKEN=${TEST_MULTICA_SCRIPTED_TOKEN:-fixture-key}
# The window the fixture declares (scripted-agent.py §SCRIPTED_SLEEP): the
# number of `sleep` turns a task holds for. It is the fixture's statement, so a
# round reads its window here instead of trusting a prompt the daemon may not
# deliver verbatim.
SCRIPTED_SLEEP=${TEST_MULTICA_SCRIPTED_SLEEP:-60}
SCRIPTED_HOLD_TURNS=${TEST_MULTICA_SCRIPTED_HOLD_TURNS:-3}
# The first turn's command, declared by the fixture: the task's own Multica API
# call is what moves the G2 passthrough counter, and the daemon's first turn
# carries a runtime brief rather than the issue body.
SCRIPTED_WARMUP=${TEST_MULTICA_SCRIPTED_WARMUP:-"multica issue list --output json"}
# Rollout budget of the scripted backend: one python server, no model download,
# so it is short next to the ollama engine's — but a first pull on a cold node
# still has to fit.
SCRIPTED_WAIT=${TEST_MULTICA_SCRIPTED_WAIT:-180s}
SCRIPTED_MODEL_URL="http://$SCRIPTED_BACKEND_DEPLOY.$NS.svc:8080/v1"

PROFILE_CONFIG="$HOME/.multica/profiles/$PROFILE/config.json"
# The witness ./pin-node.sh leaves when a pin/restore is written against a
# stopped instance: the startup-log fragment ./wire.sh must then find. It is
# operator-side state, so ./reset.sh drops it with the test objects.
POLICY_WITNESS=${PIN_NODE_WITNESS:-$HOME/.foreman-job-policy-witness}
MULTICA_TEST_CLI="$TEST_MULTICA_DIR/multica-test"

# --- Helpers -----------------------------------------------------------------

die() {
	printf 'test-multica: %s\n' "$*" >&2
	exit 1
}

info() {
	printf 'test-multica: %s\n' "$*" >&2
}

need() {
	command -v "$1" >/dev/null 2>&1 || die "required command not found: $1"
}

# The CLI refuses a non-task token when it sees a daemon task marker (it walks
# up from the working directory) or the platform's task environment. The
# wrapper clears both; scripts must go through it instead of calling multica
# directly.
mcli() {
	"$MULTICA_TEST_CLI" "$@"
}

# canonical_url is the catalog's comparison form: one spelling per upstream.
canonical_url() {
	printf '%s' "$1" | sed 's:/*$::'
}

# instance_selector emits the Deployment's pod selector as a label query. Read
# the JSON document rather than the JSONPath map: client-go renders a map as Go
# text, while the JSON form is stable.
instance_selector() {
	kubectl -n "$INSTANCE_NS" get deploy "$INSTANCE" -o json |
		jq -er '.spec.selector.matchLabels | to_entries |
			map("\(.key)=\(.value)") | join(",")'
}

# snapshot_instance_state saves the instance's emptyDir facts before a
# scale-down destroys them. The pod is the only carrier: /var/lib/foreman is an
# emptyDir, not a PVC. A missing snapshot is not an error on a first round; a
# read that fails while a pod exists is.
#
# Ownership is decided per file, not for the archive as a whole. Every saved
# fact is tied to the source that created it: the catalog carries source URLs,
# and the other files carry the registered source's id (`server_id` in the
# release registry, `source_id` in the agent-config/discovery records). A file
# whose registered source is absent from this target's catalog is not saved at
# all. The manifest records the full digest list of what was published, so a
# restore can prove the exact bytes it is about to unpack belong to this domain
# instead of trusting a filtered catalog or a sidecar label.
snapshot_instance_state() {
	[ -n "${STATE_SNAPSHOT:-}" ] || return 0
	instance_object_present deploy "$INSTANCE" || return 0
	selector=$(instance_selector) ||
		die "cannot read the selector of $INSTANCE_NS/$INSTANCE"
	pods=$(kubectl -n "$INSTANCE_NS" get pod -l "$selector" -o name) ||
		die "cannot list the pods of $INSTANCE_NS/$INSTANCE"
	[ -n "$pods" ] || return 0
	pod=$(printf '%s\n' "$pods" | head -n 1)
	# A pod exists, so this attempt is the authority on what the state is now.
	# Whatever sits at the shared snapshot path describes a previous attempt —
	# possibly another target's facts from before a rebind — and must not
	# survive a round that takes no new snapshot (no files, or no source for
	# this target). Clearing it here, after discovery, keeps the stopped-instance
	# case above (no pod, nothing to say) untouched.
	rm -f "$STATE_SNAPSHOT" "$STATE_SNAPSHOT.meta" ||
		die "cannot clear the previous instance state snapshot $STATE_SNAPSHOT"
	# A missing file is a legal state; a failed exec (an unreachable pod or
	# missing state root) is a read failure. Report what exists instead of
	# letting the last `[ -e ]` decide the whole command's status.
	files=$(kubectl -n "$INSTANCE_NS" exec "$pod" -- sh -c '
		cd /var/lib/foreman || exit 1
		for f in catalog-sources.json cli-releases.json agent-configs.json discovery.json cli-cache; do
			if [ -e "$f" ]; then printf "%s\n" "$f"; fi
		done
		exit 0
	') || die "cannot list the state files in $pod"
	[ -n "$files" ] || return 0
	_snap_work=$(mktemp -d) ||
		die "cannot create a snapshot publishing directory"
	_snap_tmp=$_snap_work/state.tar
	_snap_root=$_snap_work/state
	mkdir -p "$_snap_root" ||
		die "cannot create the snapshot staging directory"
	# shellcheck disable=SC2086
	kubectl -n "$INSTANCE_NS" exec "$pod" -- tar -C /var/lib/foreman -cf - $files >"$_snap_tmp" ||
		die "cannot snapshot the instance state from $pod"
	tar -C "$_snap_root" -xf "$_snap_tmp" ||
		die "cannot unpack the instance state snapshot from $pod"
	# The catalog is the source-of-truth for this round's target. Keep only its
	# own entry; a rebind from A to B must not carry A's credential or releases
	# into B under B's label.
	target=$(canonical_url "$ACCESS_URL")
	if printf '%s\n' "$files" | grep -qx catalog-sources.json; then
		registry=$_snap_root/catalog-sources.json
		jq -c --arg url "$target" \
			'[.[] | select(((.url // .URL // "") | rtrimstr("/")) == $url)]' \
			"$registry" >"$_snap_work/catalog.filtered" ||
			die "cannot parse the source registry from $pod"
		mv "$_snap_work/catalog.filtered" "$registry" ||
			die "cannot filter the source registry from $pod"
	fi
	# A retained catalog is required: without one there is no local fact by
	# which to prove the rest of the files belong to this target.
	if ! printf '%s\n' "$files" | grep -qx catalog-sources.json ||
		[ "$(jq 'length' "$_snap_root/catalog-sources.json" 2>/dev/null || printf 0)" = 0 ]; then
		rm -rf "$_snap_work"
		info "the instance state has no source for $ACCESS_URL — nothing to snapshot"
		return 0
	fi
	# Drop every other fact whose own source id is not the target's. A file
	# that carries no source id (the CLI cache) is a directory keyed by source
	# id; prune its foreign entries too. Files with no recognizable owner would
	# otherwise be another domain's bytes wearing this target's catalog.
	owner_ids=$(jq -c '[.[] | (.ID // .id // .server_id // "")]' "$_snap_root/catalog-sources.json") ||
		die "cannot read the retained source identity"
	if [ "$owner_ids" = '[""]' ]; then
		rm -rf "$_snap_work"
		die "the retained source has no id — cannot attribute the saved state"
	fi
	for _f in $files; do
		case $_f in
		catalog-sources.json) continue ;;
		esac
		path=$_snap_root/$_f
		[ -e "$path" ] || continue
		case $_f in
		cli-cache)
			# The cache layout is `<root>/<sha256(source id)>/<digest>`, so the
			# domain directory is derived from the retained source's id rather
			# than named after it. Keep only that tree.
			_cache_work=$_snap_work/cache
			mkdir -p "$_cache_work" || die "cannot stage the CLI cache"
			kept=false
			for _owner in $(printf '%s' "$owner_ids" | jq -r '.[]'); do
				_cache_key=$(printf '%s' "$_owner" | sha256sum | cut -d' ' -f1)
				if [ -e "$path/$_cache_key" ]; then
					cp -R "$path/$_cache_key" "$_cache_work/" ||
						die "cannot retain the source's CLI cache"
					kept=true
				fi
			done
			rm -rf "$path"
			if [ "$kept" = true ]; then
				mv "$_cache_work" "$path" || die "cannot publish the filtered CLI cache"
			fi
			;;
		*)
			# Walk every object, not just the top level: the registries nest
			# their records (`revisions[].scope.server_id`,
			# `definitions[].server_id`). Keep the file only if every source
			# identifier anywhere in it names the retained source.
			if ! jq -e --argjson owners "$owner_ids" '
				[.. | objects |
					(.source_id // .server_id // .sourceId // .serverId // empty)] as $ids |
				all($ids[]; . as $sid | ($owners | index($sid)) != null)
			' "$path" >/dev/null 2>&1; then
				rm -f "$path" || die "cannot drop a foreign state file $_f"
			fi
			;;
		esac
	done
	_snap_files=
	for _f in $files; do
		if [ -e "$_snap_root/$_f" ]; then
			_snap_files="$_snap_files $_f"
		fi
	done
	# shellcheck disable=SC2086
	tar -C "$_snap_root" -cf "$_snap_tmp" $_snap_files ||
		die "cannot repack the allowed instance state"
	# The manifest is the byte-level identity of the published archive. Restore
	# compares these digests to the archive it is about to unpack, so a swapped
	# archive with the same source URL cannot pass the sidecar check.
	# Digest every regular file, including a cli-cache tree: sha256sum refuses
	# a directory, and the manifest must describe the whole published archive.
	_digests=$(cd "$_snap_root" &&
		find . -type f -exec sha256sum {} + | sed 's#  \./#  #' | sort -k2) ||
		die "cannot digest the allowed instance state"
	printf '%s\n' "$_digests" >"$_snap_work/digests" ||
		die "cannot write the state digest list"
	jq -nc --arg ns "$INSTANCE_NS" --arg instance "$INSTANCE" \
		--arg url "$target" --argjson owners "$owner_ids" \
		--rawfile digests "$_snap_work/digests" \
		'{namespace:$ns,instance:$instance,access_url:$url,source_ids:$owners,digests:$digests}' \
		>"$_snap_work/state.tar.meta" ||
		die "cannot write the instance state snapshot sidecar"
	mv "$_snap_tmp" "$STATE_SNAPSHOT" || die "cannot publish $STATE_SNAPSHOT"
	mv "$_snap_work/state.tar.meta" "$STATE_SNAPSHOT.meta" ||
		die "cannot publish $STATE_SNAPSHOT.meta"
	rm -rf "$_snap_work"
	chmod 600 "$STATE_SNAPSHOT" "$STATE_SNAPSHOT.meta" 2>/dev/null || true
	info "saved instance state to $STATE_SNAPSHOT"
}

# restore_instance_state verifies the whole archive against the manifest before
# a single byte is handed to the Pod. The digests bind the exact bytes that were
# published; the catalog must name only this target, and every other JSON fact
# must either be unowned or carry one of the retained source ids. A foreign
# entry, a re-labelled archive from another domain, or an interrupted publish
# whose manifest does not match the bytes is rejected before any unpack.
restore_instance_state() {
	[ -n "${STATE_SNAPSHOT:-}" ] && [ -s "$STATE_SNAPSHOT" ] || return 0
	[ -r "$STATE_SNAPSHOT.meta" ] ||
		die "snapshot $STATE_SNAPSHOT has no manifest — rerun ./reset.sh to take a fresh one for this test domain"
	meta_ns=$(jq -r '.namespace // ""' "$STATE_SNAPSHOT.meta") ||
		die "snapshot manifest $STATE_SNAPSHOT.meta is not JSON"
	meta_instance=$(jq -r '.instance // ""' "$STATE_SNAPSHOT.meta") ||
		die "snapshot manifest $STATE_SNAPSHOT.meta is not JSON"
	[ "$meta_ns" = "$INSTANCE_NS" ] && [ "$meta_instance" = "$INSTANCE" ] ||
		die "snapshot $STATE_SNAPSHOT belongs to $meta_ns/$meta_instance, not $INSTANCE_NS/$INSTANCE — rerun ./reset.sh"
	target=$(canonical_url "$ACCESS_URL")
	_snap_work=$(mktemp -d) || die "cannot inspect the snapshot $STATE_SNAPSHOT"
	meta_url=$(jq -r '.access_url // ""' "$STATE_SNAPSHOT.meta") ||
		die "snapshot manifest $STATE_SNAPSHOT.meta is not JSON"
	[ "$meta_url" = "$target" ] ||
		die "snapshot $STATE_SNAPSHOT belongs to $meta_url, not $ACCESS_URL — rerun ./reset.sh against this target"
	meta_owners=$(jq -c '.source_ids // []' "$STATE_SNAPSHOT.meta") ||
		die "snapshot manifest $STATE_SNAPSHOT.meta has no source ids"
	[ "$meta_owners" != "[]" ] ||
		die "snapshot manifest $STATE_SNAPSHOT.meta carries no source identity"
	# Unpack into a private directory first: nothing reaches the Pod until the
	# digests and per-entry ownership have been checked.
	tar -C "$_snap_work" -xf "$STATE_SNAPSHOT" ||
		die "cannot unpack the snapshot $STATE_SNAPSHOT for inspection"
	_actual=$(cd "$_snap_work" && find . -type f ! -name 'state.tar.meta' -exec sha256sum {} + |
		sed 's#  \./#  #' | sort -k2) ||
		die "cannot digest the snapshot $STATE_SNAPSHOT"
	_expected=$(jq -r '.digests // ""' "$STATE_SNAPSHOT.meta") ||
		die "snapshot manifest $STATE_SNAPSHOT.meta has no digests"
	[ "$_actual" = "$_expected" ] || {
		rm -rf "$_snap_work"
		die "snapshot $STATE_SNAPSHOT does not match its manifest digests — rerun ./reset.sh"
	}
	[ -s "$_snap_work/catalog-sources.json" ] || {
		rm -rf "$_snap_work"
		die "snapshot $STATE_SNAPSHOT carries no source catalog — rerun ./reset.sh against this target"
	}
	if ! jq -e --arg url "$target" --argjson owners "$meta_owners" '
		(type == "array") and
		((map((.url // .URL // "") | rtrimstr("/")) | sort) == [$url]) and
		(all(.[]; (.ID // .id // .server_id // "") as $sid |
			$sid != "" and ($owners | index($sid)) != null))
	' "$_snap_work/catalog-sources.json" >/dev/null 2>&1; then
		rm -rf "$_snap_work"
		die "snapshot $STATE_SNAPSHOT carries sources outside $ACCESS_URL — rerun ./reset.sh against this target"
	fi
	# The cache may only contain directories named for the retained source.
	if [ -d "$_snap_work/cli-cache" ]; then
		_allowed_keys=$(for _owner in $(printf '%s' "$meta_owners" | jq -r '.[]'); do
			printf '%s' "$_owner" | sha256sum | cut -d' ' -f1
		done) || die "cannot derive the cached source keys"
		_cache_extra=$(cd "$_snap_work/cli-cache" && find . -mindepth 1 -maxdepth 1 -type d |
			sed 's#^./##' | while read -r _key; do
				printf '%s\n' "$_allowed_keys" | grep -qx "$_key" || printf '%s\n' "$_key"
			done) || die "cannot inspect the cached sources"
		if [ -n "$_cache_extra" ]; then
			rm -rf "$_snap_work"
			die "snapshot $STATE_SNAPSHOT carries a CLI cache outside $ACCESS_URL — rerun ./reset.sh against this target"
		fi
	fi
	# Every JSON fact other than the catalog must name only a retained source.
	for _path in "$_snap_work"/*.json; do
		[ "$_path" = "$_snap_work/catalog-sources.json" ] && continue
		[ -f "$_path" ] || continue
		if ! jq -e --argjson owners "$meta_owners" '
			[.. | objects |
				(.source_id // .server_id // .sourceId // .serverId // empty)] as $ids |
			all($ids[]; . as $sid | ($owners | index($sid)) != null)
		' "$_path" >/dev/null 2>&1; then
			rm -rf "$_snap_work"
			die "snapshot $STATE_SNAPSHOT carries a fact from another source ($(basename "$_path")) — rerun ./reset.sh against this target"
		fi
	done
	# Build a clean archive from the verified staging tree: the Pod sees only
	# the bytes that were inspected above, in the same paths and contents.
	_verified_tar=$_snap_work/verified.tar
	_verified_list=$(mktemp) ||
		die "cannot create the verified file list"
	(
		cd "$_snap_work" || exit 1
		find . -type f ! -name 'state.tar.meta' ! -name 'verified.tar' |
			sed 's#^./##' | sort >"$_verified_list"
	) || die "cannot enumerate the verified snapshot"
	tar -C "$_snap_work" -cf "$_verified_tar" -T "$_verified_list" ||
		die "cannot rebuild the verified snapshot archive"
	rm -f "$_verified_list"
	selector=$(instance_selector) ||
		die "cannot read the selector of $INSTANCE_NS/$INSTANCE"
	pods=$(kubectl -n "$INSTANCE_NS" get pod -l "$selector" -o name) ||
		die "cannot list the pods of $INSTANCE_NS/$INSTANCE"
	[ -n "$pods" ] || die "no pod to restore instance state into"
	pod=$(printf '%s\n' "$pods" | head -n 1)
	kubectl -n "$INSTANCE_NS" exec -i "$pod" -- tar -C /var/lib/foreman -xf - <"$_verified_tar" ||
		die "cannot restore the instance state into $pod"
	rm -rf "$_snap_work"
	info "restored instance state from $STATE_SNAPSHOT"
}

# restart_instance_container restarts PID 1 in place so a new process re-reads
# the Pod's emptyDir facts. A Deployment rollout would delete the Pod and the
# facts with it, so this is the only safe form. It returns once the container
# is Ready again.
restart_instance_container() {
	selector=$(instance_selector) ||
		die "cannot read the selector of $INSTANCE_NS/$INSTANCE"
	before=$(kubectl -n "$INSTANCE_NS" get pod -l "$selector" \
		-o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null) || before=0
	[ -n "$before" ] || before=0
	kubectl -n "$INSTANCE_NS" exec deploy/"$INSTANCE" -- sh -c 'kill 1' >/dev/null 2>&1 || true
	attempt=0
	while :; do
		now=$(kubectl -n "$INSTANCE_NS" get pod -l "$selector" \
			-o jsonpath='{.items[0].status.containerStatuses[0].restartCount}' 2>/dev/null) || now=0
		[ -n "$now" ] || now=0
		[ "$now" -gt "$before" ] && break
		attempt=$((attempt + 1))
		[ "$attempt" -lt 180 ] || die "container did not restart in $INSTANCE_NS/$INSTANCE"
		sleep 1
	done
	kubectl -n "$INSTANCE_NS" wait --for=condition=Ready pod -l "$selector" --timeout=180s >/dev/null
}

# ops_curl runs curl against the loopback tunnel with the host's own defaults
# switched off. An http_proxy in the operator's environment (or a .curlrc that
# adds a proxy, a netrc or a redirect) would otherwise take a request carrying
# the deployment-wide bearer to a host this harness never authenticated.
# `-q` must be the first argument: it is what stops curl reading ~/.curlrc.
ops_curl() {
	curl -q --noproxy '*' --proxy '' --no-location \
		--config /dev/null "$@"
}

# open_ops_tunnel starts the port-forward and returns only once it has proved
# that this process owns the loopback port: kubectl prints the forwarding lines
# on success, and a busy port or a refused forward exits instead of listening.
# OPS_TUNNEL_PID carries the pid back to the caller, which owns the cleanup.
open_ops_tunnel() {
	_log=$1
	OPS_TUNNEL_PID=
	kubectl -n "$INSTANCE_NS" port-forward "pod/$(instance_pod)" \
		"$FOREMAN_OPS_PORT:8081" >"$_log" 2>&1 &
	_pid=$!
	_attempt=0
	while :; do
		if ! kill -0 "$_pid" 2>/dev/null; then
			kill "$_pid" 2>/dev/null || true
			wait "$_pid" 2>/dev/null || true
			return 1
		fi
		if grep -q "Forwarding from 127.0.0.1:$FOREMAN_OPS_PORT" "$_log" 2>/dev/null; then
			OPS_TUNNEL_PID=$_pid
			return 0
		fi
		_attempt=$((_attempt + 1))
		if [ "$_attempt" -ge 60 ]; then
			kill "$_pid" 2>/dev/null || true
			wait "$_pid" 2>/dev/null || true
			return 1
		fi
		sleep 1
	done
}

# instance_pod names the single Pod behind the instance Deployment, so a
# tunnel targets the Pod this round wired rather than whichever Pod the
# Service happens to select.
instance_pod() {
	_selector=$(instance_selector) ||
		die "cannot read the selector of $INSTANCE_NS/$INSTANCE"
	_pods=$(kubectl -n "$INSTANCE_NS" get pod -l "$_selector" -o name) ||
		die "cannot list the pods of $INSTANCE_NS/$INSTANCE"
	[ -n "$_pods" ] || die "no pod behind $INSTANCE_NS/$INSTANCE"
	_pod=$(printf '%s\n' "$_pods" | head -n 1)
	printf '%s' "${_pod#pod/}"
}

# fixture_profile is the runtime-profile id reset.sh recorded, or empty when
# the fixture is absent (a round that has not run reset yet).
fixture_profile() {
	[ -r "$AGENT_CONFIG_FIXTURE" ] || return 0
	jq -r '.profile // ""' "$AGENT_CONFIG_FIXTURE" 2>/dev/null || printf ''
}

# runtime_rows selects the runtime rows this fixture owns: this workspace, this
# daemon, this profile and provider omp. Every judgement about the runtime list
# goes through it, so a row from another round, daemon or workspace can neither
# satisfy the gate nor be counted as this round's registration.
runtime_rows() {
	_rows=$1
	_ws=$(workspace_id)
	_profile=$(fixture_profile)
	printf '%s' "$_rows" | jq -c --arg ws "$_ws" --arg daemon "$FOREMAN_DAEMON_ID" \
		--arg profile "$_profile" \
		'[.[] | select(.workspace_id == $ws and .provider == "omp" and .daemon_id == $daemon and .profile_id == $profile)]'
}

# runtime_baseline_seen reads the pre-registration heartbeat of this fixture's
# row. An empty array is a cold start (empty output). A row that carries no
# parseable heartbeat is not a cold start and fails: a missing baseline must
# never be treated as "no prior row".
runtime_baseline_seen() {
	_rows=$1
	printf '%s' "$_rows" | jq -e 'type == "array"' >/dev/null || return 1
	_owned=$(runtime_rows "$_rows")
	_total=$(printf '%s' "$_rows" | jq 'length')
	if [ "$_total" -ne 0 ] &&
		! printf '%s' "$_owned" | jq -e --arg now "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '
			length == 1 and
			(.[0].last_seen_at | type == "string" and
			 test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$") and
			 fromdateiso8601 <= ($now | fromdateiso8601))
		' >/dev/null 2>&1; then
		return 1
	fi
	printf '%s' "$_owned" | jq -r '.[0].last_seen_at // ""'
}

# runtime_is_unique_fresh_online is the final registration predicate. The
# unfiltered list must hold exactly one row and that row must be this
# workspace's bindable omp runtime, online, with a parseable heartbeat strictly
# newer than the prior row and not older than the final-restart boundary.
runtime_is_unique_fresh_online() {
	_rows=$1
	_prior=$2
	_boundary=$3
	printf '%s' "$_rows" | jq -e --arg ws "$(workspace_id)" \
		--arg daemon "$FOREMAN_DAEMON_ID" --arg profile "$(fixture_profile)" \
		--arg prior "$_prior" --argjson boundary_epoch "$_boundary" '
		type == "array" and
		(([.[] | select(.provider == "omp")]) as $omp |
		 ($omp | length) == 1 and
		 $omp[0].workspace_id == $ws and
		 $omp[0].daemon_id == $daemon and
		 $omp[0].profile_id == $profile and
		 $omp[0].status == "online" and
		 ($omp[0].last_seen_at | type == "string" and
		  test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$")) and
		 (($boundary_epoch == null) or
		  (($omp[0].last_seen_at | fromdateiso8601) > $boundary_epoch)) and
		 ($prior == "" or
		  (($omp[0].last_seen_at | fromdateiso8601) >
		   ($prior | fromdateiso8601))))
	' >/dev/null 2>&1
}

# assert_runtime_gate is selfcheck ②. The design's premise is an empty list
# before the instance starts (AC-01), and that still holds for a cold round.
# A rerun in the same environment cannot satisfy it: scaling to zero does not
# delete the upstream row, and the row it left is this fixture's own. The
# rerun path is therefore restricted, not loosened: the list must be empty, or
# hold exactly one row and that row must be this workspace+daemon+profile+omp
# row. Any other row, or a second one, still blocks.
assert_runtime_gate() {
	_rows=$1
	printf '%s' "$_rows" | jq -e 'type == "array"' >/dev/null || return 1
	_total=$(printf '%s' "$_rows" | jq 'length')
	# A reset is the cold start: its gate is the strict empty list, never the
	# restricted rerun path. Only a wire round may reuse this fixture's own
	# prior row.
	if [ "${TEST_MULTICA_GATE_MODE:-}" = reset ] && [ "$_total" -ne 0 ]; then
		return 1
	fi
	[ "$_total" -eq 0 ] && return 0
	_owned=$(runtime_rows "$_rows" | jq 'length')
	[ "$_owned" -eq 1 ] && [ "$_total" -eq 1 ]
}

# ops_surface <callback> [args...]
#
# Open a channel-proof tunnel to the instance's management surface and run the
# callback in a subshell with `ops_authenticated` available. The callback can
# send only to FOREMAN_OPS_URL through the run's own port-forward; the
# deployment-wide token stays in a private curl config and never in argv. The
# caller supplies `work`, the 0700 scratch directory its temp files live in.
ops_surface() {
	ops_token=$(k -n "$INSTANCE_NS" get secret "$INSTANCE_SECRET" \
		-o jsonpath='{.data.FOREMAN_OPS_TOKEN}' | base64 -d) ||
		die "cannot read the instance's operations token"
	[ -n "$ops_token" ] || die "the instance's operations token is empty"
	(
		set -eu
		pf=
		log=${TEST_MULTICA_TUNNEL_LOG:-$(mktemp)}
		: >"$log"
		curl_config=$(mktemp)
		chmod 600 "$curl_config"
		printf 'header = "Authorization: Bearer %s"\n' "$ops_token" >"$curl_config"
		auth_request=$work/ops-auth-request.py
		cat >"$auth_request" <<'OPS_AUTH_REQUEST_EOF'
import os
import re
import socket
import subprocess
import sys
import time

body_path, status_path, config_path, port_text, owner_text = sys.argv[1:6]
timeout = float(sys.argv[6]) if len(sys.argv) > 6 else 5.0
deadline = time.monotonic() + timeout
port = int(port_text)
owner = int(owner_text)
target = "127.0.0.1"
local = "127.0.0.1:%d" % port

header = ""
with open(config_path, encoding="utf-8") as handle:
    for line in handle:
        if line.lower().startswith("header ="):
            header = line.split("=", 1)[1].strip().strip('"')


def refuse(reason):
    with open(status_path, "w", encoding="ascii") as handle:
        handle.write("000")
    with open(body_path, "w", encoding="utf-8") as handle:
        handle.write(reason + "\n")
    sys.stderr.write(reason + "\n")
    raise SystemExit(75)


def timeout_refuse(reason):
    with open(status_path, "w", encoding="ascii") as handle:
        handle.write("000")
    with open(body_path, "w", encoding="utf-8") as handle:
        handle.write(reason + "\n")
    sys.stderr.write(reason + "\n")
    raise SystemExit(76)


def rows(*args):
    try:
        return subprocess.check_output(["ss", "-H", "-n", "-p", *args], text=True).splitlines()
    except (OSError, subprocess.CalledProcessError):
        return []


def owned(row):
    match = re.search(r"pid=(\d+)", row)
    return bool(match) and int(match.group(1)) == owner and local in row


def listening():
    return any(owned(row) for row in rows("-lt", "sport = :%d" % port))


def accepted(deadline, peer):
    filter_text = "sport = :%d and dport = :%d" % (port, int(peer.rsplit(":", 1)[1]))
    while time.monotonic() < deadline:
        for row in rows("-t", filter_text):
            fields = row.split()
            if (
                len(fields) >= 5
                and fields[0] == "ESTAB"
                and fields[3] == local
                and fields[4] == peer
                and owned(row)
            ):
                return True
        time.sleep(0.02)
    return False


def dechunk(payload):
    decoded = b""
    while True:
        line_end = payload.find(b"\r\n")
        if line_end < 0:
            refuse("the verified channel returned a malformed chunked body")
        size_text = payload[:line_end].split(b";", 1)[0].strip()
        payload = payload[line_end + 2 :]
        try:
            size = int(size_text, 16)
        except ValueError:
            refuse("the verified channel returned a malformed chunk size")
        if size == 0:
            return decoded
        if len(payload) < size + 2:
            refuse("the verified channel truncated a chunked body")
        decoded += payload[:size]
        payload = payload[size + 2 :]


if not listening():
    refuse("channel lost after preflight")

connect_timeout = min(5.0, timeout) if timeout > 0 else 5.0
try:
    connection = socket.create_connection((target, port), timeout=connect_timeout)
except (TimeoutError, socket.timeout):
    timeout_refuse("channel connect timed out after %.0fs" % timeout)
except OSError as error:
    refuse("channel connect failed: %s" % error)

peer = "127.0.0.1:%d" % connection.getsockname()[1]
if not accepted(time.monotonic() + 2, peer):
    connection.close()
    refuse("this connection was not accepted by the run's forward")

remaining = deadline - time.monotonic()
if remaining <= 0:
    connection.close()
    timeout_refuse("the operations response timed out after %.0fs" % timeout)
connection.settimeout(remaining)

method = os.environ.get("OPS_AUTH_METHOD", "GET")
raw_url = os.environ["OPS_AUTH_URL"]
path = "/" + raw_url.split("://", 1)[-1].split("/", 1)[1]
request_body = os.environ.get("OPS_AUTH_BODY", "")
body_bytes = request_body.encode()
content_type = os.environ.get("OPS_AUTH_CONTENT_TYPE", "")
lines = [
    "%s %s HTTP/1.1" % (method, path),
    "Host: %s" % local,
    "User-Agent: multica-test-auth/1.0",
    "Accept: */*",
    "Connection: close",
]
if content_type:
    lines.append("Content-Type: %s" % content_type)
if body_bytes or method in ("POST", "PUT", "PATCH"):
    lines.append("Content-Length: %d" % len(body_bytes))
if header:
    lines.append(header)
request = ("\r\n".join(lines) + "\r\n\r\n" + request_body).encode()
try:
    connection.sendall(request)
    # kubectl port-forward closes the remote stream on a local half-close, so
    # leaving the write side open is what keeps a slow response reachable.
    # Content-Length already delimits the request.
    response = b""
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timeout_refuse("the operations response timed out after %.0fs" % timeout)
        connection.settimeout(remaining)
        chunk = connection.recv(65536)
        if not chunk:
            break
        response += chunk
except (TimeoutError, socket.timeout):
    timeout_refuse("the operations response timed out after %.0fs" % timeout)
except OSError as error:
    connection.close()
    refuse("the verified channel failed while reading the response: %s" % error)
finally:
    connection.close()

head, _, payload = response.partition(b"\r\n\r\n")
match = re.match(br"HTTP/1\.[01] (\d{3})", head.strip())
if not match:
    refuse("the verified channel returned no HTTP status")
status = match.group(1).decode()
chunked = False
for line in head.split(b"\r\n")[1:]:
    name, _, value = line.partition(b":")
    if name.strip().lower() == b"transfer-encoding" and b"chunked" in value.lower():
        chunked = True
if chunked:
    payload = dechunk(payload)
with open(status_path, "w", encoding="ascii") as handle:
    handle.write(status)
with open(body_path, "wb") as handle:
    handle.write(payload)
OPS_AUTH_REQUEST_EOF
		# The credential is written before the tunnel exists, but nothing sends
		# it until open_ops_tunnel has confirmed this run's forward is listening
		# on the loopback port. The forward targets the instance's own pod, not
		# the Service, so a stale or foreign endpoint cannot answer for it.
		trap 'kill "$pf" 2>/dev/null || true; wait "$pf" 2>/dev/null || true; rm -f "$log" "$curl_config"' EXIT
		open_ops_tunnel "$log" || {
			cat "$log" >&2
			die "the operations tunnel to $INSTANCE_NS/$INSTANCE never confirmed — refusing to send the operations credential"
		}
		pf=$OPS_TUNNEL_PID
		OPS_TUNNEL_LOG=$log
		need python3
		ops_authenticated() {
			# Send the bearer through the socket this run already owns. The helper
			# rechecks the listening socket after connect but before sending any
			# header, and takes the response from that same connection. Exit 75
			# is a channel loss and exit 76 is a response timeout: both fatal.
			# HTTP statuses are returned for retry logic. The callback shares this
			# shell's scope, so these names stay unique to the auth caller: a
			# generic `_url` would overwrite the artifact URL a caller is holding.
			_ops_body_file=$1
			_ops_status_file=$2
			shift 2
			_ops_method=GET
			_ops_url=
			_ops_request_body=
			_ops_content_type=
			_ops_timeout=5
			while [ $# -gt 0 ]; do
				case $1 in
				-X) _ops_method=$2; shift 2 ;;
				-o) _ops_body_file=$2; shift 2 ;;
				-w) _ops_status_file=$2; shift 2 ;;
				--config) shift 2 ;;
				-m|--max-time) _ops_timeout=$2; shift 2 ;;
				-sS|-fsS|--noproxy|--proxy|--no-location|-q) shift ;;
				-H) _ops_content_type=$2; shift 2 ;;
				-d) _ops_request_body=$2; shift 2 ;;
				*://*) _ops_url=$1; shift ;;
				*) shift ;;
				esac
			done
			case $_ops_url in
			"$FOREMAN_OPS_URL"/*) ;;
			*) die "refusing authenticated request to $_ops_url — only $FOREMAN_OPS_URL is permitted" ;;
			esac
			case $_ops_timeout in
			'' | *[!0-9]*) die "invalid operations request timeout '$_ops_timeout'" ;;
			esac
			if OPS_AUTH_METHOD=$_ops_method OPS_AUTH_URL=$_ops_url \
				OPS_AUTH_BODY=$_ops_request_body OPS_AUTH_CONTENT_TYPE=$_ops_content_type \
				python3 "$auth_request" \
				"$_ops_body_file" "$_ops_status_file" "$curl_config" \
				"$FOREMAN_OPS_PORT" "$pf" "$_ops_timeout"; then
				_ops_channel_status=0
			else
				_ops_channel_status=$?
			fi
			if [ "$_ops_channel_status" -eq 76 ]; then
				cat "$log" >&2
				cat "$_ops_body_file" >&2
				die "the operations request timed out after ${_ops_timeout}s waiting for a verified response — refusing to retry"
			fi
			if [ "$_ops_channel_status" -ne 0 ]; then
				cat "$log" >&2
				cat "$_ops_body_file" >&2
				die "the operations channel was lost or failed before a verified response — refusing to retry"
			fi
		}
		"$@"
	)
}

# apply_agent_config_surface is the admin-surface half of apply_agent_config:
# probe the source, resolve the registered source id, write the revision and
# read it back. It runs inside ops_surface.
apply_agent_config_surface() {
	server_id=$(ops_agent_config_source) || exit 1
	document=$work/agent-config-document.json
	agent_config_document >"$document" || die "could not build the agent-config document"
	chmod 600 "$document"
	body=$(jq -nc --arg profile "$fixture_profile_id" \
		--slurpfile config "$document" \
		'{profile:$profile,file_name:"config.json",secret_ref:"foreman-test-agent-config",config:$config[0]}') ||
		die "could not encode the agent-config body"
	put_body=$work/put.body
	put_status=$work/put.status
	ops_authenticated "$put_body" "$put_status" -sS -m 60 \
		--config "$curl_config" -X PUT \
		"$FOREMAN_OPS_URL/admin/agent-configs/$server_id/$(workspace_id)/omp" \
		-H 'Content-Type: application/json' -d "$body" ||
		die "cannot reach $FOREMAN_OPS_URL/admin/agent-configs"
	status=$(cat "$put_status")
	[ "$status" = 200 ] || die "agent-config registration failed (HTTP $status)"
	readback_body=$work/readback.body
	readback_status=$work/readback.status
	ops_authenticated "$readback_body" "$readback_status" -fsS -m 30 \
		--config "$curl_config" \
		"$FOREMAN_OPS_URL/admin/agent-configs/$server_id/$(workspace_id)/omp?profile=$fixture_profile_id" ||
		die "cannot read back the agent-config revision"
	readback=$(cat "$readback_body")
	revision=$(printf '%s' "$readback" | jq -er .revision) ||
		die "agent-config read-back carries no revision"
	[ "$revision" -ge 1 ] ||
		die "agent-config read-back revision is $revision, want at least 1"
	info "agent-config registered: source $server_id, workspace $(workspace_id), profile $fixture_profile_id (revision $revision)"
}

# ops_agent_config_source resolves the fixture's registered source id in the
# management surface. It runs inside ops_surface; the leading probe proves the
# tunnel carries this run's bearer before the real list is requested.
ops_agent_config_source() {
	probe_body=$work/probe.body
	probe_status=$work/probe.status
	attempt=0
	while :; do
		# The first source probe carries the deployment-wide bearer too. It
		# must pass the same per-request proof as every later call: a live
		# listener alone cannot show this request went through the tunnel.
		ops_authenticated "$probe_body" "$probe_status" -sS -m 5 \
			--config "$curl_config" "$FOREMAN_OPS_URL/admin/servers"
		status=$(cat "$probe_status")
		[ "$status" = 200 ] && break
		attempt=$((attempt + 1))
		retries=${TEST_MULTICA_OPS_PROBE_RETRIES:-60}
		if [ "$attempt" -ge "$retries" ]; then
			cat "$log" >&2
			die "cannot reach $FOREMAN_OPS_URL/admin/servers"
		fi
		sleep 1
	done
	servers_body=$work/servers.body
	servers_status=$work/servers.status
	ops_authenticated "$servers_body" "$servers_status" -fsS -m 30 \
		--config "$curl_config" "$FOREMAN_OPS_URL/admin/servers" ||
		die "cannot list sources at $FOREMAN_OPS_URL"
	servers=$(cat "$servers_body")
	server_id=$(printf '%s' "$servers" | jq -r \
		--arg url "$(canonical_url "$ACCESS_URL")" \
		'[.[] | select(((.url // .URL // "") | rtrimstr("/")) == $url)][0].server_id // ""')
	[ -n "$server_id" ] ||
		die "no registered source for $ACCESS_URL — restore or register the source before ./wire.sh"
	printf '%s' "$server_id"
}

# project_agent_config_surface writes the attempt's bound projection to the
# path given by the caller. The projection route binds an unbound attempt to
# the scope's current revision, so callers must only invoke it after the
# attempt's Job proves the claim froze the binding.
project_agent_config_surface() {
	_attempt_id=$1
	_view=$2
	server_id=$(ops_agent_config_source) || exit 1
	body_file=$work/agent-config-view.body
	status_file=$work/agent-config-view.status
	ops_authenticated "$body_file" "$status_file" -fsS -m 30 \
		--config "$curl_config" \
		"$FOREMAN_OPS_URL/admin/agent-configs/$server_id/$(workspace_id)/omp/projection?profile=$fixture_profile_id&attempt_id=$_attempt_id" ||
		die "cannot read the attempt's agent-config projection"
	status=$(cat "$status_file")
	[ "$status" = 200 ] ||
		die "agent-config projection read-back failed (HTTP $status)"
	cat "$body_file" >"$_view"
}

# agent_config_attempt_binding <attempt-id> <out>: read the persistent
# binding before the projection GET. The GET binds an unbound attempt to the
# current revision as a side effect, so a missing binding must be refused
# here rather than proved by the GET itself.
agent_config_attempt_binding() {
	_attempt_id=$1
	_out=$2
	_state_file=$(instance_env FOREMAN_AGENT_CONFIG_STATE_FILE 2>/dev/null || true)
	[ -n "$_state_file" ] || _state_file=/var/lib/foreman/agent-configs.json
	_pod=$(instance_pod) || exit 1
	_state=$(k -n "$INSTANCE_NS" exec "pod/$_pod" -- cat "$_state_file" 2>/dev/null) ||
		die "cannot read the agent-config state from $INSTANCE_NS/$_pod at $_state_file"
	printf '%s' "$_state" | jq -e --arg id "$_attempt_id" \
		'.attempts[]? | select(.attempt_id == $id)' >"$_out" ||
		die "attempt $_attempt_id is not bound to an agent-config revision — wait for the claim to bind it; refusing to let the projection GET create that binding"
}

# load_agent_config_fixture validates the fixture reset.sh wrote and exposes
# fixture_server, fixture_ws and fixture_profile_id to the calling script.
load_agent_config_fixture() {
	[ -r "$AGENT_CONFIG_FIXTURE" ] ||
		die "no agent-config fixture at $AGENT_CONFIG_FIXTURE — run ./reset.sh first"
	fixture_server=$(jq -er .server_url "$AGENT_CONFIG_FIXTURE") ||
		die "agent-config fixture has no server_url"
	fixture_ws=$(jq -er .workspace_id "$AGENT_CONFIG_FIXTURE") ||
		die "agent-config fixture has no workspace_id"
	[ "$(canonical_url "$fixture_server")" = "$(canonical_url "$ACCESS_URL")" ] ||
		die "agent-config fixture names $fixture_server, not $ACCESS_URL — rerun ./reset.sh"
	[ "$fixture_ws" = "$(workspace_id)" ] ||
		die "agent-config fixture names workspace $fixture_ws, not $(workspace_id) — rerun ./reset.sh"
	fixture_profile_id=$(jq -er '.profile // ""' "$AGENT_CONFIG_FIXTURE") ||
		die "agent-config fixture has no profile"
	case $fixture_profile_id in
	'' | *[!0-9a-f-]*) die "agent-config fixture has no valid runtime profile id" ;;
	esac
	[ "${#fixture_profile_id}" -eq 36 ] ||
		die "agent-config fixture has no valid runtime profile id"
}

apply_agent_config() {
	# Apply the agent-config revision reset.sh recorded. Foreman reads revisions
	# only from its admin surface and only at startup, so this runs after the
	# instance is up: restore the saved facts, port-forward the ops Service, write
	# the revision, restart the container in place, and read back both the revision
	# and the upstream runtime. The port-forward is local to this function and
	# always torn down; the deployment-wide token travels in a private curl config,
	# never in argv.
	load_agent_config_fixture
	restore_instance_state
	# The catalog and release registries are loaded once at process start, and
	# the restore above writes their files underneath a process that started
	# with an empty emptyDir. Restart before asking the admin surface for the
	# source, or it answers with the pre-restore (empty) registry.
	restart_instance_container
	info "restarted the $INSTANCE_NS/$INSTANCE container to load the restored facts"
	# A rerun finds the row the previous pass registered: scaling to zero does
	# not delete it upstream. Record what it looked like before this round
	# registers, so the readback can require this round's own registration
	# rather than accepting the row the previous pass left (offline, with the
	# old last_seen_at).
	# wire.sh captured this at entry, before the first restart moves the
	# heartbeat. Re-reading here would let this round's own process define the
	# baseline and disable the freshness comparison.
	[ -n "${WIRE_BASELINE_SEEN+x}" ] ||
		die "no wire.sh entry runtime baseline — refusing to register without a prior-row boundary"
	prior_runtime_seen=$WIRE_BASELINE_SEEN
	if [ -z "$prior_runtime_seen" ]; then
		info "no prior runtime row for this fixture — a cold start is expected"
	fi
	ops_surface apply_agent_config_surface
	# The revision lives on the Pod's emptyDir, so a Deployment rollout would
	# delete the Pod and the revision with it. Restart the container in place
	# instead: the emptyDir survives, and the new process reads the revision at
	# startup.
	restart_instance_container
	info "restarted the $INSTANCE_NS/$INSTANCE container to load the agent-config revision"
	# Startup discovery registers the runtime through the upstream daemon API.
	# The final readback happens after the last restart and must find exactly
	# one bindable omp row in the whole workspace: selfcheck and bind-agent
	# judge the unfiltered list, so a second omp row cannot be ignored. The
	# heartbeat must parse and be strictly newer than this round's boundary,
	# which proves the process that loaded the revision is the one online.
	# The test-server credential travels in a private curl config, never argv.
	# Captured after the final restart is Ready: a heartbeat at or before this
	# second can only come from the process that loaded the old facts.
	boundary_epoch=${TEST_MULTICA_BOUNDARY_EPOCH:-$(date -u +%s)}
	runtime_boundary=$(date -u -d "@$boundary_epoch" +%Y-%m-%dT%H:%M:%SZ)
	(
		set -eu
		curl_config=$(mktemp)
		chmod 600 "$curl_config"
		printf 'header = "Authorization: Bearer %s"\n' "$(pat)" >"$curl_config"
		trap 'rm -f "$curl_config"' EXIT
		attempt=0
		while :; do
			runtimes=$(ops_curl -fsS -m 30 --config "$curl_config" \
				"$SERVER_URL/api/runtimes?workspace_id=$(workspace_id)") || runtimes=
			ok=false
			if runtime_is_unique_fresh_online "${runtimes:-[]}" "$prior_runtime_seen" "$boundary_epoch"; then
				ok=true
			fi
			if [ "$ok" = true ]; then
				break
			fi
			attempt=$((attempt + 1))
			if [ "$attempt" -ge "${TEST_MULTICA_RUNTIME_RETRIES:-120}" ]; then
				printf '%s\n' "${runtimes:-}" >&2
				die "the control plane did not register a unique fresh online provider=omp runtime for $FOREMAN_DAEMON_ID/profile $fixture_profile_id (prior last_seen_at '${prior_runtime_seen:-none}', boundary $runtime_boundary)"
			fi
			sleep 1
		done
	)
	info "runtime registered upstream: workspace $(workspace_id), daemon $FOREMAN_DAEMON_ID, profile $fixture_profile_id, provider omp, unique and online"
}

# The retry line is a diagnostic, not a record: an argument that could carry a
# credential is masked whole before it reaches it (the value sits inside the
# argument, so masking the value alone would still leak the rest of the pair).
redact() {
	_redacted=
	for _arg in "$@"; do
		case $_arg in
		*token* | *TOKEN* | *Authorization* | *Bearer*) _arg=REDACTED ;;
		esac
		_redacted="$_redacted$_arg "
	done
	printf '%s' "${_redacted% }"
}

# kubectl with retries. The test cluster shares its node with the instance
# under test; a starved API server answers with a TLS handshake timeout instead
# of an error, which is not a reason to fail a reset.
#
# Do not wrap a command that reads stdin (`kubectl apply -f -`): a retry would
# find the stream already consumed. Render to a file first.
k() {
	attempt=0
	while :; do
		if kubectl "$@"; then
			return 0
		fi
		attempt=$((attempt + 1))
		if [ "$attempt" -ge "${TEST_MULTICA_KUBECTL_RETRIES:-5}" ]; then
			return 1
		fi
		info "kubectl $(redact "$@") failed — retrying ($attempt)"
		sleep $((attempt * 5))
	done
}

# The profile's personal access token: the acceptance side's credential
# (查询面凭据). Read from the profile config the CLI itself uses.
pat() {
	[ -r "$PROFILE_CONFIG" ] || die "no CLI profile at $PROFILE_CONFIG — run ./reset.sh first"
	jq -er .token "$PROFILE_CONFIG" || die "profile $PROFILE_CONFIG carries no token"
}

# api <method> <path> [json-body] — authenticated call against the test server.
api() {
	method=$1
	path=$2
	body=${3:-}
	if [ -n "$body" ]; then
		curl -fsS -m 60 -X "$method" "$SERVER_URL$path" \
			-H "Authorization: Bearer $(pat)" \
			-H 'Content-Type: application/json' \
			-d "$body"
	else
		curl -fsS -m 60 -X "$method" "$SERVER_URL$path" \
			-H "Authorization: Bearer $(pat)"
	fi
}

# Workspace-scoped variant of api().
wsapi() {
	method=$1
	path=$2
	body=${3:-}
	ws=$(workspace_id)
	if [ -n "$body" ]; then
		curl -fsS -m 60 -X "$method" "$SERVER_URL$path" \
			-H "Authorization: Bearer $(pat)" \
			-H "X-Workspace-ID: $ws" \
			-H 'Content-Type: application/json' \
			-d "$body"
	else
		curl -fsS -m 60 -X "$method" "$SERVER_URL$path" \
			-H "Authorization: Bearer $(pat)" \
			-H "X-Workspace-ID: $ws"
	fi
}

# The test workspace id from the profile (the acceptance side's
# MULTICA_WORKSPACE_ID).
workspace_id() {
	jq -er .workspace_id "$PROFILE_CONFIG" || die "profile $PROFILE_CONFIG carries no workspace_id"
}

# psql against the test server's own database. It carries the reset entry's
# writes as well as its reads (UPDATE / DELETE), so it is named for what it
# does. Runs inside the persistence pod; no credential leaves the cluster.
psql_exec() {
	k exec deploy/postgres -n "$NS" -- \
		psql -v ON_ERROR_STOP=1 -U multica -d multica -qtAX -c "$1"
}

# --- The instance under test -------------------------------------------------

# Is one object of the instance under test there? 0 = present, 1 = definitively
# absent, dies when the API cannot answer at all. The first read is unretried
# because NotFound is a definitive answer and a retry loop would spend its
# budget on it; anything else is a read failure — a starved API server answers
# with a TLS handshake timeout here — and goes through k() like every other
# read.
instance_object_present() {
	_kind=$1
	_name=$2
	if _out=$(kubectl -n "$INSTANCE_NS" get "$_kind" "$_name" -o name 2>&1); then
		return 0
	fi
	case $_out in
	*NotFound*) return 1 ;;
	esac
	# The retry's own error is the one to report: the first read's message may
	# be a transient failure the retry already got past.
	_retry_out=$(k -n "$INSTANCE_NS" get "$_kind" "$_name" -o name 2>&1 >/dev/null) ||
		die "cannot read $_kind/$_name in $INSTANCE_NS — ${_retry_out:-$_out}"
	return 0
}

# One env key of the instance under test's first container (`containers[0]`).
instance_env() {
	instance_object_present deploy "$INSTANCE" || return 1
	k -n "$INSTANCE_NS" get deploy "$INSTANCE" \
		-o jsonpath="{.spec.template.spec.containers[0].env[?(@.name==\"$1\")].value}"
}

# Scale the instance under test to 0 and wait for its pod to go away. Gate ②
# is a pre-start assertion — the runtime list must be empty before the instance
# starts — so both the reset entry (the wipe has to be observable) and the
# wiring entry (the assertion must not race its own rollout) bring it down
# first. An instance that is not deployed at all is left to the self-check,
# which reports the missing Deployment as the blocked environment it is.
stop_instance() {
	if ! instance_object_present deploy "$INSTANCE"; then
		info "instance $INSTANCE_NS/$INSTANCE is not deployed — nothing to stop"
		return 0
	fi
	replicas=$(k -n "$INSTANCE_NS" get deploy "$INSTANCE" -o jsonpath='{.spec.replicas}')
	# An absent spec.replicas reads as empty, and the API server's default is
	# 1 — not 0. Empty must not take the "already stopped" path.
	if [ "${replicas:-1}" -eq 0 ]; then
		info "instance $INSTANCE_NS/$INSTANCE is already stopped"
		return 0
	fi
	k -n "$INSTANCE_NS" scale deploy "$INSTANCE" --replicas=0 >/dev/null
	# The wait runs only while pods are listed: `--for=delete` errors when the
	# selector matches nothing, which is the state wanted here. A pod that
	# outlives the wait is reported instead of swallowed — the gate's ② that
	# follows is what decides, and it needs the pod actually gone.
	selector=$(k -n "$INSTANCE_NS" get deploy "$INSTANCE" -o jsonpath='{.spec.selector.matchLabels}' |
		jq -r 'to_entries | map("\(.key)=\(.value)") | join(",")') ||
		die "cannot read the selector of $INSTANCE_NS/$INSTANCE"
	[ -n "$selector" ] || die "Deployment $INSTANCE_NS/$INSTANCE has no selector labels"
	pods=$(k -n "$INSTANCE_NS" get pod -l "$selector" -o name) ||
		die "cannot list the pods of $INSTANCE_NS/$INSTANCE"
	if [ -n "$pods" ]; then
		kubectl -n "$INSTANCE_NS" wait --for=delete pod -l "$selector" --timeout=120s >/dev/null 2>&1 ||
			printf 'test-multica: error: pods of %s/%s are still terminating after 120s\n' \
				"$INSTANCE_NS" "$INSTANCE" >&2
	fi
	info "stopped $INSTANCE_NS/$INSTANCE"
}

# --- The model endpoint: registration ----------------------------------------

# model_endpoint_configured: 0 when the whole triple is set, 1 when none of it
# is. A partial triple is an operator error: running without the endpoint it
# names would masquerade as the baseline, and running with a guessed value
# would silently send traffic somewhere nobody named.
model_endpoint_configured() {
	if [ -z "$MODEL_BASE_URL" ] && [ -z "$MODEL_ID" ] &&
		[ -z "$MODEL_API_KEY" ] && [ -z "$MODEL_API_KEY_FILE" ]; then
		return 1
	fi
	[ -n "$MODEL_BASE_URL" ] ||
		die "model endpoint is incomplete: TEST_MULTICA_MODEL_BASE_URL is unset"
	[ -n "$MODEL_ID" ] ||
		die "model endpoint is incomplete: TEST_MULTICA_MODEL_ID is unset"
	[ -n "$MODEL_API_KEY" ] || [ -n "$MODEL_API_KEY_FILE" ] ||
		die "model endpoint is incomplete: set TEST_MULTICA_MODEL_API_KEY or TEST_MULTICA_MODEL_API_KEY_FILE"
	return 0
}

# model_api_key: the credential from the environment, or from the file it
# names (a mounted file is the other admitted carrier). A configured but
# unreadable file is a hard error: never a missing credential that quietly
# changes the round's behaviour.
model_api_key() {
	if [ -n "$MODEL_API_KEY" ]; then
		printf '%s' "$MODEL_API_KEY"
		return 0
	fi
	[ -n "$MODEL_API_KEY_FILE" ] || return 1
	[ -r "$MODEL_API_KEY_FILE" ] ||
		die "model endpoint credential file is not readable: $MODEL_API_KEY_FILE"
	_key=$(cat "$MODEL_API_KEY_FILE")
	[ -n "$_key" ] ||
		die "model endpoint credential file is empty: $MODEL_API_KEY_FILE"
	printf '%s' "$_key"
}

# model_selector: the value the test agent's `model` field carries. omp's
# persistable selector is `provider/id`; the bare id would let its provider
# ranking pick a different backend for the same id.
model_selector() {
	printf '%s/%s' "$MODEL_PROVIDER" "$MODEL_ID"
}

# model_source: which source serves this round — `endpoint` when the
# deployment supplies the triple, else the local source setting. The triple is
# absolute; an unknown local-source value is an operator error, never a silent
# fallback to a source nobody named.
model_source() {
	if model_endpoint_configured; then
		printf 'endpoint'
		return 0
	fi
	case $MODEL_LOCAL_SOURCE in
	scripted | ollama) printf '%s' "$MODEL_LOCAL_SOURCE" ;;
	*) die "TEST_MULTICA_MODEL_LOCAL_SOURCE must be scripted or ollama (got '$MODEL_LOCAL_SOURCE')" ;;
	esac
}

# yaml_scalar <value>: a YAML scalar carrying the value verbatim. jq quotes it
# (a JSON string is a YAML double-quoted scalar), so `:`, `#`, quotes and
# control characters cannot re-shape the document.
yaml_scalar() {
	jq -Rn --arg value "$1" '$value'
}

# secret_scalar: a YAML scalar built from stdin, so a credential never reaches
# an argument list (process lists, retry diagnostics). A trailing newline is
# not part of the value.
secret_scalar() {
	jq -Rn '[inputs] | join("\n")'
}

# model_provider_document: the registration the carrier Pods materialise —
# exactly one provider with one model. `apiKey` is the literal key: the file
# itself is the mounted carrier every Job pod reads, so no environment lookup
# is involved and discovery and task runs resolve the same credential.
model_provider_document() {
	_key=$(model_api_key) || die "model endpoint credential is missing"
	printf 'providers:\n'
	printf '  %s:\n' "$(yaml_scalar "$MODEL_PROVIDER")"
	printf '    baseUrl: %s\n' "$(yaml_scalar "$MODEL_BASE_URL")"
	printf '    apiKey: %s\n' "$(printf '%s' "$_key" | secret_scalar)"
	printf '    api: %s\n' "$(yaml_scalar "$MODEL_API")"
	printf '    models:\n'
	printf '      - id: %s\n' "$(yaml_scalar "$MODEL_ID")"
	printf '        name: %s\n' "$(yaml_scalar "$(model_selector)")"
}

# model_provider_json is the same registration as one compact, key-sorted JSON
# object. The agent-config admin surface accepts only a JSON object and records
# the digest of its canonical form, so the fixture emits the object in the
# shape encoding/json produces: sorted keys, HTML-safe `<`, `>` and `&`, and
# escaped U+2028/U+2029 separators. The credential travels on stdin so it never
# reaches jq's argv.
model_provider_json() {
	_key=$(model_api_key) || die "model endpoint credential is missing"
	_json=$(printf '%s' "$_key" | jq -Rs -cS \
		--arg provider "$MODEL_PROVIDER" \
		--arg baseUrl "$MODEL_BASE_URL" \
		--arg api "$MODEL_API" \
		--arg id "$MODEL_ID" \
		--arg name "$(model_selector)" \
		'. as $apiKey | {providers: {($provider): {baseUrl: $baseUrl, apiKey: $apiKey, api: $api, models: [{id: $id, name: $name}]}}}' |
		sed -e 's/&/\\u0026/g' -e 's/</\\u003c/g' -e 's/>/\\u003e/g' \
			-e 's/\xe2\x80\xa8/\\u2028/g' -e 's/\xe2\x80\xa9/\\u2029/g') ||
		die "could not encode the model provider registration"
	printf '%s' "$_json"
}

# agent_config_document is the document the round registers as its agent-config
# revision and the per-attempt projection Secret carries. Foreman keeps only
# the revision's digest, so the fixture rebuilds the same document from the
# round's model source instead of storing it a second time. The ollama source
# has no provider registration file (omp uses its built-in provider), so its
# revision carries an empty object.
agent_config_document() {
	_source=$(model_source) || die "cannot resolve the model source"
	case $_source in
	endpoint)
		model_provider_json
		;;
	scripted)
		scripted_model_backend ||
			die "Deployment $NS/$SCRIPTED_BACKEND_DEPLOY is missing — deploy the scripted backend before applying agent-config"
		scripted_model_endpoint "$scripted_model_id"
		model_provider_json
		;;
	ollama)
		local_model_backend ||
			die "Deployment $NS/$MODEL_BACKEND_DEPLOY is missing — deploy the ollama backend before applying agent-config"
		printf '{}'
		;;
	esac
}

# state_root: the node path the Job home is mounted from. The instance under
# test's own FOREMAN_STATE_ROOT wins — that is the path its Job template
# mounts — with the product default as the fallback for a round whose
# Deployment is not deployed yet.
state_root() {
	_root=$(instance_env FOREMAN_STATE_ROOT 2>/dev/null) || _root=
	printf '%s' "${_root:-$STATE_ROOT}"
}

# --- The test server's artifact ----------------------------------------------
# The backend and web images follow upstream's `latest` tag, so a round's
# identity is the image the Deployment declares, the digest the running pod
# actually carries and the version that image's own binary reports — a tag is
# movable, and /api/config's server_version is the server describing itself.
# ./deploy.sh records the identity, ./selfcheck.sh ③ judges it, and the UAT
# carriers read the same faces.

# server_image_reference: the backend image the test cluster's Deployment
# declares. Empty when it cannot be read; the caller names the failure.
server_image_reference() {
	kubectl get deploy backend -n "$NS" \
		-o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null
}

# server_image_digest <component>: the digest of the image the running
# component's pod carries (the container name equals the component for every
# Deployment in deploy.yaml). The runtime reports `imageID` as `sha256:…`,
# `docker://sha256:…` or `repo@sha256:…`; the digest is the last `sha256:` part.
server_image_digest() {
	_component=${1:-backend}
	kubectl get pod -n "$NS" -l "app.kubernetes.io/component=$_component" -o json 2>/dev/null |
		jq -r --arg name "$_component" '[.items[]
			| select(.status.phase == "Running")
			| .status.containerStatuses[]?
			| select(.name == $name)
			| .imageID][0] // empty' 2>/dev/null |
		sed -n 's/.*\(sha256:[0-9a-f]\{64\}\).*/\1/p'
}

# server_image_version: the version the running backend image's own binary
# reports. The image ships the `multica` CLI beside the server (upstream
# Dockerfile), and both are stamped from the release it was built as; asking it
# keeps the gate free of a hardcoded release.
server_image_version() {
	kubectl exec -n "$NS" deploy/backend -- sh -c \
		'command -v multica >/dev/null 2>&1 && multica version --output json || /app/multica version --output json' 2>/dev/null |
		jq -r '.version // empty' 2>/dev/null
}

# schedulable_linux_nodes: every node a Job can land on, one name per line.
# The registration has to exist on all of them: no selector pins a task Job to
# the node the catalog probe landed on (node homogeneity, 02-contracts §8.7).
schedulable_linux_nodes() {
	k get nodes -l kubernetes.io/os=linux -o json |
		jq -r '.items[]
			| select(.spec.unschedulable != true)
			| select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))
			| .metadata.name'
}

# model_provider_secret <document>: apply the registration as the namespace's
# Secret — one object, updated in place. It carries the credential so the
# carrier Pods copy it without the value ever reaching an argument list.
# The body runs in a subshell so its EXIT trap stays local: a bare `trap - 0`
# here would clear whatever trap the caller installed (reset.sh's lock
# cleanup), leaving the lock behind after a successful run.
model_provider_secret() (
	_work=$(mktemp -d)
	trap 'rm -rf "$_work"' 0
	printf '%s\n' "$1" >"$_work/models.yml"
	chmod 0600 "$_work/models.yml"
	k create secret generic "$MODEL_SECRET" -n "$NS" \
		--from-file="models.yml=$_work/models.yml" --dry-run=client -o yaml >"$_work/secret.yaml" ||
		die "cannot render the model provider Secret"
	k apply -f "$_work/secret.yaml" >/dev/null ||
		die "cannot apply the model provider Secret"
	rm -rf "$_work"
)

# model_provider_pod <name> <node> <script> <with-secret> <capabilities>: run
# one one-shot Pod pinned to the node, with the node's Job home mounted at
# /node-home. `with-secret` mounts the registration read-only at /provider; the
# script itself never carries the credential. `capabilities` is the JSON array
# its own script needs — one set per carrier (MODEL_WRITE_CAPS /
# MODEL_REMOVE_CAPS) — not a shared maximum.
model_provider_pod() (
	_name=$1
	_node=$2
	_script=$3
	_with_secret=$4
	_caps=$5
	_home="$(state_root)/home/$(workspace_id)"
	_work=$(mktemp -d)
	trap 'rm -rf "$_work"' 0
	jq -n --arg name "$_name" --arg ns "$NS" --arg node "$_node" \
		--arg image "$MODEL_IMAGE" --arg home "$_home" \
		--arg secretname "$MODEL_SECRET" \
		--arg script "$_script" --argjson secret "$_with_secret" \
		--argjson caps "$_caps" '
		{
			apiVersion: "v1",
			kind: "Pod",
			metadata: {
				name: $name,
				namespace: $ns,
				labels: {
					"app.kubernetes.io/name": "test-multica",
					"test-multica/role": "model-provider"
				}
			},
			spec: {
				nodeName: $node,
				restartPolicy: "Never",
				automountServiceAccountToken: false,
				securityContext: { runAsUser: 0, runAsGroup: 0 },
				tolerations: [{ operator: "Exists" }],
				containers: [{
					name: "write",
					image: $image,
					imagePullPolicy: "IfNotPresent",
					command: ["sh", "-ec"],
					args: [$script],
					securityContext: {
						runAsUser: 0,
						allowPrivilegeEscalation: false,
						readOnlyRootFilesystem: true,
						capabilities: { drop: ["ALL"], add: $caps }
					},
					resources: {
						requests: { cpu: "10m", memory: "16Mi" },
						limits: { cpu: "200m", memory: "128Mi" }
					},
					volumeMounts: (
						[{ name: "home", mountPath: "/node-home" }] +
						(if $secret then
							[{ name: "provider", mountPath: "/provider", readOnly: true }]
						else [] end)
					)
				}],
				volumes: (
					[{ name: "home", hostPath: { path: $home, type: "DirectoryOrCreate" } }] +
					(if $secret then
						[{ name: "provider", secret: { secretName: $secretname, defaultMode: 256 } }]
					else [] end)
				)
			}
		}' >"$_work/pod.yaml" ||
		die "cannot render the model provider Pod"
	k delete pod "$_name" -n "$NS" --ignore-not-found --wait=true >/dev/null 2>&1 || true
	k apply -f "$_work/pod.yaml" >/dev/null ||
		die "cannot apply the model provider Pod $_name"
	_deadline=$(( $(date +%s) + MODEL_WAIT ))
	while :; do
		_phase=$(kubectl -n "$NS" get pod "$_name" -o jsonpath='{.status.phase}' 2>/dev/null) ||
			_phase=
		case $_phase in
		Succeeded) break ;;
		Failed)
			kubectl -n "$NS" describe pod "$_name" 2>&1 | tail -20 >&2
			die "model provider Pod $_name on node $_node failed"
			;;
		esac
		[ "$(date +%s)" -lt "$_deadline" ] || {
			printf 'test-multica: error: model provider Pod %s on node %s is %s after %ss\n' \
				"$_name" "$_node" "${_phase:-unknown}" "$MODEL_WAIT" >&2
			die "the model endpoint was not written on node $_node"
		}
		sleep 3
	done
	k delete pod "$_name" -n "$NS" --ignore-not-found --wait=true >/dev/null ||
		info "model provider Pod $_name outlived its run — delete it when convenient"
	rm -rf "$_work"
)

# The carrier scripts, each with the capability set its Pod runs with. `write`
# hands the registration to the Job's agent uid (the reference template's
# prepare does the same for the rest of the home); `remove` takes only the
# registration file, never the rest of the node state. `write` needs CHOWN for
# the handover, DAC_OVERRIDE to rewrite the existing 0600 file, and FOWNER to
# chmod an inode chown just handed to 1000 (DAC_OVERRIDE covers read/write/
# execute only). `remove` only traverses that 1000-owned 0700 directory and
# unlinks one file: DAC_OVERRIDE alone.
MODEL_WRITE_SCRIPT='set -eu
[ -f /provider/models.yml ] || { echo "the provider Secret is not mounted at /provider" >&2; exit 2; }
dir=/node-home/.omp/agent
mkdir -p "$dir"
umask 077
cp /provider/models.yml "$dir/models.yml"
chown 1000:1000 /node-home/.omp "$dir" "$dir/models.yml"
chmod 0700 /node-home/.omp
chmod 0700 "$dir"
chmod 0600 "$dir/models.yml"'
MODEL_WRITE_CAPS='["CHOWN","DAC_OVERRIDE","FOWNER"]'
MODEL_REMOVE_SCRIPT='set -eu
rm -f /node-home/.omp/agent/models.yml'
MODEL_REMOVE_CAPS='["DAC_OVERRIDE"]'

# install_model_provider: the Secret first (the declarative copy), then one
# Pod per schedulable node. A failure anywhere is fatal: a half-registered
# environment would make the round's verdict unreadable.
install_model_provider() {
	_doc=$(model_provider_document) || die "cannot build the model provider registration"
	model_provider_secret "$_doc"
	_nodes=$(schedulable_linux_nodes) ||
		die "cannot list the schedulable nodes"
	[ -n "$_nodes" ] ||
		die "no schedulable Linux node — the model endpoint cannot be registered"
	for _node in $_nodes; do
		model_provider_pod "$MODEL_POD_PREFIX-$_node" "$_node" \
			"$MODEL_WRITE_SCRIPT" true "$MODEL_WRITE_CAPS"
		info "model endpoint registered on node $_node ($(model_selector))"
	done
}

# remove_model_provider: undo a previous round's registration. Runs on every
# endpoint-less reset, with no precondition: the registration lives on the
# node-local home, which outlives the test namespace (`recycle.sh` deletes the
# namespace only), so neither the Secret nor the recreated agent row can tell
# whether a previous round left one behind. Both actions are idempotent
# (`rm -f`, `delete --ignore-not-found`); the cost is one one-shot Pod per
# schedulable node.
remove_model_provider() {
	_nodes=$(schedulable_linux_nodes) ||
		die "cannot list the schedulable nodes"
	for _node in $_nodes; do
		model_provider_pod "$MODEL_POD_PREFIX-$_node" "$_node" \
			"$MODEL_REMOVE_SCRIPT" false "$MODEL_REMOVE_CAPS"
	done
	k delete secret "$MODEL_SECRET" -n "$NS" --ignore-not-found >/dev/null ||
		die "cannot delete the model provider Secret"
	info "removed the model provider registration"
}

# set_agent_model <agent-id> <selector>: point the test agent at the
# registration (or clear it with an empty selector). Upstream v0.11 validates
# the write against the agent's runtime, and ./reset.sh deliberately leaves the
# agent unbound until Foreman registers one: that branch returns 3 and
# ./bind-agent.sh applies the write after the binding.
set_agent_model() {
	_body=$(jq -nc --arg model "$2" '{model: $model}') ||
		die "cannot render the agent model update"
	if wsapi PUT "/api/agents/$1" "$_body" >/dev/null 2>&1; then
		return 0
	fi
	_agent=$(wsapi GET "/api/agents/$1" 2>/dev/null) || return 1
	_runtime=$(printf '%s' "$_agent" | jq -r '.runtime_id // ""' 2>/dev/null) ||
		return 1
	[ -z "$_runtime" ] || return 1
	info "agent $1 has no runtime yet — model write deferred to ./bind-agent.sh"
	return 3
}

# write_agent_model <agent-id> <selector> <failure>: set_agent_model with the
# deferred branch treated as success — the caller retries after binding.
write_agent_model() {
	_rc=0
	set_agent_model "$1" "$2" || _rc=$?
	case $_rc in
	0 | 3) ;;
	*) die "$3" ;;
	esac
}

# set_agent_env <agent-id> <base-url>: the env endpoint replaces the map
# wholesale, so every branch states the whole map — the local engine's address
# when it is the model source, nothing otherwise.
set_agent_env() {
	if [ -n "$2" ]; then
		_body=$(jq -nc --arg url "$2" '{custom_env: {OLLAMA_BASE_URL: $url}}') ||
			die "cannot render the agent env update"
	else
		_body='{"custom_env":{}}'
	fi
	wsapi PUT "/api/agents/$1/env" "$_body" >/dev/null
}

# apply_round_model <agent-id>: write the round's model selector and backend
# address onto an agent that is already bound. ./bind-agent.sh calls this after
# the runtime exists; ./reset.sh's earlier write is deferred for that reason.
# The selector is re-derived from the round's source rather than carried in
# state, so a re-run binds the agent and its model together.
apply_round_model() {
	_text=
	_url=
	_source=$(model_source) || die "cannot resolve the model source"
	case $_source in
	endpoint)
		_text=$(model_selector)
		;;
	scripted)
		if scripted_model_backend; then
			_text=$scripted_model_text
		fi
		;;
	ollama)
		if local_model_backend; then
			_text=$local_model_text
			_url=$MODEL_BACKEND_URL
		fi
		;;
	esac
	set_agent_model "$1" "$_text" || return 1
	set_agent_env "$1" "$_url"
}

# local_model_backend: the keyless engine ./deploy.sh installed, as the
# selector the agent carries. Its own pull step names the served id, and the
# selector names that tag in full (`ollama/<id>:<tag>`): omp resolves a
# provided selector against the catalog it discovers at startup, which lists
# served tags, so the untagged family has no row to match and is refused before
# any task starts. 0 = `local_model_text` holds the selector, 1 = no backend is
# deployed — a NotFound is an answer — and a read that fails for any other
# reason dies: a starved API server must not read as "no backend", which would
# clear a working agent's model.
local_model_backend() {
	_err=$(mktemp) || die "cannot create a temporary file"
	if _id=$(kubectl -n "$NS" get deploy "$MODEL_BACKEND_DEPLOY" \
		-o jsonpath='{.spec.template.spec.initContainers[0].env[?(@.name=="OLLAMA_MODEL")].value}' 2>"$_err"); then
		rm -f "$_err"
	else
		_err_text=$(cat "$_err")
		case $_err_text in
		*NotFound*)
			rm -f "$_err"
			return 1
			;;
		esac
		# The retry's own error is the one to report: the first read's message
		# may be a transient failure the retry already got past.
		if ! _id=$(k -n "$NS" get deploy "$MODEL_BACKEND_DEPLOY" \
			-o jsonpath='{.spec.template.spec.initContainers[0].env[?(@.name=="OLLAMA_MODEL")].value}' 2>"$_err"); then
			_err_text=$(cat "$_err")
			rm -f "$_err"
			die "cannot read Deployment $NS/$MODEL_BACKEND_DEPLOY — ${_err_text:-no output}"
		fi
		rm -f "$_err"
	fi
	[ -n "$_id" ] || return 1
	local_model_text="ollama/${_id}"
}

# scripted_model_backend: the fixture backend ./deploy.sh installed, as the
# endpoint registration shape. The id is read back from the applied Deployment
# (the manifest renders it there) instead of reusing this process's copy: a
# round cannot register a model the served endpoint does not answer. 0 =
# `scripted_model_id` and `scripted_model_text` hold the bare id and the
# selector, 1 = not deployed (the self-check reports that), and a read failure
# of any other kind dies for the same reason the ollama reader does.
scripted_model_backend() {
	_err=$(mktemp) || die "cannot create a temporary file"
	if _id=$(kubectl -n "$NS" get deploy "$SCRIPTED_BACKEND_DEPLOY" \
		-o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="SCRIPTED_MODEL_ID")].value}' 2>"$_err"); then
		rm -f "$_err"
	else
		_err_text=$(cat "$_err")
		case $_err_text in
		*NotFound*)
			rm -f "$_err"
			return 1
			;;
		esac
		if ! _id=$(k -n "$NS" get deploy "$SCRIPTED_BACKEND_DEPLOY" \
			-o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="SCRIPTED_MODEL_ID")].value}' 2>"$_err"); then
			_err_text=$(cat "$_err")
			rm -f "$_err"
			die "cannot read Deployment $NS/$SCRIPTED_BACKEND_DEPLOY — ${_err_text:-no output}"
		fi
		rm -f "$_err"
	fi
	[ -n "$_id" ] || return 1
	scripted_model_id=$_id
	scripted_model_text="$SCRIPTED_MODEL_PROVIDER/$_id"
}

# scripted_model_endpoint <id>: the scripted backend expressed as the endpoint
# registration the existing installer writes — one provider, one model, the
# in-cluster URL. The deployment-supplied names are shadowed on purpose: one
# source has one registration, and the installer reads these same variables.
scripted_model_endpoint() {
	MODEL_BASE_URL=$SCRIPTED_MODEL_URL
	MODEL_ID=$1
	MODEL_API_KEY=$SCRIPTED_MODEL_TOKEN
	MODEL_API_KEY_FILE=
	MODEL_PROVIDER=$SCRIPTED_MODEL_PROVIDER
	MODEL_API=$SCRIPTED_MODEL_API
}

# register_model_endpoint: the one writer of the agent's model and custom_env.
# The precedence is explicit: the deployment-supplied endpoint wins; without it
# the selected local source — the scripted fixture backend by default, the
# keyless ollama engine when a round asks for it — is registered through the
# same installer; with neither the model is cleared. The endpoint-less rollback
# is unconditional — the agent row is not evidence of a carrier (it is
# recreated every round and the node-local file survives the namespace).
# `agent_id` and `AGENT_NAME` belong to the calling entry; `model_text` is the
# value the entry reports.
register_model_endpoint() {
	model_text=未配置
	source=$(model_source) || die "cannot resolve the model source"
	if [ "$source" = endpoint ]; then
		install_model_provider ||
			die "the model endpoint could not be registered"
		model_text=$(model_selector)
		write_agent_model "$agent_id" "$model_text" \
			"cannot point agent $AGENT_NAME at $model_text"
		set_agent_env "$agent_id" "" ||
			die "cannot clear agent $AGENT_NAME's model backend address"
		info "agent $AGENT_NAME → $model_text"
		return 0
	fi
	info "未配置模型端点"
	remove_model_provider ||
		die "cannot clear the previous model endpoint registration"
	case $source in
	scripted)
		if scripted_model_backend; then
			scripted_model_endpoint "$scripted_model_id"
			install_model_provider ||
				die "the scripted model endpoint could not be registered"
			model_text=$scripted_model_text
			write_agent_model "$agent_id" "$model_text" \
				"cannot point agent $AGENT_NAME at $model_text"
			set_agent_env "$agent_id" "" ||
				die "cannot clear agent $AGENT_NAME's model backend address"
			info "agent $AGENT_NAME → $model_text ($SCRIPTED_MODEL_URL)"
			return 0
		fi
		;;
	ollama)
		if local_model_backend; then
			model_text=$local_model_text
			write_agent_model "$agent_id" "$model_text" \
				"cannot point agent $AGENT_NAME at $model_text"
			set_agent_env "$agent_id" "$MODEL_BACKEND_URL" ||
				die "cannot set agent $AGENT_NAME's model backend address"
			info "agent $AGENT_NAME → $model_text ($MODEL_BACKEND_URL)"
			return 0
		fi
		;;
	esac
	write_agent_model "$agent_id" "" "cannot clear the agent model"
	set_agent_env "$agent_id" "" ||
		die "cannot clear agent $AGENT_NAME's model backend address"
}
