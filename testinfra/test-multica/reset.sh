#!/bin/sh
# Reset the test multica cluster to its clean state — the reset entry of
# the test environment's 运维接口 (`README.md`), run before every
# acceptance round.
#
#   ./reset.sh                 # stop the instance, wipe rows, rebuild objects
#   ./reset.sh --print-token   # …and print the profile's token (wiring input)
#
# What it does, in order:
#
#   1. stop — scale the instance under test to 0: gate ② is a pre-start
#      assertion (the runtime list must be empty before the instance starts),
#      and a running instance would re-register the runtime this entry is
#      about to wipe;
#   2. credentials — ensure the CLI profile holds a working personal access
#      token for the test server (creating the account on first use);
#   3. workspace — ensure the test workspace exists and is selected;
#   4. wipe — delete every runtime row and task row of the test workspace
#      (可重置). The agent rows survive, unbound;
#   5. rebuild the test objects — writable repository, test agent and failure
#      agent (both unbound), chat entry; drop the pin and witness a
#      stopped-instance pin/restore left for the previous instance. The
#      omp runtime profile is created here too, bound to the control plane's
#      daemon identity, and its id is recorded as the agent-config profile;
#      the autopilot is not here: the server refuses an autopilot whose assignee
#      agent has no runtime, and this entry leaves the runtime list empty on
#      purpose — ./bind-agent.sh creates it once the agent is bound;
#   6. model — one writer, one precedence: the deployment-supplied endpoint
#      triple wins; without it the selected local source (the scripted fixture
#      backend by default, the keyless ollama engine when the round asks for
#      it) is registered through the same installer; with neither, the agent's
#      model is cleared and any registration a previous round left on the
#      nodes is removed (the node file outlives the namespace). The failure
#      agent is written unconditionally to a selector no round can resolve —
#      an empty one would let omp resolve the node's registration by itself and
#      the failed class would complete instead;
#   7. gate — ./selfcheck.sh: the environment gate ①②③④⑤ (the instance points
#      at the access point, the runtime list is empty, the running server's
#      version and digest are recorded and agree with the image, the selected
#      model source serves the round, and the CLI delivery settings are frozen:
#      digest-pinned carrier, declared supervisor source, positive proxy
#      budget).
#
# It is idempotent: everything is looked up by name and only created when
# missing; the runtime profile is likewise reused by name, the provider
# registration is one Secret applied in place and one file per node,
# overwritten (and removed unconditionally when the endpoint is absent). The
# agent stays unbound on purpose — ./bind-agent.sh binds it to the runtime the
# instance registers.

set -eu

. "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)/lib.sh"

need kubectl
need curl
need jq

print_token=0
for arg in "$@"; do
	case $arg in
	--print-token) print_token=1 ;;
	-h | --help)
		sed -n '2,45p' "$0" | sed 's/^# \{0,1\}//'
		exit 0
		;;
	*) die "unknown argument: $arg" ;;
	esac
done

# --- 1. stop the instance under test -----------------------------------------

# The wipe below only sticks while nothing is registered: a running instance
# re-registers the runtime row it just lost, and gate ② asserts that list is
# empty *before* the instance starts.
snapshot_instance_state
stop_instance

# --- 2. credentials ----------------------------------------------------------

# A live code row is required even for the fixed development code, so the login
# is always send-code → verify-code.
login_token() {
	attempt=0
	while :; do
		status=$(curl -sS -m 30 -o /dev/null -w '%{http_code}' -X POST "$SERVER_URL/auth/send-code" \
			-H 'Content-Type: application/json' -d "{\"email\":\"$ACCOUNT_EMAIL\"}") ||
			die "send-code unreachable at $SERVER_URL"
		case $status in
		200) break ;;
		429)
			[ "$attempt" -lt 1 ] || die "login code is rate limited — retry in a minute"
			info "login code rate limited (1/60s) — waiting"
			sleep 61
			attempt=$((attempt + 1))
			;;
		*) die "send-code failed with HTTP $status" ;;
		esac
	done
	curl -fsS -m 30 -X POST "$SERVER_URL/auth/verify-code" -H 'Content-Type: application/json' \
		-d "{\"email\":\"$ACCOUNT_EMAIL\",\"code\":\"$VERIFICATION_CODE\"}" | jq -er .token
}

ensure_credentials() {
	if [ -r "$PROFILE_CONFIG" ]; then
		status=$(curl -sS -m 60 -o /dev/null -w '%{http_code}' "$SERVER_URL/api/me" \
			-H "Authorization: Bearer $(pat)") || die "cannot reach $SERVER_URL"
		case $status in
		200)
			# The profile is this component's own, so its address fields are
			# refreshed on every reset: the addresses can move under a server
			# that is still serving, and a stale one strands every consumer of
			# the profile — including the self-check below.
			tmp=$(mktemp)
			jq --arg server "$SERVER_URL" --arg app "$ENTRY_URL" \
				'.server_url = $server | .app_url = $app' "$PROFILE_CONFIG" >"$tmp" &&
				mv "$tmp" "$PROFILE_CONFIG"
			info "credentials ok (profile $PROFILE)"
			return 0
			;;
		401) info "profile token rejected by $SERVER_URL — re-issuing" ;;
		*) die "cannot verify the profile token (HTTP $status)" ;;
		esac
	fi
	info "issuing a credential for $ACCOUNT_EMAIL on $SERVER_URL"
	jwt=$(login_token) || die "login failed"
	token=$(curl -fsS -m 60 -X POST "$SERVER_URL/api/tokens/" -H "Authorization: Bearer $jwt" \
		-H 'Content-Type: application/json' -d '{"name":"foreman-daemon"}' | jq -er .token) ||
		die "personal access token creation failed"
	mkdir -p "$(dirname "$PROFILE_CONFIG")"
	umask 077
	jq -n --arg server "$SERVER_URL" --arg app "$ENTRY_URL" --arg token "$token" \
		'{server_url:$server, app_url:$app, token:$token}' >"$PROFILE_CONFIG"
	info "wrote profile $PROFILE ($PROFILE_CONFIG)"
}

# --- 3. workspace ------------------------------------------------------------

ensure_workspace() {
	# A profile that already names a workspace is the fast path — the workspace
	# list is the slowest endpoint on a loaded server — but the id is only
	# trusted after it reads back: a rebuilt environment (升级 = 整环境重建)
	# leaves the profile file behind while the workspace it names is gone.
	if [ -r "$PROFILE_CONFIG" ]; then
		ws=$(jq -r '.workspace_id // ""' "$PROFILE_CONFIG")
		if [ -n "$ws" ] && api GET "/api/workspaces/$ws" >/dev/null 2>&1; then
			info "workspace $ws (from profile)"
			return 0
		fi
	fi
	ws=$(api GET /api/workspaces |
		jq -r --arg slug "$WORKSPACE_SLUG" '[.[] | select(.slug == $slug)][0].id // ""')
	if [ -z "$ws" ]; then
		ws=$(api POST /api/workspaces \
			"{\"name\":\"$WORKSPACE_NAME\",\"slug\":\"$WORKSPACE_SLUG\"}" | jq -er .id) ||
			die "workspace creation failed"
		info "created workspace $WORKSPACE_SLUG ($ws)"
	else
		info "workspace $WORKSPACE_SLUG ($ws)"
	fi
	tmp=$(mktemp)
	jq --arg ws "$ws" '.workspace_id = $ws' "$PROFILE_CONFIG" >"$tmp" && mv "$tmp" "$PROFILE_CONFIG"
}

# --- 4. wipe -----------------------------------------------------------------

wipe_rows() {
	ws=$(workspace_id)
	# psql does not interpolate its own variables in -c commands (only on
	# stdin), so the id is pasted into the statement; the shape check is what
	# makes that safe — it also turns a corrupt profile into a clear error
	# instead of a wipe that silently matches nothing.
	case $ws in
	*[!0-9a-f-]*) die "workspace_id is not a UUID: $ws" ;;
	esac
	[ "${#ws}" -eq 36 ] || die "workspace_id is not a UUID: $ws"
	# agent.runtime_id is a RESTRICT foreign key: unbind before deleting the
	# runtime rows. Task rows are deleted by agent (their workspace is only
	# reachable through the agent).
	psql_exec "UPDATE agent SET runtime_id = NULL WHERE workspace_id = '$ws';
		DELETE FROM agent_task_queue
			WHERE agent_id IN (SELECT id FROM agent WHERE workspace_id = '$ws');
		DELETE FROM agent_runtime WHERE workspace_id = '$ws';" >/dev/null
	info "wiped runtime rows and task rows"
}

# --- 5. the test objects ------------------------------------------------------

# The witness and the pin it describes are one state, and the evidence must not
# go before the state does: while the pin stays in force the instance prints the
# very startup line the witness demands, so --verify passes on the leftover
# selector instead of catching it. The delete therefore comes first, and the
# witness goes only once the pin is known gone — its namespace is absent, or
# the delete succeeded.
#
# "Is the instance namespace there?" is a three-way question, the same split
# instance_object_present applies: a fresh cluster has no such namespace — the
# state stop_instance tolerates — and that is an answer, while an unreadable
# namespace is a read failure and must not be read as absence, or the pin
# cleanup is skipped and the witness dropped with the pin still in force.
instance_ns_present() {
	# The first read is unretried: NotFound is definitive and a retry loop
	# would spend its budget on it. Anything else is a read failure — a
	# starved API server answers with a TLS handshake timeout here — and goes
	# through k() like every other read.
	if _ns_out=$(kubectl get namespace "$INSTANCE_NS" -o name 2>&1); then
		return 0
	fi
	case $_ns_out in
	*NotFound*) return 1 ;;
	esac
	# The retry's own error is the one to report: the first read's message may
	# be a transient failure the retry already got past.
	_ns_retry=$(k get namespace "$INSTANCE_NS" -o name 2>&1) ||
		die "cannot read namespace $INSTANCE_NS — ${_ns_retry:-$_ns_out}"
	return 0
}

if instance_ns_present; then
	# The delete is a retried write: a transient failure must not leave the pin
	# behind. A refusal that survives the retries is fatal — the namespace is
	# there and the object was not confirmed cleared.
	if ! _policy_out=$(k -n "$INSTANCE_NS" delete configmap foreman-job-policy --ignore-not-found 2>&1); then
		die "cannot clear the job policy ($INSTANCE_NS/foreman-job-policy) — the agent may stay pinned while ./wire.sh reports nothing pending: $_policy_out"
	fi
	info "cleared the job policy ($INSTANCE_NS/foreman-job-policy)"
fi
# Reached only with the pin known gone: the namespace is absent, or the delete
# above succeeded.
if [ -e "$POLICY_WITNESS" ]; then
	rm -f "$POLICY_WITNESS"
	info "dropped the stale job-policy witness $POLICY_WITNESS"
fi

ensure_repo() {
	if ! ws=$(api GET "/api/workspaces/$(workspace_id)"); then
		die "workspace $(workspace_id) is not readable on $SERVER_URL — remove $PROFILE_CONFIG and re-run"
	fi
	repos=$(printf '%s' "$ws" | jq -c '[.repos[]?.url]')
	if printf '%s' "$repos" | jq -e --arg url "$REPO_URL" 'index($url)' >/dev/null; then
		info "repository $REPO_URL"
		return 0
	fi
	api PATCH "/api/workspaces/$(workspace_id)" \
		"{\"repos\":[{\"url\":\"$REPO_URL\"}]}" >/dev/null
	info "registered repository $REPO_URL"
}

# A throwaway runtime registration: CreateAgent requires a runtime_id, and an
# unbound agent is the state the reset contract wants — so the agent is created
# on a seed runtime and the seed is deleted again. The delete has to cascade
# (it refuses while an agent is bound, and it is the cascade that unbinds).
seed_runtime() {
	ws=$(workspace_id)
	api POST /api/daemon/register \
		"{\"workspace_id\":\"$ws\",\"daemon_id\":\"reset-seed\",\"legacy_daemon_ids\":[],\"device_name\":\"reset-seed\",\"cli_version\":\"0.6.1\",\"launched_by\":\"\",\"runtimes\":[{\"name\":\"reset-seed-omp\",\"type\":\"omp\",\"version\":\"18.6.1\",\"status\":\"online\",\"profile_id\":\"\"}],\"failed_profiles\":[]}" |
		jq -er '.runtimes[0].id'
}

agent_id=""
fault_agent_id=""

# ensure_agent <name> <description> -> the agent's id, created on the seed
# runtime when the row is missing. The lookup is by name over the live rows so
# a round that already ran reuses its agents.
ensure_agent() {
	_id=$(wsapi GET /api/agents |
		jq -r --arg name "$1" '[.[] | select(.name == $name and (.archived_at == null))][0].id // ""')
	if [ -n "$_id" ]; then
		info "agent $1 ($_id)"
		printf '%s' "$_id"
		return 0
	fi
	rt=$(seed_runtime) || die "seed runtime registration failed"
	body=$(jq -nc --arg name "$1" --arg desc "$2" --arg ins "$AGENT_INSTRUCTIONS" --arg rt "$rt" \
		'{name:$name, description:$desc, instructions:$ins, runtime_id:$rt, max_concurrent_tasks:6}') ||
		die "could not encode the agent body"
	_id=$(wsapi POST /api/agents "$body" | jq -er .id) || die "agent creation failed"
	mcli runtime delete "$rt" --cascade >/dev/null ||
		die "could not unbind and delete the seed runtime"
	info "created agent $1 ($_id), unbound"
	printf '%s' "$_id"
}

ensure_agents() {
	agent_id=$(ensure_agent "$AGENT_NAME" "Foreman acceptance test agent") ||
		die "agent $AGENT_NAME is missing"
	fault_agent_id=$(ensure_agent "$FAULT_AGENT_NAME" \
		"Foreman acceptance failure fixture: an unresolvable model selector, every task ends failed") ||
		die "agent $FAULT_AGENT_NAME is missing"
}

# Upstream creates runtime profiles as server-side objects. Reuse the one with
# this fixture's display name when the workspace already has it; a rebuilt
# server starts with none, so the harness creates it against the control plane's
# daemon identity and returns the server-generated id.
ensure_runtime_profile() {
	ws=$(workspace_id)
	# A failed list is not an empty list: the pipeline's exit status would be
	# jq's, so capture the response first and judge it separately.
	profiles=$(wsapi GET "/api/workspaces/$ws/runtime-profiles") ||
		die "cannot list runtime profiles in workspace $ws"
	match_count=$(printf '%s' "$profiles" | jq -r --arg name "$RUNTIME_PROFILE_DISPLAY_NAME" \
		'[.runtime_profiles[] | select(.display_name == $name)] | length') ||
		die "runtime profile list is not JSON"
	if [ "$match_count" -gt 1 ]; then
		die "workspace $ws has $match_count runtime profiles named '$RUNTIME_PROFILE_DISPLAY_NAME' — keep one and rerun"
	fi
	if [ "$match_count" -eq 1 ]; then
		# Reuse only an enabled omp profile bound to this daemon. A disabled or
		# differently typed same-name object is a conflict, not an absence; a
		# new create would answer 409 and the wrong id would be refused at
		# registration.
		profile_row=$(printf '%s' "$profiles" | jq -c --arg name "$RUNTIME_PROFILE_DISPLAY_NAME" \
			'[.runtime_profiles[] | select(.display_name == $name)][0]')
		id=$(printf '%s' "$profile_row" | jq -er '.id') ||
			die "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME carries no id"
		bound_daemon=$(printf '%s' "$profile_row" | jq -r '.daemon_id // ""')
		runtime_type=$(printf '%s' "$profile_row" | jq -r '.runtime_type // ""')
		command_name=$(printf '%s' "$profile_row" | jq -r '.command_name // ""')
		is_enabled=$(printf '%s' "$profile_row" | jq -r '.enabled // false')
		[ "$is_enabled" = true ] ||
			die "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id) is disabled — enable it or remove it before rerunning"
		[ "$bound_daemon" = "$FOREMAN_DAEMON_ID" ] ||
			die "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id) is bound to daemon '$bound_daemon', not '$FOREMAN_DAEMON_ID' — delete it or choose another TEST_MULTICA_RUNTIME_PROFILE_DISPLAY_NAME"
		[ "$runtime_type" = omp ] ||
			die "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id) has runtime_type '$runtime_type', not omp — delete it or choose another display name"
		[ "$command_name" = omp ] ||
			die "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id) has command_name '$command_name', not omp — delete it or choose another display name"
		info "runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id)"
		printf '%s' "$id"
		return 0
	fi
	# The server only accepts a daemon_id that selects a registered local
	# machine. The control plane is stopped during reset, and its rows were just
	# wiped, so register a throwaway row for its identity first; the profile keeps
	# the binding after the row is removed.
	seed=$(jq -nc --arg ws "$ws" --arg daemon "$FOREMAN_DAEMON_ID" \
		'{workspace_id:$ws,daemon_id:$daemon,legacy_daemon_ids:[],
		device_name:$daemon,cli_version:"0.13.0",launched_by:"",
		runtimes:[{name:"profile-seed",type:"omp",version:"18.6.1",
		status:"online",profile_id:""}],failed_profiles:[]}') ||
		die "could not encode the profile machine seed"
	machine=$(api POST /api/daemon/register "$seed" | jq -er '.runtimes[0].id') ||
		die "profile machine seed registration failed"
	body=$(jq -nc --arg daemon "$FOREMAN_DAEMON_ID" --arg name "$RUNTIME_PROFILE_DISPLAY_NAME" \
		'{daemon_id:$daemon,display_name:$name,runtime_type:"omp",command_name:"omp"}') ||
		die "could not encode the runtime profile body"
	if ! id=$(wsapi POST "/api/workspaces/$ws/runtime-profiles" "$body" | jq -er .id); then
		mcli runtime delete "$machine" --cascade >/dev/null 2>&1 || true
		die "runtime profile creation failed"
	fi
	mcli runtime delete "$machine" --cascade >/dev/null ||
		die "could not remove the profile machine seed $machine"
	info "created runtime profile $RUNTIME_PROFILE_DISPLAY_NAME ($id) for $FOREMAN_DAEMON_ID"
	printf '%s' "$id"
}

# Foreman reads its agent-config revisions from the admin surface, which is
# only reachable while the instance is running. reset.sh runs with the instance
# stopped, so it records the server-generated profile id in a fixture; ./wire.sh
# applies the revision immediately after start and restarts the control plane so
# startup discovery sees it.
write_agent_config_fixture() {
	[ -n "$1" ] || die "runtime profile id is missing"
	ws=$(workspace_id)
	mkdir -p "$(dirname "$AGENT_CONFIG_FIXTURE")"
	tmp=$(mktemp)
	jq -n --arg server "$ACCESS_URL" --arg ws "$ws" --arg profile "$1" \
		'{server_url:$server,workspace_id:$ws,profile:$profile}' >"$tmp" &&
		mv "$tmp" "$AGENT_CONFIG_FIXTURE" ||
		die "could not write the agent-config fixture $AGENT_CONFIG_FIXTURE"
	info "agent-config fixture $AGENT_CONFIG_FIXTURE (profile $1; ./wire.sh applies it)"
}

# Serialize resets for one workspace. Two overlapping resets can both observe
# no profile, or one can delete the other's temporary seed row; mkdir is the
# portable atomic operation, and the trap releases the lock on every exit.
acquire_reset_lock() {
	ws=$(workspace_id)
	_reset_lock="${TMPDIR:-/tmp}/foreman-test-reset-$ws.lock"
	_waited=0
	while ! mkdir "$_reset_lock" 2>/dev/null; do
		# A lock left by a killed run is not a live holder: its recorded pid is
		# gone. Reclaim it instead of blocking the next round forever.
		_holder=$(cat "$_reset_lock/pid" 2>/dev/null) || _holder=
		if [ -n "$_holder" ] && ! kill -0 "$_holder" 2>/dev/null; then
			rm -f "$_reset_lock/pid"
			rmdir "$_reset_lock" 2>/dev/null || true
			continue
		fi
		_waited=$((_waited + 1))
		[ "$_waited" -lt 120 ] ||
			die "another reset holds $_reset_lock — wait for it or remove a stale lock"
		sleep 1
	done
	printf '%s\n' "$$" >"$_reset_lock/pid"
	trap 'rm -f "$_reset_lock/pid"; rmdir "$_reset_lock" 2>/dev/null || true' EXIT INT TERM HUP
}

ensure_chat() {
	[ -n "$agent_id" ] || die "agent $AGENT_NAME is missing"
	id=$(wsapi GET /api/chat/sessions |
		jq -r --arg title "$CHAT_TITLE" '[.[] | select(.title == $title)][0].id // ""')
	if [ -n "$id" ]; then
		info "chat session $CHAT_TITLE ($id)"
		return 0
	fi
	id=$(wsapi POST /api/chat/sessions "{\"agent_id\":\"$agent_id\",\"title\":\"$CHAT_TITLE\"}" |
		jq -er .id) || die "chat session creation failed"
	info "created chat session $CHAT_TITLE ($id)"
}

# --- 6. the model ------------------------------------------------------------

# One writer, one precedence (lib.sh's register_model_endpoint): the
# deployment-supplied endpoint, else the keyless local backend ./deploy.sh
# installed, else no model. The entry only decides when to call it — the
# agent id it needs comes from ensure_agents above.

# The failure agent is the fixture's deterministic failure: it must carry a
# selector that cannot resolve in any round, whatever the round's model
# precedence chose. Clearing the field is not that guarantee — omp then reads
# the registration in the Pod's own home (the workspace home every agent of the
# workspace mounts) and runs the test agent's model, so the failed class
# quietly becomes a second completed one. A selector left by an earlier round
# (the row survives the wipe) has the same problem, so this is an unconditional
# write, not a create-time default.
isolate_fault_agent_model() {
	# The round's own registration is the one document that could resolve the
	# selector: a round whose provider is the fixture's would make the failure
	# agent a second working agent. Refuse it instead of writing a guarantee
	# that no longer holds.
	_served_provider=${model_text%%/*}
	[ "${FAULT_MODEL_SELECTOR%%/*}" != "$_served_provider" ] ||
		die "the round's provider ($_served_provider) is the failure agent's selector provider — the failure guarantee would resolve; change TEST_MULTICA_MODEL_PROVIDER / TEST_MULTICA_SCRIPTED_PROVIDER"
	write_agent_model "$fault_agent_id" "$FAULT_MODEL_SELECTOR" \
		"cannot point agent $FAULT_AGENT_NAME at $FAULT_MODEL_SELECTOR"
	set_agent_env "$fault_agent_id" "" ||
		die "cannot clear agent $FAULT_AGENT_NAME's model backend address"
	info "agent $FAULT_AGENT_NAME → $FAULT_MODEL_SELECTOR (unresolvable: every task fails)"
}

# --- 7. gate and report ------------------------------------------------------

info "reset target: $SERVER_URL (namespace $NS, profile $PROFILE)"
curl -fsS -m 30 "$SERVER_URL/api/config" >/dev/null ||
	die "test multica server is not reachable at $SERVER_URL — run ./deploy.sh first"

ensure_credentials
ensure_workspace
acquire_reset_lock
wipe_rows
ensure_repo
ensure_agents
runtime_profile_id=$(ensure_runtime_profile) ||
	die "runtime profile is missing"
write_agent_config_fixture "$runtime_profile_id"
ensure_chat
register_model_endpoint
isolate_fault_agent_model

# The environment gate ①②③④⑤, the gate every round opens with. Run here, with
# the instance under test stopped, ② is the reset-time state this entry sets
# up; a blocked environment exits 2 through this call.
TEST_MULTICA_GATE_MODE=reset "$TEST_MULTICA_DIR/selfcheck.sh"

printf '\n'
printf 'workspace:    %s\n' "$(workspace_id)"
printf 'profile:      %s (%s)\n' "$PROFILE" "$PROFILE_CONFIG"
printf 'server:       %s\n' "$SERVER_URL"
printf 'entry:        %s\n' "$ENTRY_URL"
printf 'agent:        %s\n' "$AGENT_NAME"
printf 'failure agent: %s (%s, unresolvable)\n' "$FAULT_AGENT_NAME" "$FAULT_MODEL_SELECTOR"
printf 'model:        %s\n' "$model_text"
printf 'chat session: %s\n' "$CHAT_TITLE"
printf 'next:         ./wire.sh         # points the instance at the access point and starts it\n'
printf '              ./bind-agent.sh   # after the instance registered its runtime (creates the test autopilot %s)\n' "$AUTOPILOT_TITLE"
if [ "$print_token" -eq 1 ]; then
	printf 'token:        %s\n' "$(pat)"
fi
