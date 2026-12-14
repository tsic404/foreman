#!/bin/sh
# TC11 — concurrent checkouts on one node do not corrupt the shared
# bare cache (AC-12 / ADR-006): two tasks ran concurrently on one node, both
# succeeded, and the shared bare cache passes `git fsck` (dangling objects
# allowed). Busy/lock counts are recorded, not gated.
#
# The window is constructed by the fixture, not hoped for: `pin-node.sh` writes
# the job policy's nodeSelector axis, so two independent tasks land on one node.
# The design's shared daemon profile then refuses the second Job's daemon
# (`daemon profile "foreman-job" is already running or starting`), its container
# exits 1 and the task settles failed (ADR-059 裁定 A: the profile becomes the
# Job's credential volume; the change is the product's, not this carrier's).
# That is this case's own failure criterion — 任务全部成功 — observed, never an
# unconstructible block: the window held and one task did not succeed.
#
# So the carrier waits for both tasks to settle, capturing each Job's pod while
# it exists (settlement deletes the Job, and the pod log with it), and judges:
#
#   * a task that does not settle within WAIT_SECONDS ⇒ blocked (window open);
#   * the two tasks on different nodes               ⇒ blocked (precondition);
#   * their in-flight windows do not overlap          ⇒ blocked (same reason);
#   * either task not `completed`                     ⇒ FAIL, with the failed
#     task's projection, its Job pod's container exit code, its pod log (the
#     daemon's refusal line included) and its server-side run record printed as
#     observations;
#   * both completed                                  ⇒ `git fsck` decides.
#
# A failed task never started — its daemon was refused — so its in-flight
# window begins at the Job's creation instant; a started task's begins at
# `started_at`. The end of both is the `task.terminal` instant in Foreman's log.
#
#   TASK1=<id> TASK2=<id> [NODE=n] ./cache_partition_fsck_cluster.sh
# Run it right after triggering the second task: it polls while the window is
# open, which is the only moment the failing pod's log and exit code are
# observable. A later run still judges from the projections, and reports the
# pod observations as unavailable instead of blocking.
# Exit: 0 = PASS · 1 = FAIL (raw observation printed) · 2 = blocked.
set -eu

JOB_NS=${FOREMAN_JOB_NAMESPACE:-multica-agents}
FOREMAN_NS=${FOREMAN_NAMESPACE:-foreman}
FOREMAN_URL=${FOREMAN_URL:-http://127.0.0.1:8081}
STATE_ROOT=${FOREMAN_STATE_ROOT:-/var/lib/foreman}
# The node-debug container must carry git (fsck) plus find: the default image is
# Alpine + git. Override when the cluster's pull policy does not allow it.
NODE_DEBUG_IMAGE=${NODE_DEBUG_IMAGE:-alpine/git:2.54.0}
LOG_SINCE=${LOG_SINCE:-2h}
TASK1=${TASK1:-}
TASK2=${TASK2:-}
NODE=${NODE:-}
# How long the carrier waits for the window to close, and how often it looks
# while waiting: every look captures the Job pods still standing.
WAIT_SECONDS=${WAIT_SECONDS:-900}
POLL_SECONDS=${POLL_SECONDS:-5}
# Where the pod observations are kept while the window is open. Every poll
# writes one file per task and capture: the refused pod can vanish between two
# looks (settlement deletes the Job), so no capture overwrites another — the
# verdict reads the richest set afterwards.
EVIDENCE_DIR=${FOREMAN_CACHE_EVIDENCE:-$HOME/.foreman-cache-02-evidence}
# The attempt's own environment, read from the daemon's frozen task root:
# <domain>/.task_roots/<key>/root.json names the task and the relative path it
# resolved, and the linked worktree lives at <env root>/workdir/<repo-name>.
# The directory name is a readable prefix plus a short id, so it is never
# guessed from the task id. Every failure is reported, never read as "no
# worktree": a partial answer must not become evidence.
TASK_WORKTREES_REMOTE=$(cat <<'REMOTE'
M=/run/foreman/workspaces
task=${1-}
[ -n "$task" ] || { echo 'no task id was passed' >&2; exit 1; }
[ -d "$M" ] || { echo 'the domain is not mounted at /run/foreman/workspaces' >&2; exit 1; }
[ -d "$M/.task_roots" ] || { echo 'the task-root index is not on the domain' >&2; exit 1; }
records=$(find "$M/.task_roots" -mindepth 2 -maxdepth 2 -name root.json -type f 2>/dev/null) ||
  { echo 'cannot list the task-root index' >&2; exit 1; }
rel=
matches=0
for record in $records; do
  id=$(sed -n 's/.*"task_id"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$record") ||
    { echo "cannot read $record" >&2; exit 1; }
  [ "$id" = "$task" ] || continue
  path=$(sed -n 's/.*"relative_path"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$record") ||
    { echo "cannot read $record" >&2; exit 1; }
  [ -n "$path" ] || { echo "$record names no relative path" >&2; exit 1; }
  rel=$path
  matches=$((matches + 1))
done
[ "$matches" -eq 1 ] || { echo "the task-root index names this attempt $matches times (want exactly one)" >&2; exit 1; }
root=$M/$rel
[ -d "$root/workdir" ] || { echo "the attempt's workdir $root/workdir is missing" >&2; exit 1; }
files=$(find "$root/workdir" -mindepth 2 -maxdepth 2 -name .git -type f 2>/dev/null) ||
  { echo "cannot list $root/workdir" >&2; exit 1; }
[ -n "$files" ] || { echo "no linked worktree under $root/workdir" >&2; exit 1; }
for file in $files; do
  body=$(cat "$file") || { echo "cannot read $file" >&2; exit 1; }
  path=${file#"$M"/}
  path=${path%/.git}
  printf '%s\t%s\n' "$path" "$body"
done
REMOTE
)
# The fixture's CLI wrapper: the server-side run record is the one failed-task
# fact that outlives the Job. Optional — without it the carrier still judges
# and says the record is unavailable.
MULTICA_TEST=${FOREMAN_MULTICA_TEST:-}
if [ -z "$MULTICA_TEST" ]; then
	_fixture=$(CDPATH= cd -- "$(dirname -- "$0")/../../testinfra/test-multica" 2>/dev/null && pwd) || _fixture=
	if [ -n "$_fixture" ]; then MULTICA_TEST="$_fixture/multica-test"; fi
fi

need() { command -v "$1" >/dev/null 2>&1 || { echo "missing required command: $1" >&2; exit 2; }; }
need kubectl
need curl
need jq

blocked() { echo "QA_BLOCKED: $*" >&2; exit 2; }

# The ops surface is a separate, credential-gated listener (contract S-25):
# these scripts read it, so every ops request carries FOREMAN_OPS_TOKEN.
FOREMAN_OPS_TOKEN=${FOREMAN_OPS_TOKEN:-}
ops_curl() {
	[ -n "$FOREMAN_OPS_TOKEN" ] || blocked "FOREMAN_OPS_TOKEN is required for the ops surface (kubectl -n foreman get secret foreman-secret -o jsonpath='{.data.FOREMAN_OPS_TOKEN}' | base64 -d)"
	curl -fsS -m 30 -H "Authorization: Bearer $FOREMAN_OPS_TOKEN" "$@"
}
fail() { echo "FAIL: $*" >&2; exit 1; }
observe() { printf '# observation: %s\n' "$*"; }

[ -n "$TASK1" ] || blocked "TASK1 is required"
[ -n "$TASK2" ] || blocked "TASK2 is required"

entry() {
	ops_curl "$FOREMAN_URL/foreman/tasks/$1" ||
		blocked "cannot read $FOREMAN_URL/foreman/tasks/$1 (port-forward svc/foreman-ops 8081:8081 first)"
}

# read_entry <task-id>: the projection, or nothing while the task is not yet
# visible (a task the round just triggered is not projected until its claim is
# consumed — a 404 there is "not yet", not a broken environment).
read_entry() {
	ops_curl "$FOREMAN_URL/foreman/tasks/$1" 2>/dev/null || true
}

# field <projection> <jq filter>: one value out of a task projection.
field() { printf '%s' "$1" | jq -r "($2) // empty"; }

# capture_task <task-id>: while the task's Job pod exists, keep its container
# exit codes and log tails. Settlement deletes the Job, and with it the only
# copy of the refused daemon's line, so every poll leaves its own file: a
# container that has just been created has no log yet, and the next look may
# find the pod already gone. Best effort on purpose.
capture_task() {
	[ -n "$EVIDENCE_DIR" ] || return 0
	mkdir -p "$EVIDENCE_DIR" 2>/dev/null || return 0
	_pods=$(kubectl -n "$JOB_NS" get pods -l "foreman.tsic.top/task-id=$1" -o json 2>/dev/null) || return 0
	[ -n "$_pods" ] || return 0
	_pod=$(printf '%s' "$_pods" | jq -r \
		'[.items[] | select(.status.startTime != null)] | sort_by(.status.startTime) | last | .metadata.name // empty' \
		2>/dev/null) || return 0
	[ -n "$_pod" ] || return 0
	{
		printf 'pod=%s\n' "$_pod"
		printf '%s' "$_pods" | jq -r --arg p "$_pod" '
			.items[] | select(.metadata.name == $p)
			| (.status.containerStatuses // [])[]
			| "container=\(.name) exit=\(.state.terminated.exitCode // "") reason=\(.state.terminated.reason // "")"' 2>/dev/null || true
		for _c in $(printf '%s' "$_pods" | jq -r --arg p "$_pod" \
			'.items[] | select(.metadata.name == $p) | .spec.containers[].name' 2>/dev/null); do
			printf 'log %s:\n' "$_c"
			kubectl -n "$JOB_NS" logs "$_pod" -c "$_c" --tail=200 2>/dev/null || true
		done
	} >"$EVIDENCE_DIR/$1.pod.$(date +%s%N)" 2>/dev/null || return 0
	# The partition the attempt actually ran on. Settlement deletes the pod,
	# so the fact is kept while it is still observable; a later look never
	# overwrites a captured value with an empty one.
	_domain=$(printf '%s' "$_pods" | jq -r --arg p "$_pod" '
		.items[] | select(.metadata.name == $p) | .spec.volumes[]? |
		select(.name=="workspaces") | .hostPath.path' 2>/dev/null | head -1)
	if [ -n "$_domain" ]; then
		printf '%s\n' "$_domain" >"$EVIDENCE_DIR/$1.domain" 2>/dev/null || true
	fi
	# The attempt's own environment names the object it fetched: the daemon
	# creates the worktree under <workdir>/<repo-name> and records the shared
	# bare repo in it. Settlement deletes the pod, so the fact is kept while it
	# is observable; the registration's path names the repo, not the task.
	# A successful sample is kept: a later empty or failed look must not erase the
	# one that observed the attempt's fetch.
	_sample=
	_sample_rc=0
	_sample=$(kubectl -n "$JOB_NS" exec "$_pod" -- sh -c "$TASK_WORKTREES_REMOTE" _ "$1" 2>/dev/null) || _sample_rc=$?
	if [ "$_sample_rc" -eq 0 ] && [ -n "$_sample" ]; then
		printf '%s\n' "$_sample" >"$EVIDENCE_DIR/$1.worktrees.$_pod" 2>/dev/null || true
	fi
}

# worktree_targets <task-id>: one "<repo suffix> <worktree entry>" line per
# linked worktree the attempt's own pod registered. The .git points at
# <bare>/worktrees/<entry>, so the bare repo is the part before that segment; the
# entry keeps the two attempts' worktrees distinct.
worktree_targets() {
	for _f in "$EVIDENCE_DIR/$1".worktrees.*; do
		[ -r "$_f" ] || continue
		while IFS="	" read -r _path _body; do
			case $_body in gitdir:*) ;; *) continue ;; esac
			_entry=${_body#gitdir: }
			_entry=${_entry%% *}
			case $_entry in */worktrees/*) ;; *) continue ;; esac
			_bare=${_entry%/worktrees/*}
			case $_bare in /run/foreman/workspaces/*) ;; *) continue ;; esac
			_rel=${_bare#/run/foreman/workspaces/}
			case $_rel in
			.repos/* | .repo-store/*) ;;
			*) continue ;;
			esac
			_wt=$_path
			[ -n "$_wt" ] || continue
			printf '%s %s %s\n' "$_rel" "${_entry##*/worktrees/}" "$_wt"
		done <"$_f"
	done
}

# print_evidence <task-id> <projection>: the failed task's observable record —
# Foreman's projection, the Job pod's exit code and log, and the server's run.
print_evidence() {
	_label=$1
	_body=$2
	observe "task=$_label projection=$(printf '%s' "$_body" | jq -c \
		'{state,result,failure_reason,started_at,job_created_at,node_name,agent_id,last_status_seen}')"
	_caps=$(ls -1 "$EVIDENCE_DIR/$_label.pod."* 2>/dev/null || true)
	if [ -n "$_caps" ]; then
		# The exit code exists only once the container terminated: the newest
		# capture that carries one is the answer. The log lines are unioned
		# across captures — an early look can catch the daemon's refusal while
		# the pod is still up, and the last look before the Job vanished holds
		# none.
		_pod=$(sed -n 's/^pod=//p' $(printf '%s\n' "$_caps" | tail -1) | head -1)
		_exit=$(for _f in $_caps; do sed -n 's/^container=/container=/p' "$_f"; done | grep 'exit=[0-9]' | tail -1)
		observe "task=$_label pod: pod=${_pod:-unknown} ${_exit:-<no terminated container status>}"
		_union="$EVIDENCE_DIR/$_label.loglines"
		: >"$_union"
		for _f in $_caps; do
			awk '/^log / { inside = 1; next } /^container=/ { inside = 0 } inside' "$_f" >>"$_union" 2>/dev/null || true
		done
		awk '!seen[$0]++' "$_union" >"$_union.uniq" 2>/dev/null || : >"$_union.uniq"
		while IFS= read -r _line; do
			[ -z "$_line" ] || observe "task=$_label pod log: $_line"
		done <"$_union.uniq"
		rm -f "$_union" "$_union.uniq"
	else
		observe "task=$_label pod: no observation — the Job was already reclaimed when the carrier looked (settlement deletes it); run this carrier while the window is open to capture the log and the exit code"
	fi
	_agent=$(field "$_body" '.agent_id')
	if [ -n "$_agent" ] && [ -n "$MULTICA_TEST" ] && [ -x "$MULTICA_TEST" ]; then
		_run=$("$MULTICA_TEST" agent tasks "$_agent" --output json 2>/dev/null |
			jq -c --arg t "$_label" \
				'[.. | objects | select(((.id? // "") == $t) or ((.task_id? // "") == $t))][0] // empty' \
				2>/dev/null) || _run=
		if [ -n "$_run" ]; then
			observe "task=$_label server_run: $_run"
		else
			observe "task=$_label server_run: unavailable (agent $_agent lists no run for the task)"
		fi
	else
		observe "task=$_label server_run: unavailable (no ${MULTICA_TEST:-multica-test wrapper})"
	fi
}

# Wait for the window to close, capturing the pods while they are still there.
deadline=$(( $(date +%s) + WAIT_SECONDS ))
while :; do
	one=$(read_entry "$TASK1")
	two=$(read_entry "$TASK2")
	capture_task "$TASK1"
	capture_task "$TASK2"
	state1=$(field "$one" '.state')
	state2=$(field "$two" '.state')
	if [ "$state1" = terminal ] && [ "$state2" = terminal ]; then break; fi
	if [ "$(date +%s)" -ge "$deadline" ]; then
		blocked "the tasks did not both settle within ${WAIT_SECONDS}s (TASK1=${state1:-not visible}, TASK2=${state2:-not visible}) — the concurrency window has not closed"
	fi
	sleep "$POLL_SECONDS"
done
observe "task1=$one"
observe "task2=$two"

# The case's precondition: both tasks ran on one node (the pin decides it, the
# projection proves it). Checked before the verdict so a FAIL always means the
# window held.
node1=$(field "$one" '.node_name')
node2=$(field "$two" '.node_name')
[ -n "$node1" ] && [ "$node1" = "$node2" ] ||
	blocked "the two tasks did not share a node ($node1 vs $node2) — the case's precondition does not hold"
[ -n "$NODE" ] || NODE=$node1
[ "$NODE" = "$node1" ] || blocked "NODE=$NODE, but both tasks ran on $node1"
observe "node=$NODE"

# In-flight window: a task that ran begins at its start; a task whose daemon was
# refused before it could start begins at its Job's creation — the earliest
# instant it was in flight. The end is the task's terminal instant in Foreman's
# log: `task.terminal` for a verdict written through the terminal face, and
# `task.failed_compensated` for a failure Foreman judged itself (the refused
# daemon's Job lands there). Both carry RFC3339Nano .ts, so the comparison runs
# on whole seconds derived in jq — never on the raw strings.
begin_of() {
	_b=$(field "$1" '.started_at')
	[ -n "$_b" ] || _b=$(field "$1" '.job_created_at')
	case $_b in 0001-01-01*) _b= ;; esac
	printf '%s' "$_b"
}
logs=$(kubectl -n "$FOREMAN_NS" logs deploy/foreman --since="$LOG_SINCE" 2>/dev/null) ||
	blocked "cannot read the Foreman log"
terminal_of() {
	printf '%s\n' "$logs" | jq -Rr --arg t "$1" '
		fromjson?
		| select(.task_id == $t)
		| select(.msg == "task.terminal" or .msg == "task.failed_compensated")
		| .ts' | head -1
}
epoch() {
	printf '%s' "$1" | jq -Rr 'sub("\\.[0-9]+"; "") | sub("\\+00:00$"; "Z") | fromdateiso8601' ||
		return 1
}
begin1=$(begin_of "$one")
begin2=$(begin_of "$two")
[ -n "$begin1" ] && [ -n "$begin2" ] ||
	blocked "a task has neither a started_at nor a job_created_at — the overlap cannot be established"
end1=$(terminal_of "$TASK1")
end2=$(terminal_of "$TASK2")
[ -n "$end1" ] && [ -n "$end2" ] ||
	blocked "a terminal log line is missing from the $LOG_SINCE window (task.terminal or task.failed_compensated)"
b1=$(epoch "$begin1") || blocked "cannot parse the begin of TASK1 '$begin1'"
b2=$(epoch "$begin2") || blocked "cannot parse the begin of TASK2 '$begin2'"
e1=$(epoch "$end1") || blocked "cannot parse task.terminal ts '$end1'"
e2=$(epoch "$end2") || blocked "cannot parse task.terminal ts '$end2'"
later_begin=$b1
if [ "$b2" -gt "$later_begin" ]; then later_begin=$b2; fi
earlier_end=$e1
if [ "$e2" -lt "$earlier_end" ]; then earlier_end=$e2; fi
observe "begins[$begin1,$begin2] terminals[$end1,$end2]"
if [ "$later_begin" -ge "$earlier_end" ]; then
	blocked "the two tasks were not in flight together — the concurrency window was never constructed"
fi

# The verdict on the case's own criterion: both tasks succeed. A task that
# settled any other way is a failure of TC11 as written (任务全部
# 成功), and the failure is reported with what makes it decidable — the
# refused daemon's own line, the container's exit code and the server record.
result1=$(field "$one" '.result')
result2=$(field "$two" '.result')
if [ "$result1" != completed ] || [ "$result2" != completed ]; then
	[ "$result1" = completed ] || print_evidence "$TASK1" "$one"
	[ "$result2" = completed ] || print_evidence "$TASK2" "$two"
	fail "the window held on $NODE but not every task succeeded (TASK1=$result1, TASK2=$result2) — the case's criterion is 任务全部成功; the observations above are the failed task's own record"
fi

# The bare caches: git's own locks are what the design trusts, so a corrupted
# object database is the failure this case exists to catch. The debug container
# needs an explicit image and stdin (-i attaches); an empty answer blocks rather
# than counting as a clean fsck.
# The partition the window used is a fact about both attempts, not about one of
# them: the case claims the two tasks shared a partition, so both pods must name
# the same one. A missing value, or two different values, blocks rather than
# judging whichever side happened to still exist.
# The partitions were captured while the pods stood (settlement deletes them),
# and both attempts must name one: judging one side, or a path derived from the
# task ids, cannot prove that these two tasks shared a cache.
domain1=$(cat "$EVIDENCE_DIR/$TASK1.domain" 2>/dev/null || true)
domain2=$(cat "$EVIDENCE_DIR/$TASK2.domain" 2>/dev/null || true)
[ -n "$domain1" ] ||
	blocked "no node cache partition was captured for TASK1 while its pod stood — the window's partition cannot be named"
[ -n "$domain2" ] ||
	blocked "no node cache partition was captured for TASK2 while its pod stood — the window's partition cannot be named"
[ "$domain1" = "$domain2" ] ||
	blocked "TASK1 ran on '$domain1' and TASK2 on '$domain2' — the window did not share one node cache partition"
domain="$domain2"
expects=
per_attempt=
for _t in "$TASK1" "$TASK2"; do
	worktree_targets "$_t" >"$EVIDENCE_DIR/$_t.targets" 2>/dev/null || true
	_count=$(grep -c . "$EVIDENCE_DIR/$_t.targets" 2>/dev/null) || true
	_count=${_count:-0}
	[ "$_count" = 1 ] ||
		blocked "$_t's Pod reported $_count linked worktrees of a node cache repository (want exactly one): the attempt's fetch is not attributable"
	read -r _repo _entry _wt <"$EVIDENCE_DIR/$_t.targets" || true
	[ -n "$_repo" ] && [ -n "$_entry" ] && [ -n "$_wt" ] ||
		blocked "$_t's Pod reported no linked worktree of a node cache repository — the fetch is not observable"
	per_attempt="$per_attempt $_t=$_repo|$_entry|$_wt"
done
targets=$(printf '%s\n' $per_attempt | sed 's/^[^=]*=//')
first=$(printf '%s\n' "$targets" | sed -n '1p')
second=$(printf '%s\n' "$targets" | sed -n '2p')
[ -n "$first" ] && [ -n "$second" ] ||
	blocked "the attempts' Pods reported no repository target — the fetch of this window is not observable"
observe "worktree_targets=$targets"
observe "cache_domain=$domain"

# The node side checks each attempt's own registration before it runs fsck:
# both worktrees must resolve into the same stored object, each entry must
# exist there, its commondir must resolve to the object and its gitdir must
# point back at that attempt's worktree. Only then is the shared object fsck'd.
remote_fsck=$(cat <<'REMOTE'
D=$1
first=$2
second=$3
[ -n "$D" ] || { echo 'QA_BLOCKED: the tested attempts named no node cache partition' >&2; exit 2; }
[ -d "/host$D" ] && D="/host$D"
command -v git >/dev/null 2>&1 || { echo 'QA_BLOCKED: git is not available in the debug image' >&2; exit 2; }
resolve() {
  _t=$1
  _repo=${_t%%|*}
  _rest=${_t#*|}
  _entry=${_rest%%|*}
  _wt=${_rest#*|}
  case "$_repo" in '' | *..*) echo "FAIL: a worktree names a path outside the domain: $_repo" >&2; exit 1 ;; esac
  case "$_entry" in '' | */*) echo "FAIL: a worktree names an invalid registration: $_entry" >&2; exit 1 ;; esac
  [ -n "$_wt" ] || { echo "FAIL: a worktree names no path" >&2; exit 1; }
  _obj="$D/$_repo"
  [ -d "$_obj" ] ||
    { echo "QA_BLOCKED: $_repo does not match this window's observed worktrees on this node" >&2; exit 2; }
  _edir="$_obj/worktrees/$_entry"
  [ -d "$_edir" ] || { echo "FAIL: the registration $_entry is not in $_repo" >&2; exit 1; }
  _cm=$(cat "$_edir/commondir" 2>/dev/null) || { echo "FAIL: cannot read $_edir/commondir" >&2; exit 1; }
  _cm=$(printf '%s' "$_cm" | tr -d '[:space:]')
  [ "$_cm" = "../.." ] || { echo "FAIL: $_entry's commondir is '$_cm', not the shared object" >&2; exit 1; }
  _gd=$(cat "$_edir/gitdir" 2>/dev/null) || { echo "FAIL: cannot read $_edir/gitdir" >&2; exit 1; }
  _gd=$(printf '%s' "$_gd" | tr -d '[:space:]')
  _want="/run/foreman/workspaces/$_wt/.git"
  [ "$_gd" = "$_want" ] || { echo "FAIL: $_entry points at '$_gd', not at the attempt's worktree $_want" >&2; exit 1; }
  echo "$_obj"
}
obj1=$(resolve "$first") || exit $?
obj2=$(resolve "$second") || exit $?
ino1=$(stat -c '%d:%i' "$obj1" 2>/dev/null) || { echo "FAIL: cannot read $obj1's identity" >&2; exit 1; }
ino2=$(stat -c '%d:%i' "$obj2" 2>/dev/null) || { echo "FAIL: cannot read $obj2's identity" >&2; exit 1; }
[ "$ino1" = "$ino2" ] ||
  { echo "FAIL: the attempts' worktrees name different objects ($obj1 $ino1 vs $obj2 $ino2)" >&2; exit 1; }
e1=${first#*|}; e1=${e1%%|*}
e2=${second#*|}; e2=${e2%%|*}
[ "$e1" != "$e2" ] ||
  { echo "FAIL: both attempts report the same registration $e1; independent worktrees were not observed" >&2; exit 1; }
echo "bind repo=$obj1 entry1=$e1 entry2=$e2 inode=$ino1"
rc=0
out=$(git -C "$obj1" fsck --no-progress 2>&1) || rc=1
printf '%s\n' "$out" | sed 's/^/fsck: /'
printf '%s\n' "$out" | grep -qiE 'error|fatal|corrupt|bad object' && rc=1
echo "fsck_rc=$rc"
exit $rc
REMOTE
)
rc=0
fsck=$(kubectl debug "node/$NODE" --profile=sysadmin --image="$NODE_DEBUG_IMAGE" -i -q -- sh -c "$remote_fsck" _ "$domain" "$first" "$second" 2>&1) || rc=$?
[ -n "$fsck" ] || blocked "the node-side fsck returned no output (image $NODE_DEBUG_IMAGE not attached?)"
printf '%s\n' "$fsck" | while IFS= read -r line; do observe "$line"; done
why=$(printf '%s\n' "$fsck" | sed -n 's/^QA_BLOCKED: //p' | head -1)
[ -z "$why" ] || blocked "$why"
printf '%s\n' "$fsck" | grep -q '^bind ' ||
	fail "the attempts' worktrees were not bound to one shared object: $(printf '%s\n' "$fsck" | sed -n 's/^FAIL: //p' | head -1)"
printf '%s\n' "$fsck" | grep -q '^fsck_rc=' || blocked "no fsck_rc= line in the output — the fsck result is unknown, never a pass"
[ "$rc" -eq 0 ] || fail "git fsck reported a corrupt shared cache (exit $rc)"

# Retry evidence (recorded, not gated): busy/lock lines in each task's window.
for task in "$TASK1" "$TASK2"; do
	n=$(printf '%s\n' "$logs" | jq -Rr --arg t "$task" \
		'fromjson? | select((.task_id // "")==$t) | tostring' | grep -ciE 'busy|lock|retry' || true)
	observe "task=$task busy_or_lock_lines=$n (design target ≤1 per task)"
done

echo "PASS: TC11 (tasks $TASK1 and $TASK2 shared $NODE without cache corruption)"
