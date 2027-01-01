#!/bin/sh
# Project the attempt's bound agent-config revision into the per-attempt Secret
# its task Job mounts.
#
#   ./project-agent-config.sh <task-id> [attempt]   # attempt defaults to 1
#
# Foreman validates the revision, freezes it to the attempt during the claim
# and computes the per-attempt projection, but it never creates the Secret
# (deploy/README.md §Agent configuration surface). This entry creates it only
# after the attempt's Job and its frozen projection config exist:
#
#   - attemptID is "<task-id>-<attempt>", matching registry.AttemptID;
#   - the Secret is fm-<slug>-agent-config in the Job namespace
#     (TEST_MULTICA_JOB_NAMESPACE, default multica-agents); for an attemptID of
#     at most 40 characters slug is the attemptID itself, otherwise it is the
#     first 32 characters plus "-" plus the first 4 bytes of sha256(attemptID)
#     in hex;
#   - the Secret key is the bound revision's file_name (config.json by default),
#     because the Job volume selects that exact key;
#   - the content is the same model registration the round registered at the
#     admin surface (empty for the ollama source, which has no registration
#     file).
#
# Wait until the task attempt's Job exists, then run it. The entry checks the
# Job's credential attempt.json and agent-config volume (Secret reference, key,
# revision and digest), and the persisted attempt binding, before reading the
# projection route; it refuses if any proof is missing or the interface
# projection disagrees with the Job's frozen config. Before the Job exists it
# also refuses, because reading the projection early would bind the attempt to
# the current revision. Kubelet retries mounting the missing Secret until this
# entry creates it. Repeating the same task and attempt converges on the same
# Secret and does not restart the Foreman Deployment.

set -eu

. "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)/lib.sh"

need kubectl
need curl
need jq
need base64
need sha256sum
need cut
need sed

task_id=
attempt=1
positional=0
while [ $# -gt 0 ]; do
	case $1 in
	-h | --help)
		sed -n '2,32p' "$0" | sed 's/^# \{0,1\}//'
		exit 0
		;;
	*)
		positional=$((positional + 1))
		case $positional in
		1) task_id=$1 ;;
		2) attempt=$1 ;;
		*) die "unexpected argument: $1" ;;
		esac
		;;
	esac
	shift
done
[ -n "$task_id" ] || die "usage: ./project-agent-config.sh <task-id> [attempt]"
case $attempt in
'' | *[!0-9]* | 0*) die "attempt must be a positive decimal integer (got '$attempt')" ;;
esac

attempt_id=$task_id-$attempt
case $attempt_id in
'') die "attempt id is empty" ;;
[!A-Za-z0-9]* | *[!A-Za-z0-9._-]*) die "attempt id '$attempt_id' must be 1-64 characters of letters, digits, '.', '_' or '-'" ;;
esac
[ "${#attempt_id}" -le 64 ] ||
	die "attempt id '$attempt_id' is longer than Foreman accepts (64 characters)"

load_agent_config_fixture

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
document=$work/document.json
agent_config_document >"$document" ||
	die "could not build the agent-config projection document"
chmod 600 "$document"
document_digest=$(sha256sum "$document" | cut -d' ' -f1) ||
	die "could not digest the agent-config projection document"

job_selector="foreman.tsic.top/task-id=$task_id"
jobs=$(k -n "$JOB_NAMESPACE" get jobs -l "$job_selector" -o json) ||
	die "cannot list Jobs for task $task_id in $JOB_NAMESPACE"
job_count=$(printf '%s' "$jobs" | jq -r --arg attempt "$attempt" '
	[.items[]? | select(((.metadata.annotations // {})["foreman.tsic.top/attempt"] // "") == $attempt)] | length') ||
	die "cannot read the Jobs for task $task_id"
case $job_count in
0) die "no Job for task $task_id attempt $attempt exists yet — wait for the claim to bind the attempt, then rerun" ;;
1) ;;
*) die "found $job_count Jobs for task $task_id attempt $attempt — refusing to guess the attempt" ;;
esac

attempt_slug=$attempt_id
if [ "${#attempt_id}" -gt 40 ]; then
	prefix=$(printf '%s' "$attempt_id" | cut -c1-32)
	sum=$(printf '%s' "$attempt_id" | sha256sum | cut -c1-8)
	attempt_slug=$prefix-$sum
fi
secret_name=fm-$attempt_slug-agent-config

job=$(printf '%s' "$jobs" | jq -c --arg attempt "$attempt" '
	[.items[]? | select(((.metadata.annotations // {})["foreman.tsic.top/attempt"] // "") == $attempt)][0]') ||
	die "cannot read the Job for task $task_id attempt $attempt"
job_name=$(printf '%s' "$job" | jq -r '.metadata.name // ""') ||
	die "cannot read the Job name for task $task_id attempt $attempt"
[ -n "$job_name" ] || die "Job for task $task_id attempt $attempt carries no name"
cred_secret=$(printf '%s' "$job" | jq -r '
	[.spec.template.spec.volumes[]? | select(.name == "cred") | .secret.secretName // ""][0] // ""') ||
	die "cannot read the credential volume of Job $JOB_NAMESPACE/$job_name"
[ -n "$cred_secret" ] ||
	die "Job $JOB_NAMESPACE/$job_name has no credential volume; cannot verify its frozen projection"
agent_volume=$(printf '%s' "$job" | jq -r '
	[.spec.template.spec.volumes[]? | select(.name == "agent-config") | .secret.secretName // ""][0] // ""') ||
	die "cannot read the agent-config volume of Job $JOB_NAMESPACE/$job_name"
[ -n "$agent_volume" ] ||
	die "Job $JOB_NAMESPACE/$job_name has no frozen agent-config projection volume"
agent_key=$(printf '%s' "$job" | jq -r '
	[.spec.template.spec.volumes[]? | select(.name == "agent-config") | .secret.items[0].key // ""][0] // ""') ||
	die "cannot read the frozen agent-config key of Job $JOB_NAMESPACE/$job_name"
agent_path=$(printf '%s' "$job" | jq -r '
	[.spec.template.spec.volumes[]? | select(.name == "agent-config") | .secret.items[0].path // ""][0] // ""') ||
	die "cannot read the frozen agent-config path of Job $JOB_NAMESPACE/$job_name"
config_env=$(printf '%s' "$job" | jq -r '
	[.spec.template.spec.containers[]? | .env[]? | select(.name == "FOREMAN_JOB_AGENT_CONFIG") | .value // ""][0] // ""') ||
	die "cannot read FOREMAN_JOB_AGENT_CONFIG of Job $JOB_NAMESPACE/$job_name"

cred_json=$work/job-credential.json
k -n "$JOB_NAMESPACE" get secret "$cred_secret" -o json >"$cred_json" ||
	die "cannot read the credential Secret $JOB_NAMESPACE/$cred_secret of Job $job_name"
frozen_b64=$(jq -er '.data["attempt.json"] // empty' "$cred_json") ||
	die "Job $JOB_NAMESPACE/$job_name credential Secret carries no attempt.json"
frozen_file=$work/attempt.json
printf '%s' "$frozen_b64" | base64 -d >"$frozen_file" ||
	die "Job $JOB_NAMESPACE/$job_name attempt.json is not valid base64"

frozen_attempt_id=$(jq -r '.attempt_id // ""' "$frozen_file") ||
	die "cannot read the frozen attempt id of Job $JOB_NAMESPACE/$job_name"
[ "$frozen_attempt_id" = "$attempt_id" ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes attempt '$frozen_attempt_id', not $attempt_id"
frozen_task_id=$(jq -r '.task_id // ""' "$frozen_file") ||
	die "cannot read the frozen task id of Job $JOB_NAMESPACE/$job_name"
[ "$frozen_task_id" = "$task_id" ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes task '$frozen_task_id', not $task_id"
frozen_workspace=$(jq -r '.workspace_id // ""' "$frozen_file") ||
	die "cannot read the frozen workspace of Job $JOB_NAMESPACE/$job_name"
[ "$frozen_workspace" = "$fixture_ws" ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes workspace '$frozen_workspace', not $fixture_ws"
frozen_revision=$(jq -r '.config.revision // empty' "$frozen_file") ||
	die "cannot read the frozen config revision of Job $JOB_NAMESPACE/$job_name"
case $frozen_revision in
'' | *[!0-9]* | 0*) die "Job $JOB_NAMESPACE/$job_name freezes config revision '$frozen_revision', want at least 1" ;;
esac
frozen_secret_ref=$(jq -r '.config.secret_ref // ""' "$frozen_file") ||
	die "cannot read the frozen config secret_ref of Job $JOB_NAMESPACE/$job_name"
case $frozen_secret_ref in
'' | [!A-Za-z0-9]* | *[!A-Za-z0-9._-]*) die "Job $JOB_NAMESPACE/$job_name freezes invalid config secret_ref '$frozen_secret_ref'" ;;
esac
[ "${#frozen_secret_ref}" -le 64 ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes config secret_ref '$frozen_secret_ref' that is too long"
frozen_secret_name=$(jq -r '.config.secret_name // ""' "$frozen_file") ||
	die "cannot read the frozen config secret_name of Job $JOB_NAMESPACE/$job_name"
[ "$frozen_secret_name" = "$secret_name" ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes projection Secret '$frozen_secret_name', not $secret_name"
[ "$agent_volume" = "$frozen_secret_name" ] ||
	die "Job $JOB_NAMESPACE/$job_name mounts Secret '$agent_volume', but its frozen config names '$frozen_secret_name'"
frozen_file_name=$(jq -r '.config.file_name // ""' "$frozen_file") ||
	die "cannot read the frozen config file_name of Job $JOB_NAMESPACE/$job_name"
case $frozen_file_name in
[A-Za-z0-9]*.json) ;;
*) die "Job $JOB_NAMESPACE/$job_name freezes invalid config file_name '$frozen_file_name'" ;;
esac
case $frozen_file_name in
*[!A-Za-z0-9._-]*) die "Job $JOB_NAMESPACE/$job_name freezes invalid config file_name '$frozen_file_name'" ;;
esac
[ "${#frozen_file_name}" -le 69 ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes config file_name '$frozen_file_name' that is too long"
[ "$agent_key" = "$frozen_file_name" ] ||
	die "Job $JOB_NAMESPACE/$job_name mounts key '$agent_key', but its frozen config names '$frozen_file_name'"
[ "$agent_path" = "$frozen_file_name" ] ||
	die "Job $JOB_NAMESPACE/$job_name mounts path '$agent_path', but its frozen config names '$frozen_file_name'"
frozen_sha=$(jq -r '.config.sha256 // ""' "$frozen_file") ||
	die "cannot read the frozen config sha256 of Job $JOB_NAMESPACE/$job_name"
case $frozen_sha in
'' | *[!0-9a-f]*) die "Job $JOB_NAMESPACE/$job_name freezes invalid config sha256 '$frozen_sha'" ;;
esac
[ "${#frozen_sha}" -eq 64 ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes invalid config sha256 '$frozen_sha'"
frozen_mount=$(jq -r '.config.mount_path // ""' "$frozen_file") ||
	die "cannot read the frozen config mount_path of Job $JOB_NAMESPACE/$job_name"
[ "$frozen_mount" = "/run/foreman/agent-config/$frozen_file_name" ] ||
	die "Job $JOB_NAMESPACE/$job_name freezes mount_path '$frozen_mount', not /run/foreman/agent-config/$frozen_file_name"
[ "$config_env" = "$frozen_mount" ] ||
	die "Job $JOB_NAMESPACE/$job_name sets FOREMAN_JOB_AGENT_CONFIG '$config_env', not '$frozen_mount'"

binding=$work/binding.json
agent_config_attempt_binding "$attempt_id" "$binding"

projection=$work/projection.json
ops_surface project_agent_config_surface "$attempt_id" "$projection"

projection_attempt=$(jq -er '.attempt_id // empty' "$projection") ||
	die "agent-config projection carries no attempt_id"
[ "$projection_attempt" = "$attempt_id" ] ||
	die "agent-config projection names attempt $projection_attempt, not $attempt_id"
revision=$(jq -er '.revision // empty' "$projection") ||
	die "agent-config projection carries no revision — run ./wire.sh first"
case $revision in
'' | *[!0-9]* | 0*) die "agent-config revision is '$revision', want at least 1 — run ./wire.sh first" ;;
esac
file_name=$(jq -er '.file_name // empty' "$projection") ||
	die "agent-config projection carries no file_name"
case $file_name in
[A-Za-z0-9]*.json) ;;
*) die "revision file_name '$file_name' is not a single .json file name" ;;
esac
case $file_name in
*[!A-Za-z0-9._-]*) die "revision file_name '$file_name' is not a single .json file name" ;;
esac
[ "${#file_name}" -le 69 ] ||
	die "revision file_name '$file_name' is too long"
projected_secret_name=$(jq -er '.secret_name // empty' "$projection") ||
	die "agent-config projection carries no secret_name"
[ "$projected_secret_name" = "$secret_name" ] ||
	die "agent-config projection names Secret $projected_secret_name, not $secret_name"
[ "$(jq -r '.read_only // false' "$projection")" = true ] ||
	die "agent-config projection is not read-only"
view_digest=$(jq -er '.sha256 // empty' "$projection") ||
	die "agent-config projection carries no sha256"
projection_secret_ref=$(jq -er '.secret_ref // empty' "$projection") ||
	die "agent-config projection carries no secret_ref"
[ "$projection_secret_ref" = "$frozen_secret_ref" ] ||
	die "attempt projection secret_ref '$projection_secret_ref' does not match the Job's frozen '$frozen_secret_ref'"
[ "$file_name" = "$frozen_file_name" ] ||
	die "attempt projection file_name '$file_name' does not match the Job's frozen '$frozen_file_name'"
[ "$revision" = "$frozen_revision" ] ||
	die "attempt projection revision '$revision' does not match the Job's frozen '$frozen_revision' — refusing to write a Secret for a stale projection"
[ "$view_digest" = "$frozen_sha" ] ||
	die "attempt projection digest '$view_digest' does not match the Job's frozen '$frozen_sha' — refusing to write a Secret for a stale projection"
projection_mount=$(jq -er '.mount_path // empty' "$projection") ||
	die "agent-config projection carries no mount_path"
[ "$projection_mount" = "$frozen_mount" ] ||
	die "attempt projection mount_path '$projection_mount' does not match the Job's frozen '$frozen_mount'"
[ "$document_digest" = "$view_digest" ] ||
	die "projection document digest $document_digest does not match the bound revision digest $view_digest — rerun ./reset.sh and ./wire.sh with the current model source"

manifest=$work/secret.yaml
k -n "$JOB_NAMESPACE" create secret generic "$secret_name" \
	--from-file="$file_name=$document" --dry-run=client -o yaml >"$manifest" ||
	die "cannot render the projection Secret $JOB_NAMESPACE/$secret_name"
k apply -f "$manifest" >/dev/null ||
	die "cannot apply the projection Secret $JOB_NAMESPACE/$secret_name"

info "projected agent-config: attempt $attempt_id -> Secret $JOB_NAMESPACE/$secret_name (key $file_name, revision $revision)"
if [ "$attempt" -gt 1 ]; then
	info "attempt $attempt is a re-claim of $task_id; confirmed by the Job's foreman.tsic.top/attempt annotation"
fi
