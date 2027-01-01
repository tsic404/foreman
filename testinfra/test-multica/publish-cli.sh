#!/bin/sh
# Publish the two CLI release lines the serving fixture's control plane needs
# — the Multica CLI and the sample omp Agent CLI — for the catalog source at
# the test access point.
#
#   ./publish-cli.sh
#
# The instance under test has to be running at the test access point (run
# ./wire.sh --no-agent-config first on an empty deployment). This entry:
#
#   1. serves the tested backend image's multica binary and the omp binary from
#      a read-only in-cluster HTTP source (so the control plane can fetch and
#      verify bare ELF artifacts — file:// is rejected);
#   2. ensures the catalog credential Secret and registers the catalog source
#      at ACCESS_URL when it is absent;
#   3. registers both CLI lines for that same server_id, adds the version with
#      the fixture's two-segment platform (os/arch only, no libc), publishes
#      it, and reads GET /admin/cli current back;
#   4. proves the publication did not restart or roll the Deployment.
#
# The facts live in the instance Pod's emptyDir. Under the legacy MULTICA_*
# wiring the publish hook has no source-bound client to re-declare, so the
# runtime appears on the next start; ./wire.sh snapshots these facts and
# restores them into the rebuilt Pod before it waits for provider=omp.
#
# The omp binary must be selected explicitly: TEST_MULTICA_OMP_BINARY names a
# locally verified file, or TEST_MULTICA_OMP_URL names a version-pinned release
# asset together with TEST_MULTICA_OMP_SHA256 from an independently trusted
# source. The digest is verified before the binary is executed on this host or
# published. The read-only HTTP source image is configurable through
# TEST_MULTICA_CLI_SOURCE_IMAGE (default nginx:1.27-alpine).

set -eu

. "$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)/lib.sh"

need kubectl
need curl
need jq
need base64
need python3
need awk
need sed
need sha256sum
need tr
need wc

for arg in "$@"; do
	case $arg in
	-h | --help)
	sed -n '2,31p' "$0" | sed 's/^# \{0,1\}//'
		exit 0
		;;
	*) die "unknown argument: $arg" ;;
	esac
done

CLI_SOURCE=${TEST_MULTICA_CLI_SOURCE:-test-multica-cli-source}
CLI_SOURCE_SEED=${TEST_MULTICA_CLI_SOURCE_SEED:-test-multica-cli-source-seed}
CLI_SOURCE_IMAGE=${TEST_MULTICA_CLI_SOURCE_IMAGE:-nginx:1.27-alpine}
CATALOG_SERVER_ID=${TEST_MULTICA_CATALOG_SERVER_ID:-test-multica}
CATALOG_CREDENTIAL_REF=${TEST_MULTICA_CATALOG_CREDENTIAL_REF:-test-multica}
CATALOG_CREDENTIAL_SECRET=${TEST_MULTICA_CATALOG_CREDENTIAL_SECRET:-foreman-catalog-credentials}
MULTICA_CLI_ID=${TEST_MULTICA_CLI_ID:-multica}
OMP_CLI_ID=${TEST_MULTICA_OMP_CLI_ID:-omp}
OMP_VERSION=${TEST_MULTICA_OMP_VERSION:-}
CLI_RELEASE_TIMEOUT=${TEST_MULTICA_CLI_RELEASE_TIMEOUT:-180}

instance_object_present deploy "$INSTANCE" ||
	die "Deployment $INSTANCE_NS/$INSTANCE does not exist — deploy the instance under test first (deploy/README.md)"
pod=$(instance_pod)
pod_uid=$(kubectl -n "$INSTANCE_NS" get pod "$pod" -o jsonpath='{.metadata.uid}') ||
	die "cannot read pod $INSTANCE_NS/$pod"
restarts_before=$(kubectl -n "$INSTANCE_NS" get pod "$pod" \
	-o jsonpath='{range .status.containerStatuses[*]}{.name}={.restartCount}{" "}{end}') ||
	die "cannot read restart counts of pod $INSTANCE_NS/$pod"

work=$(mktemp -d)
chmod 700 "$work"
trap 'rm -rf "$work"' EXIT

node=$(schedulable_linux_nodes | head -n 1)
[ -n "$node" ] || die "no schedulable linux node — the test cluster is not ready"
arch=$(kubectl get node "$node" -o jsonpath='{.status.nodeInfo.architecture}') ||
	die "cannot read the architecture of node $node"
case $arch in
amd64 | arm64) ;;
x86_64) arch=amd64 ;;
aarch64) arch=arm64 ;;
*) die "unsupported node architecture '$arch' — publish needs linux/amd64 or linux/arm64" ;;
esac
platform_os=linux
platform_arch=$arch
platform_key="$platform_os/$platform_arch"

# --- the artifacts to publish ------------------------------------------------

# The test server's backend image ships the multica CLI beside the server; it
# is the same artifact the release line must carry.
if [ -n "${TEST_MULTICA_MULTICA_BINARY:-}" ]; then
	[ -r "$TEST_MULTICA_MULTICA_BINARY" ] ||
		die "TEST_MULTICA_MULTICA_BINARY is not readable: $TEST_MULTICA_MULTICA_BINARY"
	cat "$TEST_MULTICA_MULTICA_BINARY" >"$work/multica"
	chmod 0755 "$work/multica"
	multica_version=$("$work/multica" version --output json 2>/dev/null | jq -r '.version // empty') ||
		die "cannot read the multica version from $TEST_MULTICA_MULTICA_BINARY"
else
	kubectl exec -n "$NS" deploy/backend -- sh -c \
		'if command -v multica >/dev/null 2>&1; then cat "$(command -v multica)"; elif [ -f /app/multica ]; then cat /app/multica; else echo "no multica CLI in the backend image" >&2; exit 3; fi' \
		>"$work/multica" ||
		die "cannot extract the multica CLI from the $NS/backend image"
	multica_version=$(server_image_version) ||
		die "cannot read the multica version from the $NS/backend image"
fi
[ -s "$work/multica" ] || die "the extracted multica CLI is empty"
[ -n "$multica_version" ] || die "the multica CLI reports no version"

if [ -n "${TEST_MULTICA_OMP_BINARY:-}" ]; then
	[ -r "$TEST_MULTICA_OMP_BINARY" ] ||
		die "TEST_MULTICA_OMP_BINARY is not readable: $TEST_MULTICA_OMP_BINARY"
	cat "$TEST_MULTICA_OMP_BINARY" >"$work/omp"
else
	[ -n "${TEST_MULTICA_OMP_URL:-}" ] ||
		die "no omp artifact selected: set TEST_MULTICA_OMP_BINARY to a locally verified binary, or TEST_MULTICA_OMP_URL (a version-pinned release asset) with TEST_MULTICA_OMP_SHA256 (its independently verified digest) — upstream 'latest' is not fetched"
	[ -n "${TEST_MULTICA_OMP_SHA256:-}" ] ||
		die "TEST_MULTICA_OMP_URL requires TEST_MULTICA_OMP_SHA256 — the digest is verified before the binary is executed on this host"
	omp_url=$TEST_MULTICA_OMP_URL
	case $omp_url in
	http://* | https://*) ;;
	*) die "TEST_MULTICA_OMP_URL must be an absolute http(s) URL: $omp_url" ;;
	esac
	case $omp_url in
	*/latest | */latest/*) die "TEST_MULTICA_OMP_URL must pin a release version, not latest: $omp_url" ;;
	esac
	omp_expected_sha=$(printf '%s' "$TEST_MULTICA_OMP_SHA256" | tr 'A-F' 'a-f')
	case $omp_expected_sha in
	*[!0-9a-f]* | '') die "TEST_MULTICA_OMP_SHA256 must be a 64-character hex digest: $TEST_MULTICA_OMP_SHA256" ;;
	esac
	[ "${#omp_expected_sha}" -eq 64 ] ||
		die "TEST_MULTICA_OMP_SHA256 must be a 64-character hex digest: $TEST_MULTICA_OMP_SHA256"
	info "downloading $omp_url"
	curl -fsSL -m 900 -o "$work/omp" "$omp_url" ||
		die "cannot download $omp_url"
	omp_downloaded_sha=$(sha256sum "$work/omp" | awk '{print $1}')
	[ "$omp_downloaded_sha" = "$omp_expected_sha" ] ||
		die "downloaded omp artifact sha256 $omp_downloaded_sha does not match TEST_MULTICA_OMP_SHA256 $omp_expected_sha — refusing to execute or publish it"
fi
[ -s "$work/omp" ] || die "the omp binary is empty"
chmod 0755 "$work/omp"
raw_omp_version=$("$work/omp" --version 2>/dev/null) ||
	die "the omp binary cannot report its version"
omp_version=$(printf '%s\n' "$raw_omp_version" | awk '
	{ if ($1 ~ /^omp\//) { sub(/^omp\//, "", $1); print $1; exit } }
	$1 == "omp" && NF >= 2 { print $2; exit }
')
[ -n "$omp_version" ] ||
	die "cannot parse the omp version from '$raw_omp_version' — expected 'omp/<version>' or 'omp <version>'"
if [ -n "$OMP_VERSION" ] && [ "$omp_version" != "$OMP_VERSION" ]; then
	die "the omp artifact reports version $omp_version, expected TEST_MULTICA_OMP_VERSION=$OMP_VERSION"
fi
omp_help=$("$work/omp" models ls --help 2>&1) ||
	die "the omp binary does not answer 'models ls --help'"
case $omp_help in
*--json*) ;;
*) die "the omp binary lacks the --json flag the bound probe requires" ;;
esac
case $omp_help in
*--no-extensions*) ;;
*) die "the omp binary lacks the --no-extensions flag the bound probe requires" ;;
esac

multica_sha=$(sha256sum "$work/multica" | awk '{print $1}')
multica_size=$(wc -c <"$work/multica" | awk '{print $1}')
omp_sha=$(sha256sum "$work/omp" | awk '{print $1}')
omp_size=$(wc -c <"$work/omp" | awk '{print $1}')

# --- the read-only in-cluster HTTP artifact source ---------------------------

# The control plane must fetch each artifact by http(s) itself; a host path or
# file:// URL is not an accepted registration. The artifact directory lives on
# the node's state root next to the Job home carriers, is written once by a
# one-shot Pod, and is mounted read-only into the serving Pod.
source_dir="$(state_root)/cli-source"
seed_manifest=$work/cli-source-seed.yaml
jq -n --arg name "$CLI_SOURCE_SEED" --arg ns "$NS" --arg node "$node" \
	--arg image "$CLI_SOURCE_IMAGE" --arg dir "$source_dir" '
	{
		apiVersion: "v1",
		kind: "Pod",
		metadata: {
			name: $name,
			namespace: $ns,
			labels: {
				"app.kubernetes.io/name": "test-multica",
				"test-multica/role": "cli-source-seed"
			}
		},
		spec: {
			nodeName: $node,
			restartPolicy: "Never",
			automountServiceAccountToken: false,
			containers: [{
				name: "seed",
				image: $image,
				imagePullPolicy: "IfNotPresent",
				command: ["sh", "-ec"],
				args: ["sleep 600"],
				securityContext: {
					runAsUser: 0,
					allowPrivilegeEscalation: false
				},
				resources: {
					requests: { cpu: "10m", memory: "16Mi" },
					limits: { cpu: "200m", memory: "128Mi" }
				},
				volumeMounts: [{ name: "source", mountPath: "/source" }]
			}],
			volumes: [{
				name: "source",
				hostPath: { path: $dir, type: "DirectoryOrCreate" }
			}]
		}
	}' >"$seed_manifest" || die "cannot render the CLI source seed Pod"
k -n "$NS" delete pod "$CLI_SOURCE_SEED" --ignore-not-found --wait=true >/dev/null 2>&1 || true
k apply -f "$seed_manifest" >/dev/null || die "cannot apply the CLI source seed Pod"
kubectl -n "$NS" wait --for=condition=Ready "pod/$CLI_SOURCE_SEED" --timeout=180s >/dev/null ||
	die "the CLI source seed Pod never became Ready"

seed_file() { # <source-file> <published-name>
	kubectl exec -i -n "$NS" "$CLI_SOURCE_SEED" -- \
		sh -ec 'cat >"/source/$1.part" && chmod 0644 "/source/$1.part" && mv "/source/$1.part" "/source/$1"' \
		sh "$2" <"$1" ||
		die "cannot seed the CLI source file $2"
}
seed_file "$work/multica" "multica-$multica_version"
seed_file "$work/omp" "omp-$omp_version"
k -n "$NS" delete pod "$CLI_SOURCE_SEED" --ignore-not-found --wait=true >/dev/null ||
	info "CLI source seed Pod $CLI_SOURCE_SEED outlived its run — delete it when convenient"

service_manifest=$work/cli-source-service.yaml
deploy_manifest=$work/cli-source-deploy.yaml
jq -n --arg name "$CLI_SOURCE" --arg ns "$NS" '
	{
		apiVersion: "v1",
		kind: "Service",
		metadata: {
			name: $name,
			namespace: $ns,
			labels: {
				"app.kubernetes.io/name": "test-multica",
				"test-multica/role": "cli-source"
			}
		},
		spec: {
			selector: {
				"app.kubernetes.io/name": "test-multica",
				"test-multica/role": "cli-source"
			},
			ports: [{ name: "http", port: 80, targetPort: 80, protocol: "TCP" }]
		}
	}' >"$service_manifest" || die "cannot render the CLI source Service"
jq -n --arg name "$CLI_SOURCE" --arg ns "$NS" --arg image "$CLI_SOURCE_IMAGE" \
	--arg node "$node" --arg dir "$source_dir" '
	{
		apiVersion: "apps/v1",
		kind: "Deployment",
		metadata: {
			name: $name,
			namespace: $ns,
			labels: {
				"app.kubernetes.io/name": "test-multica",
				"test-multica/role": "cli-source"
			}
		},
		spec: {
			replicas: 1,
			selector: { matchLabels: { "app.kubernetes.io/name": "test-multica", "test-multica/role": "cli-source" } },
			strategy: { type: "Recreate" },
			template: {
				metadata: {
					labels: { "app.kubernetes.io/name": "test-multica", "test-multica/role": "cli-source" }
				},
				spec: {
					automountServiceAccountToken: false,
					nodeSelector: { "kubernetes.io/hostname": $node },
					containers: [{
						name: "http",
						image: $image,
						imagePullPolicy: "IfNotPresent",
						securityContext: {
							runAsUser: 0,
							allowPrivilegeEscalation: false,
							readOnlyRootFilesystem: true
						},
						resources: {
							requests: { cpu: "10m", memory: "16Mi" },
							limits: { cpu: "200m", memory: "64Mi" }
						},
						ports: [{ name: "http", containerPort: 80 }],
						readinessProbe: { tcpSocket: { port: 80 }, initialDelaySeconds: 1, periodSeconds: 2 },
						volumeMounts: [
							{ name: "source", mountPath: "/usr/share/nginx/html", readOnly: true },
							{ name: "cache", mountPath: "/var/cache/nginx" },
							{ name: "run", mountPath: "/var/run" }
						]
					}],
					volumes: [
						{ name: "source", hostPath: { path: $dir, type: "Directory" } },
						{ name: "cache", emptyDir: {} },
						{ name: "run", emptyDir: {} }
					]
				}
			}
		}
	}' >"$deploy_manifest" || die "cannot render the CLI source Deployment"
k apply -f "$service_manifest" >/dev/null || die "cannot apply the CLI source Service"
k apply -f "$deploy_manifest" >/dev/null || die "cannot apply the CLI source Deployment"
k -n "$NS" rollout status deploy "$CLI_SOURCE" --timeout=180s >/dev/null ||
	die "the CLI source Deployment did not become ready"

multica_url="http://$CLI_SOURCE.$NS.svc/multica-$multica_version"
omp_url="http://$CLI_SOURCE.$NS.svc/omp-$omp_version"

# --- the catalog credential Secret -------------------------------------------

# The catalog registration reads its credential from a file named by
# credential_ref under FOREMAN_SOURCE_CREDENTIALS_DIR; the shipped Deployment
# mounts that directory from the optional foreman-catalog-credentials Secret.
# Ensure the key exists so a fresh fixture does not have to hand-craft it. A
# Pod whose optional Secret was absent at start sees the file once kubelet
# syncs the newly created Secret; the source registration below retries on the
# unresolved-credential answer for that window.
credential_file=$work/catalog-credential
printf '%s' "$(pat)" >"$credential_file"
chmod 600 "$credential_file"
if ! instance_object_present secret "$CATALOG_CREDENTIAL_SECRET"; then
	k -n "$INSTANCE_NS" create secret generic "$CATALOG_CREDENTIAL_SECRET" \
		--from-file="$CATALOG_CREDENTIAL_REF=$credential_file" >/dev/null ||
		die "cannot create Secret $INSTANCE_NS/$CATALOG_CREDENTIAL_SECRET"
	info "created Secret $INSTANCE_NS/$CATALOG_CREDENTIAL_SECRET (credential_ref $CATALOG_CREDENTIAL_REF)"
else
	present=$(k -n "$INSTANCE_NS" get secret "$CATALOG_CREDENTIAL_SECRET" \
		-o jsonpath="{.data['$CATALOG_CREDENTIAL_REF']}" 2>/dev/null) || present=
	if [ -z "$present" ]; then
		jq -n --rawfile cred "$credential_file" --arg key "$CATALOG_CREDENTIAL_REF" \
			'{data:{($key):($cred|@base64)}}' >"$work/catalog-credential-patch.json" ||
			die "cannot render the catalog credential patch"
		k -n "$INSTANCE_NS" patch secret "$CATALOG_CREDENTIAL_SECRET" --type=merge \
			--patch-file "$work/catalog-credential-patch.json" >/dev/null ||
			die "cannot add credential_ref $CATALOG_CREDENTIAL_REF to $CATALOG_CREDENTIAL_SECRET"
		info "added credential_ref $CATALOG_CREDENTIAL_REF to Secret $INSTANCE_NS/$CATALOG_CREDENTIAL_SECRET"
	fi
fi

# --- the management surface --------------------------------------------------

publish_cli_surface() {
	run_admin() { # method path [json-body]
		_admin_method=$1
		_admin_path=$2
		_admin_payload=${3:-}
		_admin_body=$work/admin.body
		_admin_status=$work/admin.status
		if [ -n "$_admin_payload" ]; then
			ops_authenticated "$_admin_body" "$_admin_status" -sS -m "$CLI_RELEASE_TIMEOUT" \
				--config "$curl_config" -X "$_admin_method" \
				"$FOREMAN_OPS_URL$_admin_path" -H 'application/json' -d "$_admin_payload" ||
				die "cannot reach $FOREMAN_OPS_URL$_admin_path"
		else
			ops_authenticated "$_admin_body" "$_admin_status" -sS -m 60 \
				--config "$curl_config" "$FOREMAN_OPS_URL$_admin_path" ||
				die "cannot reach $FOREMAN_OPS_URL$_admin_path"
		fi
		ADMIN_STATUS=$(cat "$_admin_status")
		ADMIN_BODY=$(cat "$_admin_body")
	}

	probe_attempt=0
	while :; do
		run_admin GET /admin/servers
		[ "$ADMIN_STATUS" = 200 ] && break
		probe_attempt=$((probe_attempt + 1))
		if [ "$probe_attempt" -ge "${TEST_MULTICA_OPS_PROBE_RETRIES:-60}" ]; then
			cat "$log" >&2
			die "cannot reach $FOREMAN_OPS_URL/admin/servers"
		fi
		sleep 1
	done

	find_source_id() {
		printf '%s' "$1" | jq -r --arg url "$(canonical_url "$ACCESS_URL")" \
			'[.[] | select(((.url // .URL // "") | rtrimstr("/")) == $url)][0].server_id // ""'
	}
	server_id=$(find_source_id "$ADMIN_BODY")
	if [ -z "$server_id" ]; then
		register_attempt=0
		while :; do
			source_body=$(jq -nc --arg id "$CATALOG_SERVER_ID" --arg url "$ACCESS_URL" \
				--arg cred "$CATALOG_CREDENTIAL_REF" \
				'{server_id:$id,url:$url,credential_ref:$cred}') ||
				die "cannot render the catalog source registration"
			run_admin POST /admin/servers "$source_body"
			case $ADMIN_STATUS in
			200 | 201)
				server_id=$(printf '%s' "$ADMIN_BODY" | jq -r '.server_id // .id // empty')
				[ -n "$server_id" ] || server_id=$CATALOG_SERVER_ID
				break
				;;
			409)
				run_admin GET /admin/servers
				server_id=$(find_source_id "$ADMIN_BODY")
				[ -n "$server_id" ] ||
					die "catalog source registration conflicts with an existing object and none matches $ACCESS_URL: $source_body"
				break
				;;
			400)
				case $ADMIN_BODY in
				*credential_ref*)
					register_attempt=$((register_attempt + 1))
					if [ "$register_attempt" -ge "${TEST_MULTICA_CATALOG_SYNC_RETRIES:-90}" ]; then
						die "catalog source registration still cannot read credential_ref $CATALOG_CREDENTIAL_REF from Secret $INSTANCE_NS/$CATALOG_CREDENTIAL_SECRET: $ADMIN_BODY"
					fi
					sleep 1
					;;
				*) die "catalog source registration was rejected (HTTP $ADMIN_STATUS): $ADMIN_BODY" ;;
				esac
				;;
			*) die "catalog source registration failed (HTTP $ADMIN_STATUS): $ADMIN_BODY" ;;
			esac
		done
		info "registered catalog source $server_id at $ACCESS_URL"
	else
		info "catalog source $server_id already registered at $ACCESS_URL"
	fi

	publish_line() { # cli-id kind adapter version url sha256 size
		_cli=$1
		_kind=$2
		_adapter=$3
		_version=$4
		_url=$5
		_sha=$6
		_size=$7

		run_admin GET /admin/cli
		[ "$ADMIN_STATUS" = 200 ] ||
			die "cannot list CLI lines (HTTP $ADMIN_STATUS): $ADMIN_BODY"
		_existing=$(printf '%s' "$ADMIN_BODY" | jq -c --arg id "$_cli" \
			'[.[] | select(.cli_id == $id)][0] // empty')
		if [ -z "$_existing" ]; then
			_body=$(jq -nc --arg id "$_cli" --arg kind "$_kind" --arg adapter "$_adapter" \
				--arg sid "$server_id" --arg os "$platform_os" --arg arch "$platform_arch" \
				'{cli_id:$id, kind:$kind, server_id:$sid,
				  required_platforms:[{os:$os,arch:$arch}]} +
				 (if $adapter != "" then {adapter:$adapter} else {} end)') ||
				die "cannot render the CLI definition for $_cli"
			run_admin POST /admin/cli "$_body"
			case $ADMIN_STATUS in
			200 | 201) ;;
			400)
				case $ADMIN_BODY in
				*already\ registered*) ;;
				*) die "CLI definition $_cli was rejected (HTTP $ADMIN_STATUS): $ADMIN_BODY" ;;
				esac
				;;
			*) die "CLI definition $_cli failed (HTTP $ADMIN_STATUS): $ADMIN_BODY" ;;
			esac
			run_admin GET /admin/cli
			[ "$ADMIN_STATUS" = 200 ] || die "cannot read back the CLI list"
			_existing=$(printf '%s' "$ADMIN_BODY" | jq -c --arg id "$_cli" \
				'[.[] | select(.cli_id == $id)][0] // empty')
			[ -n "$_existing" ] || die "CLI definition $_cli is still absent after registration"
			info "registered CLI line $_cli (kind $_kind, server $server_id, platform $platform_key)"
		fi

		[ "$(printf '%s' "$_existing" | jq -r '.server_id // ""')" = "$server_id" ] ||
			die "CLI $_cli is bound to server $(printf '%s' "$_existing" | jq -r '.server_id // ""'), want $server_id"
		[ "$(printf '%s' "$_existing" | jq -r '.kind // ""')" = "$_kind" ] ||
			die "CLI $_cli has kind $(printf '%s' "$_existing" | jq -r '.kind // ""'), want $_kind"
		if [ -n "$_adapter" ]; then
			[ "$(printf '%s' "$_existing" | jq -r '.adapter // ""')" = "$_adapter" ] ||
				die "CLI $_cli has adapter $(printf '%s' "$_existing" | jq -r '.adapter // ""'), want $_adapter"
		fi
		printf '%s' "$_existing" | jq -e --arg p "$platform_key" \
			'((.required_platforms // []) | index($p)) != null' >/dev/null ||
			die "CLI $_cli does not require $platform_key; its required_platforms must name os/arch only (no libc) for this node"

		_version_body=$(jq -nc --arg v "$_version" --arg u "$_url" \
			--arg sha "$_sha" --argjson size "$_size" --arg os "$platform_os" --arg arch "$platform_arch" \
			'{version:$v, artifacts:[{platform:{os:$os,arch:$arch}, url:$u, sha256:$sha, size:$size}]}') ||
			die "cannot render the version for $_cli"
		run_admin POST "/admin/cli/$_cli/versions" "$_version_body"
		[ "$ADMIN_STATUS" = 201 ] ||
			die "version registration for $_cli failed (HTTP $ADMIN_STATUS): $ADMIN_BODY"
		_check_generation=$(printf '%s' "$ADMIN_BODY" | jq -er '.check_generation') ||
			die "the version registration for $_cli carries no check_generation"
		_release_generation=$(printf '%s' "$ADMIN_BODY" | jq -r '.current_generation // 0')
		case $_release_generation in
		'' | *[!0-9]*) _release_generation=0 ;;
		esac

		_release_body=$(jq -nc --arg v "$_version" --argjson eg "$_check_generation" \
			--argjson erg "$_release_generation" \
			'{version:$v, expected_generation:$eg, expected_release_generation:$erg}') ||
			die "cannot render the release for $_cli"
		run_admin POST "/admin/cli/$_cli/release" "$_release_body"
		case $ADMIN_STATUS in
		200)
			_result=$(printf '%s' "$ADMIN_BODY" | jq -r '.result // ""')
			[ "$_result" = published ] ||
				die "release for $_cli did not publish: $ADMIN_BODY"
			;;
		409) die "release for $_cli hit a stale generation: $ADMIN_BODY" ;;
		422)
			_reasons=$(printf '%s' "$ADMIN_BODY" | jq -r '(.reasons // []) | join("; ")')
			die "release verification failed for $_cli: ${_reasons:-$ADMIN_BODY}"
			;;
		*) die "release for $_cli failed (HTTP $ADMIN_STATUS): $ADMIN_BODY" ;;
		esac

		run_admin GET "/admin/cli/$_cli"
		[ "$ADMIN_STATUS" = 200 ] ||
			die "cannot read CLI $_cli back (HTTP $ADMIN_STATUS): $ADMIN_BODY"
		_current=$(printf '%s' "$ADMIN_BODY" | jq -r '.current_version // ""')
		_current_generation=$(printf '%s' "$ADMIN_BODY" | jq -r '.current_generation // 0')
		[ "$_current" = "$_version" ] ||
			die "CLI $_cli current_version read back '$_current', want '$_version'"
		case $_current_generation in
		'' | *[!0-9]* | 0) die "CLI $_cli current_generation read back '$_current_generation', want at least 1" ;;
		esac
		info "CLI $_cli current: $_version (generation $_current_generation, server $server_id, platform $platform_key)"
	}

	publish_line "$MULTICA_CLI_ID" multica "" "$multica_version" \
		"$multica_url" "$multica_sha" "$multica_size"
	publish_line "$OMP_CLI_ID" agent omp "$omp_version" \
		"$omp_url" "$omp_sha" "$omp_size"
}

ops_surface publish_cli_surface

pod_after=$(instance_pod)
pod_uid_after=$(kubectl -n "$INSTANCE_NS" get pod "$pod_after" -o jsonpath='{.metadata.uid}') ||
	die "cannot read pod $INSTANCE_NS/$pod_after"
restarts_after=$(kubectl -n "$INSTANCE_NS" get pod "$pod_after" \
	-o jsonpath='{range .status.containerStatuses[*]}{.name}={.restartCount}{" "}{end}') ||
	die "cannot read restart counts of pod $INSTANCE_NS/$pod_after"
[ "$pod_after" = "$pod" ] && [ "$pod_uid_after" = "$pod_uid" ] &&
	[ "$restarts_after" = "$restarts_before" ] ||
	die "publishing changed the instance pod ($pod -> $pod_after, uid $pod_uid -> $pod_uid_after, restarts '$restarts_before' -> '$restarts_after')"
info "publication did not restart $INSTANCE_NS/$INSTANCE (pod $pod uid $pod_uid unchanged)"

printf '\n'
info "published $MULTICA_CLI_ID $multica_version and $OMP_CLI_ID $omp_version for $ACCESS_URL (platform $platform_key)"
printf 'next:         ./wire.sh   # snapshots the published facts, registers the agent-config and waits for provider=omp\n'
