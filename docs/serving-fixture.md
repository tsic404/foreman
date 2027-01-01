# The serving fixture (SCN-7)

This page is the executable fixture for
[SCN-7](https://gitea.tsic.top/tsic/foreman-design/src/commit/ffd31f2178b7526806d18554b626a4634e812a48/docs/usage/deployment-serving.md#scn-7):
one dedicated Multica test environment, one real `rsbxd` reachable through a
dedicated Unix socket on a single-node k3d cluster, and one read-only
observation helper. It exists so a deployment under test can produce the
design's required observations without looking for executable steps in the
design repository.

The fixture is a test-environment component, not part of `deploy/`. It does
not change the product's fail-closed gates and it does not decide acceptance.
The authoritative observations and pass conditions are the design's,
reproduced in [Required observations](#required-observations) and [Pass
conditions](#pass-conditions) from
[`qa-serving-fixture.md`](https://gitea.tsic.top/tsic/foreman-design/src/commit/ffd31f2178b7526806d18554b626a4634e812a48/docs/usage/qa-serving-fixture.md)
and
[V2-AC26–V2-AC28](https://gitea.tsic.top/tsic/foreman-design/src/commit/ffd31f2178b7526806d18554b626a4634e812a48/docs/verification/criteria.md#v2-ac26).
If this page and the design page disagree, the design page wins.

The fixture proves the actual rsbxd's read-only file answer through the
deployment's configured observation path. A reachable socket, an existing
socket file, a node label or a fixed success output does not prove a valid
target.

## Pin the tested version

The design repository links to its pages on `main`; this page belongs to the
version that ships it. Do not follow `main` when a version is under test: take
these steps, the manifests and the image from the tested tag or build commit.

```sh
git fetch --tags origin
git ls-remote --tags origin 'refs/tags/v*'
git rev-parse vX.Y.Z                       # the commit the image was built from
git show vX.Y.Z:docs/serving-fixture.md    # this page at that version
git show vX.Y.Z:docs/test-environment.md   # the test environment at that version
```

A version that was not tagged is located by its build commit: use
`git show <commit>:docs/serving-fixture.md` and check the same commit out in a
scratch clone for its `deploy/`.

Record the Foreman image digest the deployment actually ran, and the carrier
digest its `FOREMAN_JOB_IMAGE` names:

```sh
kubectl -n foreman get pod -l app.kubernetes.io/component=scheduler \
  -o jsonpath='{.items[0].status.containerStatuses[?(@.name=="foreman")].imageID}{"\n"}'
docker buildx imagetools inspect ghcr.io/tsic404/foreman:vX.Y.Z
```

[`docs/release.md`](release.md) defines the tag semantics: a `v*.*.*` tag push
publishes exactly `foreman:v<X.Y.Z>` and never touches `latest`; every other
run publishes `latest`. A tag or `latest` is not evidence of which build ran,
so the digest read-back above is the release record. No release-note page in
this repository lists a tested tag with its image digest; if one is added, it
must name both.

## Isolation prerequisites

- Use an approved, resettable, dedicated test cluster, one non-production
  Server/Workspace and an authorized test Issue. Do not bring production data,
  credentials or another tenant's tasks.
- The target is the actual rsbxd and a dedicated test tree. The environment
  owner supplies the residency authorization, a stable identity and a
  read-only observation path. Observations must not write, install, delete or
  read objects outside the test scope. Mounting the socket read-only does not
  by itself prove that operations sent through that connection are read-only.
- The rules that narrow serving select only that test source, Workspace and
  target environment. Record the tree generation, identity, capabilities,
  capacity and approved domain explicitly. Stop verification when data is
  missing or permissions are insufficient; never substitute an expected value
  for an observation.
- Installation health, the Workspace serving declaration and real task
  dispatch are separate stages with separate evidence. A success in one stage
  is not evidence for the next.

## Prepare the cluster and the target

The host is a Linux/amd64 test machine with Docker, k3d, kubectl, jq, Go and a
usable `/dev/fuse`. The example's cluster name, ports, Docker container names
and context name must be unique to the round; if a resource with the same name
already exists, choose other values instead of overwriting it. The example runs
on a cluster with one schedulable node, so the control plane and the Job's
socket path point at the same rsbxd instance.

```sh
k3d cluster create qa-foreman --servers 1 --agents 0 \
  --kubeconfig-update-default=false --kubeconfig-switch-context=false \
  --volume /dev/fuse:/dev/fuse@server:0 \
  -p '127.0.0.1:30080:30080@server:0' -p '127.0.0.1:30300:30300@server:0'
export KUBECONFIG="$PWD/qa-foreman.kubeconfig"
umask 077
k3d kubeconfig get qa-foreman > "$KUBECONFIG"
kubectl config current-context
kubectl get nodes
```

Continue only after the context is `k3d-qa-foreman` and the only node is this
round's `k3d-qa-foreman-server-0`.

Create the `foreman` and `multica-agents` namespaces, the real Secrets, RBAC,
the Job template and the coordination store from the tested version's
manifests (see [`deploy/README.md`](../deploy/README.md)). Use the same
version's test-environment entry to prepare the Workspace and the test model
([`docs/test-environment.md`](test-environment.md) and
[`testinfra/test-multica/README.md`](../testinfra/test-multica/README.md)),
then check these values:

| Deployment item | This fixture's value |
|---|---|
| `MULTICA_SERVER_URL` | `http://test-multica-server.multica-test.svc:8080` (the default test namespace), not a NodePort on the host. Register the catalog source with the same address. |
| `MULTICA_WORKSPACE_ID`, `FOREMAN_DAEMON_ID`, `MULTICA_TOKEN` | The test Workspace read back after the reset, the daemon id approved for that Workspace and its credential, all consistent with the test fixture. Provide the `foreman-catalog-credentials` Secret with the same key names the catalog registration's `credential_ref` uses. |
| Foreman image, `FOREMAN_JOB_RUNTIME_IMAGE`, `FOREMAN_JOB_IMAGE` | The first two are the tested Foreman release's control and Job artifacts; the last is its compatible, verified rsbx carrier digest. |

For an empty first deployment, open the management surface first, then
register, publish and read back the catalog source (step 4 of the design
checklist): register the catalog source at the access point, publish the
Multica CLI and the sample `omp` Agent CLI for that same `server_id`, and
register the workspace's `omp` agent-config revision. `wire.sh` needs the
catalog source registered at that address, and the agent is bound only after
the matching `omp` profile appears online. The five environment self-checks do
not replace those gates; [Publish the CLIs for the source](#publish-the-clis-for-the-source)
lists the fresh-round order and the exact publication rules.

On the test machine, set `QA_RSBX_IMAGE` to the verified
`ghcr.io/tsic404/rsbx@sha256:…` reference this round's `FOREMAN_JOB_IMAGE`
names, and make the image available to the test cluster. Create the dedicated
socket directory and generate a witness file for **this tree**; keep it across
restarts of the same tree. A new tree gets a new id, and the file is never
copied to another tree. The version below comes from the actual image's
`rsbxd -version`, never from an expected value.

```sh
QA_NODE=k3d-qa-foreman-server-0
docker exec -u 0 "$QA_NODE" sh -ec 'mkdir -p /run/foreman-qa /opt/foreman-qa
  chown 1000:1000 /run/foreman-qa; chmod 0700 /run/foreman-qa'
QA_RSBXD_VERSION=$(docker run --rm --entrypoint /usr/local/bin/rsbxd "$QA_RSBX_IMAGE" -version)
QA_TREE_ID="qa-$(cat /proc/sys/kernel/random/uuid)"
jq -n --arg tree "$QA_TREE_ID" --arg version "$QA_RSBXD_VERSION" '
  {apiVersion:"v1",kind:"ConfigMap",metadata:{name:"qa-rsbxd-facts",namespace:"foreman"},
   immutable:true,data:{"facts.json":({tree_id:$tree,capabilities:[],capacity:1,version:$version}|tojson)}}
' | kubectl create -f -
```

Replace the Pod's `image` with the same `QA_RSBX_IMAGE` and keep the real
deployment's pull policy and credentials. The Pod is the real execution
environment, not a probe Pod: it offers one slot, declares no optional
capability and runs no other task on the cluster. Drain it before changing the
image or the tree, rebuild the facts from the actual image and tree, and never
reuse a stale witness.

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: qa-rsbxd
  namespace: foreman
spec:
  imagePullSecrets: [{name: registry-tsic}]
  automountServiceAccountToken: false
  containers:
  - name: rsbxd
    image: REPLACE_WITH_QA_RSBX_IMAGE_DIGEST
    command: [/usr/local/bin/rsbxd, -socket, /run/foreman-qa/rsbxd.sock]
    securityContext:
      runAsNonRoot: true
      runAsUser: 1000
      runAsGroup: 1000
      allowPrivilegeEscalation: false
      capabilities: {drop: [ALL]}
    volumeMounts:
    - {name: socket-dir, mountPath: /run/foreman-qa}
    - {name: facts, mountPath: /srv/rsbx/qa-foreman/facts.json, subPath: facts.json, readOnly: true}
  volumes:
  - name: socket-dir
    hostPath: {path: /run/foreman-qa, type: Directory}
  - name: facts
    configMap: {name: qa-rsbxd-facts, defaultMode: 292}
```

`292` is `0444` in decimal. Wait until `qa-rsbxd` reports that it is listening,
and check that the dedicated socket exists on the node. Do not mount `/run`,
the host container runtime's socket or node-management credentials. A
`readOnly` mount alone cannot limit what the socket's protocol can do; this
fixture connects only to the dedicated test instance, and the helper code sends
read-only requests. Production must use an isolated read-only observation path
provided by the deployer; do not copy this socket's permissions into
production.

```sh
kubectl -n foreman wait --for=condition=Ready pod/qa-rsbxd --timeout=120s
kubectl -n foreman get pod qa-rsbxd -o wide
docker exec -u 0 "$QA_NODE" ls -l /run/foreman-qa
```

## Read-only observation helper

The helper below is an example, not a Foreman built-in helper and not a public
rsbx API. Compile it against the
[verified rsbx protocol version](https://github.com/tsic404/rsbx/tree/50cb849dd49ec41cc4a53235587160781b0577ce)
in the deployer's temporary source tree; use it only for test images whose file
answers are compatible with that version. The helper is fixed to one endpoint,
one set of material references, one data root and one domain: it never selects
an arbitrary file or command from its input. It verifies the Unix peer UID and,
on **the same connection**, opens and reads the real rsbxd's tree witness
read-only; closing the connection releases the handle. It performs no TCP
dial, Node lookup, remote exec, write, install or delete.

Place the example at `cmd/foreman-qa-probe/main.go` in that temporary rsbx
source tree and build it for the platform of the test node and the Foreman
container:

```sh
CGO_ENABLED=0 go build -trimpath -o rsbxd-readonly ./cmd/foreman-qa-probe
```

```go
package main

import (
    "encoding/json"
    "errors"
    "fmt"
    "net"
    "os"
    "rsbx/internal/proto"
    "strings"
    "syscall"
    "time"
)

const socketPath = "/run/foreman-qa/rsbxd.sock"
const stateRoot = "/srv/rsbx/qa-foreman"

type probeResult struct {
    TreeID       string   `json:"tree_id"`
    Identity     string   `json:"identity"`
    Capabilities []string `json:"capabilities"`
    Capacity     int      `json:"capacity"`
    Version      string   `json:"version"`
}

func response(conn net.Conn, request proto.FxReq, kind byte) (*proto.FxResp, error) {
    if err := proto.WriteFxReq(conn, &request); err != nil {
        return nil, err
    }
    frame, err := proto.ReadFrame(conn)
    if err != nil || frame.Type != proto.TFxResp {
        return nil, errors.New("no rsbxd filesystem reply")
    }
    reply, err := proto.DecodeFxResp(frame.Payload)
    if err != nil || reply.ID != request.ID || reply.Kind != kind || reply.Errno != 0 {
        return nil, errors.New("rsbxd refused the read")
    }
    return reply, nil
}

func inspect() (probeResult, error) {
    var result probeResult
    var target struct {
        Endpoint    string `json:"endpoint"`
        TLSRef      string `json:"tls_ref"`
        StateRoot   string `json:"state_root"`
        TrustDomain string `json:"trust_domain"`
        Concurrency int    `json:"concurrency"`
    }
    if err := json.Unmarshal([]byte(os.Getenv("FOREMAN_ENVIRONMENT_TARGET")), &target); err != nil ||
        target.Endpoint != "unix://"+socketPath || target.TLSRef != "ref/qa-rsbxd" ||
        target.StateRoot != stateRoot || target.TrustDomain != "qa-k3d-foreman" || target.Concurrency != 1 {
        return result, errors.New("target is not the approved QA fixture")
    }
    conn, err := net.DialTimeout("unix", socketPath, 2*time.Second)
    if err != nil {
        return result, err
    }
    defer conn.Close()
    if err := conn.SetDeadline(time.Now().Add(2*time.Second)); err != nil {
        return result, err
    }
    raw, err := conn.(*net.UnixConn).SyscallConn()
    if err != nil {
        return result, err
    }
    var peer *syscall.Ucred
    err = raw.Control(func(fd uintptr) {
        peer, _ = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
    })
    if err != nil || peer == nil || peer.Uid != 1000 {
        return result, errors.New("unexpected rsbxd socket peer")
    }
    opened, err := response(conn, proto.FxReq{
        ID: 1, Op: proto.FxOpen, Path: stateRoot + "/facts.json",
        Flags: syscall.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_NONBLOCK,
    }, proto.KHandle)
    if err != nil || opened.Attr.Mode != proto.SIFREG|0444 || opened.Attr.UID != 0 ||
        opened.Attr.Size == 0 || opened.Attr.Size > 4096 {
        return result, errors.New("QA tree witness is missing or not read-only")
    }
    body, err := response(conn, proto.FxReq{
        ID: 2, Op: proto.FxPread, Handle: opened.Handle, Size: 4097,
    }, proto.KData)
    if err != nil || uint64(len(body.Data)) != opened.Attr.Size ||
        json.Unmarshal(body.Data, &result) != nil || strings.TrimSpace(result.TreeID) == "" ||
        strings.TrimSpace(result.Version) == "" || result.Capacity != 1 ||
        result.Capabilities == nil || len(result.Capabilities) != 0 {
        return result, errors.New("QA tree facts cannot be verified")
    }
    result.Identity = fmt.Sprintf("qa-unix-peer-uid:%d", peer.Uid)
    return result, nil
}

func main() {
    result, err := inspect()
    if err == nil {
        err = json.NewEncoder(os.Stdout).Encode(result)
    }
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Put the built `rsbxd-readonly` at `/opt/foreman-qa/rsbxd-readonly` on the test
node (`docker cp ./rsbxd-readonly "$QA_NODE:/opt/foreman-qa/rsbxd-readonly"`
is one way). The test-environment provider owns the file as root and makes it
`0555`; the Foreman process must not be able to modify it.

```sh
docker exec -u 0 "$QA_NODE" sh -ec \
  'chown root:root /opt/foreman-qa/rsbxd-readonly; chmod 0555 /opt/foreman-qa/rsbxd-readonly'
```

Run the helper once where the socket path is visible, with the same target
document Foreman will pass it:

```sh
docker exec -u 0 "$QA_NODE" env FOREMAN_ENVIRONMENT_TARGET='{"endpoint":"unix:///run/foreman-qa/rsbxd.sock","tls_ref":"ref/qa-rsbxd","state_root":"/srv/rsbx/qa-foreman","trust_domain":"qa-k3d-foreman","concurrency":1}' \
  /opt/foreman-qa/rsbxd-readonly
```

The answer names the tree, the peer identity, an empty capability set, one slot
and the actual rsbxd version:

```json
{"tree_id":"qa-…","identity":"qa-unix-peer-uid:1000","capabilities":[],"capacity":1,"version":"rsbxd …"}
```

A different tree, identity or capability set means the witness or the socket
belongs to another round; rebuild the facts from this round's image and tree
instead of editing the expected values.

## Patch the Foreman Deployment

The following is a strategic-merge patch for the real `Deployment foreman`, not
a replacement for the whole Deployment. Merge it while rendering the real
deployment for the first installation, or, on an already dedicated cluster,
save it as `qa-serving-patch.yaml` and apply it:

```sh
kubectl -n foreman patch deployment foreman --type=strategic \
  --patch-file qa-serving-patch.yaml
kubectl -n foreman rollout status deploy/foreman --timeout=15m
```

Before rebuilding a Pod, secure or rebuild the source, publication and
configuration data the Pod's `emptyDir` holds.

```yaml
spec:
  template:
    spec:
      containers:
      - name: foreman
        env:
        - {name: FOREMAN_ENVIRONMENT_PROBE, value: /opt/foreman-qa/rsbxd-readonly}
        - {name: FOREMAN_ENVIRONMENT_TRUST_DOMAINS, value: qa-k3d-foreman}
        - {name: FOREMAN_MAX_INFLIGHT_JOBS, value: "1"}
        volumeMounts:
        - {name: qa-helper, mountPath: /opt/foreman-qa/rsbxd-readonly, readOnly: true}
        - {name: qa-socket, mountPath: /run/foreman-qa/rsbxd.sock, readOnly: true}
      volumes:
      - name: qa-helper
        hostPath: {path: /opt/foreman-qa/rsbxd-readonly, type: File}
      - name: qa-socket
        hostPath: {path: /run/foreman-qa/rsbxd.sock, type: Socket}
```

## Publish the CLIs for the source

Step 4 of the serving checklist continues only after the Multica CLI and an
Agent CLI (sample `omp`) are published for the same catalog source and the
source's Workspace/backend/profile configuration exists. Publishing is an
admin-surface action against the running Pod: it must not roll or restart the
Deployment. The catalog source, the CLI release registry, the verified
artifact cache and the agent-config revision all live in the Pod's `emptyDir`,
so a rollout would delete them.

The clean round on an empty deployment is:

```sh
./deploy.sh                    # test cluster itself (testinfra/test-multica)
kubectl apply -f deploy/       # the real foreman manifests (deploy/README.md); on a fresh apply, wait for deploy/foreman to be Ready
./reset.sh                     # first run stops at gate ①; creates the PAT, profile and agent-config fixture, leaves the instance stopped
./wire.sh --no-agent-config    # wires the access point, runs gate ①②③④⑤, starts the Pod; no runtime is declared yet
./publish-cli.sh               # catalog source + both CLI lines + current readback; leaves the Pod untouched
./wire.sh                      # snapshots the published facts, registers agent-config, restarts the container in place, waits for provider=omp
./bind-agent.sh                # binds the test agent to that runtime
```

The second `./wire.sh` is required under the fixture's legacy wiring
(`MULTICA_WORKSPACE_ID`/`FOREMAN_DAEMON_ID`/`MULTICA_TOKEN`): a publish does
not redeclare a runtime by itself (see [Legacy wiring and restart](#legacy-wiring-and-restart)).
`publish-cli.sh` is idempotent and can be re-run on an already running Pod;
`./reset.sh` and `./wire.sh` keep their existing defaults, so a round that
already has the source and the agent-config can still use `./wire.sh` alone.

Before a dispatched task's Job can mount its agent-config file, create the
per-attempt projection Secret with `./project-agent-config.sh <task-id>
[attempt]` once the task is claimed and its Job exists ([Project the
agent-config Secret for a task attempt](#project-the-agent-config-secret-for-a-task-attempt)). The
revision and the Secret's content come from the same round model source; the
step is idempotent and does not roll or restart the Pod.

### Publication rules

- **Lines.** For the source resolved from `GET /admin/servers` by canonical
  `ACCESS_URL`, register `cli_id` `multica` (`kind=multica`) and `cli_id` `omp`
  (`kind=agent`, `adapter=omp`). `required_platforms` and every artifact
  `platform` must contain **only** `os` and `arch` (`linux/amd64` on the
  fixture's amd64 node). The API compares `Platform.Key()` on both sides, so a
  definition and candidate whose keys both carry `libc` match as `os/arch/libc`
  and are accepted at `/versions`; only when the required platforms and the
  candidate's artifact keys disagree does `/release` answer `422` with
  `no artifact for <key>`. The fixture still declares two-segment keys because
  libc classification is done by the verifier from the ELF interpreter, not
  declared in the platform.
- **Artifacts.** Each artifact is a bare ELF reachable over absolute `http(s)`.
  `file://`, host paths and cluster-only paths are rejected; the control plane
  fetches each URL itself (at most 512 MiB per artifact), checks its `sha256`,
  declared `size`, ELF machine and libc against the configured client libcs,
  and caches the bytes before the `current` pointer moves. A failed check
  leaves the previous `current` pointer unchanged.
- **Version strings.** The Agent CLI `version` must equal the token printed by
  the bound probe's `--version` output exactly: `omp/19.4.0` or `omp 19.4.0`
  publishes as `19.4.0`, and `omp models ls --help` must advertise `--json`
  and `--no-extensions`. The Multica CLI version is `multica version --output
  json`'s `.version`. Any other version string is rejected when the bound
  probe compares the actual binary with the candidate.
- **Sequence and readback.** `POST /admin/cli` defines the line (the fixture
  script tolerates `already registered` on a rerun), `POST
  /admin/cli/{id}/versions` stores the candidate (every call increments
  `check_generation`), and `POST /admin/cli/{id}/release` with
  `{"version":…,"expected_generation":<check_generation>,"expected_release_generation":<current_generation, 0 when none>}`
  returns `200` with `result=published`, `409` on a stale generation, or `422`
  with `reasons` when verification fails. Confirm with `GET /admin/cli` (or
  `GET /admin/cli/{id}`) that each line's `current_version` equals the
  published version and `current_generation >= 1`. Republishing the identical
  version and artifacts converges on the existing pointer and keeps
  `current_generation`; only a new version (or different artifacts, which the
  service rejects as immutable) moves it. Each release request waits
  up to `TEST_MULTICA_CLI_RELEASE_TIMEOUT` seconds (default 180) for `/release`
  to answer because that call synchronously downloads, verifies and caches
  the artifact; a lost channel is reported differently from a response
  timeout so the request is not blindly retried.

### Artifact sources and serving

The tested test-server backend image ships the `multica` CLI beside the
server, so `publish-cli.sh` extracts that binary from `deploy/backend` and
takes its version from the image itself. The sample Agent CLI is `omp`, and
`publish-cli.sh` never fetches upstream `latest` on its own: select it with
`TEST_MULTICA_OMP_BINARY` (a locally verified file) or with a version-pinned
`TEST_MULTICA_OMP_URL` plus `TEST_MULTICA_OMP_SHA256` from an independently
trusted source (optional `TEST_MULTICA_OMP_VERSION` must match the probe's
version token); a `latest` URL or a digest mismatch aborts before the binary
is executed on this host or published. Both binaries are served by a
read-only HTTP source inside the test cluster, which is the only fetchable
form for the control plane:

`publish-cli.sh` writes the binaries to `$(state_root)/cli-source` on the
schedulable node through a one-shot seed Pod, then applies a single-replica
Deployment and Service `test-multica-cli-source` (`nginx:1.27-alpine`, host
path mounted read-only, port `80`). Their URLs are
`http://test-multica-cli-source.multica-test.svc/multica-<version>` and
`http://test-multica-cli-source.multica-test.svc/omp-<version>`. The script
also creates the optional `foreman-catalog-credentials` Secret in `foreman`
when its key is missing (key = `credential_ref`, value = the test profile's
PAT), registers the catalog source at `ACCESS_URL` when absent, and asserts
after publication that the instance Pod's name, UID and container restart
counts did not change. If the Pod started before the optional Secret existed,
registration retries until kubelet syncs the file (`TEST_MULTICA_CATALOG_SYNC_RETRIES`,
default 90).

Manual equivalent on the running Pod (the operations token and port-forward
from [Register and verify the environment](#register-and-verify-the-environment)):

```sh
curl -sS -H "Authorization: Bearer $TOKEN" "$FOREMAN_OPS_URL/admin/cli" \
  | jq '.[] | {cli_id, current_version, current_generation}'
# POST /admin/cli with {cli_id:"omp", kind:"agent", adapter:"omp", server_id:<id>,
#   required_platforms:[{os:"linux",arch:"amd64"}]} — no libc key
# POST /admin/cli/omp/versions with
#   {version:"<omp --version token>", artifacts:[{platform:{os:"linux",arch:"amd64"},
#    url:"http://<http-source>/omp-<version>", sha256:"<sha256sum>", size:<bytes>}]}
# POST /admin/cli/omp/release with
#   {version:"<version>", expected_generation:<check_generation>, expected_release_generation:0}
```

### Legacy wiring and restart

The fixture wires the instance with the legacy triple
`MULTICA_WORKSPACE_ID`/`FOREMAN_DAEMON_ID`/`MULTICA_TOKEN`, so the client has
no catalog binding and `SourceID()` is empty. The publish hook is dispatched
by the catalog `server_id`, and discovery skips clients whose `SourceID()`
does not match that id: after a publish the Pod log records only
`runtime.redeclare_empty`, not a newly declared runtime. An already-serving
declaration is likewise never re-registered (`runtime.redeclare_skipped`);
the new pointer takes effect on the next start. This is a documented limit of
this wiring, not something the fixture works around in product code.

On this fixture the runtime and the adapter trust therefore appear when the
container starts with the published facts in place: `./wire.sh`'s
`apply_agent_config` snapshots the published state, restores it into the
rebuilt Pod, restarts the container in place (so the `emptyDir` survives) and
waits for the unique fresh online `provider=omp` runtime. Startup discovery
also needs a registered agent-config revision for the source/Workspace/adapter
(`PUT /admin/agent-configs/<server_id>/<workspace>/omp`); without it
`configuredProfiles` is empty, the Pod logs `runtime.configuration_unavailable`
and no runtime is declared, so `bind-agent.sh` cannot find `provider=omp`.
The revision's document is the round's model provider registration: the same
provider document `./reset.sh` installs (`providers.<provider>` with `baseUrl`,
`apiKey`, `api` and one model), or `{}` for the ollama source, which has no
registration file. Foreman records only its digest and size; it never stores
or creates Secret content.
After the verified bound probe succeeds, the log carries
`discovery.adapter name=omp status=trusted reason="verified published artifact <version>"`
and `GET /admin/discovery/adapters` lists `omp` with `trusted=true`.

### Memory for a large Agent CLI

The bound probe (`verifyBound`) keeps the artifact bytes in anonymous memory
and writes them to `$TMPDIR` for the executable probe — roughly **2× the
artifact size** at peak. The reference `deploy/30-foreman.yaml` container
requests 512 MiB, limits 1 GiB, and mounts `/tmp` as a disk-backed `emptyDir`
(no `medium: Memory`); its writes are normally reclaimable page cache. OOM is
a risk that depends on actual memory headroom, not an inevitable outcome for a
380 MB `omp` build: it happens when the node's container storage is
tmpfs-backed (emptyDir writes then count as cgroup shared memory and cannot be
reclaimed) or when the limit is too close to the artifact size plus the rest
of the server. Measure the node's memory headroom and storage backing before
publishing, prefer a 200–300 MiB build via `TEST_MULTICA_OMP_BINARY`, or raise
the limit as described in
[`deploy/README.md`](../deploy/README.md) capacity advice.

## Register and verify the environment

Register the target with the deployment-wide ops credential in the
management surface (or send the same JSON to `POST /admin/environments`).
`allowed_sources` names the stable `server_id` of the catalog source, exactly
as `GET /admin/servers` answers it — never the source's display name, profile
or URL. A Unix endpoint still needs a legal `tls_ref` shape; it uses no
network session certificate, and TLS verification is never turned off for a
network target.

```sh
TOKEN=$(kubectl -n foreman get secret foreman-secret -o jsonpath='{.data.FOREMAN_OPS_TOKEN}' | base64 -d)
kubectl -n foreman port-forward svc/foreman-ops 8081:8081 &
FOREMAN_OPS_URL=http://127.0.0.1:8081
curl -sS -H "Authorization: Bearer $TOKEN" "$FOREMAN_OPS_URL/admin/servers" | jq '.[].server_id'
```

```json
{
  "id": "qa-rsbxd",
  "endpoint": "unix:///run/foreman-qa/rsbxd.sock",
  "tls_ref": "ref/qa-rsbxd",
  "state_root": "/srv/rsbx/qa-foreman",
  "trust_domain": "qa-k3d-foreman",
  "allowed_sources": ["<server_id>"],
  "capabilities": [],
  "concurrency": 1,
  "expected_identity": "qa-unix-peer-uid:1000"
}
```

```sh
curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -X POST "$FOREMAN_OPS_URL/admin/environments" --data-binary @qa-environment.json
curl -sS -H "Authorization: Bearer $TOKEN" "$FOREMAN_OPS_URL/admin/environments/qa-rsbxd"
```

Read back `phase=active`, `verification.state=ok` and this round's
`QA_TREE_ID`; an HTTP `201` alone is not the observation. Removing the socket,
replacing the witness file, submitting a mismatched identity or changing the
domain to a legal but unapproved value must not let that registration or a
session borrow the old proof. If a daemon restart replaces the socket inode,
remount it in the Foreman Pod and verify again; the old socket is not the new
service.

## Publish the scoped rule and dispatch

Publish one rule set that names the same `server_id` and the actual Workspace
id and selects only `qa-rsbxd`. The management routes are `GET /admin/rules`
for the current revision, `PUT /admin/rules/draft` and
`POST /admin/rules/publish`; a stale `base_revision` is refused. Preview the
draft before publishing:

```sh
curl -sS -H "Authorization: Bearer $TOKEN" "$FOREMAN_OPS_URL/admin/rules"
curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -X PUT "$FOREMAN_OPS_URL/admin/rules/draft" --data-binary @qa-rules.json
curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -X POST "$FOREMAN_OPS_URL/admin/rules/preview" \
  -d '{"server_id":"<server_id>","workspace_id":"<workspace_id>","agent_id":"<agent_id>","issue_id":"<issue_id>"}'
curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -X POST "$FOREMAN_OPS_URL/admin/rules/publish" -d '{"base_revision":<revision>}'
```

`qa-rules.json` is the draft for this fixture:

```json
{
  "base_revision": 0,
  "rules": [
    {
      "id": "qa-rsbxd",
      "server_id": "<server_id>",
      "workspace_id": "<workspace_id>",
      "environment_id": "qa-rsbxd",
      "trust_domain": "qa-k3d-foreman",
      "enabled": true
    }
  ]
}
```

Submit an authorized task from the original Multica Issue, following SCN-7's
serving checklist. The rule preview must select the same environment and the
Issue must show that it can be accepted; a `201` from a create route does not
prove dispatch.

## Project the agent-config Secret for a task attempt

Foreman validates an agent-config revision, freezes it to the attempt when the
claim runs and computes the per-attempt mount description, but it never creates
the Secret (`deploy/README.md` §Agent configuration surface). The fixture's
projection step creates that Secret from the attempt's bound projection:

```sh
./project-agent-config.sh <task-id> [attempt]   # attempt defaults to 1
```

The input is the task id once the control plane has created the task, and the
attempt number when a new claim retries it (the first claim is `1`; the Job's
`foreman.tsic.top/attempt` annotation carries the number). The script requires
exactly one Job for that task and attempt in the Job namespace, then checks
the Job's frozen projection facts before it reads the side-effecting
projection route:

- The Job's `cred` Secret must exist and its `attempt.json` must freeze the
  same task/attempt/workspace and the same resolved `config.secret_ref`,
  `config.secret_name`, `config.file_name`, `config.mount_path`, `config.revision`
  and `config.sha256`.
- The Job's `agent-config` volume must reference that `config.secret_name`,
  select `config.file_name` as both item key and path, and set
  `FOREMAN_JOB_AGENT_CONFIG` to `config.mount_path`.
- The instance state (`FOREMAN_AGENT_CONFIG_STATE_FILE`, default
  `/var/lib/foreman/agent-configs.json`) must already contain an attempt
  binding for the attempt id. This check happens before the projection GET,
  because that GET would bind an unbound attempt to the scope's current
  revision.

If the Job is absent, has no valid projection volume/credential config, or
the attempt has no persisted binding, the script refuses without calling the
projection route or writing a Secret. The script derives and creates:

- **Attempt id:** `<task-id>-<attempt>`, matching
  `registry.AttemptID(taskID, attempt)`.
- **Secret name:** `fm-<slug>-agent-config`, matching
  `agentconfig.SecretNameForAttempt(attemptID)`. When the attempt id is at
  most 40 characters the slug is the attempt id as-is; otherwise it is the
  first 32 characters, `-`, and the first 4 bytes of `sha256(attemptID)` in
  hex.
- **Namespace:** the Job namespace, `multica-agents` by default (the
  instance's `FOREMAN_JOB_NAMESPACE`, overridable with
  `TEST_MULTICA_JOB_NAMESPACE`).
- **Key:** the bound revision's `file_name` from `GET
  /admin/agent-configs/<server_id>/<workspace>/omp/projection?profile=<profile>&attempt_id=<attemptID>`,
  normally `config.json`. The Job volume selects that exact key, so it must not
  be hard-coded when a deployment registers another name.
- **Content:** the same model registration document that round registered —
  the endpoint triple when supplied, else the selected local source
  (`providers.<provider>` with `baseUrl`, `apiKey`, `api`, one model; `{}` for
  ollama, whose built-in provider has no registration file). Foreman retains
  only the revision digest, so the script rebuilds the document from the same
  model-source environment in the admin surface's canonical bytes (including
  HTML and U+2028/U+2029 escaping) and refuses to create the Secret when its
  sha256 differs from the bound revision digest.

After the persisted binding proves the attempt is bound, the projection route
returns that attempt's revision even if the scope has since registered a newer
one. The script then requires the projection's `secret_ref`, `secret_name`,
`file_name`, `revision`, `sha256` and `mount_path` to agree with the Job's
frozen config; a disagreement refuses before any create/apply because the Job
would mount the other revision. If the local model source differs from that
bound revision, the digest check fails and no Secret is written. The script
renders the Secret with
`kubectl create secret generic --dry-run=client -o yaml` and applies that
manifest with `kubectl apply`, so re-running the same task and attempt converges
on the same object without restarting the Foreman Deployment.

### Dependency and timing

- **Registered revision first.** `./wire.sh` must have registered the
  agent-config revision for this source, Workspace and `omp` backend
  (`apply_agent_config`); a missing registration is an error. The script also
  needs the same model-source environment and deployed backend as that round,
  or the digest check fails.
- **Task id and claim binding before projection.** The task id exists only
  after the task is dispatched from its authorized source (see [Publish the
  scoped rule and dispatch](#publish-the-scoped-rule-and-dispatch)); the claim
  then creates the attempt's Job and freezes its revision before this step
  runs. Read the task id from the control plane, wait for the Job to exist,
  then run the script. Kubelet retries mounting the missing Secret, so a Job
  that starts first stays in `Init:0/1` with `secret "..." not found` only
  until this step creates the object.
- **Mount shape.** The Job mounts the Secret's `file_name` key read-only at
  `/run/foreman/agent-config/<file_name>`; for `omp` the same key is also a
  SubPath at `$HOME/.omp/agent/models.yml`. The Secret must therefore live in
  the Job's namespace and carry exactly that key.
- **Repeat and retry.** Repeating the same task and attempt is idempotent and
  requires no Foreman Deployment restart. A duplicate claim increments the
  attempt number and needs a new Secret for that new attempt id; keep the same
  registered revision or re-run `./wire.sh` before projecting the new attempt,
  and wait for the new attempt's Job before running the script.

## Required observations

Reproduced from the design page; that page is authoritative.

- Read this round's `workspace.serving` event from the deployment under test:
  the target Workspace ID appears in `workspaces[].id` and not in
  `unregistered[].id`. Then read the corresponding online runtime back from
  upstream.
- Verify the actual target's `phase=active`, `verification.state=ok`,
  `policy_allowed=true` and available capacity. A read-only probe must obtain
  the target rsbxd's identity, tree generation, capabilities, capacity and
  version facts, and must check, per V2-AC26, that the witness and the remote
  data are unchanged before and after the test. Socket reachability, file
  existence, node labels or a fixed success output do not prove a valid
  target.
- Submit an authorized real task from the same deployment, source and
  Workspace, and associate the attempt ID, the Job UID, the target environment
  and the original source. Collect preparation, session ready, official daemon
  registration, the remote business result and the original source's terminal
  state.
- Keep this run's tested version and image digest, the upstream read-back, the
  environment observations, the rule/readiness results and the task chain
  evidence. A missing original artifact is recorded as unverified; do not
  infer a pass or a product failure from it.

## Pass conditions

Reproduced from the design page; that page is authoritative.

- The deployment pre-check passes only when the target Workspace's serving
  declaration and the upstream online runtime both match, and the target
  environment's identity, tree generation, capabilities, capacity and
  residency authorization are all actually observed.
- Real dispatch passes only when the same authorized attempt completes
  preparation, session ready, official daemon registration, the expected
  remote execution and a return to the original source's terminal state, in
  that order. A health response, a serving event, a Ready Pod or a newly
  created Job alone does not pass.
- After the target tree, identity or authorization domain changes, old
  observations cannot prove the new target; observe the new target again. All
  evidence is limited to this isolated deployment and run and does not extend
  to another version, environment or production authorization.

## Tear down

At the end of the round, have the test-environment owner confirm that the
target is drained, keep the redacted originals, and then destroy this round's
dedicated environment. Do not run this fixture on a shared environment, and do
not copy its domain, identity, mounts or fixture credentials into production.
