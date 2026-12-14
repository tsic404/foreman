# Foreman

Kubernetes-native elastic scheduler for Multica tasks.

Foreman sits between Multica Server and Kubernetes: it claims tasks from the server, turns them into K8s Jobs, and reports results back. To the server it looks like a single high-concurrency daemon; under the hood every task runs in its own ephemeral pod on the cluster.

## How it works

```
Multica Server  ◄── fake client ──  Foreman  ── fake server ──►  Job pod (official daemon + agent)
                                     │
                                     └── k8s API: create / watch / delete Jobs
```

- **Fake client** — registers itself with Multica Server as a daemon runtime, claims tasks, forwards status/usage/completion.
- **Fake server** — accepts connections from the official `multica` daemon running inside each Job pod, dispatches the claimed task, receives progress reports.
- **Job orchestration** — one Job per task; node-local caches (repo mirror, session files) are reused via hostPath + soft node affinity, with graceful fallback to a cold start on any other node.

## Requirements

| What | Requirement |
|---|---|
| Multica Server | Reachable from the cluster. Every protocol fact this build relies on is anchored to `multica-ai/multica@35b54a37` (`v0.13.0`) in [`docs/upstream-anchors.md`](docs/upstream-anchors.md). |
| Credential | One of two forms. The shipped manifest uses the **single-workspace** form (`MULTICA_WORKSPACE_ID` + `MULTICA_TOKEN`): the credential must see exactly that workspace, or startup refuses with `the server token's workspace set is not exactly …`. The **discovery** form drops the workspace id and serves every workspace the credential sees. `deploy/10-secrets.yaml` ships `mdt_REPLACE_ME` and `REPLACE_ME` placeholders to replace first. Job policies that resolve project names need the `mul_` form. |
| Kubernetes | A cluster whose API serves `batch/v1` Jobs, `apps/v1` workloads and `rbac.authorization.k8s.io/v1`. The steps below were checked on k3s `v1.35.5`; the module pins `k8s.io/client-go v0.37.1`. |
| Job carrier | The externally published `ghcr.io/tsic404/rsbx` image, pinned by digest in `deploy/30-foreman.yaml`. The node pulls it when a task starts — it is not on the control plane's start-up path, and the Deployment becomes ready without it. The carrier is not built in this repository. |
| Shared state | A Redis-compatible store for Job Tokens and delivery records. The shipped manifest starts a single-pod `foreman-redis` baseline; a real deployment swaps in its own persistent store. |
| Toolchain (build only) | Go 1.27 (`go.mod`); `make build-foreman-image` additionally needs docker or podman. |

Foreman binds both listeners before it resolves its control-plane declaration
in process (`cmd/foreman/main.go`), and never creates a Job for discovery.
These exits crash-loop the pod and name the class in the log:

- a listener that cannot bind;
- the ops credential still at its shipped placeholder (`carries the shipped
  placeholder, not a credential`);
- a Job template it cannot parse (`job template: …`);
- a credential the server rejects (401/403), a visible workspace set that is
  not exactly the configured workspace, or a discovery answer entry without a
  display name (`foreman.startup_aborted`);
- discovery that fails for every configured source (`foreman.startup_aborted`).

Three states do not exit. An unreplaced `FOREMAN_STATE_PASSWORD` warns
(`state.unauthenticated`); a network error or 5xx during the credential
self-check only warns (`workspace.credential_check_failed`) and the loops
retry; and discovery that returns no verified declaration without an error
leaves the process up with the management surface available, logging
`workspace.serving workspaces:[]`.

## Quick start

The shortest path is installing the shipped manifests into an existing cluster.
It needs the external pieces above. Rollout success only means the process
answers `/foreman/healthz`; it does not prove a workspace is served — read the
`workspace.serving` line before expecting tasks to dispatch.

1. Start from a checkout and fill in the deployment values:

   ```bash
   git clone https://github.com/tsic404/foreman.git
   cd foreman
   ```

   - `deploy/10-secrets.yaml` ships placeholders. Replace `MULTICA_TOKEN`,
     `FOREMAN_JOB_TOKEN_KEY` (`head -c 32 /dev/urandom | xxd -p -c 64`),
     `FOREMAN_OPS_TOKEN` (same generator) and `FOREMAN_STATE_PASSWORD`.
   - Replace both `registry-tsic` pull secrets with a real
     `.dockerconfigjson` for `ghcr.io` (or drop the Secret and the
     `imagePullSecrets` entry when the image is pullable anonymously). The
     `auth` field must be valid base64; a placeholder there stops the pod
     before it starts.
   - `deploy/30-foreman.yaml` ships the single-workspace form and carries
     `MULTICA_SERVER_URL`, `MULTICA_WORKSPACE_ID`, `FOREMAN_DAEMON_ID` and
     `FOREMAN_JOB_IMAGE` (the carrier digest the node pulls when a task
     starts).

     **Discovery form instead.** Use a `mul_` credential that sees several
     workspaces: delete the `MULTICA_WORKSPACE_ID` entry — the credential
     scope then selects the workspace set — keep `FOREMAN_DAEMON_ID` as the
     base identity, and optionally narrow the set with
     `FOREMAN_WORKSPACES_MANIFEST` / `FOREMAN_WORKSPACES_MANIFEST_FILE` (a JSON
     array of workspace ids). A credential that sees a workspace outside the
     manifest is not served; a manifest entry the credential cannot see
     refuses startup.

2. Apply and wait for the rollout:

   ```bash
   kubectl apply -f deploy/
   kubectl -n foreman rollout status deploy/foreman --timeout=15m
   ```

   `kubectl rollout status` waits for the Deployment's only readiness input: an
   HTTP 200 from `/foreman/healthz` (`deploy/30-foreman.yaml`). Listeners are
   bound before the declaration is resolved, so a ready rollout does not mean a
   declaration was found. No Job is created at startup, so the first rollout
   does not pull the carrier or wait for a Job-side download.

3. Read the liveness answer on the Job-facing port. Give this run its own log
   file, record the forward's PID, and wait for that exact process to listen on
   `127.0.0.1`. If the listener never appears the block stops without
   querying — a 200 from whatever already holds the port is not this
   deployment.

   ```bash
   log=$(mktemp)
   kubectl -n foreman port-forward svc/foreman 8080:8080 >"$log" 2>&1 &
   pf_pid=$!
   ready=0
   for i in $(seq 1 50); do
     kill -0 "$pf_pid" 2>/dev/null || break
     grep -q 'Forwarding from 127.0.0.1:8080' "$log" && { ready=1; break; }
     sleep 0.2
   done
   if [ "$ready" -ne 1 ]; then
     cat "$log"
     echo "port-forward did not listen on 127.0.0.1:8080; not querying" >&2
     status=1
   else
     curl -fSs -w '\nHTTP %{http_code}\n' http://127.0.0.1:8080/foreman/healthz
     # {"status":"ok","uptime_s":<seconds>}
     # HTTP 200
     status=$?
   fi
   kill "$pf_pid" 2>/dev/null || true
   rm -f "$log"
   # The block exits with the health check's status: nonzero means it failed.
   test "$status" -eq 0
   ```

   The log is private to this run (`mktemp`), so a second quick start running
   at the same time cannot read another forward's listener line as its own.
   The block only ever signals `$pf_pid`, the process it started, so it cannot
   stop another forward. `kill -0` notices a forward that already exited (the
   port is taken, or the API is unreachable); in that case the log is printed
   and no HTTP request is made. `-f` fails on a 5xx instead of printing the
   body, `-S` still shows connection errors, and `-w` prints the code. The
   block keeps curl's status, stops the forward and removes its log, then
   re-raises that status, so a 5xx, a connection error, or a forward that never
   listened leaves the step with a nonzero exit status.

   A `200` with `"status":"ok"` is the process being up; it does not by itself
   prove that a workspace is served. The startup log's `workspace.serving` line
   names the served workspaces — an empty list means task dispatch waits until
   a runtime is declared. Task execution is the next step: submit a task
   through the Multica server for the workspace you configured and watch it
   become a Job in the `multica-agents` namespace
   (`kubectl -n multica-agents get jobs`).

If the rollout never completes, the pod log names the class: a listener bind
error, a placeholder credential (`carries the shipped placeholder, not a
credential`), a rejected credential or a workspace-set mismatch
(`foreman.startup_aborted`; `the server token's workspace set is not exactly
…`), an unparsable Job template (`job template: …`), or discovery failing for
every configured source. A network error or 5xx is not in this list — it logs
`workspace.credential_check_failed` and the loops retry.

## Build from source

```bash
make build-foreman        # bin/foreman      — the scheduler process
make build-gc             # bin/foreman-gc   — node-local cache collector
make build-job-adapters   # bin/<adapter>    — the five reference Job adapters
make build-foreman-image  # Foreman image: server + Job supervisor + gc + adapters
make check                # gofmt + vet + tests + build
```

The image is built from `images/foreman.Containerfile`; release policy, tag
semantics and the CI checks are in [`docs/release.md`](docs/release.md).

## Documentation

| Topic | Where |
|---|---|
| Deploy, secrets, images, ops surface, management API | [`deploy/README.md`](deploy/README.md) |
| Upstream protocol anchors this build relies on | [`docs/upstream-anchors.md`](docs/upstream-anchors.md) |
| Release policy: image tags, manifest list, PR checks | [`docs/release.md`](docs/release.md) |
| How a Job is built and bootstrapped | [`docs/job-carrier.md`](docs/job-carrier.md) |
| The acceptance test environment | [`docs/test-environment.md`](docs/test-environment.md) |
| The single-node k3d + rsbxd serving fixture (SCN-7) | [`docs/serving-fixture.md`](docs/serving-fixture.md) |
| Implementation status against the design, source/test mapping and gaps | [`docs/implementation-status.md`](docs/implementation-status.md) |
| Unit tests, the acceptance matrix census and PR checks | `make test`, `make acceptance-census`; [`.github/workflows/pr-check.yml`](.github/workflows/pr-check.yml) |

## Status

Early development. The protocol facts are re-verified against the Multica
release each acceptance round deploys (currently `v0.13.0`, see
`docs/upstream-anchors.md`).

## Support and security

Report bugs and ask questions at
[github.com/tsic404/foreman/issues](https://github.com/tsic404/foreman/issues).
This repository has no `SECURITY.md` and no separate private reporting channel
yet, so a sensitive report cannot be routed privately today.

## License

MIT, as stated for this project. No `LICENSE` file is checked in yet, so the
license text itself is not part of the repository.
