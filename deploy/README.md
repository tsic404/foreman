# Deploying Foreman (v2)

`deploy/` is the whole deployment surface. Everything is plain YAML —
`kubectl apply -f deploy/` installs it in one pass.

| File | Objects |
|---|---|
| `00-namespaces.yaml` | `Namespace foreman` (restricted PSA) |
| `10-secrets.yaml` | `Secret foreman-secret` (server + ops credential), `Secret foreman-daemons` (the daemon credential set), `Secret registry-tsic` (GHCR pull secret) |
| `20-rbac.yaml` | `ServiceAccount foreman` — no Role: v2 never calls the Kubernetes API, and the token is not mounted |
| `30-foreman.yaml` | `Deployment foreman` + `Service foreman` (daemon face `:8080`) + `Service foreman-ops` (`:8081`) |

v2 creates no Kubernetes objects of its own: there is no per-task Job, no
per-task Secret, no node-local cache DaemonSet, and no agent namespace. The
`foreman` namespace and Foreman's own Deployment are the whole installation.

Foreman is a transparent reverse proxy in front of the multica server. Point
the resident daemons' `server_url` at the daemon face: everything they ask is
forwarded verbatim under Foreman's upstream credential and daemon identity,
except the claim (answered locally by the dispatcher) and the workspace list
(answered with every workspace the daemon credential may serve).

```bash
kubectl apply -f deploy/
kubectl -n foreman rollout status deploy/foreman
```

## Two listeners

| Listener | Address | Content |
|---|---|---|
| daemon face | `:8080` (Service `foreman`) | `/api/*` for the resident daemons, plus `/foreman/healthz` |
| ops surface | `:8081` (Service `foreman-ops`) | `/metrics`, `/foreman/tasks*`, `/foreman/register-source`, `/foreman/version` |

The daemon face publishes only `:8080`. Every ops request must present a bearer
credential:

```bash
TOKEN=$(kubectl -n foreman get secret foreman-secret -o jsonpath='{.data.FOREMAN_OPS_TOKEN}' | base64 -d)
kubectl -n foreman port-forward svc/foreman-ops 8081:8081 &
curl -s -H "Authorization: Bearer $TOKEN" localhost:8081/foreman/tasks
curl -s -H "Authorization: Bearer $TOKEN" localhost:8081/metrics | grep -cE '^foreman_'
```

Without a credential every route answers `401`.

## Secrets

`10-secrets.yaml` ships placeholders only; replace them before applying.

| Key | Meaning |
|---|---|
| `MULTICA_TOKEN` | the server credential (`mdt_`/`mul_`). Workspace-scoped form is bound to `MULTICA_WORKSPACE_ID`; the discovery form lists every workspace the credential sees. |
| `FOREMAN_OPS_TOKEN` | the ops-surface bearer credential. `REPLACE_ME` is refused at startup. |
| `FOREMAN_DAEMON_TOKENS` | the daemon credential set, `"<daemon-id>=<token>[, …]"`. |
| `FOREMAN_DAEMON_TOKEN_WORKSPACES` | each daemon identity's workspace set, `"<daemon-id>=<workspace-id>[|<workspace-id>...][, …]"`. `*` means every served workspace. The discovery form widens an unbound token to the served set; the strict form refuses it. |

Generate a token with `head -c 32 /dev/urandom | xxd -p -c 64`.

## Daemon credentials

The resident daemons are configured, not discovered. Each presents its token as
a bearer credential on every control-plane call (register, heartbeat, claim,
report). The credential set is loaded once at startup:

- a token shared by two daemon identities refuses startup;
- the strict form refuses a daemon identity with no workspace binding; the
  discovery form widens it to every served workspace, matching the official
  daemon's register-all behaviour;
- an empty set refuses startup — Foreman cannot serve a daemon it cannot
  authenticate.

Tokens are compared by SHA-256 digest in constant time and are never logged.

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `MULTICA_SERVER_URL` | — | the multica server base URL |
| `MULTICA_WORKSPACE_ID` | — | the served workspace (workspace-scoped form) |
| `FOREMAN_DAEMON_ID` | `foreman` | the daemon identity Foreman registers under |
| `FOREMAN_CLAIM_INTERVAL` | `5s` | claim cadence |
| `FOREMAN_CLAIM_INTERVAL_IDLE` | `30s` | claim cadence when no daemon is idle |
| `FOREMAN_DAEMON_WS` | `false` | proxy the daemon websocket (`GET /api/daemon/ws`). Off by default: the HTTP path carries every scheduling decision. When on, the bridge relays frames under each workspace's upstream identity and strips `claim-poll-hints-v1`/`rpc-v1` from the handshake, so claims stay on HTTP; `daemon:register` and `daemon:rpc_*` frames are held back until identity rewriting and RPC interception are wired |
| `FOREMAN_RECONCILE_INTERVAL` | `30s` | convergence round cadence. `0` is refused: it would disable both the assign bound and the offline sweep |
| `FOREMAN_HEARTBEAT_TIMEOUT` | `60s` | how long a daemon may stay silent before the sweep marks it offline. `0` disables the sweep |
| `FOREMAN_ASSIGN_TIMEOUT` | `60s` | assigned → start bound: a task handed to a daemon that never starts returns to the queue. `0` disables the bound |
| `FOREMAN_LOG_LEVEL` | `info` | `debug`/`info`/`warn`/`error` |
| `FOREMAN_OPS_TOKEN` | — | the ops-surface credential |
| `FOREMAN_OPS_WORKSPACE_TOKENS` | — | per-workspace ops credentials, `"<workspace-id>=<token>[, …]"`. The order matters and the failure mode is misleading: a reversed pair loads fine (the workspace id becomes a token nobody presents), so every request with the intended token answers 401 rather than a configuration error. If a bound credential unexpectedly 401s, check the pair order first |
| `FOREMAN_WORKSPACES` | — | JSON identity list: names every served workspace's daemon identity explicitly (workspace-scoped form, alternative to `MULTICA_WORKSPACE_ID`) |
| `FOREMAN_WORKSPACES_FILE` | — | path to the same JSON list |
| `FOREMAN_WORKSPACES_MANIFEST` | — | JSON list of workspace ids the user-scoped credential may serve; workspaces outside it are excluded. Refuses startup when a listed workspace is not visible |
| `FOREMAN_WORKSPACES_MANIFEST_FILE` | — | path to the same manifest |
| `FOREMAN_WORKSPACE_ALIASES` | — | comma-separated workspace ids the user-scoped credential must serve although discovery did not report them. The upstream can list one id while the chat/issue data lives under another for the same workspace; serving that id keeps its queue claimable. A configured id with no daemon row is inert (no capacity, no claims) |

## Migrating an existing v1 Deployment

`kubectl apply` merges into the live object; it does not replace the container's
env list. A Deployment upgraded in place therefore **keeps every v1 variable**
it does not explicitly remove, and v2 rejects some of them — a v1
`FOREMAN_ASSIGN_TIMEOUT=86400` (bare seconds) crashes v2 at startup with
`time: missing unit in duration "86400"`, because v2 parses a Go duration.

Replace rather than apply when cutting over, so the env list is exactly what
the file says:

```bash
kubectl replace -f deploy/30-foreman.yaml
```

The v1 keys v2 no longer understands, which must not survive the cutover:

`FOREMAN_JOB_TOKEN_KEY`, `FOREMAN_JOB_TOKEN_TTL`, `FOREMAN_JOB_NAMESPACE`,
`FOREMAN_JOB_IMAGE`, `FOREMAN_MAX_INFLIGHT_JOBS`, `FOREMAN_CLAIM_BATCH_MAX`,
`FOREMAN_JOB_DRAIN_TIMEOUT`, `FOREMAN_JOB_TTL_SECONDS`, `FOREMAN_STATE_ROOT`,
`FOREMAN_REPO_CACHE_MODE`, `FOREMAN_PREFER_NODE_REUSE`,
`FOREMAN_MAX_JOBS_PER_NODE`, `FOREMAN_CACHE_MAX_BYTES`, `FOREMAN_CACHE_TTL`,
`FOREMAN_TASK_DIR_TTL`, `FOREMAN_GC_INTERVAL`, `FOREMAN_GC_QUIESCE`,
`FOREMAN_METRICS_ENABLED`, `FOREMAN_WS_ENABLED`, `FOREMAN_JOB_BOOT_TIMEOUT`,
`FOREMAN_TASK_MAX_DURATION`, `FOREMAN_LEASE_REFRESH_INTERVAL`.

Two further cutover traps:

- The `selector` is immutable. A live v1 Deployment selected on
  `app.kubernetes.io/name` alone cannot accept a manifest that also selects
  `app.kubernetes.io/component`.
- `strategy: Recreate` is required. v1's Job-per-task model and v2's resident
  daemons cannot share a rollout, so the switch costs a short outage.

## Daemons outside the cluster

The resident daemons usually run on other machines, so a ClusterIP is not
reachable from where they live. `30-foreman.yaml` therefore also publishes the
daemon face as `Service foreman-daemon` (NodePort `30080`) and, when an ingress
controller is present, as `foreman.tsic.top`. The daemons' `server_url` is
whichever of those they can reach; the ops face is never published.

## Changing the served workspace set

A daemon reads the workspace list once at startup and again only when a
runtime heartbeat answers 404 `runtime not found`. Adding, removing or
renaming a served workspace therefore does not reach the daemons on its own:
after a rollout that changes the set, restart each daemon so it registers the
new set. Until then a queue filed under a new id has no daemon row to claim
it, and the tasks sit undispatched.

The same applies to `FOREMAN_WORKSPACE_ALIASES`: the alias is served
immediately, but the daemons register under it only after their next sync. A
queue filed under the alias id stays pending until they do.

## Post-install checks

```bash
kubectl -n foreman get pods
kubectl -n foreman logs deploy/foreman | grep -E 'foreman.started|daemon.registered'
curl -s localhost:8080/foreman/healthz   # via port-forward: status ok
```

A daemon's first registration logs `daemon.registered` with its credential
identity (`daemon_id`), the name it calls itself (`declared_id`), its
`workspace_id` and the runtime ids the server assigned. Those runtime ids are
what the claim loop names upstream; a daemon that has not registered yet is not
counted as capacity.
