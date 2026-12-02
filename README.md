# Foreman

Multica daemon gateway for **v2**. It sits between resident multica daemons
and the multica server as a transparent reverse proxy, and owns exactly one
piece of protocol: task distribution.

```
                       claim / lease (Foreman's credential)
        multica server ◄───────────────────────────────┐
              ▲                                        │
              │ all other daemon API calls             │  Foreman
              │ (verbatim, identity rewritten)         │
        ┌─────┴─────┐                                  │
        │  gateway  │◄── register, heartbeat, reports ──┤
        └───────────┘                                  │
              ▲                                        │
              │                                        │
        resident daemons (×N) ───── claim answered ────┘
```

- **Passthrough.** Every `/api/*` daemon request except the claim, the
  aggregate deregister, and a model-list report that belongs to an active
  fan-out round is forwarded to the multica server with the method, path,
  query, body and headers unchanged, except for the identities that must not
  leak upstream (see [Identity rewriting](#identity-rewriting)). Responses
  stream back verbatim, except the register/heartbeat answers Foreman observes
  and the heartbeat answer it extends with a pending model list or a replayed
  CLI update. Foreman does not inspect or re-encode task reports.
- **Dispatch.** Foreman is the daemon that claims tasks upstream. It keeps a
  per-workspace queue, and when a resident daemon asks for work it hands over
  one task chosen by **(issue, agent) affinity**: tasks of the same issue and
  the same agent go to the same daemon while that daemon is alive and able to
  run them.
- **Registration is passthrough too.** A daemon's register request reaches the
  server under Foreman's daemon identity; Foreman pins `device_name` and the
  runtime display-name suffix to Foreman and observes the response to learn
  which runtime ids the server assigned. That observation is what makes the
  claim name the right runtimes.

There is no Kubernetes API, no Job, no per-task credential, and no
server-side reimplementation of register, heartbeat, leases, skill bundles, or
workspace state. The shared-runtime exceptions are the local deregister
decrement, the model-list round and the local-skill inventory round described
below.

## Task distribution

One claim loop runs per served workspace (each has its own upstream credential
and daemon identity). A round:

1. computes the capacity: online, non-busy daemons of the workspace minus the
   queued tasks an idle daemon can take right now (a task waiting for its own
   busy pinned daemon does not block unrelated claims);
2. names the union of those daemons' runtime ids in
   `POST /api/daemon/tasks/claim`;
3. queues each returned task in the dispatcher.

A daemon's claim (`POST /api/daemon/tasks/claim`) is answered locally, never
forwarded. The dispatcher hands over at most one task per claim:

- the task's runtime must be one of the runtime ids the daemon named;
- a daemon that already holds a task receives nothing;
- an **(issue, agent)** pair already pinned to a live, runtime-compatible
  daemon waits for that daemon, even while it is busy — the point of the pin
  is the daemon-local files and session state;
- if the pinned daemon is offline or does not serve the task's runtime, the
  task is handed to another eligible daemon and the pin moves with it;
- a task with no issue id or no agent id has no affinity key and is handed to
  the first eligible daemon.

A Foreman restart loses the queue and affinities (the registry is in memory).
The daemons keep running: their next heartbeats and claims rebuild the runtime
set, their reports continue to pass through, and the server's own lease expiry
converges tasks that were lost with the process.

### Convergence

| Situation | What Foreman does |
|---|---|
| A claimed task waits for a daemon | renews its prepare-lease each reconcile round (`FOREMAN_RECONCILE_INTERVAL`); a 404 drops the local row |
| A task is assigned but never started | releases it back to the queue after `FOREMAN_ASSIGN_TIMEOUT` |
| A daemon stops heartbeating | marks it offline after `FOREMAN_HEARTBEAT_TIMEOUT`; its unstarted task returns to the queue, a running task is dropped locally (the run died with the daemon) and remembered as settled |
| A daemon deregisters | removes it from the aggregated runtime locally; the upstream deregister is forwarded only when no online backer remains |
| A terminal report is observed (2xx) | releases the daemon slot and settles the id; the upstream owns the verdict |
| A terminal report is rejected | releases the daemon slot without settling, so the daemon's retry or a server re-dispatch can still run it |
| A start is refused (409 stale claim / 404 vanished) | releases the slot without settling; the daemon abandoned the run |
| A task is parked on a local-directory lock | exempt from the assign timeout until it starts, settles, or its daemon disappears |

Foreman does not invent reports. A task whose daemon disappears is settled by
the server's lease expiry; the local settled index only prevents a re-claim of
the same id from executing twice. A terminal report the upstream rejects
releases the daemon slot without settling the id, so the daemon's retry or a
server re-dispatch can still run it.

The claim advertises the union of the online daemons' HTTP
`X-Client-Capabilities` (falling back to the pinned daemon set when none has
been observed), so a newer daemon is not under-served by a fixed list.

## Identity rewriting

The daemon face carries two credential classes:

1. **Foreman daemon tokens** (`FOREMAN_DAEMON_TOKENS`) are the daemon's own
   control-plane credential. They map to a workspace set and a local daemon
   identity, and their requests are the rewritten ones.
2. **Everything else** — the task-scoped `mat_` token the daemon injects into
   the agent, the short-lived remote-MCP daemon token the local MCP broker
   uses, or a user PAT — is forwarded **verbatim**. The upstream is the only
   authority for those tokens; the request body and headers are not rewritten.

That second class is load-bearing: the daemon injects
`MULTICA_SERVER_URL=<Foreman>` and `MULTICA_TOKEN=<mat_>` into the agent
process, and the local MCP broker calls the same base URL with the
remote-MCP token. Without opaque forwarding the agent cannot call its own API.

| Where | Rule |
|---|---|
| Foreman daemon `Authorization` | replaced with the request workspace's upstream credential |
| any other `Authorization` | forwarded verbatim |
| Foreman daemon `X-Daemon-Id` | rewritten to the request workspace's Foreman daemon identity when present; absent stays absent |
| opaque `X-Daemon-Id` | forwarded verbatim |
| Foreman daemon JSON body `daemon_id` | rewritten to the request workspace's Foreman daemon identity when present |
| JSON body `legacy_daemon_ids[]` | left verbatim (an entry equal to Foreman's id is dropped): the server uses these host-derived ids to merge the daemon's own old runtime rows, and rewriting them would merge every daemon's rows |
| opaque request body | byte-for-byte |
| everything else | byte-for-byte |

JSON bodies larger than 1 MiB are streamed untouched: the identity-bearing
control bodies are small, and a large body is a payload report or an oversized
model catalog, not an identity-bearing control body. The rewrite is applied to
the request only; register and heartbeat answers are buffered for observation
(the heartbeat one also carries the model-list fan-out), and every other
response is returned verbatim.

The local exceptions to passthrough are deliberate:

- `POST /api/daemon/tasks/claim`, its `/api/daemon/claim` alias, and the
  legacy per-runtime `POST /api/daemon/runtimes/{id}/tasks/claim` — answered
  by the dispatcher (this is the one piece of protocol Foreman owns);
- `GET /api/daemon/workspaces` and the legacy `GET /api/workspaces` — answered
  with every workspace the daemon credential may serve, exactly like the
  official daemon's discovery. The daemon then registers once per workspace;
  each register/heartbeat/report is forwarded under that workspace's upstream
  identity;
- `POST /api/daemon/runtimes/{id}/models/{request}/result` while a fan-out
  round is active — collected locally; one merged result is posted upstream
  with the original request id;
- `POST /api/daemon/deregister` — the local aggregate decrement; the request
  reaches the server only for runtimes whose last online backer is leaving;
- `POST /api/daemon/runtimes/{id}/recover-orphans` — answered with zeros. The
  upstream handler fails every dispatched/running task of the runtime row;
  with one upstream row shared by several daemons, forwarding one daemon's
  startup recovery would kill the other daemons' in-flight runs. The server's
  runtime heartbeat sweeper remains the authority for genuinely orphaned
  work.

These local answers apply only to Foreman daemon tokens. A `mat_`/remote-MCP
token hitting the same paths is forwarded.

## Runtime and model aggregation

The upstream keys a runtime row by `(workspace, daemon_id, provider,
profile_id)`. With every daemon registering under Foreman's identity, that key
becomes the aggregation key:

- daemons declaring the same `(provider, profile_id)` join one upstream
  runtime row;
- daemons declaring different profiles or providers are distinct rows;
- the aggregate is online while **any** backing daemon is online; a daemon's
  deregister removes it from the aggregate locally and reaches the upstream
  only when no online backer remains;
- registration pins `device_name` and the runtime display-name suffix to
  Foreman's daemon identity, so the last registering daemon cannot rename the
  shared row;
- the daemon's `legacy_daemon_ids` travel verbatim so the server can merge
  that daemon's own hostname-derived rows into the new row; rewriting them to
  Foreman's id would make every registration merge Foreman's other rows;
- a task's `runtime_id` therefore names a logical runtime that one or more
  registered daemons can serve.

Model discovery is fanned out and merged. The server queues one model-list
request for a runtime; the daemon that next heartbeats that runtime receives
`pending_model_list`. Foreman starts one round for the aggregate, leaves the id
for the triggering daemon and injects the same id into every other online
backer's next heartbeat answer. Each daemon reports to
`/api/daemon/runtimes/{runtime}/models/{request}/result`; Foreman answers those
reports locally, records each daemon's own list, merges the union (deduplicated
by model id; a model any backer can run is never repeated as unavailable;
`supported` is the AND, `fallback` is the OR) and posts
exactly one merged result upstream with the original request id. A report that
arrives outside a round is forwarded verbatim, so a Foreman restart degrades to
the single-daemon discovery path. A round ends when every expected daemon
reported or after 50s; a daemon that missed it is simply absent from that
merge. A newer request for the same runtime supersedes the active round: the
old round is answered with what it already has, then the new one starts.

The local-skill inventory follows the same fan-out. The server pops
`pending_local_skills` on one heartbeat; Foreman asks every online backer,
answers their
`/api/daemon/runtimes/{runtime}/local-skills/{request}/result` reports locally,
and posts one merged inventory upstream: skills deduplicated by `key`, MCP
servers by `name`, `supported`/`mcp_supported` AND-ed so a mixed row never
advertises what one member cannot provide. A report outside a round is
forwarded verbatim, so a Foreman restart degrades to the single-daemon path.
Imports (`pending_local_skill_import(s)`) stay single-consumer: an import
installs a skill on the machine that answers.

A CLI update request works the same way in reverse. The server pops
`pending_update` on one heartbeat, so Foreman records the payload for the
runtime and replays it into every other online backer's next answer; the round
ends when every backer has seen it or after 30 minutes, so a host that
re-registers later is not told to update again. The daemon that popped it is
marked served immediately and is never replayed to.

That matrix is what the ops view aggregates:

```text
/foreman/register-source
  ws-1:
    runtimes:
      rt-1:
        online: true
        daemons: [worker-a, worker-b]
        models:
          - {id: kimi, provider: omp, daemons: [worker-a], authoritative: true}
          - {id: other, provider: omp, daemons: [worker-b], authoritative: true}
```

Dispatch uses it as a placement constraint, not as a rewrite of the upstream
catalog:

- a task whose `agent.model` is observed not to exist on a daemon is not handed
  to that daemon while another online daemon serving the runtime advertises the
  model;
- an unknown model list never excludes a daemon;
- if no daemon advertises the model, the task is still delivered so the daemon
  can fail it with the provider's own error instead of stalling the queue;
- a busy affinity pin is broken when the pinned daemon advertises a model the
  task needs and another daemon advertises it; the pin moves with the task.

The upstream catalog for a shared runtime is the merged union from the last
fan-out round; the per-daemon matrix remains the dispatch-side placement
constraint. A daemon that does not advertise a model is not excluded from a
task that needs it when another backer does advertise it; the placement moves
the task to a supporting daemon instead.

## Deployment shape

Foreman serves one or more workspaces. The upstream face is configured in one
of two forms:

- **per-workspace credential** — `FOREMAN_WORKSPACES` (or the legacy
  `MULTICA_WORKSPACE_ID` + `MULTICA_TOKEN`) lists one
  `{workspace_id, daemon_id, token}` per served workspace;
- **one user-scoped credential** — `MULTICA_TOKEN` with no workspace id; the
  workspace set is discovered from `GET /api/daemon/workspaces`, optionally
  narrowed by `FOREMAN_WORKSPACES_MANIFEST`, and each workspace's daemon
  identity derives as `<FOREMAN_DAEMON_ID>-<workspace-id>`.

Each resident daemon is configured with one Foreman daemon token. A token may
serve several workspaces, matching the official daemon: it discovers all
authorized workspaces and registers each.

```yaml
FOREMAN_DAEMON_TOKENS: "company-02=<token>,company-05=<token>,local=<token>"
FOREMAN_DAEMON_TOKEN_WORKSPACES: "company-02=*,company-05=*,local=*"
```

`*` expands to every workspace this Foreman serves; an explicit list uses
`|` between ids. The discovery form widens an unbound token to the served set,
while the strict form refuses it. Tokens are compared by SHA-256 digest in
constant time and are never logged.

The daemons' `server_url` points at Foreman, not at multica. Their own
`daemon_id` is the name they call themselves; Foreman learns it from the
registration body and uses the credential identity as its scheduling key.

### Configuration

| Key | Default | Meaning |
|---|---|---|
| `MULTICA_SERVER_URL` | — | the multica server base URL |
| `MULTICA_TOKEN` | — | the upstream credential (`mdt_`/`mul_`) |
| `MULTICA_WORKSPACE_ID` | — | the served workspace (single-workspace form) |
| `FOREMAN_DAEMON_ID` | `foreman` | the base upstream daemon identity |
| `FOREMAN_WORKSPACES` / `FOREMAN_WORKSPACES_FILE` | — | JSON identity list for the per-workspace credential form |
| `FOREMAN_WORKSPACES_MANIFEST` / `_FILE` | — | optional narrowing list for the user-scoped form |
| `FOREMAN_DAEMON_TOKENS` | — | daemon credential set, `"<id>=<token>[, …]"` |
| `FOREMAN_DAEMON_TOKEN_WORKSPACES` | — | workspace set per daemon identity, `"<id>=<ws>[|<ws>...]"`; `*` = every served workspace |
| `FOREMAN_CLAIM_INTERVAL` | `5s` | claim cadence while daemons are idle |
| `FOREMAN_CLAIM_INTERVAL_IDLE` | `30s` | claim cadence when nothing is idle |
| `FOREMAN_ASSIGN_TIMEOUT` | `60s` | assigned → start bound; `0` disables |
| `FOREMAN_HEARTBEAT_TIMEOUT` | `60s` | daemon silence bound; `0` disables the sweep |
| `FOREMAN_RECONCILE_INTERVAL` | `30s` | convergence cadence; `0` is refused |
| `FOREMAN_LOG_LEVEL` | `info` | `debug`/`info`/`warn`/`error` |
| `FOREMAN_OPS_TOKEN` | — | ops-surface credential |
| `FOREMAN_OPS_WORKSPACE_TOKENS` | — | per-workspace ops credentials |

## Build and deploy

```bash
make build-foreman        # bin/foreman
make build-foreman-image  # container image (linux/$(ARCH))
make check                # gofmt + vet + tests + build
```

`deploy/` is the whole installation: the namespace, the server/ops secrets,
the daemon credential secret, the Deployment and its two Services (daemon face
`:8080`, ops surface `:8081`). `kubectl apply -f deploy/` installs it;
`deploy/README.md` carries the Secret values and the ops credential.

## Protocol surface

Forwarded for a Foreman daemon token (verbatim, identity-rewritten):

- register, heartbeat;
- deregister (the runtimes whose last online backer is leaving; a shared
  runtime stays online while another daemon still serves it);
- task status, start, progress, messages, usage, complete, fail, cancel-ack,
  session, wait-local-directory, context-receipt;
- prepare-lease, skill-bundles/resolve;
- runtime model discovery results (`/runtimes/{id}/models/{request}/result`)
  that arrive outside a fan-out round, observed for the aggregated matrix and
  forwarded verbatim;
- workspace repos, runtime profiles;
- token renewal (`/api/tokens/current/renew`) is forwarded; the pinned daemon
  only logs the answer and keeps its static Foreman credential.

Forwarded for every other bearer token (opaque, no rewrite): the whole multica
API the agent and its local MCP broker use, including issue/comment calls and
`/api/daemon/tasks/{id}/plugin-hooks` / `plugin-mcp/.../credential`.

Answered locally:

- `POST /api/daemon/tasks/claim`, `/api/daemon/claim`, and
  `/api/daemon/runtimes/{id}/tasks/claim` (Foreman daemon token);
- `GET /api/daemon/workspaces` and legacy `GET /api/workspaces` (every
  workspace the credential may serve, Foreman daemon token);
- `POST /api/daemon/runtimes/{id}/recover-orphans` (zeros, Foreman daemon
  token);
- `POST /api/daemon/deregister` (the local aggregate decrement; the unbacked
  subset is forwarded);
- runtime model discovery results that belong to an active fan-out round (the
  merged result is posted upstream once);
- `GET /foreman/healthz` (unauthenticated liveness);
- the ops surface on its own listener.

The WebSocket push face is not proxied. A daemon that opens one gets an
ordinary HTTP answer and falls back to its claim polling; the protocol is
functionally equivalent at the cost of latency. The daemon protocol has no
server-to-daemon cancel signal either: a task cancelled on the server keeps
running on its daemon until the daemon reports its own terminal state.

### Daemon websocket

`FOREMAN_DAEMON_WS=1` enables `GET /api/daemon/ws`. The daemon face accepts the
upgrade, authenticates the bearer credential, and opens one upstream socket per
served workspace (a daemon connection spans workspaces, but each workspace has
its own upstream identity). Client frames are routed by `runtime_id` (or
`workspace_id` for a register), server frames are relayed back on the single
daemon connection.

The bridge strips `claim-poll-hints-v1` and `rpc-v1` from the upstream
handshake, so the server never moves a claim into a frame Foreman does not
interpret; claims and reports stay on the HTTP paths described above. The
daemon registers over HTTP in every protocol version, so the WS carries no
register frame; `daemon:register` and `daemon:rpc_request`/`daemon:rpc_response`
are still held back as a safety net.

A `daemon:heartbeat_ack` frame goes through the same three fan-outs as the HTTP
answer (model list, local-skill inventory, CLI update replay): the daemon that
popped the server's pending work keeps it, every other backer of the row gets it
on its next answer. The frame's payload is the same `DaemonHeartbeatAckPayload`,
so the HTTP code path is reused verbatim; an ack without `runtime_id` is matched
to the oldest heartbeat in flight on that socket. A `runtime_gone` ack is
relayed untouched. The bridge also strips `rpc-v1` from the ack: a daemon takes
it as permission to claim over the socket, and those request frames are held.

After a claim lands in the local queue the bridge nudges the socket with a
`daemon:task_available` frame. The server emits its own wakeup when the task is
created, which is before Foreman has claimed it, so a daemon that wakes on that
frame alone finds an empty queue and sleeps a whole poll interval; the nudge
closes that gap without changing the daemon protocol. `deploy/30-foreman.yaml`
enables the bridge with `FOREMAN_DAEMON_WS=1`.

### Sharing one upstream runtime row

Registration is forwarded under Foreman's daemon identity, and the server keys
a runtime row by `(workspace, daemon_id, provider, profile_id)`. Two daemons
that declare the same provider and profile therefore share one upstream
runtime id. That is harmless for dispatch — Foreman holds both daemons and its
affinity decides which one runs a task — but:

- a daemon's deregistration is a local decrement; the shared row is taken
  offline upstream only when its last online backer leaves;
- model discovery is fanned out to every online backer and answered with one
  merged list;
- an auto-update request (`pending_update`) is replayed to every online
  backer: the server pops it per heartbeat, so only one daemon would otherwise
  ever see it;
- the local-skill inventory is asked of every online backer and answered with
  one merged union (`skills` by `key`, `mcp_servers` by `name`, capability
  flags AND-ed); local-skill *imports* remain a single-consumer queue, because
  an import installs on the machine that answers;
- registration pins `device_name` and the runtime display-name suffix to
  Foreman, so the last registering daemon cannot rename the shared row;
- `recover-orphans` is answered locally with zeros, because the upstream
  handler would fail every task of the shared row, including another daemon's
  in-flight run.

Give daemons distinct runtime profiles when the remaining single-consumer
queue (local-skill imports) matters.

## Observability

The ops surface (`:8081`) requires a bearer credential:

```bash
curl -s -H "Authorization: Bearer $FOREMAN_OPS_TOKEN" localhost:8081/foreman/tasks
curl -s -H "Authorization: Bearer $FOREMAN_OPS_TOKEN" localhost:8081/metrics
```

Metrics:

| Name | Meaning |
|---|---|
| `foreman_tasks_total{result}` | terminal tasks observed by result |
| `foreman_task_claims_total` | tasks claimed from the server |
| `foreman_claim_errors_total{code}` | failed claim cycles |
| `foreman_delivery_claims_total{result}` | local claim answers (`delivered`/`empty`) |
| `foreman_delivery_latency_seconds` | claim → local delivery span |
| `foreman_inflight_jobs` | live task rows |
| `foreman_forward_total{endpoint,code}` | forwarded calls by endpoint label and status |
| `foreman_forward_latency_seconds{endpoint}` | forwarded call latency |
| `foreman_auth_failures_total{reason}` | missing daemon credentials (an unknown token is forwarded upstream, not rejected locally) |
| `foreman_duplicate_dispatch_total` | server re-dispatches of a known task |

The ops task projection carries the registry's live rows (`task_id`,
`workspace_id`, `issue_id`, `agent_id`, `runtime_id`, `model`, `daemon_id`,
state, timestamps) and, inside the retention window, the settled record. The
register-source view carries the daemon set and the aggregated runtime/model
matrix described above. The payload-preview route redacts `auth_token`,
`remote_mcp_daemon_token`, token/secret-shaped values and secret-named keys so
an ops credential cannot read the agent's task token out of the claim body.

## Status

Early development. The passthrough face, identity rewriting, local claim,
affinity dispatch, and convergence are unit-tested. Validate against a real
multica stack with a real resident daemon: point the daemon's `server_url` at
Foreman, register it, dispatch a task, and watch its start/complete reports
pass through while `foreman_tasks_total{result="completed"}` moves.

## License

MIT
