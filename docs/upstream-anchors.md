# Upstream anchors

The design repo's §7 requires every upstream protocol fact Foreman relies on to
be anchored here as **repo + commit** and **file + symbol** — never a line
number, which drifts with the upstream version. A fact whose anchor moves is
re-verified before the next release; an unverified fact is implemented in the
defensive form instead of being relied on.

## Pinned artifact

`github.com/multica-ai/multica@2ea01ae4` — the `v0.6.1` release commit, the same
artifact the test cluster pins and the Job image carries.

## Transparent daemon forwarding (v2 gateway)

Premise: the daemon HTTP protocol carries the daemon identity in the register
body and the claim body, not in a required header, and the daemon never adopts
a rotated token. That is what lets Foreman forward everything verbatim under
its own upstream identity.

| Fact | Anchor |
|---|---|
| The daemon's HTTP client sets `X-Client-Platform`, `X-Client-Version`, `X-Client-OS` and `X-Client-Capabilities`; it does **not** set an `X-Daemon-Id` header. The bearer token is the request identity. | `server/internal/daemon/client.go` → `(*Client).setIdentityHeaders`, `(*Client).postJSONVia` |
| The register body names `workspace_id`, `daemon_id`, `legacy_daemon_ids`, `device_name`, `cli_version`, `launched_by`, `runtimes` and `failed_profiles`, and the answer carries `runtimes`, `repos`, `repos_version` and `settings`. | `server/internal/daemon/daemon.go` → `(*Daemon).registerRuntimesForWorkspaceBatchLocked`, `(*Daemon).registerBuiltinRuntimesForWorkspaceLocked`; `server/internal/daemon/client.go` → `(*Client).Register`, `RegisterResponse` |
| The batch claim is `POST /api/daemon/tasks/claim` with `{daemon_id, runtime_ids, max_tasks}`; the server rejects a `runtime_id` whose runtime row belongs to another daemon_id, so the claim must name Foreman's identity. Each returned task carries its own `runtime_id`. | `server/internal/daemon/client.go` → `(*Client).ClaimTasks`, `(*Client).claimTasksWithHints`; `server/cmd/server/router.go` → the daemon route group's `/tasks/claim`; `server/internal/handler/daemon.go` → `(*Handler).ClaimTasksByRuntime` |
| The claim answer shape is built from the caller's `X-Client-Capabilities`; the pinned daemon's HTTP set is the `DaemonCapability*` constants minus `claim-poll-hints-v1` (that value is only advertised on the WS handshake). Foreman observes the HTTP set on each daemon's requests and advertises the workspace's online union on its claim, falling back to the pinned set before any daemon has spoken. | `server/internal/daemon/client.go` → `daemonHTTPClientCapabilities`, `daemonCommonCapabilities`; `server/pkg/protocol/messages.go` → the `DaemonCapability*` constants; `server/internal/handler/daemon.go` → `requestHasClientCapability` |
| Token renewal is `POST /api/tokens/current/renew` and the daemon only logs `{expires_at, renewed}`; it never calls `SetToken` with the answer. Forwarding it under Foreman's credential is safe: the daemon keeps presenting its static Foreman credential. | `server/internal/daemon/client.go` → `(*Client).RenewToken`, `RenewTokenResponse`; `server/internal/daemon/daemon.go` → `(*Daemon).tryRenewToken`, `(*Daemon).SetToken` usage |
| The daemon WebSocket is a separate `GET /api/daemon/ws` route; HTTP claim and heartbeat remain the fallback, and the HTTP capability set deliberately omits `claim-poll-hints-v1` because HTTP answers cannot drive the WS scheduler. | `server/cmd/server/router.go` → the daemon route group's `/ws`; `server/internal/daemon/client.go` → `daemonHTTPClientCapabilities` comment |

**Scope of the premise.** Foreman forwards the daemon's own `X-Client-*`
headers on passthrough calls but answers the workspace list locally, so a
user-scoped upstream credential cannot make a daemon register outside its
bound workspace. Request bodies are rewritten only in `daemon_id`,
`legacy_daemon_ids`, `device_name` and the runtime display-name suffix; a
deregister is narrowed to the runtimes whose last online backer is leaving;
heartbeat answers gain a `pending_model_list` for the model fan-out, and the
model-list reports are the one response-shaped body Foreman synthesizes (see
the fan-out section). Everything else passes verbatim. Re-verify when the upstream daemon starts
sending an identity header, changes the claim payload's identity field, or
gates the claim answer on a capability Foreman does not advertise.

## Opaque credentials: agent task token and remote-MCP token

Premise: the daemon points the agent and its local MCP broker at the same base
URL it uses for control-plane calls (`ServerBaseURL`, i.e. Foreman), so their
requests traverse the gateway with credentials Foreman does not own. The
gateway forwards those verbatim.

| Fact | Anchor |
|---|---|
| The daemon injects `MULTICA_SERVER_URL=<ServerBaseURL>` and `MULTICA_TOKEN=<task.AuthToken>` into the agent; `AuthToken` is the task-scoped `mat_` credential minted by the server at claim time, and the daemon refuses to start the agent without it. | `server/internal/daemon/daemon.go` → `taskMulticaEnvironment`, `taskScopedAuthToken`, the `MULTICA_TOKEN` comment in the task launch path; `server/internal/daemon/types.go` → `Task.AuthToken`; `server/internal/handler/daemon.go` → `GenerateAgentTaskToken` in the claim path |
| `ServerBaseURL` is `MULTICA_SERVER_URL` normalized to an HTTP base; the daemon's client and the agent env share it. | `server/internal/daemon/config.go` → `ServerBaseURL`, `NormalizeServerBaseURL`; `server/internal/daemon/daemon.go` → `NewClient(cfg.ServerBaseURL)` |
| The local MCP broker calls the server with `task.RemoteMCPDaemonToken`, a short-lived daemon credential minted for the claim, on the same base URL: `getJSONWithToken`/`postJSONWithToken` set that value as the bearer instead of the client's long-lived token. | `server/internal/daemon/daemon.go` → `ResolveRemoteMCPCredential`, `InvokeAgentPluginHook` call sites; `server/internal/daemon/client.go` → `(*Client).ResolveRemoteMCPCredential`, `(*Client).InvokeAgentPluginHook`, `getJSONWithToken`, `postJSONWithToken`; `server/internal/handler/daemon.go` → `remoteMCPDaemonTokenForClaim` |
| Plugin-hook invocation and plugin-MCP credential resolution are daemon routes but authenticate with that remote token, not the daemon's long-lived token. | `server/cmd/server/router.go` → `/api/daemon/tasks/{id}/plugin-hooks`, `/api/daemon/tasks/{id}/plugin-mcp/{contributionId}/credential`; `server/internal/daemon/client.go` → the two methods above |

**Scope of the premise.** Foreman only rewrites requests whose bearer is one of
its configured daemon tokens. Everything else — `mat_`, the remote-MCP token, a
user PAT — is opaque: no body inspection, no id rewrite, no workspace
substitution. A local answer on such a path would break the agent or its MCP
broker.

## Registration merge and task-lifecycle calls with shared runtime rows

Premise: rewriting a daemon's registration identity to Foreman's collapses
several upstream assumptions that hold for one daemon per runtime row. Two of
them need local answers or a non-rewrite rule.

| Fact | Anchor |
|---|---|
| `legacy_daemon_ids` is a migration list: the server looks up runtime rows by `(workspace, provider, daemon_id = legacy id)`, reassigns their agents and tasks onto the newly registered row, and deletes the old rows. Rewriting those ids to Foreman's id would match Foreman's other runtime rows and merge them into the registering daemon's row. | `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister`, `mergeLegacyRuntimes`, `mergeLegacyRuntime`, `FindLegacyRuntimesByDaemonID` |
| `recover-orphans` atomically fails every dispatched/running task the server believes belongs to the runtime row, then feeds them through the failure/retry pipeline. With several daemons sharing one row, one daemon's startup recovery would kill another daemon's in-flight runs. | `server/internal/handler/task_lifecycle.go` → `(*Handler).RecoverOrphanedTasks`, `TaskService.RecoverOrphanedTasksForRuntime`; `server/cmd/server/router.go` → `/runtimes/{runtimeId}/recover-orphans` |
| `start` carries the task's `runtime_id` (and `dispatched_at`); it is the upstream runtime id the claim payload already names, so the proxy forwards it unchanged. | `server/internal/daemon/client.go` → `(*Client).StartTask` |
| Deregistration takes named runtimes offline; it does not fail their tasks. A surviving daemon's heartbeat restores a shared row. `runtime_ids` is required (an empty list is a 400). | `server/internal/handler/daemon.go` → `(*Handler).DaemonDeregister`, `setRuntimeOffline` |
| The next registration upserts the runtime row by `(workspace, daemon_id, provider, profile_id)` and stamps `device_info` from the request's trimmed `device_name`; a blank request value is stored blank. | `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister`; `server/pkg/db/generated/*` → the agent-runtime upsert queries |
| The HTTP heartbeat handler pops the model-list queue as well as the WS heartbeat ack, so model discovery still works when the WebSocket is unavailable. The HTTP answer is `{"status": ...}` plus optional `pending_update`, `pending_model_list: {id}`, `pending_local_skills`, `pending_local_skill_import(s)`; it does not echo `runtime_id`. | `server/internal/handler/daemon.go` → `(*Handler).DaemonHeartbeat`, `processHeartbeat`; `server/pkg/protocol/messages.go` → `DaemonHeartbeatPendingModelList` |
| The model-list queue allows several pending requests per runtime; the heartbeat pops the **oldest** pending one and marks it running. A pending request times out after 30s; a running one after 60s. | `server/internal/handler/runtime_models.go` → `(*InMemoryModelListStore).Create/PopPending`, `modelListPendingTimeout`, `modelListRunningTimeout` |
| A model-list report posts to `POST /api/daemon/runtimes/{runtimeId}/models/{requestId}/result` with `{status: "completed"|"failed", models, unavailable_models, supported?, error?, fallback?}`. The store completes the request by id; a terminal request ignores later reports with 200; the report's authorization is only the workspace-scoped daemon check, not a check that this daemon consumed the request. | `server/internal/handler/runtime_models.go` → `(*Handler).ReportModelListResult`, `ModelListStore.Complete/Fail`; `server/internal/handler/daemon.go` → `requireDaemonRuntimeAccess` |
| `models` and `unavailable_models` are contractually disjoint: an unavailable entry must never appear in `models`, because clients render `models` as selectable. | `server/internal/handler/runtime_models.go` → `ModelEntry`, `UnavailableModelEntry` (the INVARIANT comment) |

**Scope of the premise.** The local `recover-orphans` zero answer leaves a
genuinely orphaned run to the server's runtime heartbeat sweeper (which has its
own timeout). It does not suppress a real failure; it prevents one daemon from
failing another's work. Re-verify if upstream starts scoping orphan recovery by
something narrower than the runtime row.

## Model-list fan-out with a shared runtime row

Premise: the server asks one runtime row for its model list through the
heartbeat ack, and the same row is backed by several daemons. Foreman answers
that one question with the union of the backing daemons' reports.

| Fact | Anchor |
|---|---|
| The server creates one request per UI ask (several may be pending for a runtime); the HTTP heartbeat pops the oldest pending request and returns its id in `pending_model_list.id`. The request is then `running` for 60s. | `server/internal/handler/runtime_models.go` → `(*Handler).InitiateListModels`, `(*InMemoryModelListStore).Create/PopPending`, `modelListPendingTimeout`, `modelListRunningTimeout`; `server/internal/handler/daemon.go` → `processHeartbeat` |
| The daemon runs model discovery for the id it received and posts the result to the runtime's `/models/{requestId}/result`; it does not need the id to be minted by the server, so Foreman can hand the same id to the other backing daemons. | `server/internal/daemon/client.go` → `(*Client).ReportModelListResult`; the daemon's model-list handler (the id is only echoed into the path) |
| The result handler accepts a report for the runtime's request from any workspace-scoped daemon identity; it completes the request by id and ignores terminal requests. One merged report is therefore enough. | `server/internal/handler/runtime_models.go` → `(*Handler).ReportModelListResult`; `server/internal/handler/daemon.go` → `requireDaemonRuntimeAccess` |
| A report's `models` entries carry `id`, `label`, `provider`, `default`, `thinking`, `service_tiers`; `unavailable_models` entries carry `id`, `label`, `reason` and are advisory. The server caches a completed catalog unless it is a fallback or unsupported; a fallback report leaves the previous cache untouched. | `server/internal/handler/runtime_models.go` → `ModelEntry`, `UnavailableModelEntry`, `modelCatalogCacheDecision`, `cacheableModelCatalog`; `(*Handler).ReportModelListResult` |
| The runtime row's model list is the aggregate's single catalog; the daemon-side per-runtime catalogs are not an upstream input to it. | `server/internal/handler/runtime_models.go` → `ModelListStore`; `(*Handler).ReportModelListResult` |

**Scope of the premise.** The fan-out starts when the first daemon's heartbeat
pops the server's pending request. Foreman keeps that request id for the
triggering daemon, injects it into the other online backers' next HTTP
heartbeat answer, records each report locally, and posts one merged result
with the original id. A report that arrives without an active round is
forwarded verbatim (the restart degradation). A newer pending request for the
same runtime supersedes the round; the old round is still merged and sent with
what it has before the new one starts. Foreman's per-daemon model matrix (the
dispatch placement constraint) is updated independently from the same reports
and is never the upstream catalog. Re-verify if upstream stops accepting a
report from a daemon that did not pop the request, or changes the result body's
disjointness/capability semantics.

## Skill-bundle resolve (contracts §1.8 / §7, ADR-045)

Premise: the resident daemon resolves skill bundles itself, and Foreman
forwards that request verbatim. The facts below are what make the passthrough
safe: the response is a function of the request, and the daemon owns its own
on-disk cache.

| Fact | Anchor |
|---|---|
| The daemon resolves **one ref per request**, and the body is the ref set alone (`{"skills":[{"id","source","hash"}]}`) — no task, runtime, agent or workspace field | `server/internal/daemon/client.go` → `(*Client).ResolveSkillBundle` |
| The route is `POST /api/daemon/runtimes/{runtimeId}/tasks/{taskId}/skill-bundles/resolve` | `server/cmd/server/router.go` → the daemon route group's `skill-bundles/resolve` registration |
| The response is the bundle set for exactly the requested refs, in request order; a ref's identity is `(source, id)` | `server/internal/handler/daemon.go` → `(*Handler).ResolveTaskSkillBundles`; `server/internal/service/task.go` → `AgentSkillBundleKey` |
| The bundle hash is a deterministic function of the skill's content (sorted files, `v1` prefix) | `server/pkg/skillbundle/hash.go` → `BuildManifest` |
| Refs resolve **inside the task's agent scope**: a ref the agent does not hold is absent and the handler answers 404, never a different body | `server/internal/service/task.go` → `(*TaskService).LoadRequestedAgentSkillBundles` |
| Plugin-source refs are hash-pinned (mismatch ⇒ 409); workspace and builtin sources return the **current** bundle and hash — an edit between claim and resolve is not rejected | `server/internal/handler/daemon.go` → `(*Handler).ResolveTaskSkillBundles` |
| The daemon accepts a bundle whose hash differs from the claim-time ref: it checks source/id and the bundle's self-consistency only, and caches bundles on disk keyed by `(workspace, source, id, hash)` so a dispatch with an unchanged ref is served without the server | `server/internal/daemon/daemon.go` → `(*Daemon).resolveSkillBundle`; `server/internal/daemon/skill_cache.go` → `(*SkillBundleCache).Load`, `validateSkillBundle` |
| The on-disk bundle cache lives under `<workspaces root>/.skill-cache/v1/<workspace>/<source>/<id>/<hash>/bundle.json`; a missing entry is re-fetched on the next resolve, and the daemon's own GC skips that dot directory instead of reclaiming it | `server/internal/daemon/daemon.go` → `New` (skill cache root); `server/internal/daemon/skill_cache.go` → `(*SkillBundleCache).bundlePath`, `(*SkillBundleCache).Load`; `server/internal/daemon/gc.go` → `(*Daemon).runGC` (the dot-directory skip) |

**Scope of the premise.** Content addressing holds per reference set while the
referenced content is unchanged. A workspace skill edited between a task's claim
and its resolve makes the upstream serve the *current* bundle for the same
payload, so a cache hit replays the bundle that landed before the edit. That is
the version-lag class the upstream daemon already has (it reuses its on-disk
bundle for an unchanged ref across dispatches). Foreman v2 does not cache
bundles itself — the daemon's S-26 request is forwarded verbatim — so the
window is the daemon's, not ours; a claim taken after the edit carries the new
hash — a different payload, hence a different key. Re-verify this anchor when
the upstream changes the resolve semantics (ADR-045 复审触发).

## Multi-workspace credential scope (contracts §0 / §1.1 / §1.2 / §7, ADR-049)

Premise: the workspace set a credential can act for is answered by C-17, the
daemon has no configuration that narrows its registration scope, and the
cross-workspace answer shapes are the ones ADR-049 decision 4 names. Verified
against the pinned artifact (`multica-ai/multica@2ea01ae4`).

| Fact | Anchor |
|---|---|
| `GET /api/daemon/workspaces` answers `[{id, name}]` by credential scope: a user-scoped PAT/JWT caller gets every workspace the user belongs to; a workspace-scoped daemon token (`mdt_`) gets only its bound workspace. The answer is an eventual-consistency read and is not an admission decision — downstream daemon APIs authorize each request themselves. | `server/internal/handler/daemon_workspace.go` → `(*Handler).ListDaemonWorkspaces`, `DaemonWorkspaceResponse` |
| The daemon has **no** workspace parameter and **no** workspace whitelist: its workspace set comes only from C-17, and the sync loop registers every workspace in the answer. | `server/internal/daemon/daemon.go` → `(*Daemon).syncWorkspacesFromAPI`, `(*Daemon).workspaceSyncLoop`; `server/internal/daemon/client.go` → `(*Client).ListWorkspaces`; `server/internal/daemon/config.go` (`WorkspacesRoot` is a path, not a scope) |
| Cross-workspace authorization answers `404 not found` (not 403): a daemon token whose workspace differs from the target, and a user who is not a member, both fall through `requireDaemonWorkspaceAccess` to a 404. | `server/internal/handler/daemon.go` → `(*Handler).requireDaemonWorkspaceAccess` |
| Registration (`POST /api/daemon/register`) requires `workspace_id` + `daemon_id` and at least one runtime or failed profile; a daemon-token workspace mismatch answers 404, a user-token non-member answers 404, and the register body names its workspace per registration. | `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister`, `DaemonRegisterRequest` |
| Heartbeat (`POST /api/daemon/heartbeat`): an unknown runtime id answers 404 ("runtime not found"); a workspace the credential does not cover answers 404 through the workspace check. | `server/internal/handler/daemon.go` → `(*Handler).DaemonHeartbeat`, `(*Handler).requireDaemonRuntimeAccess` |
| Batch claim (`POST /api/daemon/tasks/claim`): `daemon_id` is required and a daemon-token identity mismatch answers 403; unknown or unauthorized runtime ids are **skipped** (not failed), so a claim naming another workspace's runtime answers 200 with an empty task set. | `server/internal/handler/daemon.go` → `(*Handler).ClaimTasksByRuntime` |
| Deregister (`POST /api/daemon/deregister`): runtimes the credential does not cover are skipped and the request still answers 200. | `server/internal/handler/daemon.go` → `(*Handler).DaemonDeregister`, `(*Handler).verifyDaemonWorkspaceAccess` |
| The register response carries one row per declared runtime; the row is keyed by `(workspace, daemon_id, provider, profile_id)` and the daemon identity is the request's `daemon_id`. | `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister`; `server/pkg/db/generated/*` → the agent-runtime upsert queries |

**Scope of the premise.** These anchors settle the *client* side: which
workspace set a credential may act for, and what a cross-workspace request
answers. The v2 gateway answers `/api/daemon/workspaces` with the resident
daemon credential's full allowed set, so one resident daemon registers every
workspace it may serve, exactly like the official daemon; Foreman keeps one
scheduling row per (daemon, workspace) and forwards each workspace's register,
heartbeat and reports under that workspace's upstream identity. The daemons'
own register requests are forwarded under the deployment identity, so the
server-side runtime rows come from that passthrough — there is no Foreman-side
probe or synthetic registration behind them. Re-verify when upstream changes
the daemon route group or the C-17 answer shape (protocol change ⇒ 提案, per
01-scope 变更触发条件).
