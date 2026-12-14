# Upstream anchors

Every upstream protocol fact Foreman relies on is anchored here as
**repo + commit** and **file + symbol** — never a line number, which drifts
with the upstream version. The basis is `02-contracts.md` V2-C21, which requires
the registration to be refreshed by the actual version, and V2-C02's
**上线门禁**, which requires identity, authorized write-back with read-back and
switch-race attribution to be proven on the **target** Multica version;
`03-acceptance.md` §部署与证据 requires the build's artifact and image digest to
be recorded. A fact whose anchor moves is re-verified before the next release;
an unverified fact is implemented in the defensive form instead of being relied
on.

## Artifact anchors

Two anchors, for two different jobs:

- **Protocol facts.** Everything below was read from
  `github.com/multica-ai/multica@35b54a37` — the `v0.13.0` release — and is
  re-verified against the artifact each round actually runs, not preserved from
  one old release. The round that re-validated this file ran the backend image
  `ghcr.io/multica-ai/multica-backend@sha256:ff3ce6c2356b4c938f9827a0753df212f36e38c9543dd83d3aabbadc4ee28c9f`
  (`v0.13.0`), which is the provenance recorded by
  `testinfra/test-multica/README.md` §Version anchor.
- **Test base and Job CLIs.** They are not pinned either: the test cluster
  deploys the `latest` tags of `multica-backend` and `multica-web` and records
  the digest it actually ran; the Job receives both CLIs from the Foreman
  release registry through its proxy download face.

A fact the round relies on is re-verified against that round's server, or
implemented in the defensive form, per the rule above.

## S-12 token usage (V2-C06 协议保真)

Premise: the daemon's S-12 usage report is the wire source of the token
metric. Each entry carries the provider, model and the four token counters;
the optional cost figure is not consumed by Foreman.

| Fact | Anchor |
|---|---|
| The daemon posts `{"usage":[{provider, model, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, cost_usd_ticks?}]}` to `POST /api/daemon/tasks/{taskId}/usage` | `server/internal/daemon/client.go` → `(*Client).ReportTaskUsage` |
| The usage entry carries the four token counters; `cost_usd_ticks` is optional | `server/internal/daemon/types.go` → `TaskUsageEntry` |

## Skill-bundle resolve (V2-C03 交付与凭据, V2-C06)

Premise: the resolve response is content-addressed — the same reference set
yields the same response body — and the request payload bytes carry no task or
runtime identity, so a cache keyed on those bytes is sound across tasks and
runtimes.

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
payload, so a cache hit inside the fresh window replays the bundle that landed
before the edit. That is the version-lag class the upstream daemon already has
(it reuses its on-disk bundle for an unchanged ref across dispatches); it is
bounded by `FOREMAN_SKILL_CACHE_FRESH_TTL`, and a claim taken after the edit
carries the new hash — a different payload, hence a different key. Re-verify this
anchor when the upstream changes the resolve semantics (V2-C03 复审触发).

## Project identity queries (V2-C01 就绪检查, V2-C15 来源同步)

Premise: the platform exposes the two read-only project-identity lookups the
startup name resolution and the per-claim identity read rely on — a workspace
project name resolved to its opaque project identifier at startup, and an
issue's project identifier read once per claim — and Foreman can call them with
its existing server credential.

| Fact | Anchor |
|---|---|
| The claim payload carries the project identifier at its **top-level** `project_id` (omitted when the task has no project); `project_title` is prompt context and is not the identity | `server/internal/handler/agent.go` → `AgentTaskResponse.ProjectID`, `AgentTaskResponse.ProjectTitle` |
| Listing a workspace's projects is `GET /api/projects?workspace_id=<uuid>`, answering `{"projects":[{id,title,…}],"total":N}`; the human-readable project name is `title` and the opaque identifier is `id` | `server/cmd/server/router.go` → the workspace-scoped `/api/projects` route group; `server/internal/handler/project.go` → `(*Handler).ListProjects`, `ProjectResponse` |
| No server-side exact-name filter exists — the list takes `q` (a case-insensitive title substring), `status`, `priority`, `lead`, archived and paging/sort controls — so a policy key is resolved by exact equality over the returned list: zero matches = absent, more than one = ambiguous | `server/internal/handler/project.go` → `(*Handler).ListProjects`; `server/internal/handler/project_list.go` → `parseProjectListQuery`, the `q`/`status`/`priority` filter |
| Reading one issue is `GET /api/issues/{id}?workspace_id=<uuid>`; the answer carries `project_id` (nullable — a task without a project), which is the claim-time answer | `server/cmd/server/router.go` → the `GET /api/issues/{id}` registration; `server/internal/handler/issue.go` → `(*Handler).GetIssue`, `IssueResponse.ProjectID` |
| Both routes are user-API routes: they authenticate the bearer token through `middleware.Auth` (PAT / JWT / task token) inside the workspace-membership group. A daemon-only `mdt_` token is not accepted there, so these two queries need the `mul_` PAT form (`MULTICA_TOKEN` accepts both); a rejected call converges on the documented unavailable/failure class, never on a silent empty answer | `server/cmd/server/router.go` → the `middleware.RequireWorkspaceMember` group and its `middleware.Auth`; `server/internal/middleware/auth.go` → `Auth` |
| There is **no** workspace-wide, visibility-independent agent-name lookup: `GET /api/agents` filters private agents by the caller's membership/ownership, so an absent answer is not the platform's authority. Foreman therefore concludes `unavailable` for agent policy keys (the documented degradation: warn, boot continues, agent section still matches by exact name). | `server/internal/handler/agent.go` → `(*Handler).ListAgents`; `server/internal/handler/agent_access.go` → `memberAllowedToViewAgent` |

**Scope of the premise.** The project name resolution above reads the project's
`title`; the excluded option was promoting the claim payload's `project_title`
to an identity name, not failing to resolve a configured name through the
platform's project list. Title uniqueness is not promised, which is why more
than one exact match refuses startup as ambiguous rather than picking one.

## Multi-workspace credential scope and probe registration (V2-C03, V2-C06)

Premise: the workspace set a credential can act for is answered by the daemon
workspace list, the daemon has no configuration that narrows its registration
scope, and the cross-workspace answers are 404, never 403. Verified against the
deployed artifact (`multica-ai/multica@35b54a37`, `v0.13.0`).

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
answers. The probe-side registration remains Foreman-local by contract (S-4
captures it into the probe session; it is never forwarded upstream), so the
probe's own daemon identity never reaches the server — the server-side runtime
rows come only from Foreman's per-workspace C-1 with the deployment identity.
Re-verify when upstream changes the daemon route group or the workspace-list
answer shape (protocol change ⇒ 提案).


## Custom runtime profiles and daemon identity (V2-C03, V2-C08)

Premise: a custom runtime profile is a server-side workspace object bound to one
registered machine. Foreman may declare a runtime with that profile only when
the profile is enabled in the same workspace and its `daemon_id` is the identity
the control plane registers with. Verified against the deployed artifact
(`multica-ai/multica@35b54a37`, `v0.13.0`; backend digest
`sha256:ff3ce6c2356b4c938f9827a0753df212f36e38c9543dd83d3aabbadc4ee28c9f`).

| Fact | Anchor |
|---|---|
| A profile is created with `POST /api/workspaces/{workspaceId}/runtime-profiles` and requires `display_name`, `command_name` and a machine selector; the response carries the server-generated `id`. The CLI form is `multica runtime profile create --runtime-type omp --command-name omp --display-name … --daemon-id …` | `server/cmd/multica/cmd_runtime_profile.go` → `runRuntimeProfileCreate`, `runtimeProfileCreateCmd`; `server/internal/handler/runtime_profile.go` → `(*Handler).CreateRuntimeProfile` |
| A profile is bound to one machine by `daemon_id`; creation resolves exactly one registered local machine, and a profile owned by another machine is not visible to this daemon. The daemon list route is `GET /api/daemon/workspaces/{workspaceId}/runtime-profiles?daemon_id=…` and returns enabled profiles only. | `server/internal/handler/runtime_profile.go` → `(*Handler).CreateRuntimeProfile`; `server/pkg/db/queries/runtime_profile.sql` → `ListRuntimeProfileMachines`, `ListEnabledRuntimeProfilesForDaemon`; `server/internal/daemon/client.go` → `(*Client).GetRuntimeProfiles` |
| `POST /api/daemon/register` treats a non-empty `profile_id` as a custom profile. A value that is not a UUID answers `400 invalid profile_id`; a well-formed UUID with no matching profile answers `400 unknown runtime profile`; a disabled profile answers `409`. A profile whose machine binding does not match the request's `daemon_id` is skipped for that row while the rest of the registration continues, not failed as a whole. The stored profile's `runtime_type` supplies the provider. | `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister`, `upsertRuntimeWithProfile`; `server/pkg/db/queries/runtime_profile.sql` → `RuntimeProfileHasDaemonInstance` |
| The custom runtime row is keyed by `(workspace_id, daemon_id, profile_id)`, and `provider` is an updated column of that row; the daemon identity is the request's `daemon_id`, not the profile's display name. | `server/pkg/db/queries/runtime.sql` → `UpsertAgentRuntimeWithProfile`; `server/internal/handler/daemon.go` → `(*Handler).DaemonRegister` |

**Scope of the premise.** The profile id is opaque and server-generated; a
display name is not an identity and a fabricated value (such as `qa`) cannot
stand in for the id. Re-verify when upstream changes the profile create/list
routes or the daemon registration's profile validation.

## Multi-source directory and runtime binding (V2-C02, V2-C15, V2-C16)

Premise: the management surface reads a server's workspaces, projects, agents
and runtimes, and changes one agent's runtime association, using the same
routes the platform's own console uses — with no Foreman-specific upstream API.
Verified against the deployed artifact (`multica-ai/multica@35b54a37`,
`v0.13.0`).

| Fact | Anchor |
|---|---|
| `GET /api/daemon/workspaces` answers `[{id, name}]` for the credential's workspace scope; it is the directory's workspace list | `server/cmd/server/router.go` → the daemon route group's `/workspaces` registration; `server/internal/handler/daemon_workspace.go` → `(*Handler).ListDaemonWorkspaces`, `DaemonWorkspaceResponse` |
| Listing a workspace's projects is `GET /api/projects?workspace_id=<uuid>`, answering `{"projects":[…],"total":N}`; a `total` that does not match the returned rows means the page is incomplete and the caller must keep its previous generation | `server/cmd/server/router.go` → the workspace-scoped `/api/projects` route group; `server/internal/handler/project.go` → `(*Handler).ListProjects`, `ProjectResponse` |
| Listing a workspace's agents is `GET /api/agents?workspace_id=<uuid>`, answering an array whose rows carry `id`, `workspace_id`, `name`, `runtime_id` (empty when unbound) and `runtime_bound` (the explicit unbound signal) | `server/cmd/server/router.go` → the workspace-scoped `/api/agents` route group; `server/internal/handler/agent.go` → `(*Handler).ListAgents`, `AgentResponse` |
| Reading one agent is `GET /api/agents/{id}`; it is the read-back the binding contract treats as the only success evidence | `server/internal/handler/agent.go` → `(*Handler).GetAgent`, `AgentResponse` |
| Listing a workspace's runtimes is `GET /api/runtimes?workspace_id=<uuid>`, answering rows with `id`, `workspace_id`, `name`, `provider`, `status` | `server/cmd/server/router.go` → the workspace-scoped `/api/runtimes` route group; `server/internal/handler/runtime.go` → `(*Handler).ListAgentRuntimes`, `AgentRuntimeResponse` |
| Writing one agent's runtime association is `PUT /api/agents/{id}` with `{"runtime_id": …}`; `UpdateAgentRequest.RuntimeID` is a pointer, so the body changes that field alone. The upstream validates the runtime against the agent's workspace, and a refusal is a status answer, never a silent no-op | `server/internal/handler/agent.go` → `(*Handler).UpdateAgent`, `UpdateAgentRequest` |
| That write is **unconditional**: the request carries no version, `If-Match` or expected current value, and `UpdateAgent` is `UPDATE agent … WHERE id = $1` with no compare. Foreman therefore has no atomic way to prevent a competing edit between its comparison read and the write. The adapter reports the capability as unavailable and the management surface disables binding writes with that reason rather than sending an unconditional body; a read-back is success evidence, never protection against an overwrite | `server/internal/handler/agent.go` → `(*Handler).UpdateAgent`; `server/pkg/db/queries/agent.sql` → `UpdateAgent`; `server/pkg/db/generated/agent.sql.go` → `(*Queries).UpdateAgent` |
| Workspace resolution is the `workspace_id` query or the `X-Workspace-ID` header; a request outside the credential's scope answers `404`, which Foreman reads as "not found", never as an empty directory | `server/internal/middleware/workspace.go` → `ResolveWorkspaceIDFromRequest`; `server/internal/handler/daemon.go` → `(*Handler).requireDaemonWorkspaceAccess` |

**Scope of the premise.** The anchors above establish that the directory and
the binding write exist on the pinned version; they do not establish that a
given deployment's credential may enumerate the candidate runtimes or write
that agent. Foreman therefore disables editing with a reason when the source's
credential is revoked, and reports a refusal, a timeout or a competing edit as
its own non-success class — only a read-back that shows the requested runtime
is reported as applied (02-contracts.md V2-C02, V2-C16).
Re-verify when upstream changes these routes, the `AgentResponse` binding
fields, or the `UpdateAgentRequest` runtime field.

## Node task root and linked worktrees (V2-C31, TC09, TC11)

Premise: the task's environment root under the daemon's workspaces root is
discoverable from the daemon's own index, so an observation can name the
attempt's environment without deriving a directory name; and the attempt's
repository is a linked worktree registered in the shared bare repo. Verified
against `multica-ai/multica@35b54a37` (`v0.13.0`).

| Fact | Anchor |
|---|---|
| `ResolveRootDir` freezes the task's environment root in `<WorkspacesRoot>/.task_roots/<sha256(workspaceID + "\x00" + taskID)[:32]>/root.json`, whose record carries `workspace_id`, `task_id` and the resolved `relative_path`; the proposal is `<workspace slug>-<taskKey(workspaceID)>/<issue identifier>-<taskKey(taskID)>`, but the record is authoritative when readable labels change | `server/internal/daemon/execenv/root_identity.go` → `ResolveRootDir`, `taskRootRecord`, `readTaskRootRecord`, `validateTaskRootRecord` |
| `taskKey` is the **last 12 hex chars** of the id without dashes (`taskKeyLen`), and `readablePathSegment` bounds the label at 23 characters before appending `-<key>`; an environment root is therefore a readable prefix plus a short id, never the raw task id | `server/internal/daemon/execenv/git.go` → `taskKey`, `shortID`; `server/internal/daemon/execenv/execenv.go` → `readablePathSegment`, `PredictRootDir` |
| A prepared environment's workdir is `<env root>/workdir`; a repo checkout materialises as a linked worktree at `<workdir>/<repo-name>` whose `.git` names `<bare repo>/worktrees/<entry>`, and that entry's `commondir` resolves to the bare repo | `server/internal/daemon/execenv/execenv.go` → `Prepare` (the `workDir` assignment); `server/internal/daemon/repocache/cache.go` → the `worktree add` invocation |
| The `worktree add` argument list is `<worktreePath> <baseRef>`: the worktree path is the first positional after the subcommand, and the last argument is the base ref | `server/internal/daemon/repocache/cache.go` → the `worktree add` invocation |
| The daemon removes a clone destination on its own error paths after the git process returns, outside any lock a Job-side wrapper could hold | `server/internal/daemon/repocache/cache.go` → the clone error cleanup path |

**Scope of the premise.** These anchors let an observation find the attempt's
environment and its registration. They do not make the directory name an
identity: two tasks can share a proposed prefix, and the record is the only
statement of the resolved path. A missing or unreadable record therefore
blocks the judgement rather than falling back to a name.
Re-verify when upstream changes the task-root index, the readable segment
rule, or the worktree layout.
