# The Job carrier and Job bootstrap

The Job carrier is not built here: it is the externally published
`ghcr.io/tsic404/rsbx` image, pinned per attempt by digest
(`deploy/30-foreman.yaml` → `FOREMAN_JOB_IMAGE`). The carrier preinstalls
neither the Multica CLI nor an Agent CLI, and it carries the musl runtime those
CLIs link (see §What the carrier must provide).

## Start-up: no Job, but the control plane can fetch artifacts

Start-up discovery runs in the control plane, in process: it reads the verified
CLI definitions and their registered configuration scopes and assembles the
declaration from them (`cmd/foreman/startup_discovery.go`). It never renders or
creates a Job, so nothing pulls the carrier and no Job-side download happens.
It is not offline, though: proving a published adapter reads its artifact, and
`VerifiedArtifactByDomain` refetches the same digest from the registered
release source on a cache miss (`internal/release/service.go`). A control plane
with no route to its registered sources therefore cannot verify the adapter and
declares nothing — keep `FOREMAN_CLI_ARTIFACT_CACHE_DIR` populated or the route
open.

The window `FOREMAN_STARTUP_PROBE_TIMEOUT` (a retained name) bounds declaration
resolution. Two outcomes are different:

- a resolution error for every configured source aborts start-up as
  `foreman.startup_aborted` and the pod CrashLoops;
- an empty declaration with no error is a normal return: the process starts,
  logs `foreman.serving_unavailable` and `workspace.serving workspaces:[]`, and
  the management surface stays up while no workspace is served.

## Execution: how a Job gets its CLIs

The fixed Foreman render (`internal/jobbuilder/fixed.go`) builds the attempt
Job from the pinned carrier plus Foreman's own runtime image. An init container
copies the Job supervisor and the reference adapters out of
`FOREMAN_JOB_RUNTIME_IMAGE` into the Pod; the supervisor then fetches the two
frozen artifacts — the Multica CLI and the selected Agent CLI — through the
Foreman proxy (`/cli/{kind}/{version}/{os}/{arch}?digest=…`) with the attempt's
Job token. It verifies platform, exact version, digest and executable entry
before it reports ready, registers or delivers. Foreman verifies the artifact
by digest and serves it from its own cache. On this path there is no direct
release-source, image-bundled or local-execution fallback.

## The shipped reference template

`deploy/25-job-template.yaml` is a different shape and serves only the legacy
path that does not read the fixed render (see `deploy/README.md` §Job
template). Its `omp` init container fetches the Agent CLI **directly** from
`https://github.com/can1357/oh-my-pi/releases/latest/download` on every pod and
checks it against the release's `SHA256SUMS.txt`. That download is external: it
does not go through the Foreman proxy. A deployment that keeps the reference
template needs outbound access to that release host, and the pod's boot budget
must cover the fetch. To keep this template without that host, repoint its
`omp` origin with `deploy/optional/agent-backend-mirror.sh`: the script rewrites
exactly that ConfigMap line, and it does not change the fixed render or the
control plane's own artifact fetch.

## What the carrier must provide

The frozen Agent CLI is musl-linked (omp 19.4.0: interpreter
`/lib/ld-musl-x86_64.so.1`, `NEEDED` `libstdc++.so.6` and
`libc.musl-x86_64.so.1`). The loader resolves those through the musl search
path, so the carrier has to carry them and the libc soname has to be the loader
under another name. The `carrier` job in `pr-check.yml` asserts exactly that
against the pinned digest before a PR merges.

## What each Job pays

Each attempt Job is a fresh Pod and `agent-bin` is an `emptyDir`, not a shared
volume: the per-Pod download happens per task, not once per deployment, so N
tasks booting together make N fetches. Size node capacity, placement and
budgets from measurements on your own link and provider; no timing in this page
is a capacity guarantee. The numbers once recorded here came from an earlier
start-up path that created a probe Job in cluster, and that path no longer
exists.

The attempt's download budget is `FOREMAN_JOB_CLI_BUDGET_BYTES` (default
`536870912`, 512 MiB), shared by both artifacts and their retries; exhausting
it fails the attempt. `FOREMAN_JOB_BOOT_TIMEOUT` bounds one task's boot, and a
missed bound fails that task with `job_boot_timeout`. The start-up self-check
refuses a Job token TTL below boot + task + drain, so raise
`FOREMAN_JOB_TOKEN_TTL` together with the two timeouts.


