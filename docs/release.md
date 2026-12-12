# Releasing the Foreman image

The repository publishes one image, `foreman`, as a multi-platform manifest list
(`linux/amd64` + `linux/arm64`) through `.github/workflows/build-foreman.yml`:
a `v*.*.*` tag push publishes exactly `foreman:v<X.Y.Z>` and never touches
`latest`, every other run publishes `foreman:latest`. It carries the server, the
Job-side supervisor, `foreman-gc` and the reference Job execution adapters
(`foreman-job-cli`, `rsbx-remote`, `foreman-job-register`, `foreman-job-runner`,
`foreman-job-slots`). `.github/workflows/` is the whole release path.

`make build-foreman-image` is the single-platform local equivalent
(`ARCH=` picks the platform; `CONTAINER_TOOL` picks docker or podman). The
Makefile builds and tags locally — it never pushes, publishes or stamps a
release.

Outside the release path, a pull request into `main` is checked by
`pr-check.yml`:

| Job | What it decides |
|---|---|
| `check` | `go build ./...`, the acceptance-matrix census, and `go test -race ./...` |
| `coverage` | statement coverage of `./cmd/...` and `./internal/...` is at least 80% (test-support packages excluded); a failing test also fails the job |
| `image` | the Containerfile builds for both platforms; nothing is pushed (`--output type=cacheonly`) |
| `carrier` | the pinned rsbx digest is the code default and the carrier still carries the musl runtime its CLIs link |

The check workflow is read-only: `contents: read`, no registry login, and no
step can deliver an image.

## Version semantics

- A tag push reserves the version tag for the image built from that tag; that
  is the rollback path.
- Every other run (a `main` push, or a manual dispatch) publishes `latest` and
  no version tag.
- The Deployment references the image by movable tag; `deploy/` is never
  backfilled from a release record.
