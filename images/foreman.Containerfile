# syntax=docker/dockerfile:1

# Foreman image (deploy/30-foreman.yaml and deploy/40-foreman-gc.yaml). The
# build stages static binaries per platform and buildx sets TARGETARCH for each
# platform of the manifest list. Besides the server it carries the Job-side
# supervisor and foreman-gc: a Job's init container copies the supervisor into
# the rsbx carrier, and the gc DaemonSet runs the collector from this image.
# It also carries the reference Job execution adapters (02-contracts.md
# V2-C29): the init container copies them beside the supervisor, and a
# deployment that supplies its own adapters replaces this image. The Job
# carrier itself is ghcr.io/tsic404/rsbx and carries none of them.
#
# CGO_ENABLED=0: the Go binaries carry no runtime libraries. The bound probe
# does execute the verified Agent CLI payload itself, so the image must carry
# every runtime family a published CLI can link: the client platform includes
# libc, and FOREMAN_JOB_CLIENT_LIBCS defaults to glibc,musl (V2-C20). The base
# is Debian like the pinned rsbx carrier, so a glibc payload runs on the same
# glibc and glibc libstdc++ the Job carrier provides. The musl loader, libc
# and musl libstdc++/libgcc come from an Alpine stage and are placed where
# musl's own search path (/lib, /usr/lib) finds them; Debian's glibc keeps its
# multiarch libraries, which glibc resolves first. A musl-keyed payload still
# runs exactly as it did on the previous Alpine base.
ARG BASE_IMAGE=debian:trixie-slim

FROM alpine:3.20 AS musl-runtime
RUN apk add --no-cache libstdc++

# glibc-cxx-probe compiles a C++ payload against the same Debian base the final
# image uses. The RUN below executes it there, so a final image that lost the
# glibc loader or libstdc++ fails the build instead of failing bound
# verification in production. The probe stage is discarded; only its binary is
# bind-mounted for that one check.
FROM ${BASE_IMAGE} AS glibc-cxx-probe
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends g++; \
    rm -rf /var/lib/apt/lists/*; \
    printf '%s\n' \
        '#include <iostream>' \
        '#include <string>' \
        'int main(int argc, char** argv) {' \
        '    std::string arg = argc > 1 ? argv[1] : "";' \
        '    if (arg == "--version") { std::cout << "omp/1.0.0" << std::endl; return 0; }' \
        '    if (arg == "models") { std::cout << "--json --no-extensions" << std::endl; return 0; }' \
        '    return 1;' \
        '}' > /probe.cc; \
    g++ -O2 -o /probe /probe.cc; \
    /probe --version

# The fixed Job's daemon execs git itself, and the pinned rsbx carrier carries
# no git (the Carrier runtime job in pr-check.yml records that). The Job
# therefore ships its own git tree. The carrier is an Alpine musl runtime, so
# this stage is Alpine whatever the control-plane base becomes: it collects the
# binary, its subcommands and the libraries they need for that musl runtime.
# The Job's init container copies the tree into the runtime volume;
# internal/jobgit routes only the daemon's own calls into it.
#
# Alpine wires the tree's programs to a sibling bin/git. In the Job that name is
# the wrapper (PATH's git), so a program that still names it runs the wrapper
# instead of the real binary, and the carrier, which carries no git, answers the
# exec with nothing. Every program is therefore pointed at git.real: the tree
# resolves its own subcommands and transport helpers locally, never through PATH
# and never through a binary the carrier does not have. The two checks after the
# retarget fail the build if a program escapes the tree again.
FROM alpine:3.20 AS jobgit
RUN set -eux; \
    apk add --no-cache git; \
    mkdir -p /out/bin /out/libexec /out/lib; \
    cp /usr/bin/git /out/bin/git.real; \
    cp -a /usr/libexec/git-core /out/libexec/git-core; \
    for program in /out/libexec/git-core/*; do \
      if [ -L "$program" ] && [ "$(readlink "$program")" = "../../bin/git" ]; then \
        ln -sfn ../../bin/git.real "$program"; \
      fi; \
    done; \
    test "$(readlink -f /out/libexec/git-core/git-index-pack)" = /out/bin/git.real; \
    test "$(readlink -f /out/libexec/git-core/git-upload-pack)" = /out/bin/git.real; \
    cp -aL /usr/lib/. /out/lib/; \
    cp -aL /lib/. /out/lib/


FROM ${BASE_IMAGE}

ARG TARGETARCH

RUN set -eux; \
    case "$TARGETARCH" in amd64 | arm64) ;; *) echo "unsupported TARGETARCH=$TARGETARCH" >&2; exit 1 ;; esac; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates libstdc++6; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd -g 1000 foreman; \
    useradd -u 1000 -g 1000 -M -d /home/foreman -s /usr/sbin/nologin foreman

# The musl runtime goes to musl's search path; the glibc loader never reads
# those directories before its own multiarch entries.
COPY --from=musl-runtime /lib/ld-musl-*.so.1 /lib/
COPY --from=musl-runtime /lib/libc.musl-*.so.1 /lib/
COPY --from=musl-runtime /usr/lib/libstdc++* /usr/lib/
COPY --from=musl-runtime /usr/lib/libgcc_s.so.1 /usr/lib/

# The final image executes the glibc C++ command surface the bound probe reads
# (the exact version and the listing flags), and the musl loader resolves the
# musl C++ runtime: both published runtime families are proven in the image
# that will run the bound probe, on every target platform.
RUN --mount=type=bind,from=glibc-cxx-probe,source=/probe,target=/tmp/glibc-cxx-probe \
    set -eux; \
    /tmp/glibc-cxx-probe --version | grep -qx 'omp/1.0.0'; \
    /tmp/glibc-cxx-probe models ls --help | grep -q -- '--json'; \
    /tmp/glibc-cxx-probe models ls --help | grep -q -- '--no-extensions'

RUN set -eux; \
    /lib/ld-musl-*.so.1 --list /usr/lib/libstdc++.so.6 | grep -q 'libc.musl-'

COPY foreman-linux-${TARGETARCH} /usr/local/bin/foreman
COPY foreman-job-linux-${TARGETARCH} /usr/local/bin/foreman-job
COPY foreman-gc-linux-${TARGETARCH} /usr/local/bin/foreman-gc
COPY foreman-job-cli-linux-${TARGETARCH} /usr/local/bin/foreman-job-cli
COPY rsbx-remote-linux-${TARGETARCH} /usr/local/bin/rsbx-remote
COPY foreman-job-register-linux-${TARGETARCH} /usr/local/bin/foreman-job-register
COPY foreman-job-runner-linux-${TARGETARCH} /usr/local/bin/foreman-job-runner
COPY foreman-job-slots-linux-${TARGETARCH} /usr/local/bin/foreman-job-slots
COPY foreman-job-git-linux-${TARGETARCH} /usr/local/bin/foreman-job-git
COPY --from=jobgit /out /usr/local/lib/foreman-git

USER 1000:1000
ENTRYPOINT ["/usr/local/bin/foreman"]
