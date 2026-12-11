// Repo-side guard, not a design case: it pins the control-plane image's
// runtime dependency. The bound probe executes the verified Agent CLI payload
// in the control plane (cmd/foreman/startup_discovery.go), and a published
// release may select a glibc- or musl-keyed artifact (V2-C20 includes libc in
// the platform). The image therefore has to carry both families: Debian's
// glibc plus glibc libstdc++ for the glibc payload, and the musl loader, libc
// and musl libstdc++ for the musl payload. An image missing one writes that
// artifact and then fails at the dynamic loader: no version, no declaration,
// adapter never trusted. Registered in acceptanceFixtures, so the census does
// not count this file as a design case's evidence.
package acceptance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestForemanImageCarriesThePublishedCLIRuntimes(t *testing.T) {
	path := filepath.Join("..", "..", "images", "foreman.Containerfile")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}

	// Only non-comment instructions count: a commented-out install is not a
	// delivered library, and neither is a line that merely names it.
	var instructions []string
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		instructions = append(instructions, trimmed)
	}
	joined := strings.Join(instructions, "\n")

	// Glibc family: the base must carry the loader, and the C++ runtime a
	// glibc-keyed omp payload needs.
	if !strings.Contains(joined, "ARG BASE_IMAGE=debian:") {
		t.Fatal("images/foreman.Containerfile does not build on a Debian base: a glibc-keyed published Agent CLI needs the glibc loader the bound probe executes it with")
	}
	if !strings.Contains(joined, "libstdc++6") {
		t.Fatal("images/foreman.Containerfile does not install libstdc++6: a glibc-keyed omp payload links the glibc C++ runtime, so the bound probe would fail at the loader")
	}

	// Musl family: the loader, its libc soname and the C++ runtime have to be
	// copied into the image, not merely named.
	for _, file := range []string{"/lib/ld-musl-", "/lib/libc.musl-", "/usr/lib/libstdc++"} {
		if !strings.Contains(joined, "COPY --from=musl-runtime "+file) {
			t.Fatalf("images/foreman.Containerfile does not copy %s from the musl stage: a musl-keyed published Agent CLI would fail at the loader in the bound probe", file)
		}
	}

	// The local entry point must pass the same base the Containerfile expects:
	// README's `make build-foreman-image` forwards this default as a build arg.
	makefile, err := os.ReadFile(filepath.Join("..", "..", "Makefile"))
	if err != nil {
		t.Fatalf("read Makefile: %v", err)
	}
	if !strings.Contains(string(makefile), "BASE_IMAGE ?= debian:") {
		t.Fatal("Makefile's default BASE_IMAGE does not match the Debian base: make build-foreman-image would override the Containerfile and fail at apt-get")
	}

	// The image build itself must execute a glibc C++ payload: an image that
	// loses the loader or libstdc++ has to fail CI, not production trust.
	if !strings.Contains(joined, "from=glibc-cxx-probe") {
		t.Fatal("images/foreman.Containerfile has no glibc C++ execution check: the bound probe's runtime would only be proven in production")
	}
}
