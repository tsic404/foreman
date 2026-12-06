package release

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"
)

// elfFixture builds a minimal 64-bit little-endian x86-64 ELF whose only
// program header is PT_INTERP. The verifier reads exactly that header, so the
// fixture needs no loadable segments to exercise the runtime check.
func elfFixture(interpreter string) []byte {
	const (
		headerSize = 64
		phSize     = 56
	)
	body := make([]byte, headerSize+phSize+len(interpreter)+1)
	copy(body[0:4], "\x7fELF")
	body[4] = 2 // ELFCLASS64
	body[5] = 1 // little-endian
	body[6] = 1
	order := binary.LittleEndian
	order.PutUint16(body[16:18], 2)  // ET_EXEC
	order.PutUint16(body[18:20], 62) // EM_X86_64
	order.PutUint32(body[20:24], 1)
	order.PutUint64(body[32:40], headerSize)
	order.PutUint16(body[52:54], headerSize)
	order.PutUint16(body[54:56], phSize)
	order.PutUint16(body[56:58], 1)
	ph := body[headerSize : headerSize+phSize]
	order.PutUint32(ph[0:4], 3) // PT_INTERP
	order.PutUint64(ph[8:16], headerSize+phSize)
	order.PutUint64(ph[32:40], uint64(len(interpreter)+1))
	order.PutUint64(ph[40:48], uint64(len(interpreter)+1))
	copy(body[headerSize+phSize:], interpreter)
	return body
}

// staticELFFixture is the same header without a program interpreter.
func staticELFFixture() []byte {
	body := elfFixture("")
	order := binary.LittleEndian
	order.PutUint16(body[56:58], 0) // e_phnum
	return body
}

func artifactForBody(body []byte, libc string) (Artifact, *fakeFetcher) {
	sum := sha256.Sum256(body)
	url := "https://mirror.test/cli"
	return Artifact{
		Platform: Platform{OS: "linux", Arch: "amd64", Libc: libc},
		URL:      url,
		Digest:   hex.EncodeToString(sum[:]),
		Size:     int64(len(body)),
	}, &fakeFetcher{bodies: map[string][]byte{url: body}}
}

func TestVerifier__AcceptsAnArtifactWhoseRuntimeTheClientPlatformProvides(t *testing.T) {
	for _, tc := range []struct {
		name         string
		body         []byte
		declared     string
		provided     []string
		wantOK       bool
		wantLibc     string
		wantContains string
	}{
		{
			name:     "musl artifact on a carrier that ships musl",
			body:     elfFixture("/lib/ld-musl-x86_64.so.1"),
			declared: "musl",
			provided: []string{"glibc", "musl"},
			wantOK:   true, wantLibc: "musl",
		},
		{
			name:     "glibc artifact on a carrier that ships glibc",
			body:     elfFixture("/lib64/ld-linux-x86-64.so.2"),
			declared: "glibc",
			provided: []string{"glibc", "musl"},
			wantOK:   true, wantLibc: "glibc",
		},
		{
			name:     "static artifact needs no runtime",
			body:     staticELFFixture(),
			provided: []string{"glibc"},
			wantOK:   true, wantLibc: "",
		},
		{
			name:         "musl artifact on a glibc-only carrier",
			body:         elfFixture("/lib/ld-musl-x86_64.so.1"),
			declared:     "musl",
			provided:     []string{"glibc"},
			wantLibc:     "musl",
			wantContains: "does not provide",
		},
		{
			name:         "declared glibc but the bytes link musl",
			body:         elfFixture("/lib/ld-musl-x86_64.so.1"),
			declared:     "glibc",
			provided:     []string{"glibc", "musl"},
			wantLibc:     "musl",
			wantContains: "declares",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			artifact, fetcher := artifactForBody(tc.body, tc.declared)
			verifier := Verifier{Fetcher: fetcher, Libcs: tc.provided}
			got := verifier.Verify(context.Background(), "atlas", artifact)
			if got.OK != tc.wantOK {
				t.Fatalf("OK = %v, want %v (reason %q)", got.OK, tc.wantOK, got.Reason)
			}
			if got.Libc != tc.wantLibc {
				t.Errorf("Libc = %q, want %q", got.Libc, tc.wantLibc)
			}
			if tc.wantContains != "" && !strings.Contains(got.Reason, tc.wantContains) {
				t.Errorf("reason = %q, want it to mention %q", got.Reason, tc.wantContains)
			}
		})
	}
}

func TestSelectDigest__PrefersAPlainEntryThenTheProvidedRuntimes(t *testing.T) {
	digests := map[string]string{
		"linux/amd64":       "plain",
		"linux/amd64/musl":  "musl-build",
		"linux/amd64/glibc": "glibc-build",
	}
	if digest, libc, ok := SelectDigest(digests, "linux/amd64", []string{"glibc", "musl"}); !ok || digest != "plain" || libc != "" {
		t.Fatalf("SelectDigest = %q/%q/%v, want the plain entry", digest, libc, ok)
	}
	delete(digests, "linux/amd64")
	if digest, libc, ok := SelectDigest(digests, "linux/amd64", []string{"glibc", "musl"}); !ok || digest != "glibc-build" || libc != "glibc" {
		t.Fatalf("SelectDigest = %q/%q/%v, want the first provided runtime (glibc)", digest, libc, ok)
	}
	if digest, libc, ok := SelectDigest(digests, "linux/amd64", []string{"musl"}); !ok || digest != "musl-build" || libc != "musl" {
		t.Fatalf("SelectDigest = %q/%q/%v, want the musl entry", digest, libc, ok)
	}
}

func TestSelectDigest__RefusesARuntimeTheDeploymentDoesNotProvide(t *testing.T) {
	digests := map[string]string{"linux/amd64/musl": "musl-build"}
	if digest, libc, ok := SelectDigest(digests, "linux/amd64", []string{"glibc"}); ok {
		t.Fatalf("SelectDigest = %q/%q/%v, want no answer for a glibc-only carrier", digest, libc, ok)
	}
	if _, _, ok := SelectDigest(nil, "linux/amd64", []string{"glibc", "musl"}); ok {
		t.Fatal("an empty release answered a platform")
	}
	if _, _, ok := SelectDigest(digests, "", []string{"musl"}); ok {
		t.Fatal("an empty platform answered a digest")
	}
}

func TestVerifier__LeavesANonLinuxArtifactToThePlatformInspector(t *testing.T) {
	// A 64-bit little-endian Mach-O header for x86-64. The client-runtime
	// families are a Linux carrier concept; a Darwin payload has no ELF
	// interpreter to judge and must not be refused by that check.
	body := make([]byte, 8)
	copy(body[0:4], "\xcf\xfa\xed\xfe")
	binary.LittleEndian.PutUint32(body[4:8], 0x01000007)
	sum := sha256.Sum256(body)
	url := "https://mirror.test/cli-darwin"
	artifact := Artifact{
		Platform: Platform{OS: "darwin", Arch: "amd64"},
		URL:      url,
		Digest:   hex.EncodeToString(sum[:]),
		Size:     int64(len(body)),
	}
	verifier := Verifier{Fetcher: &fakeFetcher{bodies: map[string][]byte{url: body}}, Libcs: []string{"glibc"}}
	got := verifier.Verify(context.Background(), "atlas", artifact)
	if !got.OK {
		t.Fatalf("Verify = %q, want the Darwin artifact accepted", got.Reason)
	}
	if got.Libc != "" {
		t.Errorf("Libc = %q, want no runtime family for a non-Linux payload", got.Libc)
	}
}
