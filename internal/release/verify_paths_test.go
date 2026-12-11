package release

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// failingArtifactCache reports a write failure so the verifier's "only a
// retrievable payload may be published" clause is observable.
type failingArtifactCache struct {
	err error
}

func (c failingArtifactCache) Put(context.Context, string, string, []byte) error { return c.err }
func (c failingArtifactCache) Get(context.Context, string, string) ([]byte, bool, error) {
	return nil, false, c.err
}

// TestHTTPFetcher__FetchesAWithinBoundBodyAndRejectsUntrustedURLs covers the
// controlled-source fetcher's accepted request and every URL it refuses.
func TestHTTPFetcher__FetchesAWithinBoundBodyAndRejectsUntrustedURLs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("payload"))
	}))
	defer server.Close()

	fetcher := NewHTTPFetcher()
	body, err := fetcher.Fetch(context.Background(), server.URL, 64)
	if err != nil || string(body) != "payload" {
		t.Fatalf("Fetch = %q, %v, want the served body", body, err)
	}
	if _, err := fetcher.Fetch(context.Background(), "not a url", 64); err == nil || !strings.Contains(err.Error(), "not absolute") {
		t.Fatalf("relative url err = %v", err)
	}
	if _, err := fetcher.Fetch(context.Background(), "file://example.test/x", 64); err == nil || !strings.Contains(err.Error(), "must be http(s)") {
		t.Fatalf("file url err = %v", err)
	}
	if _, err := fetcher.Fetch(context.Background(), "http://user:pass@example.test/x", 64); err == nil || !strings.Contains(err.Error(), "credentials") {
		t.Fatalf("credential url err = %v", err)
	}
	if _, err := fetcher.Fetch(context.Background(), server.URL, 4); err == nil || !strings.Contains(err.Error(), "exceeds the 4 byte") {
		t.Fatalf("over-bound err = %v", err)
	}

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer broken.Close()
	if _, err := fetcher.Fetch(context.Background(), broken.URL, 64); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("status err = %v", err)
	}

	small := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer small.Close()
	bounded := NewHTTPFetcher()
	bounded.MaxBytes = 4
	if _, err := bounded.Fetch(context.Background(), server.URL, 0); err == nil || !strings.Contains(err.Error(), "exceeds the 4 byte") {
		t.Fatalf("MaxBytes err = %v", err)
	}
	unbounded := NewHTTPFetcher()
	unbounded.MaxBytes = 0
	if body, err := unbounded.Fetch(context.Background(), small.URL, 0); err != nil || string(body) != "ok" {
		t.Fatalf("default bound Fetch = %q, %v", body, err)
	}
}

// TestHTTPFetcher__RefusesUntrustedRedirects covers the redirect policy: a
// non-http target, a credential-bearing target and a redirect loop.
func TestHTTPFetcher__RefusesUntrustedRedirects(t *testing.T) {
	t.Run("non-http", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "ftp://example.test/x", http.StatusFound)
		}))
		defer server.Close()
		if _, err := NewHTTPFetcher().Fetch(context.Background(), server.URL, 64); err == nil || !strings.Contains(err.Error(), "non-http") {
			t.Fatalf("err = %v, want the non-http redirect refusal", err)
		}
	})

	t.Run("credentials", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://user:pass@example.test/x", http.StatusFound)
		}))
		defer server.Close()
		if _, err := NewHTTPFetcher().Fetch(context.Background(), server.URL, 64); err == nil || !strings.Contains(err.Error(), "credentials") {
			t.Fatalf("err = %v, want the credential redirect refusal", err)
		}
	})

	t.Run("loop", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var step int
			_, _ = fmt.Sscanf(strings.TrimPrefix(r.URL.Path, "/step/"), "%d", &step)
			http.Redirect(w, r, fmt.Sprintf("/step/%d", step+1), http.StatusFound)
		}))
		defer server.Close()
		if _, err := NewHTTPFetcher().Fetch(context.Background(), server.URL+"/step/0", 64); err == nil || !strings.Contains(err.Error(), "too many times") {
			t.Fatalf("err = %v, want the redirect cap", err)
		}
	})
}

// TestElfInterpreter__ReadsTheRuntimeOrRefusesAnUnreadableHeader covers the
// program-interpreter parser, including static payloads and unknown loaders.
func TestElfInterpreter__ReadsTheRuntimeOrRefusesAnUnreadableHeader(t *testing.T) {
	mutate := func(body []byte, edit func([]byte)) []byte {
		out := append([]byte(nil), body...)
		edit(out)
		return out
	}
	glibc := "/lib64/ld-linux-x86-64.so.2"
	musl := "/lib/ld-musl-x86_64.so.1"
	truncatedHeaders := mutate(elfFixture(glibc), func(body []byte) {
		binary.LittleEndian.PutUint16(body[56:58], 10)
	})
	interpreter := elfFixture(glibc)

	cases := []struct {
		name       string
		body       []byte
		wantLibc   string
		wantInterp string
		wantErr    string
	}{
		{name: "not an ELF", body: []byte("hi"), wantErr: "not an ELF executable"},
		{name: "not 64-bit", body: mutate(elfFor("amd64"), func(body []byte) { body[4] = 1 }), wantErr: "not a 64-bit ELF executable"},
		{name: "unreadable encoding", body: mutate(elfFor("amd64"), func(body []byte) { body[5] = 3 }), wantErr: "data encoding is not readable"},
		{name: "static", body: elfFor("amd64")},
		{name: "truncated headers", body: truncatedHeaders, wantErr: "program headers are truncated"},
		{name: "truncated interpreter", body: interpreter[:len(interpreter)-4], wantErr: "program interpreter is truncated"},
		{name: "unknown loader", body: elfFixture("/opt/weird/loader"), wantLibc: "unknown", wantInterp: "/opt/weird/loader"},
		{name: "glibc", body: interpreter, wantLibc: "glibc", wantInterp: glibc},
		{name: "musl", body: elfFixture(musl), wantLibc: "musl", wantInterp: musl},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			libc, gotInterp, err := elfInterpreter(tc.body)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || libc != tc.wantLibc || gotInterp != tc.wantInterp {
				t.Fatalf("elfInterpreter = %q %q %v, want %q %q", libc, gotInterp, err, tc.wantLibc, tc.wantInterp)
			}
		})
	}

	if got := libcOf("ld-elf.so.1"); got != "glibc" {
		t.Fatalf("libcOf(ld-elf.so.1) = %q", got)
	}
	if got := libcOf("/usr/lib/ld64.so.2"); got != "glibc" {
		t.Fatalf("libcOf(ld64.so.2) = %q", got)
	}
	if got := describeLibc("", ""); got != "no runtime (static)" {
		t.Fatalf("describeLibc(empty) = %q", got)
	}
}

// TestVerifier__FailsClosedForEveryVerificationMismatch covers each check that
// stands between a download and a publishable verification record.
func TestVerifier__FailsClosedForEveryVerificationMismatch(t *testing.T) {
	amd64 := elfFor("amd64")
	ctx := context.Background()

	t.Run("no fetcher", func(t *testing.T) {
		artifact, _ := artifactForBody(amd64, "")
		verification := Verifier{}.Verify(ctx, "atlas", artifact)
		if verification.OK || verification.Reason != "no artifact fetcher is wired" {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("download failure", func(t *testing.T) {
		artifact, _ := artifactForBody(amd64, "")
		verification := Verifier{Fetcher: &fakeFetcher{}}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "download failed") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("digest mismatch", func(t *testing.T) {
		artifact, fetcher := artifactForBody(amd64, "")
		artifact.Digest = digestOf([]byte("other"))
		verification := Verifier{Fetcher: fetcher}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "sha256 does not match") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("size mismatch", func(t *testing.T) {
		artifact, fetcher := artifactForBody(amd64, "")
		artifact.Size++
		verification := Verifier{Fetcher: fetcher}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "registered") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("not an executable", func(t *testing.T) {
		artifact, fetcher := artifactForBody([]byte("plain text payload"), "")
		verification := Verifier{Fetcher: fetcher}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "not an ELF executable") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("declared libc mismatch", func(t *testing.T) {
		artifact, fetcher := artifactForBody(elfFixture("/lib/ld-musl-x86_64.so.1"), "glibc")
		verification := Verifier{Fetcher: fetcher}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "artifact links musl") || !strings.Contains(verification.Reason, "declares") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("deployment lacks the runtime", func(t *testing.T) {
		artifact, fetcher := artifactForBody(elfFixture("/lib/ld-musl-x86_64.so.1"), "")
		verification := Verifier{Fetcher: fetcher, Libcs: []string{"glibc"}}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "does not provide") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("cache write failure", func(t *testing.T) {
		artifact, fetcher := artifactForBody(amd64, "")
		verification := Verifier{Fetcher: fetcher, Cache: failingArtifactCache{err: errors.New("disk full")}}.Verify(ctx, "atlas", artifact)
		if verification.OK || !strings.Contains(verification.Reason, "could not be cached") {
			t.Fatalf("verification = %+v", verification)
		}
	})

	t.Run("undeclared runtime is accepted", func(t *testing.T) {
		artifact, fetcher := artifactForBody(elfFixture("/lib/ld-musl-x86_64.so.1"), "")
		verification, body := Verifier{Fetcher: fetcher}.VerifyBytes(ctx, "atlas", artifact)
		if !verification.OK || verification.Libc != "musl" || len(body) == 0 {
			t.Fatalf("verification = %+v, want the musl artifact accepted", verification)
		}
	})
}

// machoFixture builds the minimal 64-bit Mach-O header the inspector reads.
func machoFixture(cputype uint32) []byte {
	body := make([]byte, 8)
	copy(body, []byte{0xcf, 0xfa, 0xed, 0xfe})
	binary.LittleEndian.PutUint32(body[4:8], cputype)
	return body
}

// TestExecutableMachine__RejectsWrongArchitecturesAndUnknownContainers covers
// the container sniffing that keeps a mislabelled artifact out of a release.
func TestExecutableMachine__RejectsWrongArchitecturesAndUnknownContainers(t *testing.T) {
	if machine, err := elfMachine(elfFor("amd64"), "amd64"); err != nil || machine != "x86-64" {
		t.Fatalf("elfMachine(amd64) = %q, %v", machine, err)
	}
	if machine, err := elfMachine(elfFor("arm64"), "arm64"); err != nil || machine != "aarch64" {
		t.Fatalf("elfMachine(arm64) = %q, %v", machine, err)
	}
	if machine, err := elfMachine(elfFor("amd64"), "arm64"); err == nil || machine != "x86-64" || !strings.Contains(err.Error(), "not aarch64") {
		t.Fatalf("wrong elf machine = %q, %v", machine, err)
	}
	if _, err := elfMachine([]byte("short"), "amd64"); err == nil || !strings.Contains(err.Error(), "not an ELF executable") {
		t.Fatalf("short elf err = %v", err)
	}
	if _, err := elfMachine(make([]byte, 64), "amd64"); err == nil || !strings.Contains(err.Error(), "not an ELF executable") {
		t.Fatalf("non-ELF err = %v", err)
	}
	if _, err := elfMachine(mutateByte(elfFor("amd64"), 4, 1), "amd64"); err == nil || !strings.Contains(err.Error(), "not a 64-bit") {
		t.Fatalf("32-bit elf err = %v", err)
	}
	if _, err := elfMachine(mutateByte(elfFor("amd64"), 5, 3), "amd64"); err == nil || !strings.Contains(err.Error(), "data encoding") {
		t.Fatalf("encoding err = %v", err)
	}
	unsupported := elfFor("amd64")
	binary.LittleEndian.PutUint16(unsupported[18:20], 999)
	if _, err := elfMachine(unsupported, "amd64"); err == nil || !strings.Contains(err.Error(), "not a supported architecture") {
		t.Fatalf("unknown machine err = %v", err)
	}
	if _, err := elfMachine(elfFor("amd64"), "riscv64"); err == nil || !strings.Contains(err.Error(), "no ELF mapping") {
		t.Fatalf("unknown arch err = %v", err)
	}

	if machine, err := machoMachine(machoFixture(0x01000007), "amd64"); err != nil || machine != "x86-64" {
		t.Fatalf("machoMachine(amd64) = %q, %v", machine, err)
	}
	if machine, err := machoMachine(machoFixture(0x0100000c), "arm64"); err != nil || machine != "aarch64" {
		t.Fatalf("machoMachine(arm64) = %q, %v", machine, err)
	}
	if machine, err := machoMachine(machoFixture(0x0100000c), "amd64"); err == nil || machine != "aarch64" {
		t.Fatalf("wrong macho machine = %q, %v", machine, err)
	}
	if _, err := machoMachine([]byte("short"), "amd64"); err == nil || !strings.Contains(err.Error(), "not a Mach-O") {
		t.Fatalf("short macho err = %v", err)
	}
	if _, err := machoMachine(make([]byte, 8), "amd64"); err == nil || !strings.Contains(err.Error(), "not a 64-bit Mach-O") {
		t.Fatalf("non-Mach-O err = %v", err)
	}
	if _, err := machoMachine(machoFixture(0x123), "amd64"); err == nil || !strings.Contains(err.Error(), "not a supported architecture") {
		t.Fatalf("unknown cputype err = %v", err)
	}
	if _, err := machoMachine(machoFixture(0x01000007), "riscv64"); err == nil || !strings.Contains(err.Error(), "no Mach-O mapping") {
		t.Fatalf("unknown macho arch err = %v", err)
	}

	if machine, err := executableMachine(machoFixture(0x01000007), Platform{OS: "darwin", Arch: "amd64"}); err != nil || machine != "x86-64" {
		t.Fatalf("executableMachine(darwin) = %q, %v", machine, err)
	}
	if _, err := executableMachine(elfFor("amd64"), Platform{OS: "windows", Arch: "amd64"}); err == nil || !strings.Contains(err.Error(), "no platform inspector") {
		t.Fatalf("unknown OS err = %v", err)
	}
	if _, err := executableMachine(elfFor("amd64"), Platform{OS: "linux", Arch: "arm64"}); err == nil || !strings.Contains(err.Error(), "not aarch64") {
		t.Fatalf("wrong platform arch err = %v", err)
	}
}

func mutateByte(body []byte, offset int, value byte) []byte {
	out := append([]byte(nil), body...)
	out[offset] = value
	return out
}
