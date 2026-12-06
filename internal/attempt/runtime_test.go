package attempt

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// elfWithInterpreter builds a minimal 64-bit little-endian x86-64 ELF whose
// only program header is PT_INTERP. An empty interpreter yields a static ELF.
func elfWithInterpreter(interpreter string) []byte {
	const (
		headerSize = 64
		phSize     = 56
	)
	programs := uint16(1)
	body := make([]byte, headerSize+phSize+len(interpreter)+1)
	if interpreter == "" {
		programs = 0
		body = body[:headerSize]
	}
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
	order.PutUint16(body[56:58], programs)
	if programs == 0 {
		return body
	}
	ph := body[headerSize : headerSize+phSize]
	order.PutUint32(ph[0:4], 3) // PT_INTERP
	order.PutUint64(ph[8:16], headerSize+phSize)
	order.PutUint64(ph[32:40], uint64(len(interpreter)+1))
	order.PutUint64(ph[40:48], uint64(len(interpreter)+1))
	copy(body[headerSize+phSize:], interpreter)
	return body
}

func writeCLI(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "agent")
	if err := os.WriteFile(path, body, 0o755); err != nil {
		t.Fatalf("write the fixture artifact: %v", err)
	}
	return path
}

func TestVerifyRuntime__RefusesAnArtifactWhoseLoaderTheJobDoesNotCarry(t *testing.T) {
	path := writeCLI(t, elfWithInterpreter("/nonexistent/ld-musl-x86_64.so.1"))
	err := verifyRuntime(CLI{Kind: KindAgent, LibC: "musl"}, Artifact{Kind: KindAgent, Path: path})
	if err == nil {
		t.Fatal("a missing loader passed preparation: the Job would fail at the session start instead")
	}
	if !strings.Contains(err.Error(), "does not provide") || !strings.Contains(err.Error(), "/nonexistent/ld-musl-x86_64.so.1") {
		t.Fatalf("err = %v, want it to name the missing loader", err)
	}
}

func TestVerifyRuntime__AcceptsTheLoaderTheJobCarries(t *testing.T) {
	loader := filepath.Join(t.TempDir(), "ld-musl-x86_64.so.1")
	if err := os.WriteFile(loader, []byte("loader"), 0o755); err != nil {
		t.Fatalf("write the loader fixture: %v", err)
	}
	path := writeCLI(t, elfWithInterpreter(loader))
	if err := verifyRuntime(CLI{Kind: KindAgent, LibC: "musl"}, Artifact{Kind: KindAgent, Path: path}); err != nil {
		t.Fatalf("verifyRuntime = %v, want the carried loader accepted", err)
	}
}

func TestVerifyRuntime__AcceptsAStaticArtifact(t *testing.T) {
	path := writeCLI(t, elfWithInterpreter(""))
	if err := verifyRuntime(CLI{Kind: KindMultica}, Artifact{Kind: KindMultica, Path: path}); err != nil {
		t.Fatalf("verifyRuntime = %v, want a static artifact accepted without a loader", err)
	}
}

func TestVerifyRuntime__RefusesBytesThatAreNotAnELF(t *testing.T) {
	path := writeCLI(t, []byte("not an executable"))
	if err := verifyRuntime(CLI{Kind: KindAgent}, Artifact{Kind: KindAgent, Path: path}); err == nil {
		t.Fatal("a non-ELF artifact passed preparation")
	}
}
