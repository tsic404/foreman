package discovery

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ompScript writes an executable that behaves like the omp CLI surface the
// adapter verifies: it reports one exact version, declares the JSON listing
// flags in its help, and answers a model listing on the fixed command.
func ompScript(t *testing.T, version, listing string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "omp")
	body := "#!/bin/sh\n" +
		"if [ \"$1\" = \"--version\" ]; then echo '" + version + "'; exit 0; fi\n" +
		"if [ \"$1\" = \"models\" ] && [ \"$3\" = \"--help\" ]; then echo 'models ls [--json] [--no-extensions]'; exit 0; fi\n" +
		"if [ \"$1\" = \"models\" ]; then\n" +
		"  if [ \"$5\" = \"--config\" ]; then printf '%s' \"$6\" > \"$HOME/config-arg\"; fi\n" +
		"  printf '%s' '" + listing + "'\n" +
		"  exit 0\n" +
		"fi\n" +
		"exit 2\n"
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write the omp fixture: %v", err)
	}
	return path
}

// TestOMPProbe__VerifiesTheCommandSurfaceAndListingSchema covers the global
// probe: the version and the flags the parser depends on are both required,
// and a sample listing that is not the verified schema is refused.
func TestOMPProbe__VerifiesTheCommandSurfaceAndListingSchema(t *testing.T) {
	good := ompScript(t, "omp/1.4.2", `{"provider":"omp","models":[{"id":"m1"}]}`)
	adapter := NewOMPAdapter(good)
	if adapter.Name() != "omp" || len(adapter.Kinds()) != 1 || adapter.Kinds()[0] != KindModels {
		t.Fatalf("adapter identity = %q %+v", adapter.Name(), adapter.Kinds())
	}
	if !adapter.RequiresBoundInputs() {
		t.Fatal("the omp adapter must run from the request's verified CLI")
	}
	if err := adapter.Probe(context.Background()); err != nil {
		t.Fatalf("Probe: %v", err)
	}

	if err := NewOMPAdapter("").Probe(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "no global omp probe binary") {
		t.Fatalf("empty binary probe = %v, want the no-global-binary refusal", err)
	}

	for _, tc := range []struct {
		name    string
		version string
		listing string
		want    string
	}{
		{name: "unparseable version", version: "garbage", listing: `[]`, want: "verified format"},
		{name: "schema mismatch", version: "omp/1.4.2", listing: `{"models":"x"}`, want: "verified schema"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := ompScript(t, tc.version, tc.listing)
			err := NewOMPAdapter(path).Probe(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Probe = %v, want a refusal containing %q", err, tc.want)
			}
		})
	}

	missingFlags := filepath.Join(t.TempDir(), "omp")
	body := "#!/bin/sh\n" +
		"if [ \"$1\" = \"--version\" ]; then echo 'omp/1.0.0'; exit 0; fi\n" +
		"if [ \"$1\" = \"models\" ]; then echo 'no listing flags'; exit 0; fi\n"
	if err := os.WriteFile(missingFlags, []byte(body), 0o755); err != nil {
		t.Fatalf("write the flag-less fixture: %v", err)
	}
	if err := NewOMPAdapter(missingFlags).Probe(context.Background()); err == nil ||
		!strings.Contains(err.Error(), "JSON listing flags") {
		t.Fatalf("Probe = %v, want the missing-flags refusal", err)
	}
}

// TestOMPEnumerate__UsesTheBoundCLIAndConfig asserts the execution contract: the
// fixed command runs the request's verified binary and passes the exact config
// revision, and the outcome is the normalized listing class.
func TestOMPEnumerate__UsesTheBoundCLIAndConfig(t *testing.T) {
	binary := ompScript(t, "omp/1.4.2",
		`{"provider":"omp","models":[{"id":"m1"},{"id":"m2","provider":"other","version":"2"}]}`)
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(configPath, []byte(`{"provider":"omp"}`), 0o400); err != nil {
		t.Fatalf("write the config: %v", err)
	}
	adapter := NewOMPAdapter("")
	outcome, err := adapter.Enumerate(context.Background(), Call{
		Kind: KindModels, Dir: dir, BinaryPath: binary, ConfigPath: configPath,
	})
	if err != nil {
		t.Fatalf("Enumerate: %v", err)
	}
	if outcome.Class != ClassNonEmpty || outcome.Provider != "omp" || len(outcome.Models) != 2 {
		t.Fatalf("outcome = %+v, want the two-model success", outcome)
	}
	if outcome.Models[1].Provider != "other" || outcome.Models[1].Version != "2" {
		t.Fatalf("models = %+v, want the entry's own provider and version", outcome.Models)
	}
	recorded, err := os.ReadFile(filepath.Join(dir, "config-arg"))
	if err != nil || string(recorded) != configPath {
		t.Fatalf("--config argument = %q, %v; want %q", recorded, err, configPath)
	}

	empty := ompScript(t, "omp/1.4.2", `{"provider":"omp","models":[]}`)
	outcome, err = adapter.Enumerate(context.Background(), Call{
		Kind: KindModels, Dir: t.TempDir(), BinaryPath: empty,
	})
	if err != nil || outcome.Class != ClassEmpty || len(outcome.Models) != 0 {
		t.Fatalf("empty listing = %+v, %v; want a legal empty success", outcome, err)
	}
}

// TestOMPEnumerate__RefusesUnusableInputs keeps an unsupported kind, a missing
// verified CLI and a broken listing from becoming a success.
func TestOMPEnumerate__RefusesUnusableInputs(t *testing.T) {
	adapter := NewOMPAdapter("")
	outcome, err := adapter.Enumerate(context.Background(), Call{Kind: KindCapabilities})
	if err != nil || outcome.Class != ClassUnsupported {
		t.Fatalf("capabilities = %+v, %v; want unsupported", outcome, err)
	}
	outcome, err = adapter.Enumerate(context.Background(), Call{Kind: KindModels, Dir: t.TempDir()})
	if err != nil || outcome.Class != ClassUnsupported ||
		!strings.Contains(outcome.Detail, "artifact is not available") {
		t.Fatalf("missing binary = %+v, %v; want unsupported", outcome, err)
	}
	failing := filepath.Join(t.TempDir(), "omp")
	if err := os.WriteFile(failing, []byte("#!/bin/sh\nexit 3\n"), 0o755); err != nil {
		t.Fatalf("write the failing fixture: %v", err)
	}
	if _, err := adapter.Enumerate(context.Background(), Call{
		Kind: KindModels, Dir: t.TempDir(), BinaryPath: failing,
	}); err == nil || !strings.Contains(err.Error(), "exited unsuccessfully") {
		t.Fatalf("failing listing = %v, want the exit refusal", err)
	}
	silent := filepath.Join(t.TempDir(), "omp")
	if err := os.WriteFile(silent, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write the silent fixture: %v", err)
	}
	if _, err := adapter.Enumerate(context.Background(), Call{
		Kind: KindModels, Dir: t.TempDir(), BinaryPath: silent,
	}); err == nil || !strings.Contains(err.Error(), "no JSON") {
		t.Fatalf("silent listing = %v, want the empty-output refusal", err)
	}
}

// TestUnsupportedAdapter__AnswersUnsupportedNeverAnEmptyList pins the explicit
// refusal shape an unverified backend must carry.
func TestUnsupportedAdapter__AnswersUnsupportedNeverAnEmptyList(t *testing.T) {
	adapter := NewUnsupportedAdapter("codex", "the command surface is not verified")
	if adapter.Name() != "codex" {
		t.Fatalf("Name = %q", adapter.Name())
	}
	kinds := adapter.Kinds()
	if len(kinds) != 2 || kinds[0] != KindModels || kinds[1] != KindCapabilities {
		t.Fatalf("Kinds = %+v", kinds)
	}
	outcome, err := adapter.Enumerate(context.Background(), Call{Kind: KindModels})
	if err != nil {
		t.Fatalf("Enumerate: %v", err)
	}
	if outcome.Class != ClassUnsupported || outcome.Detail != "the command surface is not verified" {
		t.Fatalf("outcome = %+v, want the declared refusal", outcome)
	}
}

// TestLimitedWriter__RefusesOutputPastTheBound protects the control plane's
// memory from a misbehaving adapter.
func TestLimitedWriter__RefusesOutputPastTheBound(t *testing.T) {
	var buffer bytes.Buffer
	writer := &limitedWriter{writer: &buffer, remaining: 4}
	if n, err := writer.Write([]byte("abcd")); err != nil || n != 4 {
		t.Fatalf("write = %d, %v", n, err)
	}
	if _, err := writer.Write([]byte("e")); err == nil {
		t.Fatalf("overflow write = %v, want a refusal", err)
	}
	if buffer.String() != "abcd" {
		t.Fatalf("buffer = %q, want only the accepted prefix", buffer.String())
	}
}
