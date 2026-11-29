package testinfra

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const stateKubectlStub = `#!/bin/sh
set -eu
case " $* " in
*" get deploy $TEST_MULTICA_INSTANCE -o json "*)
	printf '{"spec":{"selector":{"matchLabels":{"app.kubernetes.io/name":"foreman"}}}}'
	;;
*" get pod -l app.kubernetes.io/name=foreman -o name "*)
	printf 'pod/foreman-new\n'
	;;
*" exec -i pod/foreman-new -- tar "*)
	cat >"$STUB_STATE/restored"
	;;
*)
	exit 1
	;;
esac
`

// runLibFunction sources lib.sh and runs one function against a sandbox whose
// kubectl is the stub above. It is the honest seam for the snapshot checks:
// the point under test is the shell predicate, not a Kubernetes call.
func runLibFunction(t *testing.T, dir, call string, env map[string]string) (string, error) {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	binDir := filepath.Join(dir, "bin")
	homeDir := filepath.Join(dir, "home")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(homeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, filepath.Join(binDir, "kubectl"), stateKubectlStub)
	lib, err := os.ReadFile(filepath.Join(libDir, "lib.sh"))
	if err != nil {
		t.Fatalf("read lib.sh: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lib.sh"), lib, 0o600); err != nil {
		t.Fatal(err)
	}
	driver := filepath.Join(dir, "driver.sh")
	if err := os.WriteFile(driver, []byte(". \"$LIB\"\n"+call+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	stubEnv := map[string]string{
		"LIB":                               filepath.Join(dir, "lib.sh"),
		"STUB_STATE":                        filepath.Join(dir, "state"),
		"TEST_MULTICA_INSTANCE_NS":          "foreman",
		"TEST_MULTICA_INSTANCE":             "foreman",
		"TEST_MULTICA_INSTANCE_SECRET":      "foreman-secret",
		"TEST_MULTICA_ACCESS_URL":           "http://test-multica-server.multica-test.svc:8080",
		"TEST_MULTICA_FOREMAN_DAEMON_ID":    "foreman-test-multica",
		"TEST_MULTICA_AGENT_CONFIG_FIXTURE": filepath.Join(dir, "fixture.json"),
		"TEST_MULTICA_STATE_SNAPSHOT":       filepath.Join(dir, "state.tar"),
		"TEST_MULTICA_SERVER_URL":           "http://server.test.local:8080",
		"TEST_MULTICA_PROFILE":              "test-multica",
	}
	for k, v := range env {
		stubEnv[k] = v
	}
	if err := os.MkdirAll(stubEnv["STUB_STATE"], 0o755); err != nil {
		t.Fatal(err)
	}
	// workspace_id() reads the CLI profile; every snapshot check compares
	// against it, so it has to exist.
	profileDir := filepath.Join(homeDir, ".multica", "profiles", "test-multica")
	if err := os.MkdirAll(profileDir, 0o755); err != nil {
		t.Fatal(err)
	}
	profile := `{"server_url":"http://server.test.local:8080","token":"test-token","workspace_id":"workspace-a"}`
	if err := os.WriteFile(filepath.Join(profileDir, "config.json"), []byte(profile), 0o600); err != nil {
		t.Fatal(err)
	}
	fixture := `{"server_url":"http://test-multica-server.multica-test.svc:8080","workspace_id":"workspace-a","profile":"44444444-4444-4444-8444-444444444444"}`
	if err := os.WriteFile(stubEnv["TEST_MULTICA_AGENT_CONFIG_FIXTURE"], []byte(fixture), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", driver)
	cmd.Dir = dir
	cmd.Env = envWith(map[string]string{
		"PATH":   binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"HOME":   homeDir,
		"TMPDIR": dir,
	}, stubEnv)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// snapshotSandbox lays out a pod state root holding the given catalog registry
// and a kubectl stub that serves it, then returns the sandbox directory and a
// function that runs snapshot_instance_state against a chosen target URL. The
// snapshot path is <dir>/snapshot.tar for every call, matching the shared path
// a real operator uses across targets.
func snapshotSandbox(t *testing.T, catalog string) (string, func(target string) (string, error)) {
	t.Helper()
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "pod-state")
	root := filepath.Join(stateDir, "var", "lib", "foreman")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "catalog-sources.json"), []byte(catalog), 0o600); err != nil {
		t.Fatal(err)
	}
	binDir := filepath.Join(dir, "bin")
	stateStubDir := filepath.Join(dir, "state")
	for _, d := range []string{binDir, stateStubDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeExecutable(t, filepath.Join(binDir, "kubectl"), `#!/bin/sh
set -eu
case " $* " in
*" get deploy foreman -o name "*) printf 'deployment.apps/foreman\n' ;;
*" get deploy foreman -o json "*) printf '{"spec":{"selector":{"matchLabels":{"app":"foreman"}}}}' ;;
*" get pod -l app=foreman -o name "*) printf 'pod/foreman-a\n' ;;
*" exec pod/foreman-a -- sh -c "*)
	sed "s#/var/lib/foreman#$STUB_ROOT#g" "$STUB_PROBE" >"$STUB_STATE/probe.sh"
	sh "$STUB_STATE/probe.sh"
	;;
*" exec pod/foreman-a -- tar "*)
	tar -C "$STUB_ROOT" -cf - .
	;;
*) printf 'unexpected kubectl: %s\n' "$*" >&2; exit 1 ;;
esac
`)
	lib, err := os.ReadFile(filepath.Join(libDir, "lib.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "lib.sh"), lib, 0o600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
. "$LIB"
snapshot_instance_state
`
	if err := os.WriteFile(filepath.Join(dir, "snapshot.sh"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	probe := `cd /var/lib/foreman || exit 1
for f in catalog-sources.json cli-releases.json agent-configs.json discovery.json cli-cache; do
	if [ -e "$f" ]; then printf "%s\n" "$f"; fi
done
exit 0
`
	if err := os.WriteFile(filepath.Join(dir, "probe.sh"), []byte(probe), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(target string) (string, error) {
		cmd := exec.Command("sh", filepath.Join(dir, "snapshot.sh"))
		cmd.Dir = dir
		cmd.Env = envWith(map[string]string{
			"PATH":                        binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"LIB":                         filepath.Join(dir, "lib.sh"),
			"STUB_ROOT":                   root,
			"STUB_PROBE":                  filepath.Join(dir, "probe.sh"),
			"STUB_STATE":                  stateStubDir,
			"TEST_MULTICA_INSTANCE_NS":    "foreman",
			"TEST_MULTICA_INSTANCE":       "foreman",
			"TEST_MULTICA_ACCESS_URL":     target,
			"TEST_MULTICA_STATE_SNAPSHOT": filepath.Join(dir, "snapshot.tar"),
			"HOME":                        dir,
		}, nil)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	return dir, run
}

// TestSnapshotRefusesToRelabelAnotherSourceAsTheTarget: rewiring A to B
// snapshots A's catalog before the Deployment changes. The manifest must carry
// A's URL, and a target that is not in the archive gets no snapshot at all —
// labelling A's bytes with B would let B restore A's sources.
func TestSnapshotRefusesToRelabelAnotherSourceAsTheTarget(t *testing.T) {
	dir, run := snapshotSandbox(t, sourceA)
	out, err := run("http://source-b.test:8080")
	if err != nil {
		t.Fatalf("snapshot failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "nothing to snapshot") {
		t.Errorf("snapshot did not explain the dropped foreign source:\n%s", out)
	}
	for _, name := range []string{"snapshot.tar", "snapshot.tar.meta"} {
		if _, statErr := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(statErr) {
			t.Errorf("%s was published for a source outside the selected target", name)
		}
	}
}

// TestSnapshotClearsAStalePairWhenTheNewTargetHasNothing: the snapshot path is
// shared, so a pair left by an earlier target must not survive a round that
// takes no new snapshot. After a rebind A→B, B's catalog has no A source; the
// old pair would otherwise be restored into B.
func TestSnapshotClearsAStalePairWhenTheNewTargetHasNothing(t *testing.T) {
	dir, run := snapshotSandbox(t, sourceA)
	stale := filepath.Join(dir, "snapshot.tar")
	if err := os.WriteFile(stale, []byte("stale-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The contents are irrelevant: any pair at the shared path is stale once
	// the current pod has no fact for the selected target.
	if err := os.WriteFile(stale+".meta", []byte(`{"namespace":"foreman","instance":"foreman","sources":["http://source-b.test:8080"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := run("http://source-b.test:8080")
	if err != nil {
		t.Fatalf("snapshot failed: %v\n%s", err, out)
	}
	for _, name := range []string{"snapshot.tar", "snapshot.tar.meta"} {
		if _, statErr := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(statErr) {
			t.Errorf("stale %s survived a snapshot that took nothing new", name)
		}
	}
}

// makeOwnedSnapshot publishes a catalog plus any extra files with a manifest
// whose digests match the archive byte for byte — the shape a real
// snapshot_instance_state produces, so each negative case differs only in the
// one property under test.
func makeOwnedSnapshot(t *testing.T, dir, catalog, accessURL, owner string, extra map[string]string) string {
	t.Helper()
	stateDir := filepath.Join(dir, "catalog-input")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := []string{"catalog-sources.json"}
	contents := map[string]string{"catalog-sources.json": catalog}
	for name, body := range extra {
		contents[name] = body
		files = append(files, name)
	}
	sort.Strings(files)
	var digests []string
	for _, name := range files {
		path := filepath.Join(stateDir, name)
		if strings.Contains(name, "/") {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(path, []byte(contents[name]), 0o600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256([]byte(contents[name]))
		digests = append(digests, fmt.Sprintf("%s  %s", hex.EncodeToString(sum[:]), name))
	}
	archive := filepath.Join(dir, "state.tar")
	args := append([]string{"-C", stateDir, "-cf", archive}, files...)
	cmd := exec.Command("tar", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the snapshot tar: %v\n%s", err, out)
	}
	// workspace_id/access_url are also written in the older sidecar shape so
	// the negative cases exercise the archive check instead of stopping at a
	// legacy sidecar field.
	meta := fmt.Sprintf(`{"namespace":"foreman","instance":"foreman","workspace_id":"workspace-a","access_url":%q,"source_ids":[%q],"digests":%q}`,
		accessURL, owner, strings.Join(digests, "\n")+"\n")
	if err := os.WriteFile(archive+".meta", []byte(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	return archive
}

const sourceA = `[{"ID":"source-a","URL":"http://source-a.test:8080/","CredentialRef":"a"}]`
const sourceB = `[{"ID":"source-b","URL":"http://source-b.test:8080","CredentialRef":"b"}]`

// TestSnapshotKeepsOnlyTheTargetsCacheTree: the CLI cache is a directory keyed
// by source id. A rebind must not carry the other source's cached binaries, and
// the digest step must handle the directory rather than choke on it.
func TestSnapshotKeepsOnlyTheTargetsCacheTree(t *testing.T) {
	dir, run := snapshotSandbox(t, sourceB)
	root := filepath.Join(dir, "pod-state", "var", "lib", "foreman", "cli-cache")
	// The artifact cache keys its domain directory by sha256(source id), which
	// is the layout the live server writes.
	keys := map[string]string{}
	for _, owner := range []string{"source-a", "source-b"} {
		sum := sha256.Sum256([]byte(owner))
		keys[owner] = hex.EncodeToString(sum[:])
		path := filepath.Join(root, keys[owner], "omp")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(owner+"-binary"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out, err := run("http://source-b.test:8080")
	if err != nil {
		t.Fatalf("snapshot failed: %v\n%s", err, out)
	}
	unpacked := t.TempDir()
	cmd := exec.Command("tar", "-C", unpacked, "-xf", filepath.Join(dir, "snapshot.tar"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("unpack the published snapshot: %v\n%s", err, out)
	}
	if _, err := os.Stat(filepath.Join(unpacked, "cli-cache", keys["source-b"], "omp")); err != nil {
		t.Errorf("the target's cache tree was not saved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(unpacked, "cli-cache", keys["source-a"])); !os.IsNotExist(err) {
		t.Errorf("another source's cache tree was published")
	}
}

// TestRestoreRejectsMixedSourcesBeforeAnyByteReachesThePod is the behavioral
// assertion on the archive actually sent to kubectl: a mixed catalog must not
// produce any unpacked bytes at all. The earlier filter-only implementation
// restored the whole tar (including source-a's release) and fails this case.
func TestRestoreRejectsMixedSourcesBeforeAnyByteReachesThePod(t *testing.T) {
	dir := t.TempDir()
	catalog := `[{"ID":"source-a","URL":"http://source-a.test:8080/","CredentialRef":"a"},{"ID":"source-b","URL":"http://source-b.test:8080/","CredentialRef":"b"}]`
	archive := makeOwnedSnapshot(t, dir, catalog, "http://source-b.test:8080", "source-b", map[string]string{
		// The real registry nests the source id inside `definitions[]`; a
		// top-level-only check would miss this foreign entry.
		"cli-releases.json": `{"definitions":[{"server_id":"source-a","version":"19.2.1"}]}`,
	})
	out, err := runLibFunction(t, dir, "restore_instance_state", map[string]string{
		"TEST_MULTICA_ACCESS_URL":     "http://source-b.test:8080",
		"TEST_MULTICA_STATE_SNAPSHOT": archive,
	})
	if err == nil {
		t.Fatalf("restore accepted a mixed-source archive:\n%s", out)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "state", "restored")); !os.IsNotExist(statErr) {
		t.Fatalf("foreign bytes reached the Pod (restored file exists):\n%s", out)
	}
	if !strings.Contains(out, "outside") {
		t.Errorf("restore did not name the foreign source:\n%s", out)
	}
}

// TestRestoreRejectsAnotherArchiveWithTheSameURL: the sidecar alone cannot
// tell two archives with the same registered URL apart. The digest list does:
// a swapped release file must be refused before any byte is restored.
func TestRestoreRejectsAnotherArchiveWithTheSameURL(t *testing.T) {
	dir := t.TempDir()
	catalog := `[{"ID":"source-b","URL":"http://source-b.test:8080/","CredentialRef":"b"}]`
	archive := makeOwnedSnapshot(t, dir, catalog, "http://source-b.test:8080", "source-b", map[string]string{
		"cli-releases.json": `{"definitions":[{"server_id":"source-b","version":"19.2.1"}]}`,
	})
	other := t.TempDir()
	otherArchive := makeOwnedSnapshot(t, other, catalog, "http://source-b.test:8080", "source-b", map[string]string{
		"cli-releases.json": `[{"server_id":"source-b","version":"99.0.0"}]`,
	})
	if err := os.Rename(otherArchive, archive); err != nil {
		t.Fatal(err)
	}
	out, err := runLibFunction(t, dir, "restore_instance_state", map[string]string{
		"TEST_MULTICA_ACCESS_URL":     "http://source-b.test:8080",
		"TEST_MULTICA_STATE_SNAPSHOT": archive,
	})
	if err == nil {
		t.Fatalf("restore accepted a different archive with the same URL:\n%s", out)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "state", "restored")); !os.IsNotExist(statErr) {
		t.Fatalf("swapped bytes reached the Pod:\n%s", out)
	}
	if !strings.Contains(out, "digests") {
		t.Errorf("restore did not report the digest mismatch:\n%s", out)
	}
}

// TestRestoreAcceptsTheOwnedWholeArchive is the positive control: the exact
// bytes named by the manifest, all belonging to this source, must be unpacked.
func TestRestoreAcceptsTheOwnedWholeArchive(t *testing.T) {
	dir := t.TempDir()
	catalog := `[{"ID":"source-b","URL":"http://source-b.test:8080/","CredentialRef":"b"}]`
	archive := makeOwnedSnapshot(t, dir, catalog, "http://source-b.test:8080", "source-b", map[string]string{
		"cli-releases.json": `[{"server_id":"source-b","version":"19.2.1"}]`,
	})
	out, err := runLibFunction(t, dir, "restore_instance_state", map[string]string{
		"TEST_MULTICA_ACCESS_URL":     "http://source-b.test:8080/",
		"TEST_MULTICA_STATE_SNAPSHOT": archive,
	})
	if err != nil {
		t.Fatalf("restore refused this source's whole archive: %v\n%s", err, out)
	}
	if !strings.Contains(out, "restored instance state") {
		t.Errorf("restore did not report the restore:\n%s", out)
	}
	body, err := os.ReadFile(filepath.Join(dir, "state", "restored"))
	if err != nil {
		t.Fatalf("no bytes were unpacked into the Pod: %v", err)
	}
	if !strings.Contains(string(body), "cli-releases.json") || !strings.Contains(string(body), "19.2.1") {
		t.Errorf("unpacked bytes are not the verified archive: %q", body)
	}
}

// TestSnapshotRestoreRoundTripKeepsTheOwnedCacheLayout proves the backup and
// restore sides agree on the FileArtifactCache layout: the domain directory is
// sha256(source_id) and the artifact file is its own sha256 digest. The exact
// tar stream sent into the Pod is parsed and compared byte for byte.
func TestSnapshotRestoreRoundTripKeepsTheOwnedCacheLayout(t *testing.T) {
	sourceID := "source-b"
	cacheBytes := []byte("an-omp-binary")
	domainSum := sha256.Sum256([]byte(sourceID))
	digestSum := sha256.Sum256(cacheBytes)
	cachePath := fmt.Sprintf("cli-cache/%s/%s", hex.EncodeToString(domainSum[:]), hex.EncodeToString(digestSum[:]))
	catalog := `[{"ID":"source-b","URL":"http://source-b.test:8080/","CredentialRef":"b"}]`
	dir, runSnapshot := snapshotSandbox(t, catalog)
	cacheDir := filepath.Join(dir, "pod-state", "var", "lib", "foreman", "cli-cache", hex.EncodeToString(domainSum[:]))
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cacheDir, hex.EncodeToString(digestSum[:])), cacheBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := runSnapshot("http://source-b.test:8080")
	if err != nil {
		t.Fatalf("snapshot refused the real cache layout: %v\n%s", err, out)
	}
	archive := filepath.Join(dir, "snapshot.tar")
	if got := readTarEntry(t, archive, cachePath); !bytes.Equal(got, cacheBytes) {
		t.Fatalf("published snapshot entry %q = %q, want %q", cachePath, got, cacheBytes)
	}
	restorePath := filepath.Join(dir, "state", "restored")
	os.Remove(restorePath)
	restoreOut, err := runLibFunction(t, dir, "restore_instance_state", map[string]string{
		"TEST_MULTICA_ACCESS_URL":     "http://source-b.test:8080",
		"TEST_MULTICA_STATE_SNAPSHOT": archive,
	})
	if err != nil {
		t.Fatalf("restore refused this source's real cache layout: %v\n%s", err, restoreOut)
	}
	body, err := os.ReadFile(restorePath)
	if err != nil {
		t.Fatalf("no bytes were restored: %v", err)
	}
	if got := readTarEntry(t, restorePath, cachePath); !bytes.Equal(got, cacheBytes) {
		t.Fatalf("Pod tar entry %q = %q, want %q", cachePath, got, cacheBytes)
	}
	catalogEntry := readTarEntry(t, restorePath, "catalog-sources.json")
	if !json.Valid(catalogEntry) || !strings.Contains(string(catalogEntry), sourceID) {
		t.Fatalf("Pod tar catalog = %q, want the retained source", catalogEntry)
	}
	if !bytes.Contains(body, cacheBytes) {
		t.Errorf("the owned cache bytes did not reach the Pod: %q", body)
	}
}

func readTarEntry(t *testing.T, path, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	reader := tar.NewReader(bytes.NewReader(body))
	for {
		header, err := reader.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if strings.TrimSuffix(header.Name, "/") != name {
			continue
		}
		entry, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read entry %s from %s: %v", name, path, err)
		}
		return entry
	}
}

// TestRuntimeGateKeepsTheRerunPathRestricted: the gate is empty-for-a-cold-
// round, and for a rerun exactly this fixture's one row. A foreign row, a
// second owned row or a malformed answer all block.
func TestRuntimeGateKeepsTheRerunPathRestricted(t *testing.T) {
	owned := `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]`
	foreign := `[{"id":"r2","workspace_id":"workspace-a","provider":"omp","daemon_id":"someone-else","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]`
	two := `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444"},{"id":"r3","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444"}]`
	cases := []struct {
		name string
		rows string
		want bool
	}{
		{"empty", `[]`, true},
		{"own rerun row", owned, true},
		{"foreign row", foreign, false},
		{"two owned rows", two, false},
		{"malformed", `not-json`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			call := "assert_runtime_gate '" + tc.rows + "'"
			out, err := runLibFunction(t, dir, call, nil)
			if tc.want && err != nil {
				t.Fatalf("gate rejected %s: %v\n%s", tc.name, err, out)
			}
			if !tc.want && err == nil {
				t.Fatalf("gate accepted %s:\n%s", tc.name, out)
			}
		})
	}
}

// TestRuntimeReadbackRequiresTheOnlyBindableFreshOmpRow is the review's
// negative matrix: a second omp row, a missing heartbeat, a backwards
// heartbeat and an equal heartbeat must all fail even when our own row is
// online. The positive row is the control.
func TestRuntimeReadbackRequiresTheOnlyBindableFreshOmpRow(t *testing.T) {
	own := `{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online","last_seen_at":"2030-01-01T00:00:00Z"}`
	other := `{"id":"r2","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online","last_seen_at":"2030-01-01T00:00:01Z"}`
	cases := []struct {
		name     string
		rows     string
		prior    string
		boundary int
		want     bool
	}{
		{"positive", "[" + own + "]", "2020-01-01T00:00:00Z", 1, true},
		{"two omp rows", "[" + own + "," + other + "]", "2020-01-01T00:00:00Z", 1, false},
		{"missing heartbeat", `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]`, "2020-01-01T00:00:00Z", 1, false},
		{"backwards heartbeat", "[" + own + "]", "2031-01-01T00:00:00Z", 1, false},
		{"equal heartbeat", "[" + own + "]", "2030-01-01T00:00:00Z", 1, false},
		// The row is otherwise valid, but its heartbeat predates the final
		// restart boundary: the process that loaded the revision cannot be the
		// one that is online.
		{"heartbeat before the restart boundary", "[" + own + "]", "2020-01-01T00:00:00Z", 2208988800, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			call := "runtime_is_unique_fresh_online '" + tc.rows + "' '" + tc.prior + "' " + strconv.Itoa(tc.boundary)
			out, err := runLibFunction(t, dir, call, nil)
			if tc.want && err != nil {
				t.Fatalf("readback rejected %s: %v\n%s", tc.name, err, out)
			}
			if !tc.want && err == nil {
				t.Fatalf("readback accepted %s:\n%s", tc.name, out)
			}
		})
	}
}

// TestRuntimeBaselineDoesNotTurnAReadFailureIntoAColdStart: only an actual
// empty array is a cold start. A malformed response is fatal at the caller,
// never evidence that no prior row existed.
func TestRuntimeBaselineDoesNotTurnAReadFailureIntoAColdStart(t *testing.T) {
	dir := t.TempDir()
	out, err := runLibFunction(t, dir, "runtime_baseline_seen '[]'", nil)
	if err != nil || strings.TrimSpace(out) != "" {
		t.Fatalf("empty baseline = %q, %v; want a successful cold start", out, err)
	}
	out, err = runLibFunction(t, dir, "runtime_baseline_seen 'not-json'", nil)
	if err == nil {
		t.Fatalf("malformed baseline was accepted as a cold start:\n%s", out)
	}
	// A row with no heartbeat is not a cold start: the final comparison would
	// have nothing to be newer than.
	noHeartbeat := `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]`
	out, err = runLibFunction(t, dir, "runtime_baseline_seen '"+noHeartbeat+"'", nil)
	if err == nil {
		t.Fatalf("a row without a heartbeat was accepted as a cold start:\n%s", out)
	}
	// A future heartbeat cannot be this round's baseline; an old online row
	// would otherwise pass every later freshness test.
	future := `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online","last_seen_at":"2035-01-01T00:00:00Z"}]`
	out, err = runLibFunction(t, dir, "runtime_baseline_seen '"+future+"'", nil)
	if err == nil {
		t.Fatalf("a future heartbeat was accepted as a baseline:\n%s", out)
	}
}

// TestRuntimeGateTreatsResetAsStrictlyEmpty keeps the first reset on the
// design's empty-list premise; only wire may accept this fixture's rerun row.
func TestRuntimeGateTreatsResetAsStrictlyEmpty(t *testing.T) {
	rows := `[{"id":"r1","workspace_id":"workspace-a","provider":"omp","daemon_id":"foreman-test-multica","profile_id":"44444444-4444-4444-8444-444444444444","status":"online"}]`
	dir := t.TempDir()
	out, err := runLibFunction(t, dir, "assert_runtime_gate '"+rows+"'", map[string]string{"TEST_MULTICA_GATE_MODE": "reset"})
	if err == nil {
		t.Fatalf("reset gate accepted a prior row:\n%s", out)
	}
	out, err = runLibFunction(t, dir, "assert_runtime_gate '"+rows+"'", map[string]string{"TEST_MULTICA_GATE_MODE": "wire"})
	if err != nil {
		t.Fatalf("wire gate rejected this fixture's rerun row: %v\n%s", err, out)
	}
}
