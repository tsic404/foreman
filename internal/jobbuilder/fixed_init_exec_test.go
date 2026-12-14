package jobbuilder

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/nodecache"
)

// buildJobGitBinary builds the Job's git entry point the way the runtime image
// would carry it, so the init step below runs the real program rather than a
// stub.
func buildJobGitBinary(t *testing.T, dir string) string {
	t.Helper()
	out := filepath.Join(dir, "foreman-job-git")
	cmd := exec.Command("go", "build", "-o", out, "../../cmd/foreman-job-git")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build foreman-job-git: %v\n%s", err, body)
	}
	return out
}

// TestFixedInitInstallsTheRuntimeAndRecordsTheDomain executes the rendered init
// script. The paths it hard-codes are redirected through the script's own
// environment seams (the render passes none), the runtime image's bin and git
// tree are staged in a temporary root, and the record is written by the real
// foreman-job-git binary. What is asserted is the state the Job starts from —
// supervisor present, git tree installed, record on the node domain — not a
// string in the render.
func TestFixedInitInstallsTheRuntimeAndRecordsTheDomain(t *testing.T) {
	entry := fixedEntry(t)
	job, _ := mustBuild(t, testConfig(), entry)
	initContainer := job.Spec.Template.Spec.InitContainers[0]

	root := t.TempDir()
	runtimeDir := filepath.Join(root, "runtime")
	imageBin := filepath.Join(root, "image-bin")
	imageGit := filepath.Join(root, "image-git")
	domainRoot := filepath.Join(root, "workspaces")
	for _, dir := range []string{runtimeDir, imageBin, filepath.Join(imageGit, "bin"), filepath.Join(imageGit, "libexec", "git-core"), filepath.Join(imageGit, "lib")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("create %s: %v", dir, err)
		}
	}
	// The supervisor binaries the init step copies.
	for _, name := range []string{"foreman-job", "foreman-job-cli", "rsbx-remote", "foreman-job-register", "foreman-job-runner", "foreman-job-slots"} {
		if err := os.WriteFile(filepath.Join(imageBin, name), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("stage %s: %v", name, err)
		}
	}
	buildJobGitBinary(t, imageBin)
	if err := os.WriteFile(filepath.Join(imageGit, "bin", "git.real"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("stage git.real: %v", err)
	}
	if err := os.WriteFile(filepath.Join(imageGit, "libexec", "git-core", "git-remote-https"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("stage a subcommand: %v", err)
	}
	// The tree's programs are wired to a sibling bin/git, the layout the image
	// stage ships. In the Pod that name is the wrapper, so a program left on it
	// would run the wrapper and the carrier carries no git to answer it.
	for _, name := range []string{"git-index-pack", "git-upload-pack"} {
		if err := os.Symlink("../../bin/git", filepath.Join(imageGit, "libexec", "git-core", name)); err != nil {
			t.Fatalf("stage %s: %v", name, err)
		}
	}

	env := map[string]string{
		"FOREMAN_RUNTIME_DIR":       runtimeDir,
		"FOREMAN_RUNTIME_IMAGE_BIN": imageBin,
		"FOREMAN_RUNTIME_IMAGE_GIT": imageGit,
	}
	for _, variable := range initContainer.Env {
		env[variable.Name] = variable.Value
	}
	// The container's mount path is fixed; the test mounts the same domain at
	// a temporary root.
	env["FOREMAN_DOMAIN_ROOT"] = domainRoot
	var environ []string
	for key, value := range env {
		environ = append(environ, key+"="+value)
	}
	cmd := exec.Command("/bin/sh", "-ec", initContainer.Args[0])
	cmd.Env = environ
	cmd.Dir = root
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the rendered init script failed: %v\n%s", err, body)
	}

	if _, err := os.Stat(filepath.Join(runtimeDir, "foreman-job")); err != nil {
		t.Errorf("the init step did not install the supervisor: %v", err)
	}
	wrapper := filepath.Join(runtimeDir, "git", "bin", "git")
	if info, err := os.Stat(wrapper); err != nil || !info.Mode().IsRegular() {
		t.Errorf("the init step did not install the git entry point: %v", err)
	}
	if _, err := os.Stat(filepath.Join(runtimeDir, "git", "bin", "git.real")); err != nil {
		t.Errorf("the init step did not install the node-side git: %v", err)
	}
	if _, err := os.Stat(filepath.Join(runtimeDir, "git", "libexec", "git-core", "git-remote-https")); err != nil {
		t.Errorf("the init step did not install git's subcommands: %v", err)
	}
	// Every program the tree installs has to resolve to the real binary. One
	// left on bin/git resolves to the wrapper, which sends the call to the
	// carrier's git — a binary that image does not have.
	for _, name := range []string{"git-index-pack", "git-upload-pack"} {
		path := filepath.Join(runtimeDir, "git", "libexec", "git-core", name)
		target, err := os.Readlink(path)
		if err != nil {
			t.Fatalf("%s is not a link: %v", name, err)
		}
		if target != "../../bin/git.real" {
			t.Errorf("%s points at %q, want the tree's real binary", name, target)
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil || filepath.Base(resolved) != "git.real" {
			t.Errorf("%s resolves to %q (err=%v), want the tree's git.real", name, resolved, err)
		}
	}

	body, err := os.ReadFile(filepath.Join(domainRoot, nodecache.RecordFile))
	if err != nil {
		t.Fatalf("the init step wrote no domain record: %v", err)
	}
	var record nodecache.Record
	if err := json.Unmarshal(body, &record); err != nil {
		t.Fatalf("parse the domain record: %v", err)
	}
	want := nodecache.DomainKey("build-a", "src-a", entry.WorkspaceID)
	if !record.Valid() {
		t.Errorf("record = %+v, want a complete record", record)
	}
	if record.EnvironmentID+"|"+record.ServerID+"|"+record.WorkspaceID != "build-a|src-a|"+entry.WorkspaceID {
		t.Errorf("record names %+v, want the projected partition %s", record, want)
	}
	if record.EnvironmentGeneration != "tree-1" {
		t.Errorf("record generation = %q, want the frozen tree-1", record.EnvironmentGeneration)
	}
	if strings.TrimSpace(record.OwnerAttempt) == "" {
		t.Error("the record names no owner attempt")
	}
}

// TestFixedInitRefusesAPreUpgradeBindingWithoutADomain executes the same
// rendered script for a binding that projects nothing: the git tree and the
// record are not installed, and the script still succeeds with the supervisor
// in place.
func TestFixedInitRefusesAPreUpgradeBindingWithoutADomain(t *testing.T) {
	entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
		binding.SchemaVersion = 0
		binding.NodeStateRoot = ""
		binding.RuntimeImage = ""
	})
	job, _ := mustBuild(t, testConfig(), entry)
	initContainer := job.Spec.Template.Spec.InitContainers[0]

	root := t.TempDir()
	runtimeDir := filepath.Join(root, "runtime")
	imageBin := filepath.Join(root, "image-bin")
	imageGit := filepath.Join(root, "image-git")
	if err := os.MkdirAll(imageBin, 0o755); err != nil {
		t.Fatalf("create the image bin: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(imageGit, "bin"), 0o755); err != nil {
		t.Fatalf("create the image git tree: %v", err)
	}
	for _, name := range []string{"foreman-job", "foreman-job-cli", "rsbx-remote", "foreman-job-register", "foreman-job-runner", "foreman-job-slots"} {
		if err := os.WriteFile(filepath.Join(imageBin, name), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("stage %s: %v", name, err)
		}
	}
	_ = buildJobGitBinary(t, imageBin)

	environ := []string{
		"FOREMAN_RUNTIME_DIR=" + runtimeDir,
		"FOREMAN_RUNTIME_IMAGE_BIN=" + imageBin,
		"FOREMAN_RUNTIME_IMAGE_GIT=" + imageGit,
	}
	cmd := exec.Command("/bin/sh", "-ec", initContainer.Args[0])
	cmd.Env = environ
	cmd.Dir = root
	if body, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the pre-upgrade init script failed: %v\n%s", err, body)
	}
	if _, err := os.Stat(filepath.Join(runtimeDir, "git")); !os.IsNotExist(err) {
		t.Errorf("a pre-upgrade binding installed a git tree: %v", err)
	}
	if _, err := os.Stat(filepath.Join(runtimeDir, "foreman-job")); err != nil {
		t.Errorf("a pre-upgrade binding lost the supervisor: %v", err)
	}
}
