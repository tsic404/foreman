package jobbuilder

import (
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/nodecache"
)

// TestFixedRenderProvidesTheNodeCacheGit__TheCarrierImageNeedsNoGit pins the
// artifact level of V2-C31: the pinned rsbx carrier carries no git, so the
// render must provide one. The daemon's PATH resolves the Job's wrapper first
// (which writes the node cache under the domain's writer mutex), the frozen
// tree's subcommands are local too, and a business command's git still falls
// through to the carrier image's own path. The upstream daemon's own repo
// reclamation is turned off in the same render: it runs under no node lock.
func TestFixedRenderProvidesTheNodeCacheGit__TheCarrierImageNeedsNoGit(t *testing.T) {
	job, _ := mustBuild(t, testConfig(), fixedEntry(t))
	pod := job.Spec.Template.Spec

	env := map[string]string{}
	for _, variable := range pod.Containers[0].Env {
		env[variable.Name] = variable.Value
	}
	for name, want := range map[string]string{
		"FOREMAN_JOB_GIT_PATH":                fixedGitTreeDir + "/bin/git",
		"FOREMAN_JOB_GIT_TREE":                fixedGitTreeDir,
		"FOREMAN_JOB_GIT_REAL":                fixedGitTreeDir + "/bin/git.real",
		"FOREMAN_JOB_GIT_REMOTE":              "/usr/bin/git",
		"FOREMAN_JOB_GIT_EXEC_PATH":           fixedGitTreeDir + "/libexec/git-core",
		"FOREMAN_JOB_GIT_LIBDIR":              fixedGitTreeDir + "/lib",
		"FOREMAN_JOB_GIT_DAEMON_COMM":         "foreman-job",
		"MULTICA_GC_REPO_TTL":                 "0",
		"MULTICA_GC_REPO_MAINTENANCE_ENABLED": "false",
	} {
		if got := env[name]; got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if !strings.HasPrefix(env["PATH"], fixedGitTreeDir+"/bin:") {
		t.Errorf("PATH = %q, want the Job's git wrapper first", env["PATH"])
	}
	if !strings.Contains(env["PATH"], "/usr/bin") {
		t.Errorf("PATH = %q, want the carrier's own directories after the wrapper", env["PATH"])
	}

	init := pod.InitContainers[0]
	// The script's defaults are the container paths; the seams exist so the
	// same rendered script can be executed in a test root, not to change what a
	// Pod installs.
	for _, want := range []string{
		`FOREMAN_RUNTIME_IMAGE_GIT:-` + fixedRuntimeGitTree,
		`FOREMAN_RUNTIME_DIR:-` + fixedRuntimeDir,
		`"$RUNTIME/git/bin/git"`,
	} {
		if !strings.Contains(init.Args[0], want) {
			t.Errorf("the init script does not install the git tree (%q missing):\n%s", want, init.Args[0])
		}
	}
	if !strings.Contains(init.Args[0], `foreman-job-git" record`) {
		t.Errorf("the init script does not publish the domain record:\n%s", init.Args[0])
	}
	var workspacesMounted bool
	for _, mount := range init.VolumeMounts {
		if mount.Name == fixedWorkspacesVolume && mount.MountPath == fixedWorkspacesDir {
			workspacesMounted = true
		}
	}
	if !workspacesMounted {
		t.Error("the init container cannot write the domain: no workspaces mount")
	}
	if init.SecurityContext == nil || init.SecurityContext.RunAsUser == nil || *init.SecurityContext.RunAsUser != 0 {
		t.Error("the init container is not the writing identity: it cannot publish into the root-owned hostPath")
	}
	recordEnv := map[string]string{}
	for _, variable := range init.Env {
		recordEnv[variable.Name] = variable.Value
	}
	for name, want := range map[string]string{
		"FOREMAN_DOMAIN_ROOT":           fixedWorkspacesDir,
		"FOREMAN_DOMAIN_ENVIRONMENT_ID": "build-a",
		"FOREMAN_DOMAIN_SERVER_ID":      "src-a",
		"FOREMAN_DOMAIN_WORKSPACE_ID":   fixedEntry(t).WorkspaceID,
		"FOREMAN_DOMAIN_GENERATION":     "tree-1",
	} {
		if got := recordEnv[name]; got != want {
			t.Errorf("init %s = %q, want %q", name, got, want)
		}
	}
	if strings.TrimSpace(recordEnv["FOREMAN_DOMAIN_OWNER_ATTEMPT"]) == "" {
		t.Error("the domain record names no owner attempt")
	}
	// The tree is larger than the supervisor binaries alone; a volume sized
	// for the old contents would evict the Job mid-session.
	for _, volume := range pod.Volumes {
		if volume.Name == "runtime" && volume.EmptyDir != nil && volume.EmptyDir.SizeLimit != nil {
			if volume.EmptyDir.SizeLimit.Value() < 128<<20 {
				t.Errorf("runtime volume = %s, want room for the git tree beside the supervisor", volume.EmptyDir.SizeLimit.String())
			}
		}
	}
	// The carrier's own PATH must still be able to resolve the wrapper's
	// target: the render names it explicitly, so no lookup on the image happens.
	if env["FOREMAN_JOB_GIT_REMOTE"] == env["FOREMAN_JOB_GIT_REAL"] {
		t.Error("the business git and the node-side git are the same path: the wrapper cannot separate them")
	}
}

// TestFixedRenderKeepsAPreUpgradeBindingFreeOfGit pins the other side of the
// version boundary: a binding frozen before the projection renders no git tree,
// no wrapper and no PATH override, and its init container keeps the volume-only
// shape the released supervisor expects.
func TestFixedRenderKeepsAPreUpgradeBindingFreeOfGit(t *testing.T) {
	entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
		binding.SchemaVersion = 0
		binding.NodeStateRoot = ""
		binding.RuntimeImage = ""
	})
	job, _ := mustBuild(t, testConfig(), entry)
	pod := job.Spec.Template.Spec
	for _, variable := range pod.Containers[0].Env {
		switch variable.Name {
		case "PATH", "FOREMAN_JOB_GIT_PATH", "FOREMAN_JOB_GIT_TREE", "MULTICA_WORKSPACES_ROOT",
			"MULTICA_GC_REPO_TTL", "MULTICA_GC_REPO_MAINTENANCE_ENABLED":
			t.Errorf("a pre-upgrade binding names %s = %q", variable.Name, variable.Value)
		}
	}
	init := pod.InitContainers[0]
	for _, mount := range init.VolumeMounts {
		if mount.Name == fixedWorkspacesVolume {
			t.Error("a pre-upgrade binding mounts the node cache into the init container")
		}
	}
	if len(init.Env) != 0 {
		t.Errorf("a pre-upgrade binding passes domain env to the init container: %+v", init.Env)
	}
}

// TestFixedDomainRecordNamesTheProjectedPartition pins the record's identity:
// the init container's env must describe the same partition the hostPath
// projects. A mismatch would make every domain permanently unreclaimable (the
// collector keeps what it cannot verify), so the render is checked, not the
// collector's leniency.
func TestFixedDomainRecordNamesTheProjectedPartition(t *testing.T) {
	job, _ := mustBuild(t, testConfig(), fixedEntry(t))
	pod := job.Spec.Template.Spec
	var hostPath string
	for _, volume := range pod.Volumes {
		if volume.Name == fixedWorkspacesVolume && volume.HostPath != nil {
			hostPath = volume.HostPath.Path
		}
	}
	if hostPath == "" {
		t.Fatal("the render projects no node cache domain")
	}
	want := nodecache.DomainKey("build-a", "src-a", fixedEntry(t).WorkspaceID)
	if base := hostPath[strings.LastIndex(hostPath, "/")+1:]; base != want {
		t.Errorf("projected domain = %q, want %q", base, want)
	}
	init := pod.InitContainers[0]
	record := map[string]string{}
	for _, variable := range init.Env {
		record[variable.Name] = variable.Value
	}
	if record["FOREMAN_DOMAIN_ENVIRONMENT_ID"]+"|"+record["FOREMAN_DOMAIN_SERVER_ID"]+"|"+record["FOREMAN_DOMAIN_WORKSPACE_ID"] !=
		"build-a|src-a|"+fixedEntry(t).WorkspaceID {
		t.Errorf("the record names another partition: %+v", record)
	}
}
