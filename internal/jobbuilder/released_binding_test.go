package jobbuilder

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsic404/foreman/internal/attempt"
)

// TestReleasedBindingRendersThePreUpgradeLayout pins the rollback side with the
// bytes the released scheduler actually froze (testdata/released-binding.json,
// dumped by d442204's fixedAttemptSpec): a new renderer takes an old persisted
// claim without adding a node root, a git route or a supervisor image, so an
// upgrade that lands the new image first can still run pre-upgrade claims.
func TestReleasedBindingRendersThePreUpgradeLayout(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "released-binding.json"))
	if err != nil {
		t.Fatalf("read the released binding: %v", err)
	}
	var binding attempt.Binding
	if err := json.Unmarshal(raw, &binding); err != nil {
		t.Fatalf("decode the released binding: %v", err)
	}
	// The bytes are used exactly as the released scheduler froze them. They
	// carry no schema discriminator and name their own claim, which is what
	// tells a released binding apart from an unreadable one.
	if binding.DaemonID == "" || binding.TaskID != "task-v2-1" {
		t.Fatalf("the fixture is not a released binding: %+v", binding)
	}
	if binding.SchemaVersion != 0 && binding.SchemaVersion >= 2 {
		t.Fatalf("the released fixture claims a later schema: %d", binding.SchemaVersion)
	}
	// The released scheduler composed this claim's Job name and persisted it on
	// the row. A continuation must render that name, not the one this revision
	// would compose: the two name sources differ.
	releasedName := "agent-run-task-v2-1-src-a"
	if this := (&Builder{cfg: testConfigWithIssuer()}); this != nil {
		if resolved, err := this.ResolveName(TaskEntry{TaskID: "task-v2-1", AgentID: binding.AgentID, AgentName: "agent-1"}); err == nil && resolved == releasedName {
			t.Fatalf("the fixture does not exercise continuation: this revision composes the released name %q itself", releasedName)
		}
	}
	entry := TaskEntry{
		TaskID: binding.TaskID, WorkspaceID: binding.WorkspaceID, SourceID: binding.SourceID,
		EnvironmentID: binding.EnvironmentID,
		JobRuntimeID:  binding.JobRuntimeID, AgentID: binding.AgentID,
		EnvironmentSlotID: binding.SlotID,
		JobName:           releasedName,
		Attempt:           1, FixedAttempt: raw,
	}
	job, _, _, err := newTestBuilder(t, testConfigWithIssuer()).Build(entry)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got := job.Spec.Template.Labels[labelDaemonID]; got != binding.DaemonID {
		t.Errorf("Job daemon label = %q, want the frozen %q", got, binding.DaemonID)
	}
	if job.Name != releasedName {
		t.Errorf("Job name = %q, want the persisted name %q: a continuation renders the row's name", job.Name, releasedName)
	}
	pod := job.Spec.Template.Spec
	for _, volume := range pod.Volumes {
		if volume.Name == fixedWorkspacesVolume {
			t.Errorf("a released binding projected the node cache: %+v", volume.VolumeSource)
		}
	}
	for _, variable := range pod.Containers[0].Env {
		switch variable.Name {
		case "MULTICA_WORKSPACES_ROOT", "PATH", "FOREMAN_JOB_GIT_PATH", "FOREMAN_JOB_GIT_TREE",
			"MULTICA_GC_REPO_TTL", "MULTICA_GC_REPO_MAINTENANCE_ENABLED":
			t.Errorf("a released binding names %s = %q", variable.Name, variable.Value)
		}
	}
	for _, mount := range pod.InitContainers[0].VolumeMounts {
		if mount.Name == fixedWorkspacesVolume {
			t.Error("a released binding mounts the node cache into the init container")
		}
	}
	if len(pod.InitContainers[0].Env) != 0 {
		t.Errorf("a released binding passes domain env to the init container: %+v", pod.InitContainers[0].Env)
	}
	// The supervisor image comes from the deployment for a released binding.
	if pod.InitContainers[0].Image != testConfigWithIssuer().JobRuntimeImage {
		t.Errorf("supervisor image = %q, want the deployment's %q", pod.InitContainers[0].Image, testConfigWithIssuer().JobRuntimeImage)
	}
}
