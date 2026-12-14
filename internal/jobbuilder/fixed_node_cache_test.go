package jobbuilder

import (
	"path"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/nodecache"
)

// fixedCachePath renders entry and answers the host directory its workspaces
// volume projects.
func fixedCachePath(t *testing.T, entry TaskEntry) string {
	t.Helper()
	job, _ := mustBuild(t, testConfig(), entry)
	spec := job.Spec.Template.Spec
	volume := volumeByName(t, spec.Volumes, fixedWorkspacesVolume)
	if volume.HostPath == nil {
		t.Fatalf("workspaces volume = %+v, want a node hostPath", volume.VolumeSource)
	}
	return volume.HostPath.Path
}

// fixedEntryRebound rewrites an entry and its frozen binding together, so the
// claim's identity comparison still holds. The daemon id is derived from the
// same scope, as the claim derives it.
func fixedEntryRebound(t *testing.T, mutate func(*TaskEntry, *attempt.Binding)) TaskEntry {
	t.Helper()
	entry := fixedEntry(t)
	binding := decodeFixedBinding(t, entry)
	mutate(&entry, &binding)
	binding.DaemonID = DaemonIDForInScope(entry.TaskID, entry.SourceID, entry.WorkspaceID)
	entry.FixedAttempt = encodeFixedBinding(t, binding)
	return entry
}

// TestFixedNodeCacheProjectionUsesTheFrozenNodeRoot__NotTheRenderingInstanceConfig
// pins V2-C08's freeze for the cache root: the directory a Job projects comes
// from the attempt's own binding, so a persisted attempt re-rendered on
// another instance, or after the deployment relocated FOREMAN_STATE_ROOT,
// keeps its projection. The builder has no node-root setting left to read: a
// render that took the instance's current value could not satisfy this.
func TestFixedNodeCacheProjectionUsesTheFrozenNodeRoot__NotTheRenderingInstanceConfig(t *testing.T) {
	entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
		binding.NodeStateRoot = "/srv/frozen-node-root"
	})
	binding := decodeFixedBinding(t, entry)
	want := path.Join("/srv/frozen-node-root", nodecache.WorkspacesSegment,
		nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID))

	if got := fixedCachePath(t, entry); got != want {
		t.Errorf("workspaces volume = %q, want the frozen attempt's projection %q", got, want)
	}
}

// TestFixedNodeCacheProjectionPartitionsEveryDomainKey__ChangingOneKeyChangesTheMount
// pins V2-C31's partition: the projected directory is keyed by the stable
// environment, server and workspace identities, so changing any one of them
// addresses a different subtree. The partitions are siblings, not ancestors,
// so a Job mounted on one cannot read or write its neighbour's cache.
func TestFixedNodeCacheProjectionPartitionsEveryDomainKey__ChangingOneKeyChangesTheMount(t *testing.T) {
	base := fixedCachePath(t, fixedEntry(t))
	if !nodecache.IsDomain(path.Base(base)) {
		t.Fatalf("projected workspace directory %q is not a domain partition", base)
	}
	seen := map[string]string{"base": base}
	for name, mutate := range map[string]func(*TaskEntry, *attempt.Binding){
		"environment": func(entry *TaskEntry, binding *attempt.Binding) {
			entry.EnvironmentID = "build-b"
			binding.EnvironmentID = "build-b"
		},
		"server": func(entry *TaskEntry, binding *attempt.Binding) {
			entry.SourceID = "src-b"
			binding.SourceID = "src-b"
		},
		"workspace": func(entry *TaskEntry, binding *attempt.Binding) {
			entry.WorkspaceID = "ws-b"
			binding.WorkspaceID = "ws-b"
		},
	} {
		got := fixedCachePath(t, fixedEntryRebound(t, mutate))
		if got == base {
			t.Errorf("changing the %s key kept the same projection %q", name, got)
		}
		for otherName, other := range seen {
			if pathsOverlap(got, other) {
				t.Errorf("the %s partition %q overlaps the %s partition %q; one Job could reach the other's cache", name, got, otherName, other)
			}
		}
		seen[name] = got
	}
}

// TestFixedNodeCacheProjectionMountsOnlyTheDomainAndNamesItTheDaemonRoot
// pins how the projected tree is used: the agent mounts exactly that subtree
// at the fixed workspaces path, and MULTICA_WORKSPACES_ROOT names the same
// in-Pod path, so the daemon's .repos cache is created inside the node
// partition rather than in the Pod-local emptyDirs.
func TestFixedNodeCacheProjectionMountsOnlyTheDomainAndNamesItTheDaemonRoot(t *testing.T) {
	job, _ := mustBuild(t, testConfig(), fixedEntry(t))
	spec := job.Spec.Template.Spec
	volume := volumeByName(t, spec.Volumes, fixedWorkspacesVolume)
	if volume.HostPath == nil || *volume.HostPath.Type != corev1.HostPathDirectoryOrCreate {
		t.Fatalf("workspaces volume = %+v, want a DirectoryOrCreate node hostPath", volume.VolumeSource)
	}
	if !hasMount(spec.Containers[0].VolumeMounts, fixedWorkspacesVolume, fixedWorkspacesDir) {
		t.Errorf("agent mounts = %+v, want the domain at %q", spec.Containers[0].VolumeMounts, fixedWorkspacesDir)
	}
	root := envByName(t, spec.Containers[0].Env, "MULTICA_WORKSPACES_ROOT")
	if root.Value != fixedWorkspacesDir {
		t.Errorf("MULTICA_WORKSPACES_ROOT = %q, want the projected domain %q", root.Value, fixedWorkspacesDir)
	}
	// The attempt-state volume is the attempt's own: the node root is for
	// repo objects and worktrees, never for the local records.
	state := volumeByName(t, spec.Volumes, "attempt-state")
	if state.HostPath != nil {
		t.Errorf("attempt state became node-local hostPath %+v; the node root carries the repo cache only", state.VolumeSource)
	}
}

// TestFixedNodeCacheProjectionRefusesAnUnauthorizedFrozenRoot__NoUnvettedPath
// pins the shape gate: the node root is a path the collector walks, so a
// relative, uncleaned or root-level value is refused before a Job exists.
func TestFixedNodeCacheProjectionRefusesAnUnauthorizedFrozenRoot__NoUnvettedPath(t *testing.T) {
	for name, root := range map[string]string{
		"relative":     "relative/node-root",
		"trailing":     "/srv/foreman/",
		"dot-segment":  "/srv/foreman/../foreman",
		"filesystem /": "/",
	} {
		entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
			binding.NodeStateRoot = root
		})
		_, _, _, err := newTestBuilder(t, testConfigWithIssuer()).Build(entry)
		if err == nil {
			t.Errorf("%s node root %q was projected", name, root)
			continue
		}
		if !strings.Contains(err.Error(), "node state root") {
			t.Errorf("%s node root error = %v, want the node-state-root rejection", name, err)
		}
	}
}

// TestFixedNodeCacheProjectionKeepsAPreUpgradeBindingOnTheOldLayout pins the
// version boundary V2-C08 draws: a binding frozen before the projection existed
// carries no node state root, and a render must not backfill one from the
// instance's current configuration. It renders the pre-upgrade layout — no
// node hostPath and no MULTICA_WORKSPACES_ROOT — so the attempt keeps the cache
// it was frozen with instead of silently acquiring a node tree it never
// authorized.
func TestFixedNodeCacheProjectionKeepsAPreUpgradeBindingOnTheOldLayout(t *testing.T) {
	entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
		// The pre-upgrade shape: no projection, no schema field, no frozen
		// supervisor image.
		binding.SchemaVersion = 0
		binding.NodeStateRoot = ""
		binding.RuntimeImage = ""
	})
	job, _ := mustBuild(t, testConfig(), entry)
	spec := job.Spec.Template.Spec
	for _, volume := range spec.Volumes {
		if volume.Name == fixedWorkspacesVolume {
			t.Errorf("a pre-upgrade binding projected the workspaces volume %+v", volume.VolumeSource)
		}
	}
	for _, env := range spec.Containers[0].Env {
		if env.Name == "MULTICA_WORKSPACES_ROOT" {
			t.Errorf("a pre-upgrade binding names MULTICA_WORKSPACES_ROOT = %q", env.Value)
		}
	}
}

// TestFixedNodeCacheProjectionAllowsASameNamedRemoteRoot__TwoAuthorizations
// pins the correction to a string-equality refusal: the node root and the
// environment's registered remote state root are different hosts, so the same
// path names two filesystems and neither projection reaches the other. The
// render accepts it and still never projects the remote root.
func TestFixedNodeCacheProjectionAllowsASameNamedRemoteRoot__TwoAuthorizations(t *testing.T) {
	const shared = "/var/lib/foreman"
	entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
		binding.StateRoot = shared
		binding.NodeStateRoot = shared
	})
	binding := decodeFixedBinding(t, entry)
	job, _ := mustBuild(t, testConfig(), entry)
	want := path.Join(shared, nodecache.WorkspacesSegment,
		nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID))
	if got := volumeByName(t, job.Spec.Template.Spec.Volumes, fixedWorkspacesVolume).HostPath.Path; got != want {
		t.Errorf("workspaces volume = %q, want the node root's own domain %q", got, want)
	}
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.HostPath != nil && volume.HostPath.Path == shared {
			t.Errorf("the environment's remote state root %q is projected as a hostPath", shared)
		}
	}
}

// TestFixedNodeCacheProjectionRefusesASocketInsideTheCacheTree__ActualOverlap
// pins the other half of the same correction: when the projected cache tree
// really contains another host projection (the frozen unix socket), the Job
// could replace the socket it connects to, so the render refuses it.
func TestFixedNodeCacheProjectionRefusesASocketInsideTheCacheTree__ActualOverlap(t *testing.T) {
	entry := fixedEntryRebound(t, func(entry *TaskEntry, binding *attempt.Binding) {
		binding.NodeStateRoot = "/var/lib/foreman"
		domain := nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID)
		binding.Endpoint = "unix://" + path.Join("/var/lib/foreman", nodecache.WorkspacesSegment, domain, "rsbxd.sock")
	})
	_, _, _, err := newTestBuilder(t, testConfigWithIssuer()).Build(entry)
	if err == nil {
		t.Fatal("the render projected a cache tree containing the frozen socket")
	}
	if !strings.Contains(err.Error(), "overlaps the frozen socket") {
		t.Errorf("error = %v, want the overlapping-projection rejection", err)
	}
}

// TestFixedBindingCarriesTheFrozenNodeRoot keeps the frozen set explicit: the
// node root is part of the attempt binding, so re-rendering cannot derive it
// from the instance that happens to rebuild the Job.
func TestFixedBindingCarriesTheFrozenNodeRoot(t *testing.T) {
	binding := decodeFixedBinding(t, fixedEntry(t))
	if binding.NodeStateRoot == "" {
		t.Fatal("the fixed binding carries no node state root; the render would have to read the instance configuration")
	}
}

// TestFixedNodeCacheProjectionReusesOneDomainPerPartition__AttemptsKeepIndependentState
// pins the reuse side of V2-C31: two attempts of the same environment, server
// and workspace project the same node directory, so the second can reuse the
// bare repo the first left there. Their worktrees are still per attempt: each
// Job's attempt-state volume is its own emptyDir, never the shared node tree.
func TestFixedNodeCacheProjectionReusesOneDomainPerPartition__AttemptsKeepIndependentState(t *testing.T) {
	first := fixedEntry(t)
	second := fixedEntryRebound(t, func(entry *TaskEntry, binding *attempt.Binding) {
		entry.Attempt = 2
		binding.AttemptID = "task-v2-2"
	})
	binding := decodeFixedBinding(t, second)
	want := path.Join("/var/lib/foreman", nodecache.WorkspacesSegment,
		nodecache.DomainKey(binding.EnvironmentID, binding.SourceID, binding.WorkspaceID))
	if got := fixedCachePath(t, first); got != want {
		t.Errorf("first attempt domain = %q, want the partition %q", got, want)
	}
	if got := fixedCachePath(t, second); got != want {
		t.Errorf("second attempt domain = %q, want the same partition %q", got, want)
	}
	job, _ := mustBuild(t, testConfig(), second)
	state := volumeByName(t, job.Spec.Template.Spec.Volumes, "attempt-state")
	if state.EmptyDir == nil {
		t.Errorf("attempt state volume = %+v, want the attempt's own emptyDir", state.VolumeSource)
	}
}

// TestFixedRuntimePullsAMovableSupervisorOnEveryStart__DigestStaysCached pins
// the schema/deployment version boundary: a binding that carries the node cache
// projection is rejected by a supervisor built before it, so the binding names
// the supervisor image it may run on, and a movable reference is pulled on
// every start while a digest keeps the node's cached layer.
func TestFixedRuntimePullsAMovableSupervisorOnEveryStart__DigestStaysCached(t *testing.T) {
	for name, test := range map[string]struct {
		image string
		want  corev1.PullPolicy
	}{
		"movable tag": {"ghcr.io/tsic404/foreman:latest", corev1.PullAlways},
		"digest":      {"ghcr.io/tsic404/foreman@sha256:" + strings.Repeat("2", 64), corev1.PullIfNotPresent},
	} {
		entry := fixedEntryRebound(t, func(_ *TaskEntry, binding *attempt.Binding) {
			binding.RuntimeImage = test.image
		})
		cfg := testConfigWithIssuer()
		// The deployment's own image is a different, older release: a schema-2
		// binding must render the frozen one, not this.
		cfg.JobRuntimeImage = "ghcr.io/tsic404/foreman@sha256:" + strings.Repeat("5", 64)
		job, _, _, err := newTestBuilder(t, cfg).Build(entry)
		if err != nil {
			t.Fatalf("%s: Build: %v", name, err)
		}
		init := job.Spec.Template.Spec.InitContainers[0]
		if init.Image != test.image {
			t.Errorf("%s supervisor image = %q, want the frozen %q", name, init.Image, test.image)
		}
		if init.ImagePullPolicy != test.want {
			t.Errorf("%s image pull policy = %q, want %q", name, init.ImagePullPolicy, test.want)
		}
	}
}
