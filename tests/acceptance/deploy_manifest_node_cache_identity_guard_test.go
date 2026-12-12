// Repo-side guard, not a design case: it pins the collector's half of the node
// cache ownership. A fixed-render Job runs its carrier as UID 0 and creates the
// domain lock 0600, so a collector with another identity could neither open the
// lock nor remove the tree it guards — the domain would be permanently
// unreclaimable while every unit still looked healthy. The guard reads
// deploy/40-foreman-gc.yaml and holds the manifest to the writing identity.
// Registered in acceptanceFixtures, so the census does not count it as a design
// case's evidence.
package acceptance

import (
	"encoding/json"
	"path/filepath"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

func deployedForemanGCDaemonSet(t *testing.T) appsv1.DaemonSet {
	t.Helper()
	for _, doc := range yamlDocuments(t, filepath.Join("..", "..", "deploy", "40-foreman-gc.yaml")) {
		jsonBytes, err := utilyaml.ToJSON(doc)
		if err != nil {
			t.Fatalf("deploy/40-foreman-gc.yaml document is not valid YAML: %v", err)
		}
		var typeMeta metav1.TypeMeta
		if err := json.Unmarshal(jsonBytes, &typeMeta); err != nil {
			t.Fatalf("decode document type: %v", err)
		}
		if typeMeta.Kind != "DaemonSet" {
			continue
		}
		var daemonSet appsv1.DaemonSet
		if err := json.Unmarshal(jsonBytes, &daemonSet); err != nil {
			t.Fatalf("decode the DaemonSet: %v", err)
		}
		return daemonSet
	}
	t.Fatal("deploy/40-foreman-gc.yaml carries no DaemonSet")
	return appsv1.DaemonSet{}
}

// TestDeployManifestRunsTheNodeCollectorUnderTheCacheWritersIdentity pins the
// reclamation identity: the collector must run as the UID the Job writes with,
// and keep the capabilities needed to remove a tree another template Job wrote
// under a different user. A non-root collector here leaves every Job-created
// domain unreadable and therefore unreclaimable, without failing any round.
func TestDeployManifestRunsTheNodeCollectorUnderTheCacheWritersIdentity(t *testing.T) {
	daemonSet := deployedForemanGCDaemonSet(t)
	pod := daemonSet.Spec.Template.Spec
	if pod.SecurityContext == nil || pod.SecurityContext.RunAsUser == nil {
		t.Fatal("the collector pod declares no runAsUser: the identity that reclaims the cache is unknown")
	}
	if *pod.SecurityContext.RunAsUser != 0 {
		t.Errorf("collector pod runAsUser = %d, want 0 (the Job's writing identity)", *pod.SecurityContext.RunAsUser)
	}
	if pod.SecurityContext.RunAsNonRoot != nil && *pod.SecurityContext.RunAsNonRoot {
		t.Error("the collector is forced non-root: it cannot open a Job-created 0600 domain lock")
	}

	if len(pod.Containers) == 0 {
		t.Fatal("the DaemonSet declares no container")
	}
	container := pod.Containers[0]
	if container.SecurityContext == nil || container.SecurityContext.RunAsUser == nil {
		t.Fatal("the collector container declares no runAsUser")
	}
	if *container.SecurityContext.RunAsUser != 0 {
		t.Errorf("collector container runAsUser = %d, want 0", *container.SecurityContext.RunAsUser)
	}

	added := map[string]bool{}
	if container.SecurityContext.Capabilities != nil {
		for _, capability := range container.SecurityContext.Capabilities.Add {
			added[string(capability)] = true
		}
	}
	for _, required := range []string{"DAC_OVERRIDE", "FOWNER"} {
		if !added[required] {
			t.Errorf("collector capabilities lack %s: a tree written under another identity could not be removed", required)
		}
	}
}
