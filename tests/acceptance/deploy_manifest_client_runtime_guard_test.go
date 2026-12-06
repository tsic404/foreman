// Repo-side guard, not a design case: it pins the deployment's half of the
// client-runtime pairing. The pinned carrier keeps glibc and the musl runtime
// the published Agent CLIs link; dropping musl here would refuse every
// musl-linked artifact at publish and at claim (V2-C10/C20), and a carrier
// pinned without that runtime would only fail at the loader inside the Job.
// Registered in acceptanceFixtures, so the census does not count it as a
// design case's evidence.
package acceptance

import (
	"strings"
	"testing"

	"github.com/tsic404/foreman/internal/jobbuilder"
)

func TestDeployManifestDeclaresTheCarrierRuntimeSet(t *testing.T) {
	deployment := deployedForemanDeployment(t)
	pod := deployment.Spec.Template.Spec

	var value string
	found := false
	for i := range pod.Containers {
		if pod.Containers[i].Name != "foreman" {
			continue
		}
		for _, env := range pod.Containers[i].Env {
			if env.Name == jobbuilder.EnvJobClientLibcs {
				value = env.Value
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("the Deployment declares no %s: the carrier's runtime set is not stated, so publishing and claiming cannot judge an artifact against it", jobbuilder.EnvJobClientLibcs)
	}
	if value != jobbuilder.DefaultClientLibcs {
		t.Errorf("%s = %q, want the contract default %q", jobbuilder.EnvJobClientLibcs, value, jobbuilder.DefaultClientLibcs)
	}
	// The shipped carrier carries the musl runtime the published Agent CLIs
	// link; a set without it refuses every one of them.
	if !strings.Contains(","+value+",", ",musl,") {
		t.Fatalf("%s = %q does not provide musl: every musl-linked Agent CLI would be refused", jobbuilder.EnvJobClientLibcs, value)
	}
}

func TestDeployManifestPinsTheContractCarrier(t *testing.T) {
	deployment := deployedForemanDeployment(t)
	pod := deployment.Spec.Template.Spec

	var image string
	found := false
	for i := range pod.Containers {
		if pod.Containers[i].Name != "foreman" {
			continue
		}
		for _, env := range pod.Containers[i].Env {
			if env.Name == jobbuilder.EnvJobImage {
				image = env.Value
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("the Deployment declares no %s", jobbuilder.EnvJobImage)
	}
	if image != jobbuilder.DefaultJobImage {
		t.Fatalf("%s = %q, but the contract default is %q: the two must name one carrier", jobbuilder.EnvJobImage, image, jobbuilder.DefaultJobImage)
	}
	if !strings.Contains(image, "@sha256:") {
		t.Fatalf("%s = %q is not a digest reference: a movable tag cannot freeze the carrier (V2-C08)", jobbuilder.EnvJobImage, image)
	}
	// The digest's contents are judged by the PR check's carrier job, which
	// pulls the image and requires the musl loader, its libc soname and the
	// musl C++/gcc runtimes. This test can only pin the reference.
}
