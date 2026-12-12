package nodecache

import "testing"

func validDeployment() Deployment {
	return Deployment{
		Schema:                 DeploymentSchema,
		Node:                   "node-1",
		Root:                   "/var/lib/foreman",
		RootDevice:             1,
		RootInode:              2,
		Revision:               "rev-1",
		JobIdentities:          []string{"multica-omp"},
		CollectorIdentity:      "foreman-gc",
		RemoteExposureVerified: true,
		ExposureRevision:       "exp-1",
	}
}

// TestDeploymentWithoutAnAuthorizedIdentityAuthorizesNothing pins the evidence
// table's identity column: a record that names no Job identity cannot authorize
// any Job's objects, so it must not validate at all.
func TestDeploymentWithoutAnAuthorizedIdentityAuthorizesNothing(t *testing.T) {
	cases := map[string]Deployment{
		"no identities":       func() Deployment { d := validDeployment(); d.JobIdentities = nil; return d }(),
		"empty entry":         func() Deployment { d := validDeployment(); d.JobIdentities = []string{"  "}; return d }(),
		"blank entries only":  func() Deployment { d := validDeployment(); d.JobIdentities = []string{"", " "}; return d }(),
		"no node":             func() Deployment { d := validDeployment(); d.Node = ""; return d }(),
		"unverified exposure": func() Deployment { d := validDeployment(); d.RemoteExposureVerified = false; return d }(),
	}
	for name, record := range cases {
		if record.Valid() {
			t.Errorf("%s: Valid accepted a record that authorizes nothing (%+v)", name, record)
		}
	}
	if !validDeployment().Valid() {
		t.Error("the fully specified record did not validate")
	}
}

// TestAuthorizesJobIsExact pins the comparison: a prefix, a case variant, an
// unlisted identity and an empty value are all unauthorized.
func TestAuthorizesJobIsExact(t *testing.T) {
	record := validDeployment()
	record.JobIdentities = []string{"multica-omp", "multica-secondary"}
	for _, identity := range []string{"multica-omp", "multica-secondary", " multica-omp "} {
		if !record.AuthorizesJob(identity) {
			t.Errorf("AuthorizesJob(%q) = false, want the listed identity", identity)
		}
	}
	for _, identity := range []string{"", "multica", "Multica-OMP", "multica-omp-2", "other"} {
		if record.AuthorizesJob(identity) {
			t.Errorf("AuthorizesJob(%q) = true, want only the exact listed identity", identity)
		}
	}
}

// TestDescribesUsesTheObservedStorageIdentity pins the root binding against a
// re-mounted directory at the same path.
func TestDescribesUsesTheObservedStorageIdentity(t *testing.T) {
	record := validDeployment()
	if !record.Describes("/var/lib/foreman", 1, 2) {
		t.Error("the record does not describe the root it names")
	}
	if record.Describes("/var/lib/foreman", 1, 3) {
		t.Error("a replaced storage identity at the same path was accepted")
	}
}
