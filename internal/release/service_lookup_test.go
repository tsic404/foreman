package release

import (
	"context"
	"errors"
	"testing"
)

// TestAdapterForPlatform__ResolvesTheDigestForTheNamedPlatform pins the
// discovery lookup: the digest must be the payload that platform actually
// receives, and a missing platform is not a wildcard.
func TestAdapterForPlatform__ResolvesTheDigestForTheNamedPlatform(t *testing.T) {
	amd64 := elfFor("amd64")
	arm64 := elfFor("arm64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{
		"https://mirror.test/omp-amd64": amd64,
		"https://mirror.test/omp-arm64": arm64,
	}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	registerTestDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
		artifactForTest(Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/omp-arm64", arm64),
	})
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil || outcome.Result != PublishPublished {
		t.Fatalf("Publish = %+v, %v", outcome, err)
	}

	adapter, digest, ok := service.AdapterForPlatform(context.Background(), "atlas", "omp", "linux/amd64")
	if !ok || adapter != "omp" || digest != digestOf(amd64) {
		t.Fatalf("amd64 lookup = %q %q %v, want omp %q true", adapter, digest, ok, digestOf(amd64))
	}
	adapter, digest, ok = service.AdapterForPlatform(context.Background(), "atlas", "omp", "linux/arm64")
	if !ok || digest != digestOf(arm64) {
		t.Fatalf("arm64 lookup = %q %q %v, want %q", adapter, digest, ok, digestOf(arm64))
	}
	adapter, digest, ok = service.AdapterForPlatform(context.Background(), "atlas", "omp", "")
	if !ok || adapter != "omp" || digest != "" {
		t.Fatalf("no-platform lookup = %q %q %v, want omp with no digest", adapter, digest, ok)
	}
	if _, _, ok := service.AdapterForPlatform(context.Background(), "other", "omp", "linux/amd64"); ok {
		t.Fatal("a definition from another release domain was resolvable")
	}
	if _, _, ok := service.AdapterForPlatform(context.Background(), "atlas", "missing", "linux/amd64"); ok {
		t.Fatal("an unregistered definition was resolvable")
	}
	adapter, digest, ok = service.Adapter(context.Background(), "atlas", "omp")
	if !ok || adapter != "omp" || digest != "" {
		t.Fatalf("Adapter = %q %q %v, want omp with no digest", adapter, digest, ok)
	}
}

// TestCurrentLineLookups__PickTheHighestVersionOfTheMatchingKind covers the
// claim-time snapshot: the newest published version of the requested line and
// its per-platform digests, never another adapter's or kind's pointer.
func TestCurrentLineLookups__PickTheHighestVersionOfTheMatchingKind(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil || outcome.Result != PublishPublished {
		t.Fatalf("Publish = %+v, %v", outcome, err)
	}
	newer := Release{
		Version: "2.0.0", Generation: 1,
		Artifacts: []Artifact{{
			Platform: Platform{OS: "linux", Arch: "arm64"},
			URL:      "https://mirror.test/omp-next",
			Digest:   digestOf([]byte("next")),
			Size:     int64(len([]byte("next"))),
		}},
	}
	if err := service.store.PutDefinition(context.Background(), Definition{
		ID: "omp-next", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "arm64"}},
		Candidates:        []Candidate{{Version: "2.0.0", Artifacts: newer.Artifacts}},
		Releases:          []Release{newer},
		Current:           &newer,
	}); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}
	multica := Release{Version: "0.5.0", Generation: 1}
	if err := service.store.PutDefinition(context.Background(), Definition{
		ID: "multica", Kind: KindMultica, ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
		Releases:          []Release{multica},
		Current:           &multica,
	}); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}

	version, ok := service.CurrentVersion(context.Background(), "atlas", KindAgent, "omp")
	if !ok || version != "2.0.0" {
		t.Fatalf("CurrentVersion(agent omp) = %q %v, want 2.0.0", version, ok)
	}
	if _, ok := service.CurrentVersion(context.Background(), "atlas", KindAgent, "claude"); ok {
		t.Fatal("an unrelated adapter resolved a current version")
	}
	version, ok = service.CurrentVersion(context.Background(), "atlas", KindMultica, "")
	if !ok || version != "0.5.0" {
		t.Fatalf("CurrentVersion(multica) = %q %v, want 0.5.0", version, ok)
	}
	if _, ok := service.CurrentVersion(context.Background(), "elsewhere", KindMultica, ""); ok {
		t.Fatal("another release domain resolved a current version")
	}
	version, digests, ok := service.CurrentRelease(context.Background(), "atlas", KindAgent, "omp")
	if !ok || version != "2.0.0" || digests["linux/arm64"] != digestOf([]byte("next")) {
		t.Fatalf("CurrentRelease = %q %+v %v", version, digests, ok)
	}
	if _, _, ok := service.CurrentRelease(context.Background(), "atlas", KindAgent, "claude"); ok {
		t.Fatal("an unrelated adapter resolved a current release")
	}
	digest, ok := service.CurrentDigest(context.Background(), "atlas", "omp", "linux/arm64")
	if !ok || digest != digestOf([]byte("next")) {
		t.Fatalf("CurrentDigest(arm64) = %q %v, want the newer artifact", digest, ok)
	}
	if _, ok := service.CurrentDigest(context.Background(), "atlas", "omp", "darwin/arm64"); ok {
		t.Fatal("a platform with no artifact resolved a digest")
	}
	if _, ok := service.CurrentDigest(context.Background(), "atlas", "claude", "linux/arm64"); ok {
		t.Fatal("an unrelated adapter resolved a digest")
	}
}

// TestListAndGet__AnswerEveryRegisteredDefinition covers the management reads
// and the not-found answer.
func TestListAndGet__AnswerEveryRegisteredDefinition(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	if views, err := service.List(context.Background()); err != nil || len(views) != 0 {
		t.Fatalf("List on an empty service = %+v, %v", views, err)
	}
	registerTestDefinition(t, service)
	if _, err := service.RegisterDefinition(context.Background(), Definition{
		ID: "single", Kind: KindAgent, Adapter: "other", ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
	}, "test"); err != nil {
		t.Fatalf("RegisterDefinition(single): %v", err)
	}
	views, err := service.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(views) != 2 || views[0].CLIID != "omp" || views[1].CLIID != "single" {
		t.Fatalf("List = %+v, want both definitions", views)
	}
	view, ok, err := service.Get(context.Background(), "omp")
	if err != nil || !ok || view.CLIID != "omp" {
		t.Fatalf("Get(omp) = %+v %v %v", view, ok, err)
	}
	if _, ok, err := service.Get(context.Background(), "missing"); err != nil || ok {
		t.Fatalf("Get(missing) = %v %v, want not found", ok, err)
	}
}

// TestImpact__RejectsAnUnknownDefinitionAndAMovedReleasePointer keeps a stale
// preview from answering as if the pointer had not moved.
func TestImpact__RejectsAnUnknownDefinitionAndAMovedReleasePointer(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil || outcome.Result != PublishPublished {
		t.Fatalf("Publish = %+v, %v", outcome, err)
	}

	if _, err := service.Impact(context.Background(), ImpactRequest{CLIID: "missing"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Impact(missing) err = %v, want ErrNotFound", err)
	}
	if _, err := service.Impact(context.Background(), ImpactRequest{
		CLIID: "omp", ExpectedReleaseGeneration: 99,
	}); !errors.Is(err, ErrReleaseStale) {
		t.Fatalf("Impact(stale release generation) err = %v, want ErrReleaseStale", err)
	}
	impact, err := service.Impact(context.Background(), ImpactRequest{
		CLIID: "omp", ExpectedReleaseGeneration: 1,
	})
	if err != nil {
		t.Fatalf("Impact: %v", err)
	}
	if !impact.Known || impact.Candidate != "1.0.0" || impact.AffectedAgents == nil || *impact.AffectedAgents != 1 {
		t.Fatalf("Impact = %+v, want one known affected Agent", impact)
	}
}

// TestVerifiedArtifactByDomain__AnswersOnlyInsideTheNamedDomain covers the
// discovery executor's read seam, including a digest that no definition
// retained.
func TestVerifiedArtifactByDomain__AnswersOnlyInsideTheNamedDomain(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil || outcome.Result != PublishPublished {
		t.Fatalf("Publish = %+v, %v", outcome, err)
	}
	body, err := service.VerifiedArtifactByDomain(context.Background(), "atlas", digestOf(amd64))
	if err != nil || string(body) != string(amd64) {
		t.Fatalf("VerifiedArtifactByDomain = %d bytes, %v", len(body), err)
	}
	if _, err := service.VerifiedArtifactByDomain(context.Background(), "other", digestOf(amd64)); !errors.Is(err, ErrArtifactNotFound) {
		t.Fatalf("wrong domain err = %v, want ErrArtifactNotFound", err)
	}
	if _, err := service.VerifiedArtifactByDomain(context.Background(), "atlas", digestOf([]byte("unknown"))); !errors.Is(err, ErrArtifactNotFound) {
		t.Fatalf("unknown digest err = %v, want ErrArtifactNotFound", err)
	}
	published := viewArtifacts(outcome)
	digests := make(map[string]string, len(published))
	for _, artifact := range published {
		digests[artifact.Platform.Key()] = artifact.Digest
	}
	if digest, libc, ok := SelectDigest(digests, " Linux/AMD64 ", service.ClientLibcs()); !ok || digest != digestOf(amd64) || libc != "" {
		t.Fatalf("SelectDigest = %q %q %v, want %q with no runtime", digest, libc, ok, digestOf(amd64))
	}
}

func viewArtifacts(outcome PublishOutcome) []Artifact {
	if outcome.Published == nil {
		return nil
	}
	return outcome.Published.Artifacts
}

// TestVerifiedAgentReleases__RequiresAVerificationRecordCoveringEveryPlatform
// is the registration eligibility seam: a Current pointer alone is not proof
// that the published payload passed verification.
func TestVerifiedAgentReleases__RequiresAVerificationRecordCoveringEveryPlatform(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	platforms := []Platform{{OS: "linux", Arch: "amd64"}, {OS: "linux", Arch: "arm64"}}
	artifacts := []Artifact{
		{Platform: platforms[0], URL: "https://mirror.test/a", Digest: digestOf([]byte("a")), Size: 1},
		{Platform: platforms[1], URL: "https://mirror.test/b", Digest: digestOf([]byte("b")), Size: 1},
	}
	checks := []Verification{
		{Platform: platforms[0], OK: true, Digest: artifacts[0].Digest},
		{Platform: platforms[1], OK: true, Digest: artifacts[1].Digest},
	}
	current := &Release{Version: "1.0.0", Generation: 1, Artifacts: artifacts}
	verified := VerifiedVersion{Artifacts: artifacts, Checks: checks}
	put := func(definition Definition) {
		t.Helper()
		if err := service.store.PutDefinition(context.Background(), definition); err != nil {
			t.Fatalf("PutDefinition(%s): %v", definition.ID, err)
		}
	}
	put(Definition{
		ID: "covered", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": verified},
	})
	put(Definition{
		ID: "no-record", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
	})
	put(Definition{
		ID: "other-artifacts", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": {
			Artifacts: []Artifact{{Platform: platforms[0], URL: "https://mirror.test/a", Digest: digestOf([]byte("z")), Size: 1}},
			Checks:    checks,
		}},
	})
	put(Definition{
		ID: "incomplete-checks", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": {Artifacts: artifacts, Checks: checks[:1]}},
	})
	put(Definition{
		ID: "not-ok", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": {Artifacts: artifacts, Checks: []Verification{
			{Platform: platforms[0], OK: true, Digest: artifacts[0].Digest},
			{Platform: platforms[1], OK: false, Digest: artifacts[1].Digest},
		}}},
	})
	put(Definition{
		ID: "no-artifacts", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: platforms,
		Current:           &Release{Version: "1.0.0", Generation: 1},
		Verified:          map[string]VerifiedVersion{"1.0.0": {}},
	})
	put(Definition{
		ID: "multica", Kind: KindMultica, ServerID: "atlas",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": verified},
	})
	put(Definition{
		ID: "elsewhere", Kind: KindAgent, Adapter: "omp", ServerID: "other",
		RequiredPlatforms: platforms, Current: current,
		Verified: map[string]VerifiedVersion{"1.0.0": verified},
	})

	releases, err := service.VerifiedAgentReleases(context.Background(), "atlas")
	if err != nil {
		t.Fatalf("VerifiedAgentReleases: %v", err)
	}
	if len(releases) != 1 || releases[0].CLIID != "covered" || releases[0].Version != "1.0.0" ||
		len(releases[0].Artifacts) != 2 || releases[0].Adapter != "omp" {
		t.Fatalf("VerifiedAgentReleases = %+v, want only the fully covered definition", releases)
	}
}
