package release

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// erroringStore wraps the in-memory store and fails or hides one selected
// GetDefinition call, so a service's mid-request reread can be inspected.
type erroringStore struct {
	Store
	getCalls         int
	getErrOnCall     int
	getMissingOnCall int
	getErr           error
	putErr           error
}

var errStoreUnavailable = errors.New("store is unavailable")

func (s *erroringStore) GetDefinition(ctx context.Context, id string) (Definition, bool, error) {
	s.getCalls++
	if s.getErrOnCall > 0 && s.getCalls == s.getErrOnCall {
		return Definition{}, false, s.getErr
	}
	if s.getMissingOnCall > 0 && s.getCalls == s.getMissingOnCall {
		return Definition{}, false, nil
	}
	return s.Store.GetDefinition(ctx, id)
}

func (s *erroringStore) PutDefinition(ctx context.Context, definition Definition) error {
	if s.putErr != nil {
		return s.putErr
	}
	return s.Store.PutDefinition(ctx, definition)
}

// hookFetcher returns one body and runs a one-shot hook before it does, which
// is where a release's verification window can be moved underneath a publish.
type hookFetcher struct {
	body  []byte
	hook  func()
	calls int
}

func (f *hookFetcher) Fetch(_ context.Context, _ string, _ int64) ([]byte, error) {
	f.calls++
	if f.hook != nil {
		hook := f.hook
		f.hook = nil
		hook()
	}
	return f.body, nil
}

// hookDirectory runs a one-shot hook when the impact preview reads the source.
type hookDirectory struct {
	source SourceDirectory
	ok     bool
	hook   func()
}

func (d *hookDirectory) ReadSource(context.Context, string) (SourceDirectory, bool) {
	if d.hook != nil {
		hook := d.hook
		d.hook = nil
		hook()
	}
	return d.source, d.ok
}

func newServiceWithStore(t *testing.T, store Store, fetcher Fetcher, directory Directory) *Service {
	t.Helper()
	cache := NewMemoryArtifactCache()
	service, err := New(Config{
		Store:        store,
		Verifier:     Verifier{Fetcher: fetcher, Cache: cache},
		Artifacts:    cache,
		Directory:    directory,
		Clock:        func() time.Time { return testNow },
		TickInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return service
}

// TestPublish__RefusesRequestsThatCannotBecomeThePointer covers the guard
// clauses: an unknown definition, no version, a version below the minimum and
// a candidate nobody registered all leave the pointer alone.
func TestPublish__RefusesRequestsThatCannotBecomeThePointer(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}

	t.Run("unknown definition", func(t *testing.T) {
		service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
		if _, err := service.Publish(context.Background(), "missing", "1.0.0", 0, 0, "test"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("empty version", func(t *testing.T) {
		service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
		singlePlatformDefinition(t, service)
		outcome, err := service.Publish(context.Background(), "omp", "  ", 0, 0, "test")
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if outcome.Result != PublishFailed || !containsReason(outcome.Reasons, "version is required") {
			t.Fatalf("outcome = %+v, want a failed request for the missing version", outcome)
		}
	})

	t.Run("below the minimum", func(t *testing.T) {
		service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
		if _, err := service.RegisterDefinition(context.Background(), Definition{
			ID: "omp", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
			RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
			MinimumVersion:    "2.0.0",
		}, "test"); err != nil {
			t.Fatalf("RegisterDefinition: %v", err)
		}
		view := addVersion(t, service, "1.0.0", []Artifact{
			artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
		})
		outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
		if err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if outcome.Result != PublishFailed || !containsReason(outcome.Reasons, "below the minimum 2.0.0") {
			t.Fatalf("outcome = %+v, want a minimum-version rejection", outcome)
		}
	})

	t.Run("unregistered version", func(t *testing.T) {
		service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
		singlePlatformDefinition(t, service)
		if _, err := service.Publish(context.Background(), "omp", "9.9.9", 0, 0, "test"); !errors.Is(err, ErrVersionNotFound) {
			t.Fatalf("err = %v, want ErrVersionNotFound", err)
		}
	})

	t.Run("unreadable store", func(t *testing.T) {
		store := &erroringStore{Store: NewMemoryStore(), getErrOnCall: 1, getErr: errStoreUnavailable}
		service := newServiceWithStore(t, store, fetcher, syncedDirectory())
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", 0, 0, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})
}

// TestPublish__RefusesAVersionWhoseArtifactsAreNotOneValidSet keeps a
// candidate that reached the store unvalidated from becoming a release.
func TestPublish__RefusesAVersionWhoseArtifactsAreNotOneValidSet(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	definition, _, err := service.store.GetDefinition(context.Background(), "omp")
	if err != nil {
		t.Fatalf("GetDefinition: %v", err)
	}
	definition.Candidates[0].Artifacts[0].Digest = "not-a-digest"
	if err := service.store.PutDefinition(context.Background(), definition); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != PublishFailed || !containsReason(outcome.Reasons, "sha256") {
		t.Fatalf("outcome = %+v, want an invalid-artifact rejection", outcome)
	}
}

// TestPublish__RefusesAVersionAlreadyVerifiedWithDifferentArtifacts pins the
// immutability clause: a version is one payload, not a mutable label.
func TestPublish__RefusesAVersionAlreadyVerifiedWithDifferentArtifacts(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	definition, _, err := service.store.GetDefinition(context.Background(), "omp")
	if err != nil {
		t.Fatalf("GetDefinition: %v", err)
	}
	definition.Verified = map[string]VerifiedVersion{"1.0.0": {
		Artifacts: []Artifact{{
			Platform: Platform{OS: "linux", Arch: "amd64"},
			URL:      "https://mirror.test/other",
			Digest:   digestOf([]byte("other")),
			Size:     5,
		}},
	}}
	if err := service.store.PutDefinition(context.Background(), definition); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != PublishFailed || !containsReason(outcome.Reasons, ErrVersionImmutable.Error()) {
		t.Fatalf("outcome = %+v, want the immutability rejection", outcome)
	}
	if outcome.KeptVersion != "" {
		t.Fatalf("kept version = %q, want no pointer", outcome.KeptVersion)
	}
}

// TestPublish__ReportsACandidateSetThatMovedDuringVerification covers the
// reread after the artifacts were judged: a check that landed meanwhile makes
// the preview stale, so the publish must not switch the pointer.
func TestPublish__ReportsACandidateSetThatMovedDuringVerification(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &hookFetcher{body: amd64}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	fetcher.hook = func() {
		definition, _, err := service.store.GetDefinition(context.Background(), "omp")
		if err != nil {
			t.Fatalf("GetDefinition in hook: %v", err)
		}
		definition.CheckGeneration++
		if err := service.store.PutDefinition(context.Background(), definition); err != nil {
			t.Fatalf("PutDefinition in hook: %v", err)
		}
	}
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != PublishConflict || !containsReason(outcome.Reasons, ErrGenerationStale.Error()) {
		t.Fatalf("outcome = %+v, want a stale candidate-set conflict", outcome)
	}
	if outcome.Generation != view.CheckGeneration+1 {
		t.Fatalf("generation = %d, want the moved %d", outcome.Generation, view.CheckGeneration+1)
	}
	if outcome.Published != nil {
		t.Fatal("a stale publish named a published release")
	}
}

// TestPublish__ReportsACandidateSetThatMovedDuringThePreview covers the second
// reread: the pointer switch is guarded by the same generation even after the
// impact preview read the definition.
func TestPublish__ReportsACandidateSetThatMovedDuringThePreview(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	directory := &hookDirectory{source: syncedDirectory().source, ok: true}
	service := newTestService(t, fetcher, directory, fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	directory.hook = func() {
		definition, _, err := service.store.GetDefinition(context.Background(), "omp")
		if err != nil {
			t.Fatalf("GetDefinition in hook: %v", err)
		}
		definition.CheckGeneration++
		if err := service.store.PutDefinition(context.Background(), definition); err != nil {
			t.Fatalf("PutDefinition in hook: %v", err)
		}
	}
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != PublishConflict || !containsReason(outcome.Reasons, ErrGenerationStale.Error()) {
		t.Fatalf("outcome = %+v, want a stale-preview conflict", outcome)
	}
}

// TestPublish__ReportsAReleasePointerThatMovedDuringVerification covers the
// release-generation CAS: another publish landed after the caller saw the
// pointer, so this request must not overwrite it.
func TestPublish__ReportsAReleasePointerThatMovedDuringVerification(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &hookFetcher{body: amd64}
	service := newTestService(t, fetcher, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	view := addVersion(t, service, "1.0.0", []Artifact{
		artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
	})
	fetcher.hook = func() {
		definition, _, err := service.store.GetDefinition(context.Background(), "omp")
		if err != nil {
			t.Fatalf("GetDefinition in hook: %v", err)
		}
		definition.Current = &Release{
			Version: "0.9.0", Generation: 5,
			Artifacts: []Artifact{{
				Platform: Platform{OS: "linux", Arch: "amd64"},
				URL:      "https://mirror.test/omp-old", Digest: digestOf([]byte("old")), Size: 3,
			}},
		}
		if err := service.store.PutDefinition(context.Background(), definition); err != nil {
			t.Fatalf("PutDefinition in hook: %v", err)
		}
	}
	outcome, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != PublishConflict || !containsReason(outcome.Reasons, ErrReleaseStale.Error()) {
		t.Fatalf("outcome = %+v, want a stale release-pointer conflict", outcome)
	}
	if outcome.KeptVersion != "0.9.0" {
		t.Fatalf("kept version = %q, want the pointer that landed first", outcome.KeptVersion)
	}
}

// TestPublish__FailsWhenTheStoreDropsTheDefinitionBeforeTheSwitch covers the
// reread failures: a definition that vanished or became unreadable is not a
// reason to claim a publication.
func TestPublish__FailsWhenTheStoreDropsTheDefinitionBeforeTheSwitch(t *testing.T) {
	amd64 := elfFor("amd64")
	fetcher := &fakeFetcher{bodies: map[string][]byte{"https://mirror.test/omp-amd64": amd64}}
	setup := func(t *testing.T) (*Service, *erroringStore, DefinitionView) {
		t.Helper()
		store := &erroringStore{Store: NewMemoryStore()}
		service := newServiceWithStore(t, store, fetcher, syncedDirectory())
		singlePlatformDefinition(t, service)
		view := addVersion(t, service, "1.0.0", []Artifact{
			artifactForTest(Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/omp-amd64", amd64),
		})
		return service, store, view
	}

	t.Run("snapshot unreadable", func(t *testing.T) {
		service, store, view := setup(t)
		store.getCalls, store.getErrOnCall, store.getErr = 0, 2, errStoreUnavailable
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})

	t.Run("snapshot vanished", func(t *testing.T) {
		service, store, view := setup(t)
		store.getCalls, store.getMissingOnCall = 0, 2
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("switch reread unreadable", func(t *testing.T) {
		service, store, view := setup(t)
		store.getCalls, store.getErrOnCall, store.getErr = 0, 3, errStoreUnavailable
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})

	t.Run("switch reread vanished", func(t *testing.T) {
		service, store, view := setup(t)
		store.getCalls, store.getMissingOnCall = 0, 3
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("pointer write refused", func(t *testing.T) {
		service, store, view := setup(t)
		store.putErr = errStoreUnavailable
		if _, err := service.Publish(context.Background(), "omp", "1.0.0", view.CheckGeneration, view.CurrentGeneration, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})
}

// TestRegisterDefinition__RequiresARegisteredReleaseDomain keeps a definition
// from naming a source the directory cannot reverse through.
func TestRegisterDefinition__RequiresARegisteredReleaseDomain(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, fakeDirectory{ok: false}, fakeRuns{})
	_, err := service.RegisterDefinition(context.Background(), Definition{
		ID: "omp", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
	}, "test")
	if err == nil || !strings.Contains(err.Error(), "not a registered source") {
		t.Fatalf("err = %v, want the unregistered-domain refusal", err)
	}
}

// TestRegisterDefinition__RejectsADuplicateIDAndSurfacesStoreFailures pins the
// registration write clauses.
func TestRegisterDefinition__RejectsADuplicateIDAndSurfacesStoreFailures(t *testing.T) {
	definition := Definition{
		ID: "omp", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
	}
	t.Run("duplicate", func(t *testing.T) {
		service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
		if _, err := service.RegisterDefinition(context.Background(), definition, "test"); err != nil {
			t.Fatalf("first RegisterDefinition: %v", err)
		}
		if _, err := service.RegisterDefinition(context.Background(), definition, "test"); err == nil || !strings.Contains(err.Error(), "already registered") {
			t.Fatalf("err = %v, want the duplicate refusal", err)
		}
	})

	t.Run("read failure", func(t *testing.T) {
		store := &erroringStore{Store: NewMemoryStore(), getErrOnCall: 1, getErr: errStoreUnavailable}
		service := newServiceWithStore(t, store, &fakeFetcher{}, syncedDirectory())
		if _, err := service.RegisterDefinition(context.Background(), definition, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})

	t.Run("write failure", func(t *testing.T) {
		store := &erroringStore{Store: NewMemoryStore(), putErr: errStoreUnavailable}
		service := newServiceWithStore(t, store, &fakeFetcher{}, syncedDirectory())
		if _, err := service.RegisterDefinition(context.Background(), definition, "test"); !errors.Is(err, errStoreUnavailable) {
			t.Fatalf("err = %v, want the store failure", err)
		}
	})
}
