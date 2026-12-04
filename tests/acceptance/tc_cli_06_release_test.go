// TC-CLI-06 CLI 验证后才能发布；归属 V2-AC17。
package acceptance

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/release"
)

// tccli06Fetch is the release verifier's controlled source. Bodies and per-URL
// failures are explicit fixtures; the call counter is how a test proves a
// rollback reused verified bytes instead of refetching them.
type tccli06Fetch struct {
	bodies map[string][]byte
	errs   map[string]error
	calls  int
}

func (f *tccli06Fetch) Fetch(_ context.Context, rawURL string, _ int64) ([]byte, error) {
	f.calls++
	if err, ok := f.errs[rawURL]; ok {
		return nil, err
	}
	body, ok := f.bodies[rawURL]
	if !ok {
		return nil, fmt.Errorf("no fixture for %s", rawURL)
	}
	return body, nil
}

type tccli06Directory struct{}

func (tccli06Directory) ReadSource(context.Context, string) (release.SourceDirectory, bool) {
	return release.SourceDirectory{ServerID: "atlas", Synced: true}, true
}

// tccli06ELF builds the minimal executable header the verifier inspects: a
// 64-bit little-endian ELF with the requested machine.
func tccli06ELF(arch string) []byte {
	body := make([]byte, 64)
	copy(body, []byte{0x7f, 'E', 'L', 'F', 2, 1, 1})
	machine := uint16(62)
	if arch == "arm64" {
		machine = 183
	}
	binary.LittleEndian.PutUint16(body[18:20], machine)
	return body
}

func tccli06Sum(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func tccli06Artifact(platform release.Platform, rawURL string, body []byte) release.Artifact {
	return release.Artifact{Platform: platform, URL: rawURL, Digest: tccli06Sum(body), Size: int64(len(body))}
}

func tccli06Service(t *testing.T, fetch release.Fetcher) (*release.Service, *release.MemoryArtifactCache) {
	t.Helper()
	cache := release.NewMemoryArtifactCache()
	service, err := release.New(release.Config{
		Store:        release.NewMemoryStore(),
		Verifier:     release.Verifier{Fetcher: fetch, Cache: cache},
		Artifacts:    cache,
		Directory:    tccli06Directory{},
		Clock:        func() time.Time { return time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC) },
		TickInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("release.New: %v", err)
	}
	return service, cache
}

func tccli06RegisterDefinition(t *testing.T, service *release.Service) release.DefinitionView {
	t.Helper()
	view, err := service.RegisterDefinition(context.Background(), release.Definition{
		ID: "omp", Kind: release.KindAgent, Adapter: "omp", ServerID: "atlas",
		MinimumVersion: "1.0.0",
		RequiredPlatforms: []release.Platform{
			{OS: "linux", Arch: "amd64"},
			{OS: "linux", Arch: "arm64"},
		},
	}, "tc-cli-06")
	if err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	return view
}

func tccli06AddVersion(t *testing.T, service *release.Service, version string, artifacts []release.Artifact) release.DefinitionView {
	t.Helper()
	view, err := service.RegisterVersion(context.Background(), "omp", release.Candidate{
		Version: version, Artifacts: artifacts,
	}, "tc-cli-06")
	if err != nil {
		t.Fatalf("RegisterVersion %s: %v", version, err)
	}
	return view
}

func tccli06Publish(t *testing.T, service *release.Service, version string, view release.DefinitionView) release.PublishOutcome {
	t.Helper()
	outcome, err := service.Publish(context.Background(), "omp", version,
		view.CheckGeneration, view.CurrentGeneration, "tc-cli-06")
	if err != nil {
		t.Fatalf("Publish %s: %v", version, err)
	}
	return outcome
}

func tccli06View(t *testing.T, service *release.Service) release.DefinitionView {
	t.Helper()
	view, ok, err := service.Get(context.Background(), "omp")
	if err != nil || !ok {
		t.Fatalf("Get: found=%v err=%v", ok, err)
	}
	return view
}

func tccli06Reasons(outcome release.PublishOutcome) string {
	return strings.Join(outcome.Reasons, "; ")
}

// TestCLIRelease__PublishesOnlyACompletelyVerifiedSet drives the release domain
// through a missing platform, a wrong architecture, a bad digest and a
// non-executable entry. None may be promoted, and every failure leaves the
// previously published pointer current.
func TestCLIRelease__PublishesOnlyACompletelyVerifiedSet(t *testing.T) {
	amd64 := tccli06ELF("amd64")
	arm64 := tccli06ELF("arm64")
	plain := []byte("#!/bin/sh\necho not an executable payload\n")
	fetch := &tccli06Fetch{
		bodies: map[string][]byte{
			"https://mirror.test/v1-amd64": amd64,
			"https://mirror.test/v1-arm64": arm64,
			"https://mirror.test/v2-amd64": amd64,
			"https://mirror.test/v2-arm64": amd64,
			"https://mirror.test/v3-amd64": amd64,
			"https://mirror.test/v3-arm64": arm64,
			"https://mirror.test/v4-amd64": plain,
			"https://mirror.test/v4-arm64": arm64,
			"https://mirror.test/v5-amd64": amd64,
		},
	}
	service, _ := tccli06Service(t, fetch)
	tccli06RegisterDefinition(t, service)

	view := tccli06AddVersion(t, service, "1.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v1-amd64", amd64),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v1-arm64", arm64),
	})
	if outcome := tccli06Publish(t, service, "1.0.0", view); outcome.Result != release.PublishPublished {
		t.Fatalf("complete publish = %+v, want published", outcome)
	}

	// A digest that matches the registered header but was produced from the
	// amd64 payload must not be published as the arm64 entry.
	view = tccli06AddVersion(t, service, "2.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v2-amd64", amd64),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v2-arm64", amd64),
	})
	outcome := tccli06Publish(t, service, "2.0.0", view)
	if outcome.Result != release.PublishFailed || !strings.Contains(tccli06Reasons(outcome), "aarch64") {
		t.Fatalf("wrong-architecture publish = %+v, want a failed aarch64 verdict", outcome)
	}

	// The declared digest does not describe the fetched bytes.
	view = tccli06AddVersion(t, service, "3.0.0", []release.Artifact{
		{Platform: release.Platform{OS: "linux", Arch: "amd64"}, URL: "https://mirror.test/v3-amd64", Digest: strings.Repeat("0", 64), Size: int64(len(amd64))},
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v3-arm64", arm64),
	})
	outcome = tccli06Publish(t, service, "3.0.0", view)
	if outcome.Result != release.PublishFailed || !strings.Contains(tccli06Reasons(outcome), "sha256") {
		t.Fatalf("bad-digest publish = %+v, want a failed digest verdict", outcome)
	}

	// The bytes hash correctly but are not an executable entry.
	view = tccli06AddVersion(t, service, "4.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v4-amd64", plain),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v4-arm64", arm64),
	})
	outcome = tccli06Publish(t, service, "4.0.0", view)
	if outcome.Result != release.PublishFailed || !strings.Contains(strings.ToLower(tccli06Reasons(outcome)), "elf") {
		t.Fatalf("bad-entry publish = %+v, want a failed executable verdict", outcome)
	}

	// The required arm64 platform is absent entirely.
	view = tccli06AddVersion(t, service, "5.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v5-amd64", amd64),
	})
	outcome = tccli06Publish(t, service, "5.0.0", view)
	if outcome.Result != release.PublishFailed || !strings.Contains(tccli06Reasons(outcome), "no artifact for linux/arm64") {
		t.Fatalf("missing-platform publish = %+v, want the missing platform named", outcome)
	}

	final := tccli06View(t, service)
	if final.CurrentVersion != "1.0.0" || len(final.Releases) != 1 {
		t.Fatalf("pointer after refusals = %q releases=%d, want the untouched 1.0.0", final.CurrentVersion, len(final.Releases))
	}
}

// TestCLIFailedPublish__KeepsPointerAndRepeatsConverge pins the two pointer
// behaviours: a refusal names the kept version instead of moving it, and an
// identical successful request converges on the existing release generation.
func TestCLIFailedPublish__KeepsPointerAndRepeatsConverge(t *testing.T) {
	amd64 := tccli06ELF("amd64")
	arm64 := tccli06ELF("arm64")
	fetch := &tccli06Fetch{bodies: map[string][]byte{
		"https://mirror.test/good-amd64": amd64,
		"https://mirror.test/good-arm64": arm64,
		"https://mirror.test/bad-amd64":  amd64,
	}}
	service, _ := tccli06Service(t, fetch)
	tccli06RegisterDefinition(t, service)

	view := tccli06AddVersion(t, service, "1.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/good-amd64", amd64),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/good-arm64", arm64),
	})
	first := tccli06Publish(t, service, "1.0.0", view)
	if first.Result != release.PublishPublished {
		t.Fatalf("first publish = %+v, want published", first)
	}

	view = tccli06AddVersion(t, service, "2.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/bad-amd64", amd64),
	})
	failed := tccli06Publish(t, service, "2.0.0", view)
	if failed.Result != release.PublishFailed {
		t.Fatalf("failed publish = %+v, want failed", failed)
	}
	if failed.KeptVersion != "1.0.0" {
		t.Fatalf("failed publish kept %q, want 1.0.0", failed.KeptVersion)
	}
	if got := tccli06View(t, service).CurrentVersion; got != "1.0.0" {
		t.Fatalf("pointer after a failed publish = %q, want 1.0.0", got)
	}

	// The same version and the same generation again: the pointer is already
	// the target, so the request converges on that release rather than
	// appending another history row.
	before := tccli06View(t, service)
	repeated := tccli06Publish(t, service, "1.0.0", before)
	if repeated.Result != release.PublishPublished {
		t.Fatalf("repeated publish = %+v, want published", repeated)
	}
	if repeated.Generation != first.Generation {
		t.Fatalf("repeated publish generation = %d, want the existing %d", repeated.Generation, first.Generation)
	}
	after := tccli06View(t, service)
	if len(after.Releases) != len(before.Releases) {
		t.Fatalf("repeated publish appended history: %d -> %d", len(before.Releases), len(after.Releases))
	}
}

// TestCLIRollback__IsVerifiedExactAndProtectsFrozenDigests checks that a
// rollback publishes an already verified exact version above the floor, never
// refetches it, refuses an unverified or too-old version, and leaves the
// digests a frozen attempt downloaded readable.
func TestCLIRollback__IsVerifiedExactAndProtectsFrozenDigests(t *testing.T) {
	amd64v1 := append(tccli06ELF("amd64"), []byte("v1")...)
	arm64v1 := append(tccli06ELF("arm64"), []byte("v1")...)
	amd64v2 := append(tccli06ELF("amd64"), []byte("v2")...)
	arm64v2 := append(tccli06ELF("arm64"), []byte("v2")...)
	amd64old := append(tccli06ELF("amd64"), []byte("old")...)
	arm64old := append(tccli06ELF("arm64"), []byte("old")...)
	fetch := &tccli06Fetch{bodies: map[string][]byte{
		"https://mirror.test/v1-amd64":  amd64v1,
		"https://mirror.test/v1-arm64":  arm64v1,
		"https://mirror.test/v2-amd64":  amd64v2,
		"https://mirror.test/v2-arm64":  arm64v2,
		"https://mirror.test/old-amd64": amd64old,
		"https://mirror.test/old-arm64": arm64old,
	}}
	service, _ := tccli06Service(t, fetch)
	tccli06RegisterDefinition(t, service)

	view := tccli06AddVersion(t, service, "1.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v1-amd64", amd64v1),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v1-arm64", arm64v1),
	})
	if outcome := tccli06Publish(t, service, "1.0.0", view); outcome.Result != release.PublishPublished {
		t.Fatalf("publish 1.0.0 = %+v", outcome)
	}
	view = tccli06AddVersion(t, service, "2.0.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/v2-amd64", amd64v2),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/v2-arm64", arm64v2),
	})
	if outcome := tccli06Publish(t, service, "2.0.0", view); outcome.Result != release.PublishPublished {
		t.Fatalf("publish 2.0.0 = %+v", outcome)
	}

	// The digests an in-flight attempt froze against 2.0.0.
	frozenVersion, frozenDigests, ok := service.CurrentRelease(context.Background(), "atlas", release.KindAgent, "omp")
	if !ok || frozenVersion != "2.0.0" {
		t.Fatalf("frozen release = %q ok=%v, want 2.0.0", frozenVersion, ok)
	}
	frozenBody, err := service.VerifiedArtifact(context.Background(), "omp", frozenDigests["linux/amd64"])
	if err != nil || len(frozenBody) == 0 {
		t.Fatalf("frozen artifact before rollback: len=%d err=%v", len(frozenBody), err)
	}

	view = tccli06AddVersion(t, service, "0.9.0", []release.Artifact{
		tccli06Artifact(release.Platform{OS: "linux", Arch: "amd64"}, "https://mirror.test/old-amd64", amd64old),
		tccli06Artifact(release.Platform{OS: "linux", Arch: "arm64"}, "https://mirror.test/old-arm64", arm64old),
	})
	tooOld := tccli06Publish(t, service, "0.9.0", view)
	if tooOld.Result != release.PublishFailed || !strings.Contains(tccli06Reasons(tooOld), "minimum") {
		t.Fatalf("below-floor rollback = %+v, want the minimum-version refusal", tooOld)
	}

	if outcome, err := service.Publish(context.Background(), "omp", "1.5.0",
		view.CheckGeneration, view.CurrentGeneration, "tc-cli-06"); !errors.Is(err, release.ErrVersionNotFound) {
		t.Fatalf("unverified rollback = %+v err=%v, want ErrVersionNotFound", outcome, err)
	}

	before := tccli06View(t, service)
	callsBefore := fetch.calls
	rollback := tccli06Publish(t, service, "1.0.0", before)
	if rollback.Result != release.PublishPublished || rollback.Version != "1.0.0" {
		t.Fatalf("rollback = %+v, want published 1.0.0", rollback)
	}
	if fetch.calls != callsBefore {
		t.Fatalf("rollback refetched %d artifact(s); a verified version must not be downloaded again", fetch.calls-callsBefore)
	}
	after := tccli06View(t, service)
	if after.CurrentVersion != "1.0.0" {
		t.Fatalf("pointer after rollback = %q, want 1.0.0", after.CurrentVersion)
	}

	// The frozen 2.0.0 digests survive the pointer move: the rollback changes
	// what new attempts resolve, not what an in-flight attempt already froze.
	for platform, digest := range frozenDigests {
		got, ok := service.VerifiedRelease(context.Background(), "atlas", release.KindAgent, "omp", "2.0.0", platform)
		if !ok || got != digest {
			t.Fatalf("frozen %s digest after rollback = %q ok=%v, want %q", platform, got, ok, digest)
		}
	}
	if _, err := service.VerifiedArtifact(context.Background(), "omp", frozenDigests["linux/amd64"]); err != nil {
		t.Fatalf("frozen artifact after rollback: %v", err)
	}
}

// TestUnknownCLIAdapter__IsNeverTrusted drives the runtime-registration
// trust gate: a discovery request naming an adapter this deployment never
// registered is unsupported, not an empty success.
func TestUnknownCLIAdapter__IsNeverTrusted(t *testing.T) {
	service, err := discovery.New(discovery.Config{})
	if err != nil {
		t.Fatalf("discovery.New: %v", err)
	}
	request, err := service.Submit(context.Background(), discovery.SubmitInput{
		ServerID: "atlas", WorkspaceID: "core", RuntimeID: "rt-1",
		Kind: discovery.KindModels, Adapter: "never-registered",
		Platform: "linux/amd64",
	})
	if err != nil {
		t.Fatalf("Submit unknown adapter: %v", err)
	}
	if request.Result == nil || request.Result.Class != discovery.ClassUnsupported {
		t.Fatalf("unknown adapter result = %+v, want %s", request.Result, discovery.ClassUnsupported)
	}
	if !strings.Contains(request.Result.Detail, "not registered") {
		t.Fatalf("unknown adapter detail = %q, want the unregistered reason", request.Result.Detail)
	}
}

// TestUntrustedCLISource__IsRefused exercises the production fetcher, not a
// fake: a non-http(s) URL and a redirect to one are both refused before bytes
// are accepted.
func TestUntrustedCLISource__IsRefused(t *testing.T) {
	fetcher := release.NewHTTPFetcher()
	ctx := context.Background()

	if _, err := fetcher.Fetch(ctx, "ftp://mirror.test/omp", 1024); err == nil {
		t.Fatal("a non-http(s) artifact URL was fetched")
	}
	if _, err := fetcher.Fetch(ctx, "https://user:not-a-secret@mirror.test/omp", 1024); err == nil {
		t.Fatal("an artifact URL with embedded credentials was fetched")
	}

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "ftp://mirror.test/payload", http.StatusFound)
	}))
	defer redirect.Close()
	if _, err := fetcher.Fetch(ctx, redirect.URL, 1024); err == nil {
		t.Fatal("a redirect to a non-http(s) artifact source was followed")
	}
}
