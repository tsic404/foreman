package release

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// staticSource is a version feed whose answer and side effects the test
// controls.
type staticSource struct {
	candidates []Candidate
	err        error
	onFetch    func()
}

func (s *staticSource) Fetch(context.Context, Definition) ([]Candidate, error) {
	if s.onFetch != nil {
		s.onFetch()
	}
	return s.candidates, s.err
}

func newServiceWithSource(t *testing.T, store Store, source VersionSource) *Service {
	t.Helper()
	cache := NewMemoryArtifactCache()
	service, err := New(Config{
		Store:         store,
		Verifier:      Verifier{Cache: cache},
		Artifacts:     cache,
		Directory:     syncedDirectory(),
		VersionSource: source,
		Clock:         func() time.Time { return testNow },
		TickInterval:  2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return service
}

func feedArtifact() Artifact {
	body := []byte("feed")
	return Artifact{
		Platform: Platform{OS: "linux", Arch: "amd64"},
		URL:      "https://mirror.test/feed",
		Digest:   digestOf(body),
		Size:     int64(len(body)),
	}
}

// TestCheck__ReportsNoFeedWithoutInventingCandidates pins the no-source
// answer: a line with neither a manifest nor a manual list reports that fact
// and records the attempt without touching the candidate set.
func TestCheck__ReportsNoFeedWithoutInventingCandidates(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	singlePlatformDefinition(t, service)
	report, err := service.Check(context.Background(), "omp", "test")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if report.Result != "no_source" || report.Generation != 0 || !strings.Contains(report.Detail, "manual") {
		t.Fatalf("report = %+v, want the no-source answer", report)
	}
	view, ok, err := service.Get(context.Background(), "omp")
	if err != nil || !ok {
		t.Fatalf("Get = %v %v", ok, err)
	}
	if view.LastCheckAt != stamp(testNow) || view.LastCheckError != "" || view.NextCheckAt != "" {
		t.Fatalf("view = %+v, want the recorded no-source attempt", view)
	}
}

// TestCheck__RecordsAFailedManifestRead keeps a broken feed visible on the
// definition and in the audit trail instead of silently leaving it empty.
func TestCheck__RecordsAFailedManifestRead(t *testing.T) {
	service := newTestService(t, &fakeFetcher{}, syncedDirectory(), fakeRuns{})
	if _, err := service.RegisterDefinition(context.Background(), Definition{
		ID: "omp", Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
		ManifestURL:       "https://mirror.test/manifest",
	}, "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	report, err := service.Check(context.Background(), "omp", "test")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if report.Result != "failed" || !strings.Contains(report.Detail, "read version manifest") {
		t.Fatalf("report = %+v, want the failed-read answer", report)
	}
	view, _, err := service.Get(context.Background(), "omp")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if view.LastCheckError != report.Detail || len(view.Candidates) != 0 {
		t.Fatalf("view = %+v, want the failure recorded and no candidate", view)
	}
	entries, err := service.Audit(context.Background())
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	if len(entries) == 0 || entries[0].Action != AuditCheck || entries[0].Result != AuditFailed ||
		entries[0].Detail != report.Detail {
		t.Fatalf("audit = %+v, want the failed check as the newest row", entries)
	}
}

// TestCheck__RecordsAMalformedFeed covers every candidate-set validation the
// feed passes through before it may replace the stored set.
func TestCheck__RecordsAMalformedFeed(t *testing.T) {
	cases := map[string]struct {
		candidates []Candidate
		wantDetail string
	}{
		"missing version": {
			candidates: []Candidate{{Artifacts: []Artifact{feedArtifact()}}},
			wantDetail: "candidate without a version",
		},
		"duplicate version": {
			candidates: []Candidate{
				{Version: "1.0.0", Artifacts: []Artifact{feedArtifact()}},
				{Version: "1.0.0", Artifacts: []Artifact{feedArtifact()}},
			},
			wantDetail: "declares 1.0.0 twice",
		},
		"no artifacts": {
			candidates: []Candidate{{Version: "1.0.0"}},
			wantDetail: "carries no artifacts",
		},
		"invalid artifact": {
			candidates: []Candidate{{Version: "1.0.0", Artifacts: []Artifact{{
				Platform: Platform{OS: "linux", Arch: "amd64"},
				URL:      "https://mirror.test/feed",
				Digest:   "not-a-digest",
			}}}},
			wantDetail: "version 1.0.0",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			service := newServiceWithSource(t, NewMemoryStore(), &staticSource{candidates: tc.candidates})
			singlePlatformDefinition(t, service)
			report, err := service.Check(context.Background(), "omp", "test")
			if err != nil {
				t.Fatalf("Check: %v", err)
			}
			if report.Result != "failed" || !strings.Contains(report.Detail, tc.wantDetail) {
				t.Fatalf("report = %+v, want a failed answer containing %q", report, tc.wantDetail)
			}
			view, _, err := service.Get(context.Background(), "omp")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if view.LastCheckError != report.Detail || view.CheckGeneration != 0 {
				t.Fatalf("view = %+v, want the malformed feed recorded without advancing", view)
			}
		})
	}
}

// TestCheck__SupersedesAFetchThatMovedTheCandidateSet keeps a slow check from
// overwriting a newer candidate set that landed while it read the feed.
func TestCheck__SupersedesAFetchThatMovedTheCandidateSet(t *testing.T) {
	store := NewMemoryStore()
	source := &staticSource{candidates: []Candidate{{Version: "1.0.0", Artifacts: []Artifact{feedArtifact()}}}}
	service := newServiceWithSource(t, store, source)
	singlePlatformDefinition(t, service)
	addVersion(t, service, "0.9.0", []Artifact{feedArtifact()})
	source.onFetch = func() {
		definition, _, err := store.GetDefinition(context.Background(), "omp")
		if err != nil {
			t.Fatalf("GetDefinition in feed: %v", err)
		}
		definition.CheckGeneration++
		if err := store.PutDefinition(context.Background(), definition); err != nil {
			t.Fatalf("PutDefinition in feed: %v", err)
		}
	}
	report, err := service.Check(context.Background(), "omp", "test")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if report.Result != "superseded" || !strings.Contains(report.Detail, "advanced the candidate set") {
		t.Fatalf("report = %+v, want the superseded answer", report)
	}
	view, _, err := service.Get(context.Background(), "omp")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(view.Candidates) != 1 || view.Candidates[0] != "0.9.0" {
		t.Fatalf("candidates = %+v, want the newer set untouched", view.Candidates)
	}
	if view.CheckGeneration != 2 {
		t.Fatalf("check generation = %d, want the newer 2", view.CheckGeneration)
	}
}

// TestRun__ChecksOnlyDefinitionsWhoseCadenceElapsed covers the automatic loop:
// a due line is checked at the tick, a future line and a disabled line are
// not, and cancellation ends the loop with the context error.
func TestRun__ChecksOnlyDefinitionsWhoseCadenceElapsed(t *testing.T) {
	store := NewMemoryStore()
	source := &staticSource{candidates: []Candidate{{Version: "1.0.0", Artifacts: []Artifact{feedArtifact()}}}}
	service := newServiceWithSource(t, store, source)
	register := func(id string, autoCheck bool) {
		t.Helper()
		if _, err := service.RegisterDefinition(context.Background(), Definition{
			ID: id, Kind: KindAgent, Adapter: "omp", ServerID: "atlas",
			RequiredPlatforms: []Platform{{OS: "linux", Arch: "amd64"}},
			AutoCheck:         autoCheck,
		}, "test"); err != nil {
			t.Fatalf("RegisterDefinition(%s): %v", id, err)
		}
	}
	register("due", true)
	register("idle", true)
	register("off", false)
	idle, _, err := store.GetDefinition(context.Background(), "idle")
	if err != nil {
		t.Fatalf("GetDefinition(idle): %v", err)
	}
	idle.NextCheckAt = testNow.Add(time.Hour)
	if err := store.PutDefinition(context.Background(), idle); err != nil {
		t.Fatalf("PutDefinition(idle): %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if err := service.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run err = %v, want the context error", err)
	}

	due, _, err := service.Get(context.Background(), "due")
	if err != nil {
		t.Fatalf("Get(due): %v", err)
	}
	if due.CheckGeneration == 0 || due.LastCheckAt == "" || len(due.Candidates) != 1 {
		t.Fatalf("due = %+v, want the due line checked", due)
	}
	if due.NextCheckAt != stamp(testNow.Add(DefaultCheckPeriod)) {
		t.Fatalf("next check = %q, want the default cadence", due.NextCheckAt)
	}
	idleView, _, err := service.Get(context.Background(), "idle")
	if err != nil {
		t.Fatalf("Get(idle): %v", err)
	}
	if idleView.CheckGeneration != 0 || idleView.LastCheckAt != "" {
		t.Fatalf("idle = %+v, want a future line left alone", idleView)
	}
	off, _, err := service.Get(context.Background(), "off")
	if err != nil {
		t.Fatalf("Get(off): %v", err)
	}
	if off.CheckGeneration != 0 || off.LastCheckAt != "" {
		t.Fatalf("off = %+v, want a disabled line left alone", off)
	}
}

// TestNew__AppliesTheLoopDefaults keeps an unspecified configuration from
// producing a zero ticker or a nil clock.
func TestNew__AppliesTheLoopDefaults(t *testing.T) {
	service, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if service.store == nil {
		t.Fatal("New without a store left no store")
	}
	if service.cfg.TickInterval != DefaultTickInterval {
		t.Fatalf("tick interval = %s, want %s", service.cfg.TickInterval, DefaultTickInterval)
	}
	if service.cfg.Clock == nil || service.now == nil {
		t.Fatal("New without a clock left no clock")
	}
	negative, err := New(Config{TickInterval: -time.Second})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if negative.cfg.TickInterval != DefaultTickInterval {
		t.Fatalf("negative tick interval = %s, want %s", negative.cfg.TickInterval, DefaultTickInterval)
	}
}

// TestCheckPeriodAndNextCheck__DefaultWithoutADeclaredCadence pins the two
// helpers the loop and settings updates read their cadence from.
func TestCheckPeriodAndNextCheck__DefaultWithoutADeclaredCadence(t *testing.T) {
	if got := checkPeriod(Definition{}); got != DefaultCheckPeriod {
		t.Fatalf("checkPeriod(empty) = %s, want %s", got, DefaultCheckPeriod)
	}
	if got := checkPeriod(Definition{CheckPeriodSeconds: 120}); got != 2*time.Minute {
		t.Fatalf("checkPeriod(120) = %s, want 2m", got)
	}
	if got := nextCheck(Definition{AutoCheck: false}, testNow); !got.IsZero() {
		t.Fatalf("nextCheck(disabled) = %s, want zero", got)
	}
	want := testNow.Add(time.Minute)
	if got := nextCheck(Definition{AutoCheck: true, CheckPeriodSeconds: 60}, testNow); !got.Equal(want) {
		t.Fatalf("nextCheck(enabled) = %s, want %s", got, want)
	}
}
