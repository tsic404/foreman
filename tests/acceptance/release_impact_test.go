// TC05 更新影响仅包含未来解析者；归属 V2-AC05。
package acceptance

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/release"
)

// releaseClock is the fixed instant the release fixtures stamp their rows with.
func releaseClock() time.Time { return time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC) }

// artifactFetcher serves the declared artifact bytes, so a publish verifies through
// the production verifier instead of a stubbed verdict.
type artifactFetcher struct {
	bodies map[string][]byte
}

func (f artifactFetcher) Fetch(_ context.Context, rawURL string, _ int64) ([]byte, error) {
	body, ok := f.bodies[rawURL]
	if !ok {
		return nil, fmt.Errorf("no fixture for %s", rawURL)
	}
	return body, nil
}

// staticELF is a minimal static executable header the verifier accepts for
// linux/amd64.
func staticELF() []byte {
	body := make([]byte, 64)
	copy(body, []byte{0x7f, 'E', 'L', 'F', 2, 1, 1})
	binary.LittleEndian.PutUint16(body[18:20], 62)
	return body
}

// platformArtifact names one platform artifact whose digest is the body's SHA-256.
func platformArtifact(version string, body []byte) release.Artifact {
	sum := sha256.Sum256(body)
	return release.Artifact{
		Platform: release.Platform{OS: "linux", Arch: "amd64"},
		URL:      "https://mirror.test/" + version,
		Digest:   hex.EncodeToString(sum[:]),
		Size:     int64(len(body)),
	}
}

// syncedReleaseDirectory is the synced directory the preview reverses through.
type syncedReleaseDirectory struct {
	source release.SourceDirectory
	ok     bool
}

func (d *syncedReleaseDirectory) ReadSource(context.Context, string) (release.SourceDirectory, bool) {
	return d.source, d.ok
}

// frozenRunFacts is the frozen in-flight attempt face.
type frozenRunFacts struct {
	runs []release.RunFact
}

func (r frozenRunFacts) Running(context.Context) []release.RunFact { return r.runs }

// versionFeed is the version feed an automatic check reads.
type versionFeed struct {
	candidates []release.Candidate
}

func (f versionFeed) Fetch(context.Context, release.Definition) ([]release.Candidate, error) {
	return f.candidates, nil
}

// managedAgentRows names the managed agents one synced workspace holds. Every agent
// is bound to the Foreman runtime of the same release domain, so only the
// adapter decides which line affects it.
func managedAgentRows(ids ...string) []release.DirectoryAgent {
	out := make([]release.DirectoryAgent, 0, len(ids))
	for _, id := range ids {
		out = append(out, release.DirectoryAgent{
			WorkspaceID: "ws-core", WorkspaceName: "core",
			AgentID: id, AgentName: id,
			RuntimeID: "rt-foreman", Adapter: "omp", Managed: true,
		})
	}
	return out
}

// syncedDirectoryForAgents builds the one synced source the preview sees.
func syncedDirectoryForAgents(ids ...string) *syncedReleaseDirectory {
	return &syncedReleaseDirectory{ok: true, source: release.SourceDirectory{
		ServerID:   "atlas",
		Synced:     true,
		Workspaces: []release.DirectoryWorkspace{{ID: "ws-core", Name: "core"}},
		Agents:     managedAgentRows(ids...),
	}}
}

// agentCLIDefinition is one Agent CLI release line in the atlas domain.
func agentCLIDefinition(autoCheck, autoRelease bool) release.Definition {
	return release.Definition{
		ID: "omp", Kind: release.KindAgent, Adapter: "omp", ServerID: "atlas",
		RequiredPlatforms: []release.Platform{{OS: "linux", Arch: "amd64"}},
		AutoCheck:         autoCheck,
		AutoRelease:       autoRelease,
	}
}

// releaseService builds the production release service over the memory store.
func releaseService(t *testing.T, directory release.Directory, runs release.RunIndex, feed release.VersionSource) *release.Service {
	t.Helper()
	body := staticELF()
	service, err := release.New(release.Config{
		Store:         release.NewMemoryStore(),
		Verifier:      release.Verifier{Fetcher: artifactFetcher{bodies: map[string][]byte{"https://mirror.test/2.0.0": body, "https://mirror.test/1.0.0": body, "https://mirror.test/1.0.1": body}}},
		Directory:     directory,
		Runs:          runs,
		VersionSource: feed,
		Clock:         releaseClock,
		TickInterval:  time.Hour,
	})
	if err != nil {
		t.Fatalf("release.New: %v", err)
	}
	return service
}

// registerCandidateVersion registers one manually entered candidate and returns its
// definition view.
func registerCandidateVersion(t *testing.T, service *release.Service, version string) release.DefinitionView {
	t.Helper()
	view, err := service.RegisterVersion(context.Background(), "omp", release.Candidate{
		Version:   version,
		Artifacts: []release.Artifact{platformArtifact(version, staticELF())},
	}, "test")
	if err != nil {
		t.Fatalf("RegisterVersion %s: %v", version, err)
	}
	return view
}

// successfulPublishAudit returns the newest successful publish row.
func successfulPublishAudit(t *testing.T, service *release.Service) release.AuditEntry {
	t.Helper()
	entries, err := service.Audit(context.Background())
	if err != nil {
		t.Fatalf("Audit: %v", err)
	}
	for _, entry := range entries {
		if entry.Action == release.AuditPublish && entry.Result == release.AuditOK {
			return entry
		}
	}
	t.Fatal("no successful publish row is recorded")
	return release.AuditEntry{}
}

// TestImpactAfterTheGenerationMoves__RefusesTheStalePreviewAndRecomputes
// covers the submit-time revalidation: a preview taken against the old
// candidate set is refused, and a preview on the current generation answers the
// recomputed set, not the earlier numbers.
func TestImpactAfterTheGenerationMoves__RefusesTheStalePreviewAndRecomputes(t *testing.T) {
	ctx := context.Background()
	directory := syncedDirectoryForAgents("agent-a")
	service := releaseService(t, directory, frozenRunFacts{}, nil)
	if _, err := service.RegisterDefinition(ctx, agentCLIDefinition(false, false), "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	registerCandidateVersion(t, service, "1.0.0")

	preview, err := service.Impact(ctx, release.ImpactRequest{CLIID: "omp", Version: "1.0.0", ExpectedGeneration: 1})
	if err != nil {
		t.Fatalf("Impact: %v", err)
	}
	if !preview.Known || preview.AffectedAgents == nil || *preview.AffectedAgents != 1 {
		t.Fatalf("preview = %+v, want exactly the one managed agent", preview)
	}

	// The directory gains another managed agent while the candidate set moves
	// to its next generation.
	directory.source.Agents = append(directory.source.Agents, managedAgentRows("agent-b")...)
	registerCandidateVersion(t, service, "1.0.1")

	if _, err := service.Impact(ctx, release.ImpactRequest{CLIID: "omp", Version: "1.0.0", ExpectedGeneration: 1}); !errors.Is(err, release.ErrGenerationStale) {
		t.Fatalf("stale preview error = %v, want ErrGenerationStale", err)
	}
	recomputed, err := service.Impact(ctx, release.ImpactRequest{CLIID: "omp", Version: "1.0.1", ExpectedGeneration: 2})
	if err != nil {
		t.Fatalf("recomputed Impact: %v", err)
	}
	if !recomputed.Known || recomputed.AffectedAgents == nil || *recomputed.AffectedAgents != 2 {
		t.Fatalf("recomputed preview = %+v, want both managed agents", recomputed)
	}
	if len(recomputed.Agents) != 2 || recomputed.Agents[0].AgentID == recomputed.Agents[1].AgentID {
		t.Fatalf("recomputed agents = %+v, want the two distinct agents the directory holds now", recomputed.Agents)
	}
}

// TestPublishWithAStaleCandidateSet__ConflictsAndKeepsThePointer is the
// refusal half of the submit check: a publish that states an older generation
// moves nothing, and the operator's next preview names the newer generation.
func TestPublishWithAStaleCandidateSet__ConflictsAndKeepsThePointer(t *testing.T) {
	ctx := context.Background()
	service := releaseService(t, syncedDirectoryForAgents("agent-a"), frozenRunFacts{}, nil)
	if _, err := service.RegisterDefinition(ctx, agentCLIDefinition(false, false), "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	registerCandidateVersion(t, service, "1.0.0")
	preview, err := service.Impact(ctx, release.ImpactRequest{CLIID: "omp", Version: "1.0.0", ExpectedGeneration: 1})
	if err != nil {
		t.Fatalf("Impact: %v", err)
	}
	registerCandidateVersion(t, service, "1.0.1")

	outcome, err := service.Publish(ctx, "omp", "1.0.0", 1, preview.ReleaseGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != release.PublishConflict || outcome.Generation != 2 {
		t.Fatalf("outcome = %+v, want a conflict naming generation 2", outcome)
	}
	view, ok, err := service.Get(ctx, "omp")
	if err != nil || !ok {
		t.Fatalf("Get: ok=%v err=%v", ok, err)
	}
	if view.CurrentVersion != "" {
		t.Fatalf("current = %q, want the pointer untouched", view.CurrentVersion)
	}
}

// TestPublishRecomputesTheImpactSummary__FromTheDirectoryAtSubmit pins the
// summary that lands in the audit row: it is the submit-time impact, so an
// agent bound between the preview and the publish shows up.
func TestPublishRecomputesTheImpactSummary__FromTheDirectoryAtSubmit(t *testing.T) {
	ctx := context.Background()
	directory := syncedDirectoryForAgents("agent-a")
	service := releaseService(t, directory, frozenRunFacts{runs: []release.RunFact{{
		TaskID: "task-1", ServerID: "atlas", WorkspaceID: "ws-core",
		AgentID: "agent-a", AgentName: "agent-a", Adapter: "omp",
		AgentVersion: "0.9.0", AgentKnown: true,
		ConfigRevision: 3, ConfigKnown: true, StartedAt: releaseClock(),
	}}}, nil)
	if _, err := service.RegisterDefinition(ctx, agentCLIDefinition(false, false), "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	registerCandidateVersion(t, service, "1.0.0")
	preview, err := service.Impact(ctx, release.ImpactRequest{CLIID: "omp", Version: "1.0.0", ExpectedGeneration: 1})
	if err != nil {
		t.Fatalf("Impact: %v", err)
	}
	if preview.AffectedAgents == nil || *preview.AffectedAgents != 1 {
		t.Fatalf("preview = %+v, want the single agent seen at preview time", preview)
	}

	// A second agent binds before the publish: the audited summary must name
	// the current set, never the preview's older count.
	directory.source.Agents = append(directory.source.Agents, managedAgentRows("agent-b")...)
	outcome, err := service.Publish(ctx, "omp", "1.0.0", 1, preview.ReleaseGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != release.PublishPublished {
		t.Fatalf("outcome = %+v, want published", outcome)
	}
	entry := successfulPublishAudit(t, service)
	if !entry.Known || entry.Agents == nil || *entry.Agents != 2 {
		t.Fatalf("audit impact = %+v, want the two agents bound at submit", entry)
	}
	if entry.Workspaces != 1 || entry.InFlight != 1 {
		t.Fatalf("audit impact = %+v, want one workspace and the frozen in-flight run", entry)
	}
}

// TestAutoReleaseAndManualPublish__RecordTheSameImpactSummary is the
// no-UI-audit clause: an automatic release writes the same impact faces as a
// manual one, so the summary does not depend on who clicked.
func TestAutoReleaseAndManualPublish__RecordTheSameImpactSummary(t *testing.T) {
	ctx := context.Background()
	runs := frozenRunFacts{runs: []release.RunFact{{
		TaskID: "task-1", ServerID: "atlas", WorkspaceID: "ws-core",
		AgentID: "agent-a", AgentName: "agent-a", Adapter: "omp",
		AgentVersion: "0.9.0", AgentKnown: true,
		ConfigRevision: 3, ConfigKnown: true, StartedAt: releaseClock(),
	}}}
	candidate := release.Candidate{Version: "2.0.0", Artifacts: []release.Artifact{platformArtifact("2.0.0", staticELF())}}

	automatic := releaseService(t, syncedDirectoryForAgents("agent-a"), runs, versionFeed{candidates: []release.Candidate{candidate}})
	if _, err := automatic.RegisterDefinition(ctx, agentCLIDefinition(true, true), "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	report, err := automatic.Check(ctx, "omp", "automatic")
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if report.Result != "ok" || !report.AutoRelease || report.Publish == nil || report.Publish.Result != release.PublishPublished {
		t.Fatalf("check report = %+v, want an automatic successful release", report)
	}
	autoEntry := successfulPublishAudit(t, automatic)

	manual := releaseService(t, syncedDirectoryForAgents("agent-a"), runs, nil)
	if _, err := manual.RegisterDefinition(ctx, agentCLIDefinition(false, false), "test"); err != nil {
		t.Fatalf("RegisterDefinition: %v", err)
	}
	view := registerCandidateVersion(t, manual, "2.0.0")
	outcome, err := manual.Publish(ctx, "omp", "2.0.0", view.CheckGeneration, view.CurrentGeneration, "test")
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if outcome.Result != release.PublishPublished {
		t.Fatalf("outcome = %+v, want published", outcome)
	}
	manualEntry := successfulPublishAudit(t, manual)

	if autoEntry.Known != manualEntry.Known {
		t.Errorf("known = %v (automatic) vs %v (manual)", autoEntry.Known, manualEntry.Known)
	}
	if (autoEntry.Agents == nil) != (manualEntry.Agents == nil) {
		t.Fatalf("agents = %v (automatic) vs %v (manual)", autoEntry.Agents, manualEntry.Agents)
	}
	if autoEntry.Agents != nil && *autoEntry.Agents != *manualEntry.Agents {
		t.Errorf("agents = %d (automatic) vs %d (manual)", *autoEntry.Agents, *manualEntry.Agents)
	}
	if autoEntry.Workspaces != manualEntry.Workspaces || autoEntry.InFlight != manualEntry.InFlight {
		t.Errorf("automatic summary = %+v, manual summary = %+v; want the same basis", autoEntry, manualEntry)
	}
	if autoEntry.Agents == nil || *autoEntry.Agents != 1 || autoEntry.InFlight != 1 {
		t.Fatalf("summary = %+v, want the one managed agent and one frozen run", autoEntry)
	}
}
