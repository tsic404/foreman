package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/attempt"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
)

// verifiedMulticaRelease publishes one verified Multica CLI release for one
// source, the same way the management surface leaves it: definition, current
// pointer, verification record and cached bytes.
func verifiedMulticaRelease(t *testing.T, serverID, version string, body []byte) *release.Service {
	t.Helper()
	cache := release.NewMemoryArtifactCache()
	store := release.NewMemoryStore()
	service, err := release.New(release.Config{
		Store: store, Verifier: release.Verifier{Fetcher: release.NewHTTPFetcher()},
		Artifacts: cache, TickInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("release.New: %v", err)
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	platform := release.Platform{OS: "linux", Arch: "amd64"}
	artifact := release.Artifact{
		Platform: platform, URL: "https://mirror.test/multica",
		Digest: digest, Size: int64(len(body)),
	}
	published := release.Release{
		Version: version, Generation: 1, Artifacts: []release.Artifact{artifact},
	}
	definition := release.Definition{
		ID: "multica", Kind: release.KindMultica, ServerID: serverID,
		RequiredPlatforms: []release.Platform{platform},
		// The published history and the current pointer carry the same release:
		// VerifiedRelease reads the history, VerifiedArtifactByDomain the
		// definition's artifacts.
		Releases: []release.Release{published},
		Current:  &published,
		Verified: map[string]release.VerifiedVersion{
			version: {
				Artifacts: []release.Artifact{artifact},
				Checks: []release.Verification{{
					Platform: platform, OK: true, Digest: digest, Size: int64(len(body)),
				}},
				At: time.Now(),
			},
		},
	}
	if err := cache.Put(context.Background(), serverID, digest, body); err != nil {
		t.Fatalf("cache.Put: %v", err)
	}
	if err := store.PutDefinition(context.Background(), definition); err != nil {
		t.Fatalf("PutDefinition: %v", err)
	}
	return service
}

// TestClaimSource__adopts_the_registered_source_of_a_source_less_identity:
// an identity without source_id names its server only by URL. The claim must
// freeze the registered source the rules resolver answers, and the runtime
// face must reach that same client by the frozen source — otherwise the Job
// token and the claim name different sources.
func TestClaimSource__adopts_the_registered_source_of_a_source_less_identity(t *testing.T) {
	serverURL := "https://multica.example.test"
	client := startupTestClient(t, serverURL)
	clients, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	catalogService, err := startupTestCatalog(t, serverURL)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	bindings := proxy.NewSourceBindings()
	clients.SetSourceBindings(bindings)
	claims := workspaceClaimScheduler{
		workspaceID:   client.WorkspaceID(),
		resolveSource: runSourceResolver(catalogService, clients),
		bindings:      bindings,
	}

	if got := claims.claimSource(t.Context()); got != "atlas" {
		t.Fatalf("claim source = %q, want the registered source atlas", got)
	}
	if got := bindings.Source(client.WorkspaceID()); got != "atlas" {
		t.Fatalf("bound source = %q, want atlas", got)
	}
	if got, ok := clients.ForSource("atlas", client.WorkspaceID()); !ok || got != client {
		t.Fatalf("runtime face does not reach this client by the bound source: client=%v ok=%v", got, ok)
	}

	// The frozen answer outranks a later resolver answer: an attempt already
	// written under atlas must never move to another source.
	claims.resolveSource = func(context.Context, string) (catalog.ServerID, bool) {
		return "moved", true
	}
	if got := claims.claimSource(t.Context()); got != "atlas" {
		t.Fatalf("claim source after a resolver change = %q, want the frozen atlas", got)
	}
}

// TestClaimSource__keeps_the_empty_scope_without_a_registered_source: no
// registered source (here the registry names a different server) leaves the
// historical single-source form exactly as it was, and no binding is invented.
func TestClaimSource__keeps_the_empty_scope_without_a_registered_source(t *testing.T) {
	client := startupTestClient(t, "https://unregistered.example.test")
	clients, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	catalogService, err := startupTestCatalog(t, "https://another-server.example.test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	bindings := proxy.NewSourceBindings()
	clients.SetSourceBindings(bindings)
	claims := workspaceClaimScheduler{
		workspaceID:   client.WorkspaceID(),
		resolveSource: runSourceResolver(catalogService, clients),
		bindings:      bindings,
	}

	if got := claims.claimSource(t.Context()); got != "" {
		t.Fatalf("claim source = %q, want the legacy empty scope", got)
	}
	if got := bindings.Source(client.WorkspaceID()); got != "" {
		t.Fatalf("bound source = %q, want no binding", got)
	}
	if _, ok := clients.ForSource("atlas", client.WorkspaceID()); ok {
		t.Fatalf("an unbound source reached the source-less client")
	}
}

// TestClaimSource__leaves_a_configured_identity_alone: a configured source is
// the identity itself, and the resolver must not be consulted at all.
func TestClaimSource__leaves_a_configured_identity_alone(t *testing.T) {
	consulted := false
	claims := workspaceClaimScheduler{
		sourceID:    "src-b",
		workspaceID: "ws-a",
		resolveSource: func(context.Context, string) (catalog.ServerID, bool) {
			consulted = true
			return "atlas", true
		},
		bindings: proxy.NewSourceBindings(),
	}
	if got := claims.claimSource(t.Context()); got != "src-b" {
		t.Fatalf("claim source = %q, want the configured src-b", got)
	}
	if consulted {
		t.Fatalf("the resolver was consulted for a configured identity")
	}
}

// TestScopedTaskRuntime__resolves_the_attempt_written_under_the_bound_source:
// the claim writes a source-less identity's attempt under the resolved source,
// so S8/C19's frozen-runtime lookup must read that one bound scope and never a
// neighbouring server's attempt with the same task id.
func TestScopedTaskRuntime__resolves_the_attempt_written_under_the_bound_source(t *testing.T) {
	reg := registry.New(time.Now)
	for _, entry := range []registry.TaskEntry{
		{TaskID: "task-1", SourceID: "atlas", WorkspaceID: "ws-a", RealRuntimeID: "rid-atlas"},
		{TaskID: "task-1", SourceID: "other", WorkspaceID: "ws-b", RealRuntimeID: "rid-other"},
		{TaskID: "task-legacy", WorkspaceID: "ws-a", RealRuntimeID: "rid-legacy"},
	} {
		if err := reg.Put(entry); err != nil {
			t.Fatalf("Put %s/%s: %v", entry.SourceID, entry.TaskID, err)
		}
	}
	bindings := proxy.NewSourceBindings()
	bindings.Bind("ws-a", "atlas")

	resolve := scopedTaskRuntime(reg, "", "ws-a", bindings)
	if rid, ok := resolve("task-1"); !ok || rid != "rid-atlas" {
		t.Fatalf("bound source runtime = %q, ok=%v, want rid-atlas", rid, ok)
	}
	if rid, ok := resolve("task-legacy"); !ok || rid != "rid-legacy" {
		t.Fatalf("legacy runtime = %q, ok=%v, want rid-legacy", rid, ok)
	}
	if rid, ok := resolve("task-unknown"); ok {
		t.Fatalf("unknown task resolved to %q", rid)
	}

	// An unbound source-less client reads only its own legacy scope.
	unbound := scopedTaskRuntime(reg, "", "ws-a", proxy.NewSourceBindings())
	if rid, ok := unbound("task-1"); ok {
		t.Fatalf("an unbound client resolved the registered source's attempt to %q", rid)
	}
}

// TestJobCLIDownload__serves_the_published_artifact_of_the_resolved_source is
// the defect's observable: a source-less identity's claim freezes the
// registered source, the Job token carries it, and the proxy then serves the
// CLI published under that source instead of answering "not this source's
// published frozen artifact".
func TestJobCLIDownload__serves_the_published_artifact_of_the_resolved_source(t *testing.T) {
	serverURL := "https://multica.example.test"
	client := startupTestClient(t, serverURL)
	clients, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	catalogService, err := startupTestCatalog(t, serverURL)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	bindings := proxy.NewSourceBindings()
	clients.SetSourceBindings(bindings)
	claims := workspaceClaimScheduler{
		workspaceID:   client.WorkspaceID(),
		resolveSource: runSourceResolver(catalogService, clients),
		bindings:      bindings,
	}
	sourceID := claims.claimSource(t.Context())
	if sourceID == "" {
		t.Fatalf("the claim froze no source; the download would be judged against the empty domain")
	}

	body := []byte("multica-cli-bytes")
	version := "0.14.0"
	digest := sha256.Sum256(body)
	digestHex := hex.EncodeToString(digest[:])
	releases := verifiedMulticaRelease(t, sourceID, version, body)

	daemonID := "fm-task-1-" + sourceID
	frozen, err := json.Marshal(attempt.Binding{
		AttemptID: registry.AttemptID("task-1", 1), TaskID: "task-1",
		SourceID: sourceID, WorkspaceID: client.WorkspaceID(), DaemonID: daemonID,
		CLIs: []attempt.CLI{{
			Kind: attempt.KindMultica, Version: version, Platform: "linux/amd64",
			Digest: "sha256:" + digestHex,
		}},
	})
	if err != nil {
		t.Fatalf("encode binding: %v", err)
	}
	reg := registry.New(time.Now)
	if err := reg.Put(registry.TaskEntry{
		TaskID: "task-1", SourceID: sourceID, WorkspaceID: client.WorkspaceID(),
		DaemonID: daemonID, JobName: daemonID, State: registry.StatePending,
		FixedAttempt: frozen,
	}); err != nil {
		t.Fatalf("Put entry: %v", err)
	}
	issuer, err := proxy.JobTokenIssuer([]byte("0123456789abcdef0123456789abcdef"), reg, nil, time.Hour, nil)
	if err != nil {
		t.Fatalf("issuer: %v", err)
	}
	token, err := issuer.IssueInSource(daemonID, "task-1", sourceID, client.WorkspaceID(), time.Hour)
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}

	handler := &proxy.CLIDistribution{
		Verifier: issuer,
		Attempts: proxy.RegistryAttempts{Registry: reg},
		Releases: releases,
	}
	request := httptest.NewRequest(http.MethodGet,
		"/cli/multica/"+version+"/linux/amd64?digest=sha256:"+digestHex, nil)
	request.SetPathValue("kind", "multica")
	request.SetPathValue("version", version)
	request.SetPathValue("os", "linux")
	request.SetPathValue("arch", "amd64")
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("download status = %d, want 200: %s", response.Code, response.Body.String())
	}
	if got := response.Body.String(); got != string(body) {
		t.Fatalf("download body = %q, want the published bytes", got)
	}
}

// quietLogger keeps the binding event out of the test output.
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestBindDeclaredSources__binds_the_restored_attempt_scope_before_any_claim:
// a restart restores attempts written under the resolved source, and their
// daemons arrive before any new claim. The startup binding alone must route
// them, or every in-flight attempt is refused after a restart.
func TestBindDeclaredSources__binds_the_restored_attempt_scope_before_any_claim(t *testing.T) {
	serverURL := "https://multica.example.test"
	client := startupTestClient(t, serverURL)
	clients, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	catalogService, err := startupTestCatalog(t, serverURL)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	bindings := proxy.NewSourceBindings()
	clients.SetSourceBindings(bindings)

	bindDeclaredSources(context.Background(), clients, bindings,
		runSourceResolver(catalogService, clients), quietLogger())

	// No claim has run: no attempt row was written in this process, so only
	// the binding can answer the runtime face.
	if got, ok := clients.ForSource("atlas", client.WorkspaceID()); !ok || got != client {
		t.Fatalf("runtime face does not reach the client before any claim: client=%v ok=%v", got, ok)
	}
	reg := registry.New(time.Now)
	if err := reg.Put(registry.TaskEntry{
		TaskID: "task-1", SourceID: "atlas", WorkspaceID: client.WorkspaceID(),
		RealRuntimeID: "rid-atlas",
	}); err != nil {
		t.Fatalf("Put entry: %v", err)
	}
	if rid, ok := scopedTaskRuntime(reg, "", client.WorkspaceID(), bindings)("task-1"); !ok || rid != "rid-atlas" {
		t.Fatalf("restored attempt runtime = %q, ok=%v, want rid-atlas", rid, ok)
	}
	if got := bindings.Source(client.WorkspaceID()); got != "atlas" {
		t.Fatalf("bound source = %q, want the registered atlas", got)
	}
}

// TestBindDeclaredSources__leaves_an_unregistered_identity_empty: the startup
// binding records only a source the resolver answers, so a deployment with no
// registered source keeps the historical empty scope and no fallback.
func TestBindDeclaredSources__leaves_an_unregistered_identity_empty(t *testing.T) {
	client := startupTestClient(t, "https://unregistered.example.test")
	clients, err := proxy.NewClientSet(client)
	if err != nil {
		t.Fatalf("client set: %v", err)
	}
	catalogService, err := startupTestCatalog(t, "https://another-server.example.test")
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	bindings := proxy.NewSourceBindings()
	clients.SetSourceBindings(bindings)

	bindDeclaredSources(context.Background(), clients, bindings,
		runSourceResolver(catalogService, clients), quietLogger())

	if got := bindings.Source(client.WorkspaceID()); got != "" {
		t.Fatalf("bound source = %q, want no binding", got)
	}
	if _, ok := clients.ForSource("atlas", client.WorkspaceID()); ok {
		t.Fatalf("an unbound source reached the source-less client")
	}
	reg := registry.New(time.Now)
	if err := reg.Put(registry.TaskEntry{
		TaskID: "task-1", SourceID: "atlas", WorkspaceID: client.WorkspaceID(),
		RealRuntimeID: "rid-atlas",
	}); err != nil {
		t.Fatalf("Put entry: %v", err)
	}
	if rid, ok := scopedTaskRuntime(reg, "", client.WorkspaceID(), bindings)("task-1"); ok {
		t.Fatalf("an unbound source resolved the attempt to %q", rid)
	}
}
