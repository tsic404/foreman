package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/bootstrap"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/coordination"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/scope"
	"github.com/tsic404/foreman/internal/state"
	"github.com/tsic404/foreman/internal/tenure"
)

// resolveStartupDeclarations is the production startup assembly: it resolves
// this replica's declaration set through the lease, then makes the discovery
// surface trust the adapters those declarations serve. The trust verdict is
// process state earned by probing the published payload, so a replica that
// adopted a published declaration (a restart, or a follower) has to earn it
// again here; no registration happens on that path (AC-77 不重新注册).
func resolveStartupDeclarations(
	ctx context.Context,
	leader *coordination.Leader,
	coord state.CoordStore,
	discovery *controlPlaneDiscovery,
	clients []*proxy.Client,
	window time.Duration,
	log *slog.Logger,
) (map[string]registry.Discovery, []string, error) {
	var (
		declarations  map[string]registry.Discovery
		failedSources []string
		err           error
	)
	if leader != nil {
		declarations, failedSources, err = bootstrap.StartupDiscoveriesDetailed(ctx, leader, coord, discovery, clients, window, log)
	} else {
		declarations, failedSources, err = runStartupProbesDetailed(ctx, discovery, clients, log)
	}
	if err != nil {
		return nil, nil, err
	}
	if terr := discovery.TrustServedAdapters(ctx, clients, declarations); terr != nil {
		// The declarations are served either way; an adapter that cannot be
		// verified from its published payload stays untrusted, which fails the
		// discovery surface closed rather than guessing a verdict.
		log.Warn("discovery.trust_restore_failed", "err", terr.Error())
	}
	return declarations, failedSources, nil
}

// controlPlaneDiscovery builds the cold-start declaration from verified CLI
// definitions and their registered configuration scopes. It never creates a
// probe Job: a source with no verified runtime is left unavailable.
type controlPlaneDiscovery struct {
	catalog   *catalog.Service
	releases  *release.Service
	discovery *discovery.Service
	configs   *agentconfig.Service
	clients   *proxy.ClientSet
	log       *slog.Logger
	gate      tenure.Gate
}

func newControlPlaneDiscovery(
	catalogService *catalog.Service,
	releaseService *release.Service,
	discoveryService *discovery.Service,
	configService *agentconfig.Service,
	clientSet *proxy.ClientSet,
	log *slog.Logger,
	gate tenure.Gate,
) *controlPlaneDiscovery {
	return &controlPlaneDiscovery{
		catalog: catalogService, releases: releaseService,
		discovery: discoveryService, configs: configService,
		clients: clientSet, log: log, gate: gate,
	}
}

// Discover implements the bootstrap cold-start seam.
func (d *controlPlaneDiscovery) Discover(ctx context.Context) (map[string]registry.Discovery, error) {
	configs, err := d.configs.List(ctx, "", "")
	if err != nil {
		return nil, err
	}
	out := map[string]registry.Discovery{}
	for _, sourceID := range d.sourceIDs() {
		// Between sources: a tenure lost after the previous source must not
		// register the next one under the new holder.
		if err := tenure.Check(d.gate); err != nil {
			d.log.Warn("runtime.control_plane_discovery_deferred", "reason", "leader_lease_lost")
			return nil, err
		}
		found, derr := d.discoverSource(ctx, sourceID, configs)
		if derr != nil {
			if errors.Is(derr, tenure.ErrLost) {
				d.log.Warn("runtime.control_plane_discovery_deferred", "reason", "leader_lease_lost")
				return nil, derr
			}
			var registration *sourceRegistrationError
			if errors.As(derr, &registration) {
				// Registration is a source-scoped network action: one
				// source's failure must not stop the others from declaring.
				d.log.Error("runtime.control_plane_registration_failed",
					"server_id", sourceID, "err", registration.Error())
				continue
			}
			// A declaration-store read failure is global: fail fast instead
			// of reporting a false "nothing declared".
			return nil, derr
		}
		for workspaceID, declaration := range found {
			out[scope.Key(sourceID, workspaceID)] = declaration
		}
	}
	// After the last source: only a holder that still holds the lease may
	// return this declaration set.
	if err := tenure.Check(d.gate); err != nil {
		d.log.Warn("runtime.control_plane_discovery_deferred", "reason", "leader_lease_lost")
		return nil, err
	}
	return out, nil
}

// DiscoverSource resolves one source's declarations, keyed by workspace id.
// It is the per-source seam the recovery loop retries without touching the
// healthy sources; a source with no verified declaration returns an empty
// map and no error.
func (d *controlPlaneDiscovery) DiscoverSource(ctx context.Context, sourceID string) (map[string]registry.Discovery, error) {
	if err := tenure.Check(d.gate); err != nil {
		return nil, err
	}
	configs, err := d.configs.List(ctx, "", "")
	if err != nil {
		return nil, err
	}
	return d.discoverSource(ctx, sourceID, configs)
}

// RunStartupProbeInSource implements the bootstrap per-source discovery seam.
func (d *controlPlaneDiscovery) RunStartupProbeInSource(ctx context.Context, sourceID string) (map[string]registry.Discovery, error) {
	return d.DiscoverSource(ctx, sourceID)
}

func (d *controlPlaneDiscovery) sourceIDs() []string {
	var out []string
	seen := map[string]bool{}
	for _, client := range d.clients.All() {
		sourceID := client.SourceID()
		if seen[sourceID] {
			continue
		}
		seen[sourceID] = true
		out = append(out, sourceID)
	}
	return out
}

// sourceRegistrationError marks a C1 failure for one source: it is retried by
// the recovery loop, while a declaration-store failure stays global.
type sourceRegistrationError struct {
	sourceID string
	err      error
}

func (e *sourceRegistrationError) Error() string {
	return fmt.Sprintf("register %s: %v", e.sourceID, e.err)
}

func (e *sourceRegistrationError) Unwrap() error { return e.err }

// errDeclarationStale reports that the published release set changed between
// the probe that built a declaration and its registration commit. The attempt
// is abandoned rather than overwriting the newer declaration; the caller
// re-resolves with the facts it just read.
var errDeclarationStale = errors.New("the published declaration changed before its registration commit")

func (d *controlPlaneDiscovery) discoverSource(
	ctx context.Context,
	sourceID string,
	configs []agentconfig.View,
) (map[string]registry.Discovery, error) {
	out := map[string]registry.Discovery{}
	for _, client := range d.clients.All() {
		if client.SourceID() != sourceID {
			continue
		}
		declaration, verified, serverID, err := d.resolveClient(ctx, client, configs)
		if err != nil {
			return nil, err
		}
		if len(declaration.Runtimes) == 0 {
			continue
		}
		// A client that already completed C1 holds this process's live
		// identity. A second C1 would duplicate the registration, and an
		// older declaration read before a newer publication could replace it
		// (AC-77: a served declaration is never re-registered).
		if len(client.RuntimeIDs()) > 0 {
			out[client.WorkspaceID()] = declaration
			continue
		}
		// The probe may have run for seconds. Re-read the published set at
		// the commit point so a publication that landed in between is not
		// overwritten by the declaration this attempt resolved earlier.
		if err := d.recheckRelease(ctx, serverID, verified); err != nil {
			return nil, err
		}
		// C1 creates the daemon identity upstream. Resolution reads published
		// facts with no external side effect, but the registration is
		// holder-only: bind it to the tenure so a holder that loses the lease
		// cannot finish this source's C1 for the next holder.
		if err := tenure.Check(d.gate); err != nil {
			return nil, err
		}
		registerCtx, stopRegister, registerLost := tenure.Bound(ctx, d.gate)
		err = client.RegisterWithDiscovery(registerCtx, declaration)
		lost := registerLost()
		stopRegister()
		if lost {
			return nil, tenure.ErrLost
		}
		if err != nil {
			return nil, &sourceRegistrationError{sourceID: sourceID, err: err}
		}
		// After registration: only the holder that still holds the lease may
		// hand the declaration on to the caller.
		if err := tenure.Check(d.gate); err != nil {
			return nil, err
		}
		out[client.WorkspaceID()] = declaration
	}
	return out, nil
}

func (d *controlPlaneDiscovery) recheckRelease(ctx context.Context, serverID string, used []release.VerifiedAgentRelease) error {
	fresh, err := d.releases.VerifiedAgentReleases(ctx, serverID)
	if err != nil {
		return err
	}
	if !sameVerifiedReleases(used, fresh) {
		return errDeclarationStale
	}
	return nil
}

// sameVerifiedReleases compares the release identity a declaration was built
// from, independent of the store's order.
func sameVerifiedReleases(left, right []release.VerifiedAgentRelease) bool {
	keys := func(releases []release.VerifiedAgentRelease) []string {
		out := make([]string, 0, len(releases))
		for _, candidate := range releases {
			artifacts := make([]string, 0, len(candidate.Artifacts))
			for _, artifact := range candidate.Artifacts {
				artifacts = append(artifacts, artifact.Platform.Key()+":"+
					strings.ToLower(artifact.Digest)+":"+strconv.FormatInt(artifact.Size, 10))
			}
			sort.Strings(artifacts)
			out = append(out, candidate.CLIID+"\x00"+candidate.Adapter+"\x00"+
				candidate.Version+"\x00"+strings.Join(artifacts, ","))
		}
		sort.Strings(out)
		return out
	}
	return slices.Equal(keys(left), keys(right))
}

// resolveClient derives one client's declaration from the published CLI and
// configuration facts. It performs no upstream write: the caller decides
// whether this instance may still register.
func (d *controlPlaneDiscovery) resolveClient(
	ctx context.Context,
	client *proxy.Client,
	configs []agentconfig.View,
) (registry.Discovery, []release.VerifiedAgentRelease, string, error) {
	catalogID, ok := d.catalog.SourceIDForURL(ctx, client.ServerURL())
	if !ok {
		return registry.Discovery{}, nil, "", nil
	}
	serverID := string(catalogID)
	declaration := registry.Discovery{}
	if version, ok := d.releases.CurrentVersion(ctx, serverID, release.KindMultica, ""); ok {
		declaration.CLIVersion = version
	}
	verified, err := d.releases.VerifiedAgentReleases(ctx, serverID)
	if err != nil {
		return registry.Discovery{}, nil, "", err
	}
	seen := map[string]bool{}
	for _, candidate := range verified {
		if !d.trustPublished(ctx, serverID, client.WorkspaceID(), candidate) {
			continue
		}
		profiles := configuredProfiles(configs, serverID, client.WorkspaceID(), candidate.Adapter)
		if len(profiles) == 0 {
			d.log.Warn("runtime.configuration_unavailable",
				"workspace_id", client.WorkspaceID(),
				"server_id", serverID,
				"adapter", candidate.Adapter,
				"detail", "no registered Agent configuration scope is available; the runtime is not declared")
			continue
		}
		for _, profile := range profiles {
			key := registry.RuntimeIdentityKey(candidate.Adapter, profile)
			if seen[key] {
				continue
			}
			seen[key] = true
			declaration.Runtimes = append(declaration.Runtimes, registry.DiscoveredRuntime{
				Name: candidate.Adapter, Type: candidate.Adapter,
				Version: candidate.Version, ProfileID: profile,
			})
		}
	}
	if len(declaration.Runtimes) == 0 {
		d.log.Warn("runtime.declaration_unavailable",
			"workspace_id", client.WorkspaceID(),
			"server_id", serverID,
			"detail", "no verified Agent CLI definition is available; the workspace is not served")
		return declaration, verified, serverID, nil
	}
	return declaration, verified, serverID, nil
}

// trustPublished earns the adapter's trust from the payload the Job will run:
// the bound probe of that exact published release is what an adapter's parser
// depends on, so passing it is what makes the adapter trusted. It is the one
// place trust is recorded, shared by the cold-start resolution and by an
// adopted declaration a restart inherited instead of resolving.
func (d *controlPlaneDiscovery) trustPublished(ctx context.Context, serverID, workspaceID string, candidate release.VerifiedAgentRelease) bool {
	if err := d.verifyBound(ctx, serverID, candidate); err != nil {
		d.log.Warn("runtime.bound_verification_failed",
			"workspace_id", workspaceID,
			"server_id", serverID,
			"cli_id", candidate.CLIID,
			"version", candidate.Version,
			"err", err.Error())
		return false
	}
	d.discovery.TrustPublished(candidate.Adapter, candidate.Version)
	return true
}

// TrustServedAdapters makes the discovery surface trust every adapter the
// served declarations name, from the payload the Job will execute. Trust is
// discovery-service state, not part of the published registration record, so an
// instance that adopts a published declaration never runs the bound probe that
// earns it on a cold start — and would then answer every discovery request for
// a served runtime ClassUnsupported. Nothing is registered here: the served
// identity is already published (AC-77 不重新注册), and this only re-verifies
// the published artifact the runtime executes.
//
// The adapter is trusted for its *current* verified release, not for the
// version the declaration records: a release published while this instance was
// down is the payload the next Job runs, so trust has to cover that one.
func (d *controlPlaneDiscovery) TrustServedAdapters(ctx context.Context, clients []*proxy.Client, served map[string]registry.Discovery) error {
	trusted := map[string]bool{}
	for _, status := range d.discovery.Adapters() {
		trusted[status.Name] = trusted[status.Name] || status.Trusted
	}
	for _, client := range clients {
		declaration, ok := served[client.ScopeKey()]
		if !ok || len(declaration.Runtimes) == 0 {
			continue
		}
		catalogID, ok := d.catalog.SourceIDForURL(ctx, client.ServerURL())
		if !ok {
			continue
		}
		serverID := string(catalogID)
		verified, err := d.releases.VerifiedAgentReleases(ctx, serverID)
		if err != nil {
			return err
		}
		for _, candidate := range verified {
			if trusted[candidate.Adapter] || !declaresAdapter(declaration, candidate.Adapter) {
				continue
			}
			if d.trustPublished(ctx, serverID, client.WorkspaceID(), candidate) {
				trusted[candidate.Adapter] = true
			}
		}
	}
	return nil
}

// declaresAdapter reports whether one served declaration names this adapter as
// a runtime it serves.
func declaresAdapter(declaration registry.Discovery, adapter string) bool {
	return slices.ContainsFunc(declaration.Runtimes, func(runtime registry.DiscoveredRuntime) bool {
		return strings.EqualFold(runtime.Type, adapter)
	})
}

// verifyBound probes the exact published payload on the platform the
// restricted adapter executes on. A global adapter probe cannot authorize a
// different release's digest. The artifact is the one this deployment's
// carrier would actually run: the platform resolves through the declared
// artifact keys with the deployment's libc preference, because a release that
// publishes per-runtime entries carries no bare os/arch entry to match
// (V2-C20).
func (d *controlPlaneDiscovery) verifyBound(ctx context.Context, serverID string, candidate release.VerifiedAgentRelease) error {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	digests := make(map[string]string, len(candidate.Artifacts))
	for _, artifact := range candidate.Artifacts {
		digests[artifact.Platform.Key()] = artifact.Digest
	}
	digest, _, ok := release.SelectDigest(digests, platform, d.releases.ClientLibcs())
	if !ok {
		return fmt.Errorf("no verified artifact for %s", platform)
	}
	body, err := d.releases.VerifiedArtifactByDomain(ctx, serverID, digest)
	if err != nil {
		return fmt.Errorf("read the verified artifact: %w", err)
	}
	dir, err := os.MkdirTemp("", "foreman-runtime-probe-")
	if err != nil {
		return fmt.Errorf("create the runtime probe directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "agent-cli")
	if err := os.WriteFile(path, body, 0o500); err != nil {
		return fmt.Errorf("materialize the verified artifact: %w", err)
	}
	return d.discovery.VerifyBoundAdapter(ctx, candidate.Adapter, path, candidate.Version)
}

// configuredProfiles lists the scopes that actually have a registered
// configuration revision. A missing scope is not declared as a runtime: the
// model/capability surface has no bound input for it.
func configuredProfiles(configs []agentconfig.View, serverID, workspaceID, adapter string) []string {
	seen := map[string]bool{}
	out := make([]string, 0)
	for _, config := range configs {
		if config.ServerID != serverID || config.WorkspaceID != workspaceID ||
			!strings.EqualFold(config.Backend, adapter) {
			continue
		}
		if seen[config.Profile] {
			continue
		}
		seen[config.Profile] = true
		out = append(out, config.Profile)
	}
	return out
}
