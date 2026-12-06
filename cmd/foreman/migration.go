package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/tsic404/foreman/internal/agentconfig"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/discovery"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/migration"
	"github.com/tsic404/foreman/internal/observability"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/release"
	"github.com/tsic404/foreman/internal/scheduler"
)

const (
	// EnvMigrationStateFile names the document that keeps import drafts and
	// the claim-pause verdict across a restart.
	EnvMigrationStateFile = "FOREMAN_MIGRATION_STATE_FILE"
	// EnvMigrationDrainTimeout bounds a cutover's in-flight drain.
	EnvMigrationDrainTimeout = "FOREMAN_MIGRATION_DRAIN_TIMEOUT"

	defaultMigrationStateFile = "/var/lib/foreman/migrations.json"
)

// newMigrationSurface builds the existing-deployment import and cutover
// surface. It reads the environment, CLI, configuration and catalog faces as
// facts, and drives the scheduler's claim gate; it never creates a Job or
// claims a task, so its verification and rollback have no business side
// effects.
func newMigrationSurface(
	getenv func(string) string,
	catalogService *catalog.Service,
	environmentService *environment.Service,
	releaseService *release.Service,
	configService *agentconfig.Service,
	discoveryService *discovery.Service,
	reg *registry.Registry,
	sched *scheduler.Scheduler,
	carrier string,
	instances func(context.Context) (int, error),
	log *slog.Logger,
) (*migration.Service, *migration.AdminHandler, error) {
	if getenv == nil || environmentService == nil || releaseService == nil ||
		configService == nil || discoveryService == nil || reg == nil || sched == nil || catalogService == nil {
		return nil, nil, errors.New("migration: the surface needs the catalog, environment, CLI, configuration, discovery, registry and scheduler faces")
	}
	store, err := migration.NewFileStore(statePath(getenv, EnvMigrationStateFile, defaultMigrationStateFile))
	if err != nil {
		return nil, nil, err
	}
	cfg := migration.Config{
		Store:        store,
		Carrier:      carrier,
		Environments: migrationEnvironments{service: environmentService},
		CLIs:         migrationCLIs{service: releaseService},
		Secrets:      migrationSecrets{service: configService},
		Capabilities: migrationCapabilities{service: discoveryService},
		Registration: migrationRegistration{service: catalogService},
		Claims:       sched,
		Inflight:     reg.Inflight,
		Instances:    instances,
		Logger:       log,
	}
	if raw := strings.TrimSpace(getenv(EnvMigrationDrainTimeout)); raw != "" {
		timeout, err := time.ParseDuration(raw)
		if err != nil || timeout <= 0 {
			return nil, nil, errors.New(EnvMigrationDrainTimeout + " must be a positive duration")
		}
		cfg.DrainTimeout = timeout
	}
	service, err := migration.New(cfg)
	if err != nil {
		return nil, nil, err
	}
	admin, err := migration.NewAdminHandler(migration.AdminConfig{
		Service: service,
		Authorize: func(r *http.Request) (bool, bool) {
			_, wide, ok := observability.CallerScopes(r.Context())
			return wide, ok
		},
		Actor: func(*http.Request) string { return "ops-credential" },
	})
	if err != nil {
		return nil, nil, err
	}
	return service, admin, nil
}

// migrationEnvironments projects the environment registry.
type migrationEnvironments struct {
	service *environment.Service
}

func (m migrationEnvironments) Get(ctx context.Context, id string) (migration.EnvFact, bool, error) {
	view, err := m.service.Get(ctx, environment.ID(id), environment.Grant{DeploymentWide: true})
	if errors.Is(err, environment.ErrNotFound) {
		return migration.EnvFact{}, false, nil
	}
	if err != nil {
		return migration.EnvFact{}, false, err
	}
	return migration.EnvFact{
		ID: view.ID, Phase: view.Phase, Registered: view.Registered, Verified: view.Verified,
	}, true, nil
}

func (m migrationEnvironments) List(ctx context.Context) ([]migration.EnvFact, error) {
	views, err := m.service.List(ctx, environment.Filter{}, environment.Grant{DeploymentWide: true})
	if err != nil {
		return nil, err
	}
	facts := make([]migration.EnvFact, 0, len(views))
	for _, view := range views {
		facts = append(facts, migration.EnvFact{
			ID: view.ID, Phase: view.Phase, Registered: view.Registered, Verified: view.Verified,
		})
	}
	return facts, nil
}

// migrationCLIs projects the release registry. Versions are the published
// releases the import may name; a candidate that was never published is not a
// controlled CLI yet.
type migrationCLIs struct {
	service *release.Service
}

func (m migrationCLIs) Get(ctx context.Context, cliID string) (migration.CLIFact, bool, error) {
	view, ok, err := m.service.Get(ctx, cliID)
	if err != nil || !ok {
		return migration.CLIFact{}, ok, err
	}
	fact := migration.CLIFact{
		CLIID: view.CLIID, ServerID: view.ServerID, Kind: view.Kind, Adapter: view.Adapter,
		CurrentVersion: view.CurrentVersion, Platforms: append([]string(nil), view.RequiredPlatforms...),
	}
	for _, published := range view.Releases {
		fact.Versions = append(fact.Versions, published.Version)
	}
	return fact, true, nil
}

func (m migrationCLIs) List(ctx context.Context) ([]migration.CLIFact, error) {
	views, err := m.service.List(ctx)
	if err != nil {
		return nil, err
	}
	facts := make([]migration.CLIFact, 0, len(views))
	for _, view := range views {
		fact := migration.CLIFact{
			CLIID: view.CLIID, ServerID: view.ServerID, Kind: view.Kind, Adapter: view.Adapter,
			CurrentVersion: view.CurrentVersion, Platforms: append([]string(nil), view.RequiredPlatforms...),
		}
		for _, published := range view.Releases {
			fact.Versions = append(fact.Versions, published.Version)
		}
		facts = append(facts, fact)
	}
	return facts, nil
}

func (m migrationCLIs) Verified(ctx context.Context, cliID, version, platform string) (string, bool, error) {
	view, ok, err := m.service.Get(ctx, cliID)
	if err != nil || !ok {
		return "", false, err
	}
	digest, found := m.service.VerifiedRelease(ctx, view.ServerID, release.Kind(view.Kind), view.Adapter, version, platform)
	return digest, found, nil
}

// migrationSecrets projects the Agent configuration registry. Only the
// reference and revision leave the service: the content never enters the
// migration surface.
type migrationSecrets struct {
	service *agentconfig.Service
}

func (m migrationSecrets) Current(ctx context.Context, serverID, workspaceID, backend, profile string) (migration.SecretFact, bool, error) {
	view, ok, err := m.service.Get(ctx, agentconfig.Scope{
		ServerID: serverID, WorkspaceID: workspaceID, Backend: backend, Profile: profile,
	})
	if err != nil || !ok {
		return migration.SecretFact{}, ok, err
	}
	return migration.SecretFact{Revision: view.Revision, SecretRef: view.SecretRef}, true, nil
}

func (m migrationSecrets) List(ctx context.Context) ([]migration.SecretSelection, error) {
	views, err := m.service.List(ctx, "", "")
	if err != nil {
		return nil, err
	}
	selections := make([]migration.SecretSelection, 0, len(views))
	for _, view := range views {
		selections = append(selections, migration.SecretSelection{
			ServerID: view.ServerID, WorkspaceID: view.WorkspaceID, Backend: view.Backend,
			Profile: view.Profile, SecretRef: view.SecretRef, Revision: view.Revision,
		})
	}
	return selections, nil
}

// migrationCapabilities projects the adapter trust table.
type migrationCapabilities struct {
	service *discovery.Service
}

func (m migrationCapabilities) Trusted(_ context.Context, adapter string) (bool, string, error) {
	for _, status := range m.service.Adapters() {
		if strings.EqualFold(status.Name, adapter) {
			return status.Trusted, status.Reason, nil
		}
	}
	return false, "no adapter with this name is registered", nil
}

// migrationRegistration projects the catalog's registration and binding
// facts. A synced generation, a runtime this deployment registered and an
// agent bound to one are the three facts the cutover proves.
type migrationRegistration struct {
	service *catalog.Service
}

func (m migrationRegistration) Registration(ctx context.Context, sourceID string) (migration.RegistrationFact, error) {
	view, ok, err := m.service.Get(ctx, catalog.ServerID(sourceID))
	if err != nil {
		return migration.RegistrationFact{}, err
	}
	if !ok {
		return migration.RegistrationFact{Detail: "the source is not registered"}, nil
	}
	fact := migration.RegistrationFact{
		Synced:     view.Sync == string(catalog.SyncOK) && view.Generation > 0,
		Generation: view.Generation,
		Detail:     view.LastError,
	}
	directory, err := m.service.Directory(ctx, catalog.ServerID(sourceID), "", catalog.Grant{})
	if err != nil {
		return migration.RegistrationFact{}, err
	}
	for _, runtime := range directory.Runtimes {
		if runtime.IsManaged {
			fact.Runtimes++
		}
	}
	for _, agent := range directory.Agents {
		if agent.Management == string(catalog.ManagedForeman) && !agent.Tombstoned {
			fact.ManagedAgents++
		}
	}
	return fact, nil
}
