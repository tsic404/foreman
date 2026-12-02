// Command foreman runs Foreman v2: a transparent multica daemon face whose
// local protocol logic is task dispatch plus the shared-runtime bookkeeping
// (aggregate deregistration and model-list fan-out).
//
// Resident multica daemons dial Foreman instead of the multica server. Every
// request is forwarded with Foreman's own upstream credential and daemon
// identity substituted for the daemon's; the claim is answered locally from
// the tasks Foreman itself claimed upstream and assigned to a daemon by
// (issue, agent) affinity.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tsic404/foreman/internal/daemonauth"
	"github.com/tsic404/foreman/internal/dispatch"
	"github.com/tsic404/foreman/internal/gateway"
	"github.com/tsic404/foreman/internal/lifecycle"
	"github.com/tsic404/foreman/internal/observability"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/workspace"
)

// version is stamped at build time (make build-foreman).
var version = "dev"

const (
	shutdownTimeout   = 20 * time.Second
	readHeaderTimeout = 10 * time.Second
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "foreman:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":8080", "HTTP address for the daemon face")
	opsListen := flag.String("ops-listen", ":8081",
		"HTTP address for the ops surface (metrics, task projections). Empty disables the surface")
	flag.Parse()

	getenv := os.Getenv
	started := time.Now()

	obsCfg, err := observability.LoadConfig(getenv)
	if err != nil {
		return err
	}
	gwCfg, err := gateway.LoadConfig(getenv)
	if err != nil {
		return err
	}
	gwCfg.Version = version

	deployment, err := workspace.LoadDeployment(getenv)
	if err != nil {
		return err
	}

	// The daemon credential set: the resident daemons that register to
	// Foreman. The user-scoped form binds identities after discovery.
	daemonCreds, err := daemonauth.LoadUnbound(getenv)
	if err != nil {
		return err
	}

	baseLog := observability.NewLogger(os.Stdout, obsCfg.LogLevel, "")
	slog.SetDefault(baseLog)
	log := baseLog.With("component", "foreman")
	metrics := observability.NewMetrics()

	upstream := gateway.NewUpstream(gwCfg.ServerURL, gwCfg.Version)
	identities, workspaceIDs, workspaceNames, err := resolveIdentities(context.Background(), deployment, upstream, log)
	if err != nil {
		return err
	}
	if err := bindDaemonWorkspaces(daemonCreds, workspaceIDs); err != nil {
		return err
	}

	reg := registry.New()
	dispCfg, err := dispatch.LoadConfig(getenv)
	if err != nil {
		return err
	}
	disp := dispatch.New(dispCfg, reg, leaseClient{upstream: upstream, identities: identities},
		metrics, dispatch.WithLogger(baseLog))

	server := gateway.New(gateway.Options{
		Credentials:    daemonCreds,
		Upstream:       upstream,
		Identities:     identities,
		WorkspaceNames: workspaceNames,
		DeviceName:     deployment.BaseDaemonID,
		DaemonWS:       gwCfg.DaemonWS,
		Registry:       reg,
		Dispatcher:     disp,
		Metrics:        metrics,
		Logger:         baseLog,
	})
	// A claim lands here seconds after the server's own task_available reached
	// the daemon; the nudge tells the socket the task is now claimable.
	disp.SetWakeup(server.NotifyTaskAvailable)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	health := observability.NewHealth()
	supervisor := lifecycle.New(log, health, cancel)

	// One claim loop per workspace: each has its own upstream credential and
	// daemon identity.
	for _, workspaceID := range workspaceIDs {
		loop := gateway.NewClaimLoop(gwCfg, workspaceID, identities[workspaceID], upstream, disp)
		loop.Metrics = metrics
		name := fmt.Sprintf("claim-%s", workspaceID)
		supervisor.Run(ctx, name, loop.Run)
	}
	reconcile := gateway.NewReconcileLoop(disp, dispCfg.ReconcileInterval)
	supervisor.Run(ctx, "reconcile", reconcile.Run)

	// The daemon face: the transparent proxy plus its liveness probe.
	daemonMux := http.NewServeMux()
	daemonMux.Handle("/", server)
	daemonMux.Handle("GET /foreman/healthz", observability.NewHealthHandler(health, started))
	daemonServer := &http.Server{
		Addr:              *listen,
		Handler:           daemonMux,
		ReadHeaderTimeout: readHeaderTimeout,
	}
	supervisor.Run(ctx, "daemon-http", func(ctx context.Context) error {
		return serveHTTP(ctx, daemonServer)
	})

	if *opsListen != "" {
		opsHandler := observability.NewOpsHandler(metrics, reg, observability.OpsConfig{
			Version:      version,
			WorkspaceIDs: workspaceIDs,
			Credentials:  obsCfg.OpsCredentials,
			Health:       health,
			StartedAt:    started,
			Logger:       baseLog,
			RegisterSource: func() map[string]any {
				out := make(map[string]any, len(workspaceIDs))
				for _, workspaceID := range workspaceIDs {
					daemons := reg.DaemonsInWorkspace(workspaceID)
					daemonView := make([]map[string]any, 0, len(daemons))
					for _, d := range daemons {
						daemonView = append(daemonView, map[string]any{
							"daemon_id":    d.ID,
							"declared_id":  d.DeclaredID,
							"runtimes":     d.Runtimes,
							"capabilities": d.Capabilities,
							"capacity":     d.Capacity,
							"online":       d.Online,
						})
					}
					out[workspaceID] = map[string]any{
						"daemons":  daemonView,
						"runtimes": reg.RuntimeGroups(workspaceID),
					}
				}
				return out
			},
		})
		opsServer := &http.Server{
			Addr:              *opsListen,
			Handler:           opsHandler,
			ReadHeaderTimeout: readHeaderTimeout,
		}
		supervisor.Run(ctx, "ops-http", func(ctx context.Context) error {
			return serveHTTP(ctx, opsServer)
		})
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sig
		cancel()
	}()

	log.Info("foreman.started",
		"version", version, "workspaces", workspaceIDs, "aliases", deployment.Aliases,
		"listen", *listen, "ops_listen", *opsListen, "daemon_credential_id", daemonCreds.ID())

	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()
	lifecycle.Shutdown(shutdownCtx, lifecycle.ShutdownOptions{
		Cancel:   cancel,
		Inflight: reg.Inflight,
		// The daemons' upstream rows belong to the daemons: they registered
		// them through Foreman and they keep them alive. Foreman has no
		// identity row of its own to deregister.
		Wait: func(ctx context.Context) { supervisor.Wait(ctx) },
		Log:  log,
	})
	return supervisor.Failure()
}

// resolveIdentities turns the deployment shape into the (workspace, upstream
// credential, daemon identity) map the gateway and the claim loops share. The
// resident daemon credentials are independent: they may each serve several of
// these workspaces.
func resolveIdentities(ctx context.Context, deployment workspace.Deployment, upstream *gateway.Upstream, log *slog.Logger) (map[string]gateway.Identity, []string, map[string]string, error) {
	identities := map[string]gateway.Identity{}
	names := map[string]string{}
	switch deployment.Scope {
	case workspace.ScopeWorkspace:
		for _, workspaceID := range deployment.Set.IDs() {
			identity, _ := deployment.Set.Get(workspaceID)
			identities[workspaceID] = gateway.Identity{
				WorkspaceID: workspaceID,
				Token:       identity.Token,
				DaemonID:    identity.DaemonID,
			}
			names[workspaceID] = workspaceID
		}
	case workspace.ScopeUser:
		visible, err := upstream.ListWorkspaces(ctx, deployment.UserToken, deployment.BaseDaemonID)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("workspace discovery: %w", err)
		}
		for _, ref := range visible {
			if !workspace.ValidWorkspaceID(ref.ID) {
				return nil, nil, nil, fmt.Errorf("workspace discovery: server returned an unusable workspace id %q", ref.ID)
			}
		}
		visible = replacePhantomWorkspaces(ctx, deployment, upstream, visible, identities, names, log)
		set, excluded, err := workspace.ResolveDiscoverySet(visible, deployment.Manifest)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("workspace discovery: %w", err)
		}
		if len(excluded) > 0 {
			log.Warn("workspaces excluded by the manifest", "count", len(excluded))
		}
		for _, ref := range set {
			identities[ref.ID] = gateway.Identity{
				WorkspaceID: ref.ID,
				Token:       deployment.UserToken,
				DaemonID:    workspace.DerivedDaemonID(deployment.BaseDaemonID, ref.ID),
			}
			names[ref.ID] = ref.Name
		}
		for _, alias := range deployment.Aliases {
			if _, known := identities[alias]; known {
				continue
			}
			// The upstream may report one id for a workspace while its data
			// lives under another. Serving the configured id lets tasks
			// created against it be claimed.
			identities[alias] = gateway.Identity{
				WorkspaceID: alias,
				Token:       deployment.UserToken,
				DaemonID:    workspace.DerivedDaemonID(deployment.BaseDaemonID, alias),
			}
			names[alias] = alias
			log.Info("workspace.alias_served", "workspace_id", alias)
		}
	}
	// Serve every identity this deployment resolved: the discovered set plus
	// any configured alias. Building the list from the config set alone would
	// silently drop an alias, leaving its claim loop unstarted and its queue
	// unclaimed even though the identity exists.
	seen := make(map[string]struct{}, len(identities))
	ids := make([]string, 0, len(identities))
	for _, workspaceID := range deployment.Set.IDs() {
		if _, ok := identities[workspaceID]; !ok {
			continue
		}
		if _, dup := seen[workspaceID]; dup {
			continue
		}
		seen[workspaceID] = struct{}{}
		ids = append(ids, workspaceID)
	}
	for workspaceID := range identities {
		if _, dup := seen[workspaceID]; dup {
			continue
		}
		ids = append(ids, workspaceID)
	}
	sortStrings(ids)
	return identities, ids, names, nil
}

// replacePhantomWorkspaces drops the ids the upstream lists but cannot serve.
// The list endpoint may answer from one instance while the workspace data
// lives under another id; a workspace the detail endpoint does not know
// answers 404 to every scoped call, so serving it only strands work. A
// configured alias whose detail answer names the same workspace takes the
// phantom's place, which keeps the served set equal to the id the daemons
// already know.
func replacePhantomWorkspaces(ctx context.Context, deployment workspace.Deployment, upstream *gateway.Upstream,
	visible []workspace.Ref, identities map[string]gateway.Identity, names map[string]string, log *slog.Logger) []workspace.Ref {
	aliasNames := make(map[string]string, len(deployment.Aliases))
	out := make([]workspace.Ref, 0, len(visible))
	for _, ref := range visible {
		ws, ok, err := upstream.GetWorkspace(ctx, deployment.UserToken, ref.ID)
		if err != nil {
			log.Warn("workspace.validate_failed", "workspace_id", ref.ID, "err", err)
			out = append(out, ref)
			continue
		}
		if ok {
			out = append(out, ws)
			continue
		}
		replaced := ""
		for _, alias := range deployment.Aliases {
			name, known := aliasNames[alias]
			if !known {
				aliasWS, aliasOK, aliasErr := upstream.GetWorkspace(ctx, deployment.UserToken, alias)
				if aliasErr != nil || !aliasOK {
					continue
				}
				name = aliasWS.Name
				aliasNames[alias] = name
			}
			if name == ref.Name {
				replaced = alias
				break
			}
		}
		if replaced == "" {
			log.Warn("workspace.dropped_unservable", "workspace_id", ref.ID, "name", ref.Name)
			continue
		}
		log.Warn("workspace.alias_replaces_phantom",
			"reported", ref.ID, "alias", replaced, "name", ref.Name)
		identities[replaced] = gateway.Identity{
			WorkspaceID: replaced,
			Token:       deployment.UserToken,
			DaemonID:    workspace.DerivedDaemonID(deployment.BaseDaemonID, replaced),
		}
		names[replaced] = ref.Name
		out = append(out, workspace.Ref{ID: replaced, Name: ref.Name})
	}
	return out
}

// bindDaemonWorkspaces expands every resident daemon credential's "*" binding
// to the served set and rejects an explicit workspace the upstream credential
// cannot reach. A daemon token with no binding serves every workspace, which
// is what the official daemon does when its credential is not narrowed.
func bindDaemonWorkspaces(creds *daemonauth.Store, served []string) error {
	allowed := make(map[string]bool, len(served))
	for _, id := range served {
		allowed[id] = true
	}
	for _, cred := range creds.Credentials() {
		workspaces := cred.Workspaces
		if cred.AllWorkspaces || len(workspaces) == 0 {
			workspaces = served
		}
		for _, id := range workspaces {
			if !allowed[id] {
				return fmt.Errorf("daemon %s is bound to workspace %q, which this Foreman does not serve", cred.DaemonID, id)
			}
		}
		if len(workspaces) == 0 {
			return fmt.Errorf("daemon %s has no workspace to serve", cred.DaemonID)
		}
		if !creds.SetWorkspaces(cred.DaemonID, workspaces) {
			return fmt.Errorf("daemon %s disappeared while binding its workspaces", cred.DaemonID)
		}
	}
	return nil
}

// leaseClient adapts the upstream client to the dispatcher's one upstream
// call, selecting the workspace's credential.
type leaseClient struct {
	upstream   *gateway.Upstream
	identities map[string]gateway.Identity
}

// FailTask reports a task failed under the workspace's upstream identity when
// the daemon running it disappeared. The dispatcher owns that verdict; without
// it the server keeps the run dispatched and the conversation behind it waits.
func (c leaseClient) FailTask(ctx context.Context, workspaceID, taskID, reason string) error {
	identity, ok := c.identities[workspaceID]
	if !ok {
		return fmt.Errorf("no upstream identity for workspace %s", workspaceID)
	}
	return c.upstream.FailTask(ctx, identity, taskID, reason)
}

// ConfirmCleanup clears the cleanup debt under the workspace's identity, the
// way the daemon's own cancel-ack would have.
func (c leaseClient) ConfirmCleanup(ctx context.Context, workspaceID, taskID string) error {
	identity, ok := c.identities[workspaceID]
	if !ok {
		return fmt.Errorf("no upstream identity for workspace %s", workspaceID)
	}
	return c.upstream.ConfirmCleanup(ctx, identity, taskID)
}

func (c leaseClient) PrepareLease(ctx context.Context, workspaceID, runtimeID, taskID string) (bool, error) {
	identity, ok := c.identities[workspaceID]
	if !ok {
		return false, fmt.Errorf("no upstream identity for workspace %s", workspaceID)
	}
	ready, err := c.upstream.PrepareLease(ctx, identity, runtimeID, taskID)
	if err != nil {
		if errors.Is(err, gateway.ErrTaskNotFound) {
			return false, dispatch.ErrTaskNotFound
		}
		return false, err
	}
	return ready, nil
}

func sortStrings(list []string) {
	for i := 1; i < len(list); i++ {
		for j := i; j > 0 && list[j] < list[j-1]; j-- {
			list[j], list[j-1] = list[j-1], list[j]
		}
	}
}

func serveHTTP(ctx context.Context, srv *http.Server) error {
	errCh := make(chan error, 1)
	go func() {
		err := srv.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		return err
	}
}
