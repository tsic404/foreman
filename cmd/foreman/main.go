// Command foreman runs the Foreman server: it pretends to be a high
// concurrency daemon towards Multica Server (fake client), pretends to be
// the server towards the official daemon inside every Job pod (fake
// server), and turns each claimed task into a Kubernetes Job.
//
// Design: 01-scope.md 定位/能力面, ADR-002 (no PVC).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/tsic404/foreman/internal/auth"
	"github.com/tsic404/foreman/internal/bootstrap"
	"github.com/tsic404/foreman/internal/catalog"
	"github.com/tsic404/foreman/internal/coordination"
	"github.com/tsic404/foreman/internal/environment"
	"github.com/tsic404/foreman/internal/jobbuilder"
	"github.com/tsic404/foreman/internal/lifecycle"
	"github.com/tsic404/foreman/internal/observability"
	"github.com/tsic404/foreman/internal/platform"
	"github.com/tsic404/foreman/internal/proxy"
	"github.com/tsic404/foreman/internal/recovery"
	"github.com/tsic404/foreman/internal/registry"
	"github.com/tsic404/foreman/internal/scheduler"
	"github.com/tsic404/foreman/internal/scope"
	"github.com/tsic404/foreman/internal/startup"
	"github.com/tsic404/foreman/internal/state"
	"github.com/tsic404/foreman/internal/tenure"
	"github.com/tsic404/foreman/internal/workspace"
)

// version is stamped at build time (make build-foreman).
var version = "dev"

const (
	// shutdownTimeout bounds the graceful deregister + HTTP drain window.
	shutdownTimeout = 20 * time.Second
	// readHeaderTimeout bounds request header reads.
	readHeaderTimeout = 10 * time.Second
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "foreman:", err)
		os.Exit(1)
	}
}

// undecidableSchema marks a binding the reader cannot interpret. It is not a
// version: no renderer may treat the claim as compatible.
const undecidableSchema = -1

// pendingRow is one non-terminal claim the rollback drain check must see. A
// claim is persisted before its Job exists, so the Job list alone cannot prove
// that no schema-2 claim is left.
type pendingRow struct {
	TaskID string         `json:"task_id"`
	State  registry.State `json:"state"`
	Schema int            `json:"schema_version"`
}

// pendingProjection reduces the registry's entries to the claims that are not
// terminal, with the schema their fixed binding froze.
func pendingProjection(entries []registry.TaskEntry) []pendingRow {
	rows := make([]pendingRow, 0, len(entries))
	for _, entry := range entries {
		if entry.State == registry.StateTerminal {
			continue
		}
		// A claim with no binding predates the frozen render (schema 0). A
		// frozen binding without a schema discriminator is a released claim, so
		// it is schema 1: the released bytes carry no schema field and must
		// stay continuable. Only a binding that does not identify its own claim
		// is undecidable.
		schema := 0
		if len(entry.FixedAttempt) > 0 {
			schema = 1
			var probe struct {
				SchemaVersion int    `json:"schema_version"`
				DaemonID      string `json:"daemon_id"`
				TaskID        string `json:"task_id"`
			}
			switch err := json.Unmarshal(entry.FixedAttempt, &probe); {
			case err != nil:
				schema = undecidableSchema
			case probe.DaemonID == "":
				schema = undecidableSchema
			case probe.TaskID != "" && probe.TaskID != entry.TaskID:
				schema = undecidableSchema
			case probe.SchemaVersion > 1:
				schema = probe.SchemaVersion
			}
		}
		rows = append(rows, pendingRow{TaskID: entry.TaskID, State: entry.State, Schema: schema})
	}
	return rows
}

// runPending prints the non-terminal claims and the number that froze a schema-2
// binding. It reads the shared state face, which is where a claim exists before
// its Job does.
func runPending(getenv func(string) string, out io.Writer) error {
	stateCfg, err := state.LoadConfig(getenv)
	if err != nil {
		return err
	}
	if stateCfg.URL == "" {
		return errors.New("FOREMAN_STATE_URL is required to read pending claims: a claim without a Job exists only in the shared state")
	}
	store, err := state.New(stateCfg)
	if err != nil {
		return err
	}
	entries, err := store.ListEntries(context.Background())
	if err != nil {
		return fmt.Errorf("list pending claims: %w", err)
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(pendingReport(entries))
}

// pendingReport is the document the rollback drain check reads: the pending
// claims, how many froze a schema-2 binding, and the claims behind the count.
func pendingReport(entries []registry.TaskEntry) any {
	rows := pendingProjection(entries)
	schema2, undecidable := 0, 0
	for _, row := range rows {
		switch {
		case row.Schema == undecidableSchema:
			undecidable++
		case row.Schema >= 2:
			schema2++
		}
	}
	return struct {
		Pending        int          `json:"pending"`
		Schema2Pending int          `json:"schema2_pending"`
		Undecidable    int          `json:"undecidable"`
		Items          []pendingRow `json:"items"`
	}{Pending: len(rows), Schema2Pending: schema2, Undecidable: undecidable, Items: rows}
}

func run() error {
	listen := flag.String("listen", ":8080", "HTTP address for the Job daemon face")
	opsListen := flag.String("ops-listen", ":8081",
		"HTTP address for the ops surface (metrics, task projections, register source); every request needs a bearer credential. Empty disables the surface")
	flag.Parse()

	getenv := os.Getenv
	if flag.Arg(0) == "pending" {
		return runPending(getenv, os.Stdout)
	}
	started := time.Now()

	// Configuration. Every loader is fail-fast: a bad value must be
	// refused at startup, never half-applied at runtime.
	obsCfg, err := observability.LoadConfig(getenv)
	if err != nil {
		return err
	}
	authCfg, err := auth.LoadConfig(getenv)
	if err != nil {
		return err
	}
	// Startup self-check: FOREMAN_JOB_TOKEN_TTL >= FOREMAN_TASK_MAX_DURATION.
	if err := authCfg.Validate(); err != nil {
		return err
	}
	// The deployment's workspace shape (ADR-049): either per-workspace
	// (credential, daemon identity) pairs — the legacy single-workspace form
	// is a set of one — or a single user-scoped credential whose workspace set
	// is discovered at startup. The legacy single-workspace deployment keeps
	// its behaviour except for the workspace-set source and the exact-set
	// self-check (§1.1).
	deployment, err := workspace.LoadDeployment(getenv)
	if err != nil {
		return err
	}
	proxyCfg, err := proxy.LoadConfig(getenv)
	if err != nil {
		return err
	}
	proxyCfg.Version = version
	jbCfg, err := jobbuilder.LoadConfig(getenv)
	if err != nil {
		return err
	}
	schedCfg, err := scheduler.LoadConfig(getenv)
	if err != nil {
		return err
	}
	schedCfg.JobImage = jbCfg.JobImage
	schedCfg.JobServerURL = jbCfg.JobServerURL()
	schedCfg.CLIBudgetBytes = jbCfg.CLIBudgetBytes
	// The user-scoped discovery form has no workspace identity in the
	// interface; the scheduler's single-workspace seams read this field, so it
	// is filled from the discovery result below.
	workspaces := workspace.Set{}
	if deployment.Scope == workspace.ScopeWorkspace {
		workspaces = deployment.Set
		schedCfg.Workspaces = workspaces.IDs()
		if schedCfg.WorkspaceID == "" {
			schedCfg.WorkspaceID = workspaces.IDs()[0]
		}
		jbCfg.WorkspaceIDs = workspaces.IDs()
	}
	recCfg, err := recovery.LoadConfig(getenv)
	if err != nil {
		return err
	}
	// Startup self-check of the credential budget: the Job Token must cover
	// claim → boot → task → drain (02-contracts.md §6.1, ADR-017). Only here
	// are all three timeouts known, so the check lives on this seam.
	if err := authCfg.ValidateTokenBudget(schedCfg.JobBootTimeout, schedCfg.JobDrainTimeout); err != nil {
		return err
	}

	// One JSON pipeline for the whole process. The shared base carries no
	// component: every component tags its own (and the modules logging
	// through slog.Default() get the same JSON + redaction handler).
	baseLog := observability.NewLogger(os.Stdout, obsCfg.LogLevel, "")
	slog.SetDefault(baseLog)
	log := baseLog.With("component", "foreman")

	kubeCfg, err := kubeConfig()
	if err != nil {
		return fmt.Errorf("kube config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(kubeCfg)
	if err != nil {
		return fmt.Errorf("kube client: %w", err)
	}

	// The drain upper bound is the registry's, because markTerminal writes it
	// once at the alive → draining transition (ADR-017); the delivery
	// confirmation window is too, because markDelivering arms it once at the
	// delivery commit (ADR-032).
	//
	// The shared state face (ADR-046 阶段一) is wired when FOREMAN_STATE_URL
	// is set: the Job Token entries, the settled records and the revocation
	// set then persist in the shared store, so a restart restores them
	// instead of rebuilding from K8s. Without the URL the no-op store keeps
	// the pre-stage-one behaviour (in-memory index + K8s rebuild) — the
	// shared state is an optional persistence face at stage one, never a
	// startup requirement (02-contracts.md §7 部署面).
	var stateEventMetrics *observability.Metrics
	stateCfg, err := state.LoadConfig(getenv)
	if err != nil {
		return err
	}
	var shared state.Store
	if stateCfg.URL != "" {
		shared, err = state.New(stateCfg, state.WithEventHook(func(event string, downFor time.Duration, err error) {
			switch event {
			case "unavailable":
				if stateEventMetrics != nil {
					stateEventMetrics.StateError("shared_state")
				}
				log.Warn("state.unavailable", "err", err.Error())
			case "recovered":
				log.Info("state.recovered", "outage_seconds", downFor.Seconds())
			}
		}))
		if err != nil {
			return err
		}
		// Log the endpoint without its userinfo: a redis:// URL may embed the
		// credential, and the redactor only knows the token prefixes (§9.1:
		// never leak a credential into the log). authenticated reads the same
		// credential state.New applies (the dedicated password wins, else the
		// URL's own data-node credential), and the shipped REPLACE_ME
		// placeholder counts as absent: an unreplaced manifest must alarm,
		// not pass as protected.
		authenticated := stateAuthenticated(stateCfg)
		log.Info("state.configured", "endpoint", stateEndpoint(stateCfg.URL),
			"authenticated", authenticated)
		if !authenticated {
			// §10 安全: the store carries token digests, the mapping rows and
			// the delivery bodies, so it must be protected like a credential
			// store. An unauthenticated store is allowed (cluster-internal
			// topologies exist) but never silent.
			log.Warn("state.unauthenticated",
				"detail", "FOREMAN_STATE_PASSWORD is empty or still the REPLACE_ME placeholder, and the URL carries no data-node credential: the shared state store is unauthenticated")
		}
	}
	// Stage two (ADR-046 决策 1-9): the coordination primitives are active
	// whenever the configured store exposes them. A deployment without the
	// shared store keeps the stage-one process-local form.
	coord, coordEnabled := shared.(state.CoordStore)
	coordCfg, err := coordination.LoadConfig(getenv)
	if err != nil {
		return err
	}
	instanceID := coordination.InstanceIDFor(fmt.Sprintf("%d-%d", os.Getpid(), started.UnixNano()))

	var metricsForState scheduler.Metrics
	reg := registry.New(time.Now,
		registry.WithDrainTimeout(schedCfg.JobDrainTimeout),
		registry.WithSessionTTL(recCfg.AgentStateTTL),
		registry.WithDeliveryConfirmTimeout(schedCfg.DeliveryConfirmTimeout),
		registry.WithStateStore(shared),
		// §9.1: a shared-state failure is an event, never silent. The
		// in-memory transition stands (the K8s rebuild is the backstop).
		registry.WithStateErrorHook(func(op, taskID string, err error) {
			if metricsForState != nil {
				metricsForState.StateError(op)
			}
			log.Warn("state.entry_failed", "op", op, "task_id", taskID, "err", err.Error())
		}))
	// The catalog probe's identity lives beside the task registry (ADR-019):
	// it is what the Job Token probe branch, the probe handlers and the probe
	// lifecycle all read.
	probes := registry.NewProbeRegistry()
	metrics := observability.NewMetrics()
	stateEventMetrics = metrics
	metricsForState = metrics

	// The user-scoped discovery form resolves its workspace set before any
	// client exists: C-17 with the single credential, the manifest rule
	// applied, then one (credential, daemon identity) pair per discovered
	// workspace derived from the deployment base identity (ADR-049 decision
	// 3). Discovery failure refuses startup — never a half-configured service
	// (§1.1, AC-96).
	var discoveryEvent *proxy.Discovery
	if deployment.Scope == workspace.ScopeUser {
		// Discovery runs before any client exists: it defines the set.
		workspaces, discoveryEvent, err = discoverUserScope(context.Background(), deployment, proxyCfg, metrics, baseLog)
		if err != nil {
			return err
		}
		schedCfg.Workspaces = workspaces.IDs()
		if schedCfg.WorkspaceID == "" {
			schedCfg.WorkspaceID = workspaces.IDs()[0]
		}
		jbCfg.WorkspaceIDs = workspaces.IDs()
	}

	slotsByWorkspace := make(map[string]*proxy.CatalogSlots, workspaces.Len())
	sourceWorkspaces := make(map[string][]string, workspaces.Len())
	for _, identity := range workspaces.All() {
		if identity.SourceID != "" {
			sourceWorkspaces[identity.SourceID] = append(sourceWorkspaces[identity.SourceID], identity.WorkspaceID)
		}
	}
	schedCfg.SourceWorkspaces = sourceWorkspaces
	// A source-less identity keeps its historical empty scope; the claim path
	// resolves the registered source it is served by (workspaceClaimScheduler)
	// and records the pairing here. The binding is what lets the runtime face
	// match a Job token signed in that source back to this client.
	sourceBindings := proxy.NewSourceBindings()

	// One fake client per workspace identity: every F→S call carries that
	// workspace's credential and daemon identity (§1.1). The
	// registration-discovery probe runner is wired late: the scheduler is
	// built after the clients (it consumes a client as its server seam).
	var discoveryProbe proxy.DiscoveryProbeRunner
	clients := make([]*proxy.Client, 0, workspaces.Len())
	tokenByWorkspace := make(map[string]string, workspaces.Len())
	urlByWorkspace := make(map[string]string, workspaces.Len())
	for _, identity := range workspaces.All() {
		cfg := proxyCfg
		cfg.WorkspaceID = identity.WorkspaceID
		cfg.DaemonID = identity.DaemonID
		cfg.SourceID = identity.SourceID
		if identity.ServerURL != "" {
			cfg.ServerURL = strings.TrimRight(identity.ServerURL, "/")
		}
		slots := proxy.NewCatalogSlots()
		if coordEnabled {
			// §1.3 跨实例口径: a probe result landed on the holder replays on
			// any instance that receives the command.
			slots.AttachShared(coord)
		}
		scopeKey := scope.Key(identity.SourceID, identity.WorkspaceID)
		slotsByWorkspace[scopeKey] = slots
		tokenByWorkspace[scopeKey] = identity.Token
		urlByWorkspace[scopeKey] = cfg.ServerURL
		client := proxy.NewClient(cfg, identity.Token,
			proxy.WithMetrics(metrics),
			proxy.WithLogger(baseLog),
			proxy.WithCatalogSlots(slots),
			proxy.WithDiscoveryProbe(proxy.DiscoveryProbeFunc(func(ctx context.Context, workspaceID string) (registry.Discovery, error) {
				if discoveryProbe == nil {
					return registry.Discovery{}, errors.New("scheduler not wired yet")
				}
				if sourceProbe, ok := discoveryProbe.(interface {
					RunDiscoveryProbeInSource(ctx context.Context, sourceID, workspaceID string) (registry.Discovery, error)
				}); ok && cfg.SourceID != "" {
					return sourceProbe.RunDiscoveryProbeInSource(ctx, cfg.SourceID, workspaceID)
				}
				return discoveryProbe.RunDiscoveryProbe(ctx, workspaceID)
			})),
			// C4/C19/S8 address a task by the real runtime it was dispatched
			// under (ADR-025); the dispatch record is the entry's, read under
			// this client's own source/workspace. The upstream task id is only
			// unique inside one server, so a bare lookup would be ambiguous
			// exactly when two sources hold it (V2-C02/C03).
			taskRuntimeResolver(reg, identity.SourceID, identity.WorkspaceID, sourceBindings),
		)
		if discoveryEvent != nil {
			for _, ref := range discoveryEvent.Set {
				if ref.ID == identity.WorkspaceID {
					client.SetWorkspaceName(ref.Name)
					break
				}
			}
		}
		clients = append(clients, client)
	}
	clientSet, err := proxy.NewClientSet(clients...)
	if err != nil {
		return err
	}
	clientSet.SetSourceBindings(sourceBindings)
	// Startup credential checks run before the policy gate: C-18 snapshots,
	// and the workspace-scoped form's C-17 exact-set self-check, which also
	// seeds each workspace's display name. The policy's partition keys
	// resolve against that startup result, so the checks must land first
	// (§8.5 分区键的启动期解析). Only a configuration error refuses startup;
	// a transient upstream failure warns and the loops converge (§1.1, §1.5,
	// AC-86). The signal context is created later, so the checks run on a
	// background context — the default signal handling still terminates a
	// start-up process.
	if err := startup.RunSelfCheck(context.Background(), deployment.Scope, clientSet.All(), log); err != nil {
		return err
	}

	jbCfg.Workspaces = policyWorkspaceRefs(clientSet, workspaces)

	// The legacy single client handle stays for the router seams that only
	// need the shared server URL (passthrough, ops); every workspace-scoped
	// call goes through clientSet.
	client := clients[0]

	// The multi-source directory, the binding write-back and the overview read
	// model. The source registry persists across a restart; the snapshots do
	// not, because they are a read model one sync rebuilds. It is built before
	// the scheduler so the claim gate can check the one identity the upstream
	// has already fixed: the real runtime the task was confirmed to. An agent
	// rebound while the claim is in flight keeps its claim, and a runtime no
	// registered source declares is refused visibly (§3.1).
	environmentService, err := newEnvironmentService(getenv, clientset, baseLog)
	if err != nil {
		return err
	}
	catalogService, catalogAdmin, err := newCatalogService(getenv, clientSet, reg, baseLog,
		func(ctx context.Context, grant catalog.Grant) int {
			return environmentService.CountRegisteredForGrant(ctx, environmentGrantFromCatalog(grant))
		})
	if err != nil {
		return err
	}
	environmentAdmin, err := newEnvironmentAdmin(environmentService, catalogService)
	if err != nil {
		return err
	}
	// CLI release pointers, Agent configuration revisions and the restricted
	// discovery face. They share the ops credential and the console page
	// beside the catalog surface; each keeps its own route table.
	managementAdmin, releaseService, discoveryService, configService, err := newCLISurface(getenv, catalogService, catalogAdmin, clientSet, reg, jbCfg.ClientLibcs, baseLog)
	if err != nil {
		return err
	}
	schedCfg.DispatchGate = catalogService.ClaimOwned
	schedCfg.DeliveryGate = newFixedDeliveryGate(environmentService)
	// The claim freezes the configuration binding it will project. The CLI
	// versions stay unknown until the Job consumer reports what it actually
	// executed: the management pointer is not execution evidence (V2-C05).
	schedCfg.ClaimFacts = releaseClaimFacts{
		configs:  configService,
		sourceID: runSourceResolver(catalogService, clientSet),
	}.Facts

	// Project identity (ADR-048): one adapter answers both platform queries —
	// the startup policy project name → identifier resolution the builder's
	// policy gate performs, and the claim-time issue → identifier lookup the
	// scheduler performs when a declared tier reads the project side. Each
	// query runs with its workspace's credential, and its cache is partitioned
	// by workspace (§4.1).
	projects := platform.NewProjectQueriesForSources(proxyCfg.ServerURL, tokenByWorkspace, urlByWorkspace)
	jbCfg.NameResolver = projects
	schedCfg.Project = projects

	// Environment rules: storage, draft validation, atomic publish and the
	// resolver the preview and every real dispatch share. The claim path
	// reserves a slot through the same resolver; preview never does
	// (04-architecture.md §3.4, 02-contracts V2-C01).
	claimSourceID := runSourceResolver(catalogService, clientSet)
	// The claim path's resolution, applied once at startup: a restart restores
	// the attempts a previous run wrote under the resolved source, and their
	// daemons must find this client before any new claim arrives.
	bindDeclaredSources(context.Background(), clientSet, sourceBindings, claimSourceID, baseLog)
	rulesService, rulesAdmin, err := newRulesSurface(getenv, environmentService, catalogService,
		releaseService, configService, projects, clientSet.RuntimeIdentity,
		func(ctx context.Context, workspaceID string) (string, bool) {
			serverID, ok := claimSourceID(ctx, workspaceID)
			return string(serverID), ok
		}, schedCfg.JobNamespace, jbCfg.ClientLibcs, baseLog)
	if err != nil {
		return err
	}
	schedCfg.EnvironmentBinder = rulesBinder{service: rulesService}

	// Terminal reports that exhausted the retry budget are queued on the
	// node-local state root and re-sent through the scheduler's single
	// terminal face (contract §10, ADR-031). Each entry also lands on a
	// Foreman-created Secret carrier, so it survives a process exit
	// (ADR-046).
	jobs := scheduler.NewJobClient(clientset, schedCfg.JobNamespace)
	pending, err := scheduler.NewPendingReports(
		scheduler.PendingReportsDir(getenv),
		scheduler.WithPendingReportsGauge(metrics.PendingReports),
		scheduler.WithPendingReportsLogger(baseLog),
		scheduler.WithPendingReportsCarrier(scheduler.NewSecretCarrierStore(jobs)),
	)
	if err != nil {
		return err
	}

	issuerOpts := []auth.Option{
		auth.WithRevocationErrorHook(func(op string, err error) {
			metrics.StateError(op)
			log.Warn("state.revocation_failed", "op", op, "err", err.Error())
		}),
	}
	if coordEnabled {
		// §10 共享状态不可用: during the grace window cached facts still
		// adjudicate; beyond it every non-terminal request fails closed (503).
		issuerOpts = append(issuerOpts, auth.WithSharedHealth(coord, stateCfg.Grace))
	}
	issuer, err := proxy.JobTokenIssuer(authCfg.Key, reg, probes, authCfg.TokenTTL, shared, issuerOpts...)
	if err != nil {
		return err
	}
	// ADR-046 阶段一: seed the in-process revocation cache from the shared
	// store, so a digest revoked before the restart is rejected after it. A
	// store miss leaves the per-request lookup as the fallback.
	if err := issuer.RestoreRevocations(context.Background()); err != nil {
		log.Warn("state.revocations_restore_failed", "err", err.Error())
	}
	jbCfg.Issuer = issuer
	jbCfg.Nodes = reg
	jbCfg.Metrics = metrics
	jbCfg.Logger = baseLog
	// The probe Job Token TTL is budget + drain timeout, so the builder needs
	// the same bound the scheduler reclaims credentials under.
	jbCfg.JobDrainTimeout = schedCfg.JobDrainTimeout

	// Startup gate: an unreadable or unparseable job-overlay.yaml must refuse
	// to serve (CrashLoopBackOff), never fail at the first claim
	// (02-contracts.md §8.1).
	builder, err := jobbuilder.NewBuilder(jbCfg)
	if err != nil {
		return fmt.Errorf("job template: %w", err)
	}

	// scheduler and recovery reference each other (Settler vs Reconciler);
	// the adapter breaks the construction cycle.
	late := &lateReconciler{}
	serverRouter := &workspaceServer{reg: reg, clients: clientSet}
	schedOpts := []scheduler.Option{
		scheduler.WithPendingReports(pending),
		scheduler.WithReconciler(late),
		scheduler.WithRevoker(issuer),
		scheduler.WithProbeRegistry(probes),
		scheduler.WithLogger(baseLog),
		// The probe's daemon dials the Job-side address below; creating the
		// probe Job before that address has a ready instance makes the daemon
		// die on connection refused, and the Job (backoffLimit 0) never
		// retries. Gate creation on the address answering (§1.2 probe truth
		// source).
		scheduler.WithProbeEndpointWait(func(ctx context.Context, budget time.Duration) error {
			return startup.WaitForProbeEndpoint(ctx, jbCfg.JobServerURL(), budget, baseLog)
		}),
		// The claim-time dispatch record S-4 matches on: ids move on a rebuild,
		// identities do not (§2.3).
		scheduler.WithRuntimeIdentity(clientSet.RuntimeIdentity),
	}
	var leader *coordination.Leader
	if coordEnabled {
		schedOpts = append(schedOpts,
			scheduler.WithSharedStore(coord, instanceID, coordCfg.TaskLockTTL),
			scheduler.WithLeaderGate(func() bool { return leader == nil || leader.Held() }),
		)
		probes.AttachShared(coord)
	}
	sched, err := scheduler.New(
		schedCfg,
		reg,
		jobs,
		builder,
		serverRouter,
		metrics,
		schedOpts...,
	)
	if err != nil {
		return err
	}
	discoveryProbe = sched
	if coordEnabled {
		leader = coordination.New(coord, instanceID, coordCfg,
			coordination.WithLogger(baseLog),
			coordination.WithMetrics(metrics),
			coordination.WithOnAcquire(func(ctx context.Context) error {
				// Takeover reconciliation before the new control plane serves
				// (AC-77 先对账后清扫).
				return sched.OnTakeover(ctx)
			}))
	}

	// Existing-deployment import and cutover (02-contracts.md V2-C27). The
	// surface reads the other management faces and drives the scheduler's
	// claim gate; the instance count is the shared store's liveness rows, so a
	// cutover can refuse to pause a multi-instance deployment it cannot stop.
	var liveInstances func(context.Context) (int, error)
	if leader != nil {
		liveInstances = leader.LiveInstances
	}
	migrationService, migrationAdmin, err := newMigrationSurface(
		getenv, catalogService, environmentService, releaseService, configService,
		discoveryService, reg, sched, jbCfg.JobImage, liveInstances, baseLog)
	if err != nil {
		return err
	}
	restoreCtx, restoreCancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = migrationService.Restore(restoreCtx)
	restoreCancel()
	if err != nil {
		return fmt.Errorf("restore the migration state: %w", err)
	}

	objects := recovery.NewK8sObjects(clientset, schedCfg.JobNamespace)
	reconciler, err := recovery.New(
		recCfg,
		reg,
		objects,
		serverRouter,
		sched,
		recovery.WithWatcher(objects),
		recovery.WithMetrics(metrics),
		recovery.WithLogger(baseLog),
	)
	if err != nil {
		return err
	}
	late.r = reconciler
	if coordEnabled {
		reconciler.SetLeaderGate(func() bool { return leader.Held() })
	}

	// Fake server: S1–S30 for the Job daemons. It is mounted on the Job face
	// alone — the ops surface lives on its own listener and is never reachable
	// through this one (§2.2 S-25).
	var ws *proxy.WSHandler
	if proxyCfg.WSEnabled {
		ws = proxy.NewWSHandler(issuer, reg, metrics)
	}
	fakeServer := proxy.NewFakeServer(issuer, reg, sched, client, ws, metrics,
		proxy.WithProbeRegistry(probes), proxy.WithClientSet(clientSet))
	// The Job downloads its frozen CLI artifacts from this listener under its
	// own token. The route is outside /api so it never joins the daemon-face
	// census, and its limiter is separate from every control-plane budget
	// (V2-C28).
	cliDownloads := &proxy.CLIDistribution{
		Verifier: issuer, Releases: releaseService,
		Attempts: proxy.RegistryAttempts{Registry: reg},
		Limiter:  proxy.NewDownloadLimiter(4), Logger: baseLog,
	}
	// The liveness view the health endpoint serves (§9.3): the loops register
	// as they start, and a critical loop that stops turns the probe red.
	health := observability.NewHealth()
	// The attempt projection answers the reference Job adapters what the
	// attempt's own frozen binding holds and what the shared ledger recorded.
	// It is on the Job face because a Job's token is the only credential it
	// ever presents, and every answer is scoped to that token's attempt.
	attemptFace := &proxy.AttemptFace{
		Verifier: issuer,
		Registry: reg,
		Slots:    environmentService,
		Environment: func(ctx context.Context, id string) (proxy.EnvironmentFact, error) {
			observed, observeErr := environmentService.Observe(ctx, environment.ID(id), environment.Grant{DeploymentWide: true})
			if observeErr != nil {
				return proxy.EnvironmentFact{}, observeErr
			}
			return proxy.EnvironmentFact{
				TreeID:   observed.TreeID,
				Identity: observed.Identity,
				State:    "observed",
			}, nil
		},
		PodsClosed: newPodCloseObserver(clientset, schedCfg.JobNamespace),
	}
	ops := observability.NewOpsHandler(metrics, reg, observability.NewK8sPodLogReader(clientset), observability.OpsConfig{
		Version:        version,
		JobImage:       jbCfg.JobImage,
		RegisterSource: registerSourceView(clientSet, slotsByWorkspace),
		Credentials:    obsCfg.OpsCredentials,
		Health:         health,
		WorkspaceIDs:   clientSet.IDs(),
		ServedScopes:   func() []observability.Scope { return servedOpsScopes(clientSet) },
		StartedAt:      started,
		Logger:         baseLog,
	})
	srv := &http.Server{
		Addr:              *listen,
		Handler:           newJobFaceMux(fakeServer, cliDownloads, attemptFace, health, started),
		ReadHeaderTimeout: readHeaderTimeout,
	}
	// The ops surface is a second listener: the Job-facing Service publishes
	// only the Job face, and every ops route requires a bearer credential the
	// Job pods never hold. An empty -ops-listen disables the surface
	// explicitly; a set one without a credential refuses startup rather than
	// serving an unauthenticated read face.
	var opsSrv *http.Server
	if *opsListen != "" {
		if len(obsCfg.OpsCredentials) == 0 {
			return fmt.Errorf("an ops credential (%s or %s) is required when -ops-listen is set",
				observability.EnvOpsToken, observability.EnvOpsWorkspaceTokens)
		}
		// A workspace-bound credential naming a workspace this deployment does
		// not serve could never read anything; refuse the deployment mistake
		// instead of answering 404 for it.
		if err := observability.ValidateOpsCredentials(obsCfg.OpsCredentials, clientSet.IDs()); err != nil {
			return err
		}
		opsSrv = &http.Server{
			Addr:              *opsListen,
			Handler:           newOpsRoot(ops, newAdminRoot(managementAdmin, environmentAdmin, rulesAdmin, migrationAdmin), obsCfg.OpsCredentials),
			ReadHeaderTimeout: readHeaderTimeout,
		}
	} else {
		baseLog.Warn("foreman.ops_disabled",
			"detail", "no ops listener is started (-ops-listen is empty); metrics and task projections are unavailable")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The loops run on a child context so the shutdown sequence owns the same
	// cancellation the supervisor uses on a component failure.
	ctx, cancelLoops := context.WithCancel(ctx)
	defer cancelLoops()

	// The loops are supervised: a stop with a live context is a process-level
	// failure (§1.5) and takes the process down for a visible restart, while
	// the ordinary cancellation path stays a graceful shutdown.
	sup := lifecycle.New(baseLog, health, cancelLoops)
	run := func(component string, f func(context.Context) error) { sup.Run(ctx, component, f) }
	// The automatic sync loop is a critical loop: a stopped catalog sync means
	// every source's directory silently ages past its period.
	run("catalog-sync", catalogService.Run)
	// The automatic CLI check is independent of the release switch: the loop
	// runs a due check, and Check decides whether an auto release follows.
	run("release-check", releaseService.Run)
	runWorkspace := run
	if workspaces.Len() > 1 {
		// A workspace identity's control plane failing at runtime is confined
		// to that workspace (ADR-047, AC-86): its loop backs off and retries,
		// while every other workspace keeps serving. Only a single-workspace
		// deployment keeps §1.5's process-level failure.
		runWorkspace = func(component string, f func(context.Context) error) {
			sup.Run(ctx, component, func(ctx context.Context) error {
				return isolateWorkspaceLoop(ctx, component, baseLog, workspaceRetryDelay, f)
			})
		}
	}

	// The control-plane lease and the liveness row run for the whole process
	// lifetime: the lease decides which instance registers, heartbeats,
	// subscribes, claims and converges (02-contracts.md §0 术语「leader」).
	if leader != nil {
		run("leader", leader.Run)
		run("instance-liveness", leader.HeartbeatInstance)
	}

	// Startup orchestration: the control-plane declaration is resolved before
	// C1. The listener is already serving for the registration call.
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *listen, err)
	}
	serveErr := make(chan error, 2)
	go func() { serveErr <- srv.Serve(listener) }()
	if opsSrv != nil {
		opsListener, err := net.Listen("tcp", *opsListen)
		if err != nil {
			return fmt.Errorf("ops listen %s: %w", *opsListen, err)
		}
		go func() { serveErr <- opsSrv.Serve(opsListener) }()
	}

	// Startup credential checks already ran before the policy gate (they seed
	// the display names the partition-key resolution reads). The control-plane
	// discovery reads the published CLI/config declarations and registers
	// them in-process; no probe Job is created.

	// In-process discovery registers the source upstream and attach starts its
	// control loops: both are holder-only actions. The gate is nil in the
	// single-instance form, where there is no lease to hold.
	var leaseHeld bootstrap.SourceLeaderGate
	if leader != nil {
		leaseHeld = leader.Held
	}
	startupDiscovery := newControlPlaneDiscovery(catalogService, releaseService, discoveryService, configService, clientSet, baseLog, leaseHeld)
	discoveries, failedSources, err := resolveStartupDeclarations(
		ctx, leader, coord, startupDiscovery, clientSet.All(), schedCfg.StartupProbeTimeout, log)
	if err != nil {
		// Fail-fast, visible: no registration inside the window means the
		// template (or the probe) is not runnable, and Foreman must not
		// declare a runtime set it never observed (AC-36). The exit record
		// repeats the event's reason class (02-contracts.md §9.1).
		fields := []any{"err", err.Error()}
		var failure *scheduler.StartupProbeFailure
		if errors.As(err, &failure) {
			fields = append(fields, "job_name", failure.JobName, "reason", failure.Reason)
		}
		log.Error("foreman.startup_aborted", fields...)
		return err
	}
	// Each declaration is cached on its workspace's client; the claim loop's
	// preflight sends that workspace's C1 of this startup (with the §1.5
	// backoff, C-1), so a transient failure retries instead of exiting.
	served := make([]*proxy.Client, 0, len(discoveries))
	servedRefs := make([]workspace.Ref, 0, len(discoveries))
	unregisteredRefs := make([]workspace.Ref, 0, len(discoveries))
	for _, c := range clientSet.All() {
		discovery, ok := discoveries[c.ScopeKey()]
		if !ok {
			// Discovered but not registered by the probe: no declaration, no
			// control plane, no service — and never a silent drop (§10 多
			// workspace 前置; AC-87). Each unregistered member also gets its
			// own warn line (§9.1 服务事件按条 warn).
			id, name := c.Workspace()
			log.Warn("workspace.probe_registration_absent",
				"workspace_id", c.WorkspaceID(),
				"workspace_name", name,
				"detail", "discovered workspace was not registered by the probe; it is not served")
			unregisteredRefs = append(unregisteredRefs, workspace.Ref{ID: id, Name: name})
			continue
		}
		if len(c.RuntimeIDs()) == 0 {
			// The probe's discovery is declared here and C1 sends it from the
			// claim loop's preflight. An adopted declaration already carries
			// the server-assigned ids and must not be re-sent (AC-77
			// 不重新注册).
			c.Declare(discovery)
		}
		served = append(served, c)
		id, name := c.Workspace()
		servedRefs = append(servedRefs, workspace.Ref{ID: id, Name: name})
		log.Info("runtime.declared",
			"workspace_id", c.WorkspaceID(),
			"runtimes", len(discovery.Runtimes),
			"cli_version", discovery.CLIVersion,
			"failed_profiles", len(discovery.FailedProfiles))
	}
	if len(served) == 0 {
		log.Warn("foreman.serving_unavailable",
			"detail", "no configured workspace has a verified control-plane declaration; the management surface stays available")
	}
	// §9.1 服务事件: one line after the probe, with the effective service
	// scope and the discovered-but-unregistered members. The set is fixed for
	// the process lifetime, so this is emitted once. Manifest-excluded
	// workspaces never entered the discovery set, so they are reported at
	// discovery time, not here.
	proxy.LogServingEvent(log, servedRefs, unregisteredRefs)
	// Policy partitions outside the effective service scope are dead
	// configuration: no Job reads them, and they warn without refusing
	// startup (§8.5, AC-44/AC-98).
	servedIDs := make([]string, 0, len(servedRefs))
	for _, ref := range servedRefs {
		servedIDs = append(servedIDs, ref.ID)
	}
	builder.WarnDeadPartitions(servedIDs)

	// §4.3: rebuild the index before any loop that can create a Job or
	// converge an entry. The claim loop creates Jobs; a rebuild running
	// beside it can list one of those Jobs and write its payload-less
	// projection over the live entry — losing the payload, the token digest
	// and the boot/lease deadlines.
	if len(served) == 0 {
		// Nothing is declared, so there is no Job face to rebuild and no
		// claim loop to start. The management surface stays up for the
		// declarations that make a later restart serve; a K8s failure here
		// must not turn an empty declaration set into a crash loop.
		log.Warn("foreman.scheduler_idle",
			"detail", "no served workspace; registry rebuild and scheduler loops wait for a verified declaration")
	} else if leader != nil && !leader.Held() {
		// A follower restores the shared rows so it serves any Job's daemon
		// face; rebuilding from K8s and converging belong to the leader
		// (§4.3 阶段二重建职责).
		if err := sched.AttachShared(ctx); err != nil {
			log.Error("foreman.startup_aborted", "stage", "attach", "err", err.Error())
			return err
		}
	} else if err := sched.Start(ctx); err != nil {
		if errors.Is(err, tenure.ErrLost) {
			// The tenure ended between the check above and (or during) the
			// rebuild/slot-reset/converge phases. This instance must not
			// finish those writes for the new holder: serve the follower face
			// instead, and the takeover hook runs the same work if this
			// instance re-acquires.
			log.Warn("foreman.startup_deferred",
				"stage", "rebuild", "reason", "leader_lease_lost")
			if err := sched.AttachShared(ctx); err != nil {
				log.Error("foreman.startup_aborted", "stage", "attach", "err", err.Error())
				return err
			}
		} else {
			log.Error("foreman.startup_aborted", "stage", "rebuild", "err", err.Error())
			return err
		}
	}

	// startPlanes builds and starts one control-plane set per target client.
	// The startup path, the per-source recovery and the publication hook share
	// it: a source that joins later must not repeat the healthy sources' work,
	// and one scope never starts a second loop set (V2-C06 按来源退避与对账).
	scopes := newPlaneScopes()
	startPlanes := func(targets []*proxy.Client) {
		for _, c := range targets {
			if !scopes.Claim(c) {
				continue
			}
			workspaceID := c.WorkspaceID()
			reporter := proxy.NewModelCatalogReporter(proxyCfg, c,
				newDiscoveryCatalogSource(discoveryService, catalogService, releaseService, configService, c),
				c.CatalogSlots(), metrics,
				proxy.WithCatalogSlotReplay(false),
				proxy.WithReporterLogger(baseLog))
			plane := proxy.NewControlPlane(proxy.ControlPlaneOptions{
				ProxyConfig: proxyCfg,
				Client:      c,
				Scheduler: workspaceClaimScheduler{
					sched: sched, sourceID: c.SourceID(), workspaceID: workspaceID,
					resolveSource: claimSourceID, bindings: sourceBindings,
				},
				Registry:    reg,
				LeaseHooks:  sched,
				Reporter:    reporter,
				Metrics:     metrics,
				Logger:      baseLog,
				WorkspaceID: workspaceID,
				WSEnabled:   proxyCfg.WSEnabled,
			})
			if leader != nil {
				// §1.1 发出者口径 / F11: every control-plane loop runs only on the
				// lease holder — claim, heartbeat (ack consumption), WS
				// subscription, profile refresh and the proactive lease renewal.
				plane.SetLeaderGate(leader.Held)
			}
			if coordEnabled {
				// The holder publishes each workspace's registration identity after
				// C1; followers and a future takeover adopt it (AC-77).
				plane.SetDeclarationPublisher(func(ctx context.Context, cl *proxy.Client) error {
					return bootstrap.PublishDeclaration(ctx, coord, cl.ScopeKey(), cl)
				})
			}
			// §1.6: with WS closed the profile-refresh/subscriber loops are not
			// started: profile changes degrade to "effective on the next restart",
			// as the deployment note says.
			for _, component := range plane.Components() {
				runWorkspace(component.Name+"/"+workspaceID, component.Run)
			}
		}
	}
	startPlanes(served)

	// One coordinator owns both the publication hook and the failed-source
	// recovery: they register the same upstream identity, so they must share
	// one per-source attempt slot. A publication after a failed attempt keeps
	// retrying until it lands; a repeat publication of the same target kicks
	// the unfinished declaration again instead of succeeding as a no-op.
	attach := func(sourceID string, found map[string]registry.Discovery) bool {
		return attachRecoveredSource(clientSet.All(), sourceID, found, leaseHeld, startPlanes)
	}
	declarations := newDeclarationSync(ctx, startupDiscovery, scopes.Served, leaseHeld, attach, baseLog,
		bootstrap.SourceRetryBackoff)
	releaseService.SetPublishHook(declarations.Kick)

	// A source whose first discovery failed keeps its own retry loop: the
	// healthy sources already serve, and a source that comes back must
	// register and pick up work in this process lifetime (V2-C06 单来源失联
	// 只让该域退避; 恢复后再接入). The loop stays alive until shutdown so the
	// liveness row reflects the process, not the retry's completion.
	if len(failedSources) > 0 {
		run("source-recovery", func(ctx context.Context) error {
			bootstrap.RetryFailedSources(ctx, declarations.Prober(startupDiscovery), clientSet.All(), failedSources, leaseHeld,
				bootstrap.SourceRetryBackoff, baseLog,
				attach)
			<-ctx.Done()
			return nil
		})
	}
	run("recovery", reconciler.Run)

	// §1.6 降级面: without the WS subscription the runtime profile list is
	// never re-fetched, so a profile change stays invisible until the next
	// restart. The deployment note says the same; the running log must not
	// claim otherwise.
	if !proxyCfg.WSEnabled {
		log.Warn("runtime.profiles_degraded",
			"detail", "FOREMAN_WS_ENABLED=false: runtime profile changes take effect only after a restart")
	}

	log.Info("foreman.started",
		"version", version,
		"listen", *listen,
		"ops_listen", *opsListen,
		"server_url", proxyCfg.ServerURL,
		"workspaces", workspaces.IDs(),
		"job_namespace", schedCfg.JobNamespace,
		"job_image", jbCfg.JobImage,
		"max_jobs_per_node", schedCfg.MaxJobsPerNode,
		"ws_enabled", proxyCfg.WSEnabled,
	)

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	}

	// A component error recorded before the root context ended is fatal: the
	// credential/identity defect cannot be retried into working, and a
	// non-zero exit is what makes the Deployment restart (and eventually
	// CrashLoopBackOff) — the alarm §1.5 requires.
	fatalErr := sup.Failure()
	reason := "signal"
	if fatalErr != nil {
		reason = "component failure"
	}

	// Shutdown: stop the loops, deregister the runtime (C14) so the server
	// releases it immediately, then drain HTTP.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	log.Info("foreman.stopping", "reason", reason)
	// §4.6 优雅关闭: C14 narrows to the last live instance on a reachable
	// shared store (lifecycle.DeregisterOnShutdown).
	deregisterers := make([]lifecycle.Deregisterer, 0, len(served))
	for _, c := range served {
		deregisterers = append(deregisterers, c)
	}
	var gate lifecycle.LastInstanceGate
	if leader != nil {
		gate = leader
	}
	lifecycle.Shutdown(shutdownCtx, lifecycle.ShutdownOptions{
		Cancel: cancelLoops,
		Gate:   gate,
		Served: deregisterers,
		Drain: func(ctx context.Context) {
			if err := srv.Shutdown(ctx); err != nil {
				log.Warn("http.shutdown_failed", "err", err.Error())
			}
			if opsSrv != nil {
				if err := opsSrv.Shutdown(ctx); err != nil {
					log.Warn("ops.http.shutdown_failed", "err", err.Error())
				}
			}
		},
		Wait: func(ctx context.Context) {
			// The loop drain shares the shutdown budget: kubelet SIGKILLs at
			// the deployment's terminationGracePeriodSeconds (30s), and the
			// 20s budget here stays inside it — an unbounded wait would leave
			// no foreman.stopped line at all.
			if !sup.Wait(ctx) {
				log.Warn("loops.shutdown_timeout", "err", ctx.Err().Error())
			}
		},
		Log: log,
	})
	// The shared-state writes run on an ordered writer outside the registry
	// lock; drain what is queued so the last transitions land before exit.
	if shared != nil {
		if err := reg.FlushState(shutdownCtx); err != nil {
			log.Warn("state.flush_incomplete", "err", err.Error())
		}
	}
	// Stop the writer inside the same budget: a backlog the flush could not
	// drain is counted off and reported as closed writes, never waited out
	// past the pod's grace period.
	if err := reg.Close(shutdownCtx); err != nil {
		log.Warn("state.close_timeout", "err", err.Error())
	}
	log.Info("foreman.stopped")
	if fatalErr != nil {
		return fatalErr
	}
	return nil
}

// newJobFaceMux is the Job daemon face: /api for the Job's daemon, plus the
// liveness probe input. The ops data surface is deliberately not mounted here
// — a Job pod dialing this listener with its own Job Token reaches no ops
// route (§2.2 S-25) — and the health route answers the liveness verdict alone,
// never a task, workspace or runtime identity field.
func newJobFaceMux(fakeServer, cliDownloads, attemptFace http.Handler, health *observability.Health, startedAt time.Time) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/api/", fakeServer)
	if cliDownloads != nil {
		mux.Handle("GET /cli/{kind}/{version}/{os}/{arch}", cliDownloads)
	}
	if attemptFace != nil {
		// Foreman's own attempt projection for the reference Job adapters.
		// It sits beside the daemon API rather than under it, so it never
		// joins the daemon-face census (§2.2 S-25).
		mux.Handle(proxy.AttemptFacePath, attemptFace)
		mux.Handle(proxy.AttemptFacePath+"/", attemptFace)
	}
	mux.Handle("GET /foreman/healthz", observability.NewHealthHandler(health, startedAt))
	return mux
}

// workspaceRetryDelay is the isolation loop's backoff. Every runtime failure
// is confined to its workspace (§1.4, AC-86): the startup self-check is the
// only fail-fast face (§1.5), because a runtime credential failure in one
// workspace must not stop the others' heartbeats, claims and subscriptions.
const workspaceRetryDelay = 30 * time.Second

// isolateWorkspaceLoop runs one workspace's control loop. Any runtime failure
// — a 401/403 included — is logged and retried without touching the other
// workspaces; only the startup self-check decides that a credential cannot
// serve this deployment.
func isolateWorkspaceLoop(ctx context.Context, component string, log *slog.Logger, retryDelay time.Duration, f func(context.Context) error) error {
	for {
		err := f(ctx)
		if err == nil || ctx.Err() != nil {
			return err
		}
		log.Error("workspace loop stopped; retrying in isolation",
			"component", component, "err", err.Error())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(retryDelay):
		}
	}
}

// stateEndpoint renders the shared-state URL without its userinfo, so a
// credential embedded in the URL never reaches the log (§9.1).
func stateEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// statePlaceholderCredential is the shipped manifest's credential
// placeholder. It is a usable string, so an unreplaced deployment would
// authenticate with a value published in the repository; it counts as
// unauthenticated and raises state.unauthenticated instead.
const statePlaceholderCredential = "REPLACE_ME"

// stateAuthenticated reports whether the store's credential comes from a real
// value. The dedicated password wins over the URL's own data-node credential
// exactly as state.New applies them; an empty value or the shipped
// placeholder reads as unauthenticated (§10 安全: the store holds token
// digests, mapping rows and delivery bodies).
func stateAuthenticated(cfg state.Config) bool {
	if cfg.Password != "" {
		return cfg.Password != statePlaceholderCredential
	}
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return false
	}
	if u.Query().Get("master_name") != "" {
		// A sentinel URL's userinfo authenticates to the sentinels, not to
		// the data node: the data node's credential is the password query
		// parameter, which is what state.New applies here.
		pw := u.Query().Get("password")
		return pw != "" && pw != statePlaceholderCredential
	}
	if u.User == nil {
		return false
	}
	pw, hasPassword := u.User.Password()
	if !hasPassword || pw == "" {
		// A username-only ACL entry is still an identity the store checks.
		return u.User.Username() != ""
	}
	return pw != statePlaceholderCredential
}

// lateReconciler breaks the scheduler<->recovery construction cycle:
// scheduler.New needs the Reconciler seam, recovery.New needs the scheduler
// as its Settler. Both then run against the same live objects.
type lateReconciler struct {
	r scheduler.Reconciler
}

func (l *lateReconciler) Reconcile(ctx context.Context) error {
	if l.r == nil {
		return nil
	}
	return l.r.Reconcile(ctx)
}

// workspaceClaimScheduler binds the shared scheduler to one workspace's claim
// budget and claim entry (§10 两级预算; §1.1 控制面逐套).
type workspaceClaimScheduler struct {
	sched       *scheduler.Scheduler
	sourceID    string
	workspaceID string
	// resolveSource is the rules resolver's own lookup: the registered source
	// the workspace's Multica server is stored under. A source-less identity
	// freezes that source on every new attempt, so the Job token, the attempt
	// row and the CLI release domain name one source (V2-C09/C11/C20).
	resolveSource func(context.Context, string) (catalog.ServerID, bool)
	// bindings keeps the resolved source reachable for the runtime face, whose
	// client key stays the configured empty source.
	bindings *proxy.SourceBindings
}

// claimSource answers the source one claim freezes. A configured source is the
// identity itself; a source-less identity takes the registered source of its
// server URL, first from an earlier resolution and otherwise from the same
// resolver the rules surface uses. No registered source (or an ambiguous one)
// leaves the historical empty scope, which is the legacy form unchanged.
func (w workspaceClaimScheduler) claimSource(ctx context.Context) string {
	if w.sourceID != "" {
		return w.sourceID
	}
	if bound := w.bindings.Source(w.workspaceID); bound != "" {
		return bound
	}
	if w.resolveSource == nil {
		return ""
	}
	sourceID, ok := w.resolveSource(ctx, w.workspaceID)
	if !ok || sourceID == "" {
		return ""
	}
	w.bindings.Bind(w.workspaceID, string(sourceID))
	return string(sourceID)
}

func (w workspaceClaimScheduler) ClaimBudget() int { return w.sched.ClaimBudgetFor(w.workspaceID) }

// BeginClaimRound shares the scheduler's pause fence, so a cutover's pause
// waits for this workspace's claim round to finish.
func (w workspaceClaimScheduler) BeginClaimRound() func() { return w.sched.BeginClaimRound() }

func (w workspaceClaimScheduler) ReserveSlots(ctx context.Context, want int) ([]scheduler.SlotReservation, error) {
	return w.sched.ReserveClaimSlots(ctx, w.workspaceID, want)
}

func (w workspaceClaimScheduler) ReleaseSlots(ctx context.Context, reserved []scheduler.SlotReservation) {
	w.sched.ReleaseClaimSlots(ctx, reserved)
}

func (w workspaceClaimScheduler) OnClaimReserved(ctx context.Context, task json.RawMessage, reserved scheduler.SlotReservation, scope scheduler.ClaimScope) error {
	return w.sched.OnClaimReservedInSource(ctx, w.claimSource(ctx), w.workspaceID, task, reserved, scope)
}

// workspaceServer routes a task-addressed server call to the client of the
// entry's workspace: a settled or rebuilt entry always carries its workspace,
// so the credential is never borrowed across workspaces (§1.4 失败粒度含
// workspace).
type workspaceServer struct {
	reg     *registry.Registry
	clients *proxy.ClientSet
}

func (w *workspaceServer) clientFor(taskID string) (*proxy.Client, error) {
	if entry, ok := w.reg.Get(taskID); ok {
		if client, found := w.clients.ForSource(entry.SourceID, entry.WorkspaceID); found {
			return client, nil
		}
		return nil, fmt.Errorf("no client for source %q workspace %q", entry.SourceID, entry.WorkspaceID)
	}
	// A settled record keeps the workspace too; fall back to the only client
	// when the deployment serves one workspace.
	if settled, ok := w.reg.Settled(taskID); ok {
		if client, found := w.clients.ForSource(settled.SourceID, settled.WorkspaceID); found {
			return client, nil
		}
	}
	if all := w.clients.All(); len(all) == 1 {
		return all[0], nil
	}
	return nil, fmt.Errorf("task %s has no workspace to route the server call", taskID)
}

func (w *workspaceServer) TaskStatus(ctx context.Context, taskID string) (string, error) {
	client, err := w.clientFor(taskID)
	if err != nil {
		return "", err
	}
	return client.TaskStatus(ctx, taskID)
}

// TaskStatusInSource reads C13 through the exact source/workspace credential.
func (w *workspaceServer) TaskStatusInSource(ctx context.Context, sourceID, workspaceID, taskID string) (string, error) {
	client, found := w.clients.ForSource(sourceID, workspaceID)
	if !found {
		return "", fmt.Errorf("no client for source %q workspace %q", sourceID, workspaceID)
	}
	return client.TaskStatus(ctx, taskID)
}

func (w *workspaceServer) Forward(ctx context.Context, ep scheduler.Endpoint, taskID string, body []byte) (int, []byte, error) {
	client, err := w.clientFor(taskID)
	if err != nil {
		return 0, nil, err
	}
	return client.Forward(ctx, ep, taskID, body)
}

// ForwardInWorkspace routes a replay whose entry is gone by the workspace
// persisted with its queued report (§10). It never falls back to another
// workspace's credential: borrowing one would misattribute the terminal
// report across the boundary ADR-047 draws.
func (w *workspaceServer) ForwardInWorkspace(ctx context.Context, ep scheduler.Endpoint, taskID, workspaceID string, body []byte) (int, []byte, error) {
	client, found := w.clients.For(workspaceID)
	if !found {
		return 0, nil, fmt.Errorf("no client for workspace %q", workspaceID)
	}
	return client.Forward(ctx, ep, taskID, body)
}

// ForwardInSourceWorkspace routes a replay to the client of the report's
// source and workspace. It never falls back to a workspace-only match: the
// same workspace id can exist on two servers.
func (w *workspaceServer) ForwardInSourceWorkspace(ctx context.Context, ep scheduler.Endpoint, taskID, sourceID, workspaceID string, body []byte) (int, []byte, error) {
	client, found := w.clients.ForSource(sourceID, workspaceID)
	if !found {
		return 0, nil, fmt.Errorf("no client for source %q workspace %q", sourceID, workspaceID)
	}
	return client.Forward(ctx, ep, taskID, body)
}

// registerSourceView builds S31's read-only projection per workspace: the
// discovery behind the current declaration, the declaration entry by entry
// keyed by (provider, profile_id), every real runtime's catalog slot state,
// and the current S-3 replay source with its state (§9.3). It never triggers a
// discovery or a refresh.
func registerSourceView(clients *proxy.ClientSet, slots map[string]*proxy.CatalogSlots) func() map[string]any {
	return func() map[string]any {
		views := make(map[string]any, len(clients.All()))
		for _, client := range clients.All() {
			views[sourceViewKey(clients, client)] = registerSourceViewOne(client, slots[client.ScopeKey()])
		}
		return views
	}
}

// clientsOfSource lists the clients one registered source owns.
func clientsOfSource(clients []*proxy.Client, sourceID string) []*proxy.Client {
	out := make([]*proxy.Client, 0, len(clients))
	for _, client := range clients {
		if client.SourceID() == sourceID {
			out = append(out, client)
		}
	}
	return out
}

// attachRecoveredSource installs one recovered source's probe result: each of
// that source's clients with a discovered workspace is declared, then its
// control planes start. No other source's client is touched — the healthy
// sources are already serving, and re-declaring them would repeat C1.
func attachRecoveredSource(
	clients []*proxy.Client,
	sourceID string,
	found map[string]registry.Discovery,
	held bootstrap.SourceLeaderGate,
	startPlanes func([]*proxy.Client),
) bool {
	// The attach starts control loops and declares the source: re-verify the
	// tenure here, at the side effect, not only at the retry loop's boundary.
	if err := tenure.Check(held); err != nil {
		return false
	}
	var ready []*proxy.Client
	for _, c := range clientsOfSource(clients, sourceID) {
		discovery, ok := found[c.ScopeKey()]
		if !ok {
			continue
		}
		if len(c.RuntimeIDs()) == 0 {
			c.Declare(discovery)
		}
		ready = append(ready, c)
	}
	if len(ready) > 0 {
		startPlanes(ready)
	}
	return true
}

// taskRuntimeResolver wires the frozen-runtime lookup into a client: the
// production assembly and the regression test both build the option here, so
// the partition is not re-created differently at each call site.
func taskRuntimeResolver(reg *registry.Registry, sourceID, workspaceID string, bindings *proxy.SourceBindings) proxy.Option {
	return proxy.WithTaskRuntimeInScope(scopedTaskRuntime(reg, sourceID, workspaceID, bindings))
}

// scopedTaskRuntime resolves a task's frozen dispatch record under one
// client's own source/workspace. known=false means the scope holds no attempt
// for the task: the callback must not borrow another source's entry or guess
// the first declared runtime, because the same task id can be a different
// attempt on another server (02-contracts V2-C02/C03). A source-less client
// reads the one source its claim path resolved and bound: never a bare
// task-id lookup, which could answer with another server's attempt.
func scopedTaskRuntime(reg *registry.Registry, sourceID, workspaceID string, bindings *proxy.SourceBindings) func(taskID string) (string, bool) {
	return func(taskID string) (string, bool) {
		e, ok := reg.TaskInScope(sourceID, workspaceID, taskID)
		if !ok && sourceID == "" {
			if bound := bindings.Source(workspaceID); bound != "" {
				e, ok = reg.TaskInScope(bound, workspaceID, taskID)
			}
		}
		if !ok {
			return "", false
		}
		return e.RealRuntimeID, true
	}
}

// servedSourceID is the registered source a client's reads and writes are
// partitioned under. A configured source is the identity itself; a source-less
// (legacy) identity takes the source its claim path bound, and an unbound one
// keeps the historical empty source.
func servedSourceID(clients *proxy.ClientSet, client *proxy.Client) string {
	if sourceID := client.SourceID(); sourceID != "" {
		return sourceID
	}
	return clients.BoundSource(client.WorkspaceID())
}

// servedOpsScopes is the ops surface's served source/workspace set. Two
// registered servers can expose the same workspace id, so the pair — not the
// workspace alone — is the partition the read routes resolve. A source-less
// identity writes its attempts under the registered source its claim path
// bound, so the read face resolves the same binding: its configured source is
// empty, and a workspace-only key would miss every attempt of the deployment.
func servedOpsScopes(clients *proxy.ClientSet) []observability.Scope {
	all := clients.All()
	out := make([]observability.Scope, 0, len(all))
	for _, client := range all {
		out = append(out, observability.Scope{
			ServerID:    servedSourceID(clients, client),
			WorkspaceID: client.WorkspaceID(),
		})
	}
	return out
}

// sourceViewKey names one registration view in the served pair's own form, so
// the grant crop and the served set keep the same key shape. A source-less
// identity's view is keyed by the registered source its claim path bound; the
// unbound legacy form keeps its workspace-id key.
func sourceViewKey(clients *proxy.ClientSet, client *proxy.Client) string {
	if sourceID := servedSourceID(clients, client); sourceID != "" {
		return sourceID + "/" + client.WorkspaceID()
	}
	return client.WorkspaceID()
}

// runStartupProbes runs one startup probe per source and keys the result by
// source+workspace. A source-less client keeps the historical workspace key.
func runStartupProbes(ctx context.Context, prober bootstrap.StartupProber, clients []*proxy.Client, log *slog.Logger) (map[string]registry.Discovery, error) {
	out, _, err := runStartupProbesDetailed(ctx, prober, clients, log)
	return out, err
}

// runStartupProbesDetailed is runStartupProbes with the explicit failure set
// the per-source recovery loop re-probes.
func runStartupProbesDetailed(ctx context.Context, prober bootstrap.StartupProber, clients []*proxy.Client, log *slog.Logger) (map[string]registry.Discovery, []string, error) {
	discoveries := make(map[string]registry.Discovery, len(clients))
	seen := make(map[string]bool, len(clients))
	var failures []error
	var failedSources []string
	for _, client := range clients {
		sourceID := client.SourceID()
		if seen[sourceID] {
			continue
		}
		seen[sourceID] = true
		found, err := prober.RunStartupProbeInSource(ctx, sourceID)
		if err != nil {
			// The failure domain is the source: a restart without the
			// coordination face still starts every source it could probe.
			log.Error("runtime.startup_probe_failed", "source_id", sourceID, "err", err.Error())
			failures = append(failures, err)
			failedSources = append(failedSources, sourceID)
			continue
		}
		for workspaceID, discovery := range found {
			discoveries[scope.Key(sourceID, workspaceID)] = discovery
		}
	}
	if len(discoveries) == 0 && len(failures) > 0 {
		return nil, nil, errors.Join(failures...)
	}
	return discoveries, failedSources, nil
}

func registerSourceViewOne(client *proxy.Client, slots *proxy.CatalogSlots) any {
	{
		discovery := client.Declaration()
		refs := client.RuntimeRefs()
		declaration := make([]map[string]string, 0, len(refs))
		for _, ref := range refs {
			declaration = append(declaration, map[string]string{
				"name":            ref.Name,
				"provider":        ref.Provider,
				"profile_id":      ref.ProfileID,
				"real_runtime_id": ref.ID,
			})
		}
		runtimes := discovery.Runtimes
		if runtimes == nil {
			runtimes = []registry.DiscoveredRuntime{}
		}
		failed := discovery.FailedProfiles
		if failed == nil {
			failed = []json.RawMessage{}
		}
		return map[string]any{
			"runtimes":           runtimes,
			"cli_version":        discovery.CLIVersion,
			"failed_profiles":    failed,
			"declaration":        declaration,
			"declaration_source": client.DeclarationSource(),
			"runtime_profiles":   client.RuntimeProfileView(),
			"slots":              slots.Snapshot(refs, time.Now()),
		}
	}
}

// kubeConfig prefers the in-cluster service account (the Deployment path)
// and falls back to the ambient kubeconfig for local runs.
func kubeConfig() (*rest.Config, error) {
	if cfg, err := rest.InClusterConfig(); err == nil {
		return cfg, nil
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
}
