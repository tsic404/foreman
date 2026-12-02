// Package dispatch is Foreman's only local protocol logic: it owns the tasks
// claimed from the multica server and hands each to one registered daemon.
//
// Everything else a daemon asks the server is forwarded verbatim by the
// gateway, so the dispatcher never forwards a report or invents a verdict. Its
// job is narrower: keep a workspace queue of claimed tasks, pick the daemon for
// each with issue/agent or chat-session/agent affinity, and release a daemon's
// slot when its task settles or the daemon disappears.
package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsic404/foreman/internal/registry"
)

// Errors of the claim face.
var (
	// ErrUnnameableClaim reports a claim payload with no readable id.
	ErrUnnameableClaim = errors.New("claim payload has no task id")
	// ErrDuplicateClaim reports a server re-dispatch of a task Foreman still
	// holds live.
	ErrDuplicateClaim = errors.New("task already live")
	// ErrTaskNotFound reports that the server no longer knows a held task.
	ErrTaskNotFound = errors.New("task not found on server")
)

// Server is the dispatcher's only upstream call: the lease renewal for a task
// Foreman holds before a daemon starts it.
type Server interface {
	PrepareLease(ctx context.Context, workspaceID, runtimeID, taskID string) (bool, error)
	// FailTask settles a task upstream whose daemon disappeared with the work
	// in flight. Foreman owns that verdict: the run died with its daemon and
	// the server would otherwise keep it dispatched forever, blocking the
	// chat session or issue it belongs to.
	FailTask(ctx context.Context, workspaceID, taskID, reason string) error
	// ConfirmCleanup clears the server's process-cleanup debt for a task whose
	// daemon vanished before it could confirm the cleanup itself.
	ConfirmCleanup(ctx context.Context, workspaceID, taskID string) error
}

// Metrics is the dispatcher's observability seam.
type Metrics interface {
	TaskClaimed()
	TaskTerminal(result string)
	InflightJobs(n int)
	DuplicateDispatch()
	ClaimError(reason string)
	DeliveryClaim(result string)
	DeliveryLatency(seconds float64)
}

// Delivery is the outcome of one local claim answer.
type Delivery struct {
	Tasks     []json.RawMessage
	Delivered bool
}

// Dispatcher owns the workspace task queues and the affinity table (issue or
// chat session, plus agent).
type Dispatcher struct {
	cfg     Config
	reg     *registry.Registry
	server  Server
	metrics Metrics
	log     *slog.Logger
	now     func() time.Time

	// mu serializes delivery and offline release. The affinity decision is a
	// read-then-write across two registry calls: without this lock two daemons
	// polling at once could both see "no pin" and bind different tasks of the
	// same (issue, agent) pair to themselves.
	mu sync.Mutex

	// wakeup nudges the websocket daemons serving a task's runtime once the
	// claim has landed in the local queue. Nil when no daemon is on the socket.
	wakeup func(runtimeID, taskID string)
}

// Option customizes a Dispatcher.
type Option func(*Dispatcher)

// WithLogger overrides the logger.
func WithLogger(l *slog.Logger) Option {
	return func(d *Dispatcher) { d.log = l.With("component", "dispatcher") }
}

// WithClock overrides the clock (tests).
func WithClock(now func() time.Time) Option {
	return func(d *Dispatcher) { d.now = now }
}

// SetWakeup installs the task nudge. It is a setter rather than an Option
// because the notifier lives on the websocket face, which is built after the
// dispatcher it delivers through.
func (d *Dispatcher) SetWakeup(fn func(runtimeID, taskID string)) {
	d.wakeup = fn
}

// New builds a dispatcher.
func New(cfg Config, reg *registry.Registry, server Server, metrics Metrics, opts ...Option) *Dispatcher {
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultReconcileInterval
	}
	d := &Dispatcher{
		cfg:     cfg,
		reg:     reg,
		server:  server,
		metrics: orNoopMetrics(metrics),
		log:     slog.Default().With("component", "dispatcher"),
		now:     reg.Now,
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// claimHead is the tolerant read of a claim payload.
type claimHead struct {
	ID              string `json:"id"`
	WorkspaceID     string `json:"workspace_id"`
	IssueID         string `json:"issue_id"`
	IssueIdentifier string `json:"issue_identifier"`
	ChatSessionID   string `json:"chat_session_id"`
	AgentID         string `json:"agent_id"`
	RuntimeID       string `json:"runtime_id"`
	Agent           struct {
		Name  string `json:"name"`
		Model string `json:"model"`
	} `json:"agent"`
}

// OnClaim queues one task claimed from the server. A task already settled
// inside the retention window, or still live, is a server re-dispatch and is
// dropped.
func (d *Dispatcher) OnClaim(_ context.Context, workspaceID string, task json.RawMessage) error {
	var head claimHead
	if err := json.Unmarshal(task, &head); err != nil || head.ID == "" {
		id := claimID(task)
		if id == "" {
			d.metrics.ClaimError("unnameable")
			return fmt.Errorf("%w: %v", ErrUnnameableClaim, err)
		}
		head.ID = id
	}
	if workspaceID != "" {
		if head.WorkspaceID == "" {
			head.WorkspaceID = workspaceID
		} else if head.WorkspaceID != workspaceID {
			// The server may expose one workspace under two ids: daemon
			// discovery can name an alias while the claim payload names the
			// canonical id. The payload is the server's own record; queue it
			// there instead of dropping a real task.
			d.log.Warn("task.workspace_alias", "task_id", head.ID,
				"claim_workspace", workspaceID, "task_workspace", head.WorkspaceID)
		}
	}
	if d.reg.IsDone(head.WorkspaceID, head.ID) {
		d.metrics.DuplicateDispatch()
		d.log.Warn("duplicate_dispatch", "task_id", head.ID, "action", "drop_settled")
		return nil
	}
	if _, live := d.reg.Get(head.ID); live {
		d.metrics.DuplicateDispatch()
		d.log.Debug("duplicate_claim", "task_id", head.ID)
		return nil
	}
	err := d.reg.PutClaim(registry.TaskEntry{
		TaskID:          head.ID,
		WorkspaceID:     head.WorkspaceID,
		IssueID:         head.IssueID,
		ChatSessionID:   head.ChatSessionID,
		IssueIdentifier: head.IssueIdentifier,
		AgentID:         head.AgentID,
		RuntimeID:       head.RuntimeID,
		Model:           head.Agent.Model,
		ClaimedAt:       d.now(),
		Payload:         append(json.RawMessage(nil), task...),
	})
	if err != nil {
		if errors.Is(err, registry.ErrDuplicateTask) {
			d.metrics.DuplicateDispatch()
			return nil
		}
		d.metrics.ClaimError("registry")
		return err
	}
	d.metrics.TaskClaimed()
	if d.wakeup != nil && head.RuntimeID != "" {
		d.wakeup(head.RuntimeID, head.ID)
	}
	d.metrics.InflightJobs(d.reg.Inflight())
	d.log.Info("task.claimed",
		"task_id", head.ID, "workspace_id", head.WorkspaceID,
		"runtime_id", head.RuntimeID, "issue_identifier", head.IssueIdentifier,
		"agent_id", head.AgentID, "model", head.Agent.Model)
	return nil
}

// Capabilities is the workspace's aggregated X-Client-Capabilities value for
// the claim. An empty answer lets the call site use its fixed fallback.
func (d *Dispatcher) Capabilities(workspaceID string) string {
	return strings.Join(d.reg.CapabilitiesInWorkspace(workspaceID), ",")
}

// ClaimPlan answers how many tasks Foreman may claim now and which runtimes to
// name: the idle daemons' runtimes, minus the tasks already waiting in the
// queue. A workspace with no idle daemon claims nothing.
func (d *Dispatcher) ClaimPlan(workspaceID string) (maxTasks int, runtimeIDs []string) {
	available := d.reg.DaemonsWithFreeSlots(workspaceID)
	if len(available) == 0 {
		return 0, nil
	}
	// free is the workspace's remaining capacity: the sum of the daemons'
	// unused slots. A daemon that reports twenty slots is claimed for twenty,
	// so a long run on one host does not stop Foreman from filling the others.
	free := 0
	serving := make(map[string]struct{}, len(available))
	for _, daemon := range available {
		free += d.reg.FreeSlots(daemon.ID)
		for _, id := range daemon.Runtimes {
			serving[id] = struct{}{}
		}
	}
	if free <= 0 || len(serving) == 0 {
		return 0, nil
	}
	// A queued task occupies a slot unless it is pinned to a daemon that is
	// alive and able to run it: that one is waiting for its own slot and must
	// not suppress claims for unrelated work.
	ready := 0
	// Count every queued task the serving runtimes can take, not only the ones
	// filed under this workspace id: the server may expose one workspace under
	// two ids, and a queue filed under the alias must still consume capacity.
	for _, task := range d.reg.List() {
		if task.State != registry.StatePending || task.DaemonID != "" {
			continue
		}
		if task.RuntimeID != "" {
			if _, served := serving[task.RuntimeID]; !served {
				continue
			}
		}
		key := registry.AffinityKeyFor(task.WorkspaceID, task.IssueID, task.ChatSessionID, task.AgentID)
		if pinned := d.reg.Affinity(key); pinned != "" && d.pinnedHolds(pinned, task, task.WorkspaceID) {
			// The task belongs to that daemon. A free slot there means it will
			// be handed over locally; a full daemon means it waits for its own
			// next slot instead of consuming capacity meant for other work.
			if d.reg.FreeSlots(pinned) > 0 {
				ready++
			}
			continue
		}
		ready++
	}
	maxTasks = free - ready
	if maxTasks <= 0 {
		return 0, nil
	}
	runtimeIDs = make([]string, 0, len(serving))
	for id := range serving {
		runtimeIDs = append(runtimeIDs, id)
	}
	slices.Sort(runtimeIDs)
	return maxTasks, runtimeIDs
}

// Deliver answers a daemon's claim with up to the slots it asked for. A
// daemon runs maxTasks tasks at once, so a claim that still reports free slots
// gets that many tasks back; the answer shape carries a list for this reason.
func (d *Dispatcher) Deliver(_ context.Context, workspaceID, daemonID string, runtimeIDs []string, maxTasks int) (Delivery, error) {
	if maxTasks < 1 {
		return Delivery{}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.now()
	daemon, ok := d.reg.Daemon(daemonID)
	if !ok {
		daemon, _ = d.reg.TouchDaemon(daemonID, workspaceID, now)
	}
	if !daemon.Online {
		return Delivery{}, nil
	}
	d.reg.ObserveDaemonCapacity(daemonID, maxTasks)
	free := d.reg.FreeSlots(daemonID)
	if free < 1 {
		return Delivery{}, nil
	}
	if maxTasks > free {
		maxTasks = free
	}
	if limit := d.fairShare(workspaceID, maxTasks); limit < maxTasks {
		maxTasks = limit
	}
	// A claim names the daemon's runtime ids; they are also how the registry
	// rebuilds a daemon's runtime set after a restart, before its next
	// registration arrives.
	for _, id := range runtimeIDs {
		d.reg.AddDaemonRuntime(daemonID, id, now)
	}
	candidates := runtimeIDs
	if len(candidates) == 0 {
		candidates = daemon.Runtimes
	}
	var delivery Delivery
	for _, task := range d.reg.PendingInWorkspace(workspaceID) {
		if len(delivery.Tasks) >= maxTasks {
			break
		}
		if task.RuntimeID != "" && !slices.Contains(candidates, task.RuntimeID) {
			continue
		}
		key := registry.AffinityKeyFor(task.WorkspaceID, task.IssueID, task.ChatSessionID, task.AgentID)
		if pinned := d.reg.Affinity(key); pinned != "" && pinned != daemonID &&
			d.pinnedHolds(pinned, task, workspaceID) {
			// Strict affinity: the pair's daemon is alive and able to run this
			// task, so it waits for its own slot instead of moving and losing
			// the daemon-local session state. A pinned daemon missing the
			// agent's model is not able to run it when another daemon
			// advertised that model.
			continue
		}
		if !d.modelAllows(daemonID, task) && d.modelSupportedElsewhere(workspaceID, task) {
			// The observed model lists say this daemon cannot run the agent's
			// model while another one can. Skip rather than fail the task on a
			// known-incompatible host; an unknown list never excludes.
			continue
		}
		if len(task.Payload) == 0 {
			d.log.Warn("task.payload_missing", "task_id", task.TaskID)
			continue
		}
		assigned, ok := d.reg.Assign(task.TaskID, daemonID, now)
		if !ok {
			continue
		}
		if key != "" {
			d.reg.SetAffinity(key, daemonID, now)
		}
		d.metrics.DeliveryClaim("delivered")
		d.metrics.DeliveryLatency(now.Sub(assigned.ClaimedAt).Seconds())
		d.log.Info("task.delivered",
			"task_id", assigned.TaskID, "daemon_id", daemonID,
			"runtime_id", assigned.RuntimeID, "model", assigned.Model,
			"issue_identifier", assigned.IssueIdentifier, "agent_id", assigned.AgentID,
			"slots_used", len(delivery.Tasks)+1, "slots_asked", maxTasks)
		delivery.Tasks = append(delivery.Tasks, append(json.RawMessage(nil), assigned.Payload...))
	}
	if len(delivery.Tasks) == 0 {
		d.metrics.DeliveryClaim("empty")
		return Delivery{}, nil
	}
	delivery.Delivered = true
	return delivery, nil
}

// fairShare caps one claim so a single fast-polling daemon cannot drain the
// whole queue: with several daemons able to take work, each gets an even slice
// of what is waiting. A lone daemon still fills all of its slots.
func (d *Dispatcher) fairShare(workspaceID string, limit int) int {
	daemons := d.reg.DaemonsWithFreeSlots(workspaceID)
	if len(daemons) < 2 {
		return limit
	}
	pending := len(d.reg.PendingInWorkspace(workspaceID))
	if pending == 0 {
		return limit
	}
	share := (pending + len(daemons) - 1) / len(daemons)
	if share < 1 {
		share = 1
	}
	if share < limit {
		return share
	}
	return limit
}

// OnWaitLocalDir records that the daemon parked the task on a local-directory
// lock. The task is alive; the assign timeout must not release it.
func (d *Dispatcher) OnWaitLocalDir(taskID string) {
	if d.reg.MarkWaitingLocalDir(taskID) {
		d.log.Info("task.waiting_local_dir", "task_id", taskID)
	}
}

// OnStart records an observed start report, moving the task out of the
// assign-timeout window.
func (d *Dispatcher) OnStart(taskID, daemonID string) {
	entry, ok := d.reg.MarkStarted(taskID, daemonID, d.now())
	if !ok {
		return
	}
	d.log.Info("task.started", "task_id", taskID, "daemon_id", entry.DaemonID)
}

// OnTerminal records an observed terminal report and releases the daemon slot.
func (d *Dispatcher) OnTerminal(taskID, verb string) {
	verdict := terminalResult(verb)
	if verdict == "" {
		return
	}
	e, first, err := d.reg.MarkTerminal(taskID, verdict, d.now())
	if err != nil {
		// A report after a restart has no local row; the upstream settled it,
		// which is all the daemon asked for.
		d.log.Debug("task.settled_unbound", "task_id", taskID, "result", string(verdict))
		return
	}
	if !first {
		return
	}
	d.metrics.TaskTerminal(string(verdict))
	d.metrics.InflightJobs(d.reg.Inflight())
	d.log.Info("task.settled", "task_id", e.TaskID, "result", string(verdict),
		"workspace_id", e.WorkspaceID, "daemon_id", e.DaemonID)
}

// OnTerminalRejected releases the daemon slot for a terminal report the
// upstream did not accept. The id is not added to the settled index: the
// daemon's retry, or a server re-dispatch, must be able to run it.
func (d *Dispatcher) OnTerminalRejected(taskID string) {
	d.releaseAttempt(taskID, "terminal_report_rejected")
}

// OnStartRejected releases the slot for a start the server refused (409 stale
// claim, or 404 task no longer exists). The daemon abandons the run, so the
// slot must not wait out the assign timeout; the id is not settled.
func (d *Dispatcher) OnStartRejected(taskID string) {
	d.releaseAttempt(taskID, "start_rejected")
}

func (d *Dispatcher) releaseAttempt(taskID, reason string) {
	if !d.reg.Release(taskID) {
		return
	}
	d.metrics.InflightJobs(d.reg.Inflight())
	d.log.Warn("task.attempt_released", "task_id", taskID, "reason", reason)
}

// DaemonOffline releases a vanished daemon's slot and work. A task that had
// started died with the daemon, so its upstream row is failed as well: the
// server otherwise keeps it dispatched and a chat session or issue waits
// behind work that will never report.
func (d *Dispatcher) DaemonOffline(ctx context.Context, daemonID string) {
	d.mu.Lock()
	requeued, dropped := d.reg.OfflineTasks(daemonID)
	if len(requeued) > 0 || len(dropped) > 0 {
		d.log.Warn("daemon.work_released", "daemon_id", daemonID,
			"requeued", requeued, "dropped", dropped)
	}
	if len(dropped) > 0 {
		d.metrics.InflightJobs(d.reg.Inflight())
	}
	d.mu.Unlock()
	d.failDropped(ctx, dropped)
}

// RuntimeGone releases the work bound to one runtime a daemon deregistered
// while keeping the rest of the daemon. It reports how many tasks it settled,
// which is what a daemon restarting asks about its own orphans.
func (d *Dispatcher) RuntimeGone(ctx context.Context, daemonID, runtimeID string) int {
	d.mu.Lock()
	requeued, dropped := d.reg.OfflineTasksForRuntime(daemonID, runtimeID)
	if len(requeued) == 0 && len(dropped) == 0 {
		d.mu.Unlock()
		return 0
	}
	d.log.Warn("runtime.work_released", "daemon_id", daemonID, "runtime_id", runtimeID,
		"requeued", requeued, "dropped", dropped)
	if len(dropped) > 0 {
		d.metrics.InflightJobs(d.reg.Inflight())
	}
	d.mu.Unlock()
	d.failDropped(ctx, dropped)
	return len(requeued) + len(dropped)
}

// failDropped settles upstream the tasks whose daemon vanished mid-run. It
// runs outside the dispatcher lock because it is a network call. A failed
// report is logged, not retried: the next reconcile round does not hold these
// rows any more.
func (d *Dispatcher) failDropped(ctx context.Context, dropped []string) {
	for _, taskID := range dropped {
		entry, ok := d.reg.SettledInWorkspace("", taskID)
		if !ok || entry.WorkspaceID == "" {
			continue
		}
		reportCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := d.server.FailTask(reportCtx, entry.WorkspaceID, taskID, "daemon went silent")
		if err == nil {
			// The daemon that would confirm the cleanup is gone; without this
			// the debt blocks the agent's next start claim with a 409.
			err = d.server.ConfirmCleanup(reportCtx, entry.WorkspaceID, taskID)
			if err != nil {
				d.log.Warn("task.cleanup_confirm_failed", "task_id", taskID,
					"workspace_id", entry.WorkspaceID, "err", err)
				err = nil
			}
		}
		cancel()
		if err != nil {
			d.log.Warn("task.fail_report_failed", "task_id", taskID,
				"workspace_id", entry.WorkspaceID, "err", err)
			continue
		}
		// The task reached a terminal state even though no daemon reported it;
		// without this the "success rate source" counter never sees a task
		// killed by a daemon that went silent.
		d.metrics.TaskTerminal(string(registry.ResultFailed))
		d.metrics.InflightJobs(d.reg.Inflight())
		d.log.Info("task.failed_upstream", "task_id", taskID,
			"workspace_id", entry.WorkspaceID, "reason", "daemon went silent")
	}
}

// Reconcile converges the local queue: expire silent daemons, release tasks
// that were never started, and renew the server lease of every task Foreman
// still holds before delivery.
func (d *Dispatcher) Reconcile(ctx context.Context) error {
	now := d.now()
	for _, daemon := range d.reg.ExpireStale(now, d.cfg.HeartbeatTimeout) {
		d.log.Warn("daemon.heartbeat_lapsed", "daemon_id", daemon.ID,
			"timeout", d.cfg.HeartbeatTimeout.String())
		d.DaemonOffline(ctx, daemon.ID)
	}
	for _, e := range d.reg.List() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if e.State == registry.StateAssigned && e.StartedAt.IsZero() && !e.WaitingLocalDir &&
			d.cfg.AssignTimeout > 0 && now.Sub(e.AssignedAt) > d.cfg.AssignTimeout {
			if d.reg.ReleaseUnstarted(e.TaskID, e.AssignedAt) {
				d.log.Warn("task.assign_timeout", "task_id", e.TaskID,
					"daemon_id", e.DaemonID, "timeout", d.cfg.AssignTimeout.String())
			}
			continue
		}
		if e.State == registry.StatePending && e.RuntimeID != "" &&
			d.cfg.OrphanRuntimeTTL > 0 && now.Sub(e.ClaimedAt) > d.cfg.OrphanRuntimeTTL &&
			len(d.reg.OnlineBackersOfRuntime(e.RuntimeID)) == 0 {
			// A claimed task whose runtime no daemon serves can never be
			// delivered. It holds no slot, but the row (and its payload) would
			// sit here forever; drop it so the server's lease can re-dispatch
			// it, and leave the id claimable in case the runtime returns.
			if d.reg.Release(e.TaskID) {
				d.log.Warn("task.orphaned_runtime", "task_id", e.TaskID,
					"workspace_id", e.WorkspaceID, "runtime_id", e.RuntimeID,
					"held_for", now.Sub(e.ClaimedAt).String())
				d.metrics.InflightJobs(d.reg.Inflight())
			}
			continue
		}
		if e.StartedAt.IsZero() && e.RuntimeID != "" &&
			(e.State == registry.StatePending || e.State == registry.StateAssigned) {
			ready, err := d.server.PrepareLease(ctx, e.WorkspaceID, e.RuntimeID, e.TaskID)
			switch {
			case err == nil && ready:
				d.reg.SetLeaseKeepUntil(e.TaskID, now.Add(PrepareLeaseTTL))
			case err == nil && !ready:
				// The server no longer considers it renewable; it either
				// started or lapsed. The daemon's own reports are the
				// authority, so only the log changes here — unless the row
				// has sat like this past the lapse bound. A run cancelled
				// before delivery never reports, so nothing else would ever
				// release it.
				if d.cfg.LeaseLapseTTL > 0 && now.Sub(e.ClaimedAt) > d.cfg.LeaseLapseTTL {
					if d.reg.Release(e.TaskID) {
						d.log.Warn("task.lease_lapsed", "task_id", e.TaskID,
							"workspace_id", e.WorkspaceID,
							"held_for", now.Sub(e.ClaimedAt).String())
						d.metrics.InflightJobs(d.reg.Inflight())
					}
					continue
				}
				d.log.Debug("lease.not_renewable", "task_id", e.TaskID)
			case errors.Is(err, ErrTaskNotFound):
				// The task vanished upstream while Foreman held it. Dropping
				// the row frees the queue slot; the id stays settled so a
				// redelivery cannot run it again.
				if ferr := d.reg.Forget(e.TaskID); ferr == nil {
					d.log.Info("task.vanished", "task_id", e.TaskID)
					d.metrics.InflightJobs(d.reg.Inflight())
				}
			default:
				d.log.Warn("lease.renew_failed", "task_id", e.TaskID,
					"runtime_id", e.RuntimeID, "err", err)
			}
		}
	}
	d.reg.PruneAffinity(now)
	return nil
}

// PrepareLeaseTTL is the server's prepare-lease window (C-3/C-4). It is only
// a projection; the server owns the actual expiry.
const PrepareLeaseTTL = 45 * time.Second

// terminalResult maps the report verb to the settled result vocabulary.
func terminalResult(verb string) registry.Result {
	switch verb {
	case "complete":
		return registry.ResultCompleted
	case "fail":
		return registry.ResultFailed
	case "cancel-ack":
		return registry.ResultCancelled
	}
	return ""
}

// modelAllows reports whether daemonID may run task. An unknown model list
// never excludes a daemon; only an authoritative list that lacks the model
// does.
func (d *Dispatcher) modelAllows(daemonID string, task registry.TaskEntry) bool {
	if task.Model == "" || task.RuntimeID == "" {
		return true
	}
	supported, known := d.reg.DaemonSupportsModel(daemonID, task.RuntimeID, task.Model)
	return !known || supported
}

// modelSupportedElsewhere reports whether some online daemon of the workspace
// that serves the task's runtime advertised the task's model. When false, a
// daemon with a known-but-missing model is still allowed to take the task so a
// truly unavailable model fails at the daemon instead of stalling the queue.
func (d *Dispatcher) modelSupportedElsewhere(workspaceID string, task registry.TaskEntry) bool {
	if task.Model == "" || task.RuntimeID == "" {
		return false
	}
	for _, daemon := range d.reg.DaemonsInWorkspace(workspaceID) {
		if !daemon.Online || !daemon.HoldsRuntime(task.RuntimeID) {
			continue
		}
		if supported, known := d.reg.DaemonSupportsModel(daemon.ID, task.RuntimeID, task.Model); known && supported {
			return true
		}
	}
	return false
}

// pinnedHolds reports whether the affinity pin still qualifies: its daemon is
// online, holds the task's runtime, and can run (or is the only chance to run)
// the task's model. A pin that no longer qualifies must not block delivery.
func (d *Dispatcher) pinnedHolds(pinned string, task registry.TaskEntry, workspaceID string) bool {
	if pinned == "" {
		return false
	}
	holder, ok := d.reg.Daemon(pinned)
	if !ok || !holder.Online {
		return false
	}
	if task.RuntimeID != "" && !holder.HoldsRuntime(task.RuntimeID) {
		return false
	}
	return d.modelAllows(pinned, task) || !d.modelSupportedElsewhere(workspaceID, task)
}

func claimID(task json.RawMessage) string {
	var probe struct {
		ID     string `json:"id"`
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(task, &probe); err != nil {
		return ""
	}
	if probe.ID != "" {
		return probe.ID
	}
	return probe.TaskID
}
