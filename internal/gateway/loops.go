package gateway

import (
	"context"
	"errors"
	"log/slog"
	mathrand "math/rand/v2"
	"strconv"
	"time"

	"github.com/tsic404/foreman/internal/dispatch"
)

// tokenRenewInterval bounds how often the claim loop extends Foreman's own
// upstream credential.
const tokenRenewInterval = 5 * time.Minute

// idleHeartbeatInterval is how often an idle loop states, at INFO, that it is
// still running.
const idleHeartbeatInterval = 10 * time.Minute

// ClaimLoop polls the multica server for tasks and queues them in the
// dispatcher. One loop runs per served workspace, because each workspace has
// its own upstream credential and daemon identity.
type ClaimLoop struct {
	WorkspaceID string
	Identity    Identity
	Upstream    *Upstream
	Claimer     *dispatch.Dispatcher
	// Metrics records every failed claim cycle by status code (or "transport");
	// nil disables the series.
	Metrics ClaimErrorRecorder
	cfg     Config

	log          *slog.Logger
	backoff      *backoff
	lastRenew    time.Time
	lastIdleNote time.Time
	idleRounds   int
}

// ClaimErrorRecorder receives a failed claim cycle's reason: an HTTP status
// code or "transport".
type ClaimErrorRecorder interface {
	ClaimError(reason string)
}

// NewClaimLoop builds one workspace's claim loop.
func NewClaimLoop(cfg Config, workspaceID string, identity Identity, upstream *Upstream, claimer *dispatch.Dispatcher) *ClaimLoop {
	return &ClaimLoop{
		WorkspaceID: workspaceID,
		Identity:    identity,
		Upstream:    upstream,
		Claimer:     claimer,
		cfg:         cfg,
		log:         slog.Default().With("component", "claim-loop", "workspace_id", workspaceID),
		backoff:     newBackoff(),
	}
}

// recordClaimError reports the cycle's status to the metric set. The help text
// promises a status code or "transport"; without this the series stayed zero
// while the loop failed every few seconds.
func (l *ClaimLoop) recordClaimError(err error) {
	if l.Metrics == nil {
		return
	}
	var status *StatusError
	if errors.As(err, &status) {
		l.Metrics.ClaimError(strconv.Itoa(status.Code))
		return
	}
	l.Metrics.ClaimError("transport")
}

// Run polls until ctx ends.
func (l *ClaimLoop) Run(ctx context.Context) error {
	for {
		l.renew(ctx)
		maxTasks, runtimeIDs := l.Claimer.ClaimPlan(l.WorkspaceID)
		if maxTasks > 0 && len(runtimeIDs) > 0 {
			tasks, err := l.Upstream.Claim(ctx, l.Identity, runtimeIDs, maxTasks,
				l.Claimer.Capabilities(l.WorkspaceID))
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				l.recordClaimError(err)
				wait := l.backoff.next()
				l.log.Error("claim failed", "err", err, "retry_in", wait)
				if !sleepOrDone(ctx, wait) {
					return nil
				}
				continue
			}
			l.backoff.reset()
			for _, task := range tasks {
				if err := l.Claimer.OnClaim(ctx, l.WorkspaceID, task); err != nil {
					l.log.Warn("on-claim failed", "err", err)
				}
			}
		}
		l.noteIdle(maxTasks)
		if !sleepOrDone(ctx, l.interval(maxTasks)) {
			return nil
		}
	}
}

func (l *ClaimLoop) renew(ctx context.Context) {
	now := time.Now()
	if !l.lastRenew.IsZero() && now.Sub(l.lastRenew) < tokenRenewInterval {
		return
	}
	l.lastRenew = now
	if err := l.Upstream.RenewToken(ctx, l.Identity); err != nil {
		// A static token answers a 4xx; that is not a claim-path failure and
		// must not spam the log every interval.
		if ctx.Err() == nil {
			l.log.Debug("token renew failed", "err", err)
		}
	}
}

func (l *ClaimLoop) interval(maxTasks int) time.Duration {
	if maxTasks <= 0 {
		return l.cfg.ClaimIntervalIdle
	}
	return l.cfg.ClaimInterval
}

// noteIdle emits a low-rate breadcrumb: without it a healthy quiet loop and a
// wedged one look identical at INFO.
func (l *ClaimLoop) noteIdle(maxTasks int) {
	now := time.Now()
	l.idleRounds++
	if !l.lastIdleNote.IsZero() && now.Sub(l.lastIdleNote) < idleHeartbeatInterval {
		return
	}
	l.log.Info("claim.idle", "rounds", l.idleRounds, "capacity", maxTasks,
		"interval", l.interval(maxTasks).String())
	l.lastIdleNote = now
	l.idleRounds = 0
}

func sleepOrDone(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// ReconcileLoop runs the dispatcher's convergence round.
type ReconcileLoop struct {
	disp     *dispatch.Dispatcher
	interval time.Duration
	log      *slog.Logger

	rounds   int
	lastNote time.Time
}

// NewReconcileLoop builds the convergence loop.
func NewReconcileLoop(disp *dispatch.Dispatcher, interval time.Duration) *ReconcileLoop {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &ReconcileLoop{
		disp:     disp,
		interval: interval,
		log:      slog.Default().With("component", "reconcile-loop"),
	}
}

// Run runs one round per interval until ctx ends.
func (l *ReconcileLoop) Run(ctx context.Context) error {
	for {
		if err := l.disp.Reconcile(ctx); err != nil && !errors.Is(err, context.Canceled) {
			l.log.Warn("reconcile round failed", "err", err)
		}
		l.noteRound()
		if !sleepOrDone(ctx, l.interval) {
			return nil
		}
	}
}

func (l *ReconcileLoop) noteRound() {
	now := time.Now()
	l.rounds++
	if !l.lastNote.IsZero() && now.Sub(l.lastNote) < idleHeartbeatInterval {
		return
	}
	l.log.Info("reconcile.round", "rounds", l.rounds, "interval", l.interval.String())
	l.lastNote = now
	l.rounds = 0
}

// backoff is the claim retry policy: 1s doubling to 30s, with additive jitter
// so several workspace loops do not retry in lockstep after an outage.
type backoff struct {
	min, max time.Duration
	cur      time.Duration
	rand     func() float64
}

func newBackoff() *backoff {
	return &backoff{min: time.Second, max: 30 * time.Second, rand: mathrand.Float64}
}

func (b *backoff) next() time.Duration {
	if b.cur < b.min {
		b.cur = b.min
	} else {
		b.cur *= 2
		if b.cur > b.max {
			b.cur = b.max
		}
	}
	if b.rand == nil {
		return b.cur
	}
	return b.cur + time.Duration(float64(b.cur)*0.25*b.rand())
}

func (b *backoff) reset() { b.cur = 0 }
