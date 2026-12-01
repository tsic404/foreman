package lifecycle

import (
	"context"
	"log/slog"
	"time"
)

// ShutdownOptions is one process's graceful-exit face. Cancel stops the
// long-lived loops, Drain stops the HTTP listener, and Wait blocks until
// every loop returned or the shutdown budget expired.
type ShutdownOptions struct {
	Cancel func()
	// Inflight reports how many tasks Foreman still holds. Those cannot be
	// settled here — their agents run on the daemon — so the count is logged
	// and the server's lease expiry is what converges them.
	Inflight func() int
	Drain    func(context.Context)
	Wait     func(context.Context)
	Log      *slog.Logger
}

// Shutdown runs the exit sequence: stop the loops, drain the listener, wait
// for the components, and log the outcome. There is no upstream
// deregistration: the daemons registered their own runtime rows through
// Foreman and the server's expiry owns what a stopped daemon leaves behind.
func Shutdown(ctx context.Context, opts ShutdownOptions) time.Time {
	started := time.Now()
	var inflight int
	if opts.Inflight != nil {
		inflight = opts.Inflight()
	}
	opts.Log.Info("foreman.shutdown", "inflight", inflight)
	if opts.Cancel != nil {
		opts.Cancel()
	}
	if opts.Drain != nil {
		opts.Drain(ctx)
	}
	if opts.Wait != nil {
		opts.Wait(ctx)
	}
	opts.Log.Info("foreman.stopped", "elapsed_ms", time.Since(started).Milliseconds())
	return started
}
