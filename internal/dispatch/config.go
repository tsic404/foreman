package dispatch

import (
	"fmt"
	"time"
)

// Environment keys of the dispatcher's timing bounds.
const (
	// EnvAssignTimeout bounds how long a claimed task may sit assigned to a
	// daemon without a start report before the binding is released and the
	// task returns to the queue. Zero disables the bound.
	EnvAssignTimeout = "FOREMAN_ASSIGN_TIMEOUT"
	// EnvHeartbeatTimeout bounds how long a daemon may stay silent before the
	// sweep marks it offline. Zero disables the sweep.
	EnvHeartbeatTimeout = "FOREMAN_HEARTBEAT_TIMEOUT"
	// EnvReconcileInterval is the convergence round's cadence.
	EnvReconcileInterval = "FOREMAN_RECONCILE_INTERVAL"
	// EnvOrphanRuntimeTTL bounds how long a claimed task may wait for a runtime
	// no daemon serves before Foreman drops its row. Zero disables the sweep.
	EnvOrphanRuntimeTTL = "FOREMAN_ORPHAN_RUNTIME_TTL"
	// EnvLeaseLapseTTL bounds how long a held task may keep a lease the server
	// no longer renews (a run cancelled or settled elsewhere) before Foreman
	// drops its row. Zero disables the sweep.
	EnvLeaseLapseTTL = "FOREMAN_LEASE_LAPSE_TTL"
)

const defaultReconcileInterval = 30 * time.Second

// Config is the dispatcher's timing configuration.
type Config struct {
	// AssignTimeout bounds claim → start. Zero disables the bound.
	AssignTimeout time.Duration
	// HeartbeatTimeout bounds a daemon's silence. Zero disables the sweep.
	HeartbeatTimeout time.Duration
	// ReconcileInterval is the convergence cadence.
	ReconcileInterval time.Duration
	// OrphanRuntimeTTL drops a held task whose runtime no online daemon serves
	// once it has waited this long. It returns to the server's queue by lease
	// expiry, so the row must not be kept as settled. Zero disables it.
	OrphanRuntimeTTL time.Duration
	// LeaseLapseTTL drops a held task whose lease the server stopped renewing
	// once it has been held this long. Zero disables it.
	LeaseLapseTTL time.Duration
}

// LoadConfig reads the dispatcher's timing bounds from env. A malformed value
// refuses startup instead of silently disabling a protection.
func LoadConfig(getenv func(string) string) (Config, error) {
	if getenv == nil {
		return Config{}, fmt.Errorf("dispatch: getenv is nil")
	}
	cfg := Config{
		AssignTimeout:     time.Minute,
		HeartbeatTimeout:  time.Minute,
		ReconcileInterval: defaultReconcileInterval,
		OrphanRuntimeTTL:  10 * time.Minute,
	}
	var err error
	if cfg.AssignTimeout, err = durationEnv(getenv, EnvAssignTimeout, cfg.AssignTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HeartbeatTimeout, err = durationEnv(getenv, EnvHeartbeatTimeout, cfg.HeartbeatTimeout); err != nil {
		return Config{}, err
	}
	if cfg.ReconcileInterval, err = durationEnv(getenv, EnvReconcileInterval, cfg.ReconcileInterval); err != nil {
		return Config{}, err
	}
	if cfg.OrphanRuntimeTTL, err = durationEnv(getenv, EnvOrphanRuntimeTTL, cfg.OrphanRuntimeTTL); err != nil {
		return Config{}, err
	}
	if cfg.LeaseLapseTTL, err = durationEnv(getenv, EnvLeaseLapseTTL, cfg.LeaseLapseTTL); err != nil {
		return Config{}, err
	}
	if cfg.ReconcileInterval <= 0 {
		return Config{}, fmt.Errorf("%s: must be positive", EnvReconcileInterval)
	}
	return cfg, nil
}

func durationEnv(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	raw := getenv(key)
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("%s: must not be negative (%s)", key, raw)
	}
	return d, nil
}
