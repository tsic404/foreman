// Package gateway is Foreman's HTTP face towards the resident multica daemons.
//
// It is a transparent reverse proxy with one protocol exception and one
// identity boundary:
//
//   - the claim (all of /api/daemon/tasks/claim, /api/daemon/claim and the
//     legacy per-runtime path) is answered by the dispatcher, because Foreman
//     is the daemon that claimed the task upstream and decides which resident
//     daemon runs it;
//   - GET /api/daemon/workspaces is answered with the credential's one
//     workspace, because the daemon credential is bound to one workspace while
//     a user-scoped upstream credential would otherwise reveal them all.
//
// Every other request is forwarded to the multica server verbatim, with only
// the identities that must not leak rewritten: the bearer credential, the
// X-Daemon-Id header and a matching daemon_id/legacy_daemon_ids body field.
package gateway

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Environment keys of the gateway.
const (
	EnvServerURL         = "MULTICA_SERVER_URL"
	EnvClaimInterval     = "FOREMAN_CLAIM_INTERVAL"
	EnvClaimIntervalIdle = "FOREMAN_CLAIM_INTERVAL_IDLE"
	// EnvDaemonWS turns the daemon websocket proxy on.
	EnvDaemonWS = "FOREMAN_DAEMON_WS"
)

// Defaults of the gateway configuration.
const (
	DefaultClaimInterval     = 5 * time.Second
	DefaultClaimIntervalIdle = 30 * time.Second

	// ClientCapabilities is the X-Client-Capabilities value Foreman presents
	// on its own claim and lease calls. The claim payload is built from it, so
	// it mirrors the pinned daemon's HTTP capability set (multica v0.9.0,
	// protocol/daemonHTTPClientCapabilities): claim-poll-hints-v1 is absent
	// because Foreman claims over HTTP. A daemon's passthrough calls carry its
	// own header untouched.
	ClientCapabilities = "skill-bundles-v1,coalesced-comments-v1,execution-manifest-v1," +
		"agent-skill-v1,remote-mcp-v1,local-worktree-v1,source_context_quick_create_v1," +
		"rpc-v1,platform-skill-v1,checkout-keeps-work-v1,joined-wakeups-v1"

	controlTimeout = 30 * time.Second
)

// Config is the gateway's upstream and claim-loop configuration.
type Config struct {
	ServerURL string
	// DaemonWS enables the daemon websocket proxy. Off by default: the HTTP
	// path carries every scheduling decision, and the WS skeleton is not yet
	// wired for register/heartbeat interception.
	DaemonWS          bool
	ClaimInterval     time.Duration
	ClaimIntervalIdle time.Duration
	Version           string
}

// LoadConfig reads the gateway configuration from env.
func LoadConfig(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}
	cfg := Config{
		ClaimInterval:     DefaultClaimInterval,
		ClaimIntervalIdle: DefaultClaimIntervalIdle,
		Version:           "dev",
	}
	if raw := strings.TrimSpace(getenv(EnvDaemonWS)); raw != "" {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			return Config{}, fmt.Errorf("%s must be a boolean: %q", EnvDaemonWS, raw)
		}
		cfg.DaemonWS = enabled
	}
	cfg.ServerURL = strings.TrimRight(strings.TrimSpace(getenv(EnvServerURL)), "/")
	if cfg.ServerURL == "" {
		return Config{}, fmt.Errorf("%s is required", EnvServerURL)
	}
	parsed, err := url.Parse(cfg.ServerURL)
	if err != nil {
		return Config{}, fmt.Errorf("%s is not a valid URL: %v", EnvServerURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return Config{}, fmt.Errorf("%s must use http or https, got %q", EnvServerURL, parsed.Scheme)
	}
	if cfg.ClaimInterval, err = durationEnv(getenv, EnvClaimInterval, cfg.ClaimInterval); err != nil {
		return Config{}, err
	}
	if cfg.ClaimIntervalIdle, err = durationEnv(getenv, EnvClaimIntervalIdle, cfg.ClaimIntervalIdle); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func durationEnv(getenv func(string) string, key string, def time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration: %q", key, raw)
	}
	return d, nil
}
