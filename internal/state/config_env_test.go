package state

import (
	"strings"
	"testing"
	"time"
)

func envMap(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// TestLoadConfig__ReadsEveryDeploymentKnob pins the env contract: the URL is
// trimmed, the credential is carried verbatim, and each duration knob accepts a
// positive value.
func TestLoadConfig__ReadsEveryDeploymentKnob(t *testing.T) {
	cfg, err := LoadConfig(envMap(map[string]string{
		EnvURL:         "  redis://shared:6379  ",
		EnvPassword:    "  secret  ",
		EnvDialTimeout: "5s",
		EnvTTL:         "2h",
		EnvGrace:       "45s",
		EnvCallTimeout: "1500ms",
	}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.URL != "redis://shared:6379" {
		t.Fatalf("URL = %q, want the trimmed URL", cfg.URL)
	}
	if cfg.Password != "  secret  " {
		t.Fatalf("Password = %q, want the credential verbatim", cfg.Password)
	}
	if cfg.DialTimeout != 5*time.Second || cfg.EntryTTL != 2*time.Hour ||
		cfg.Grace != 45*time.Second || cfg.CallTimeout != 1500*time.Millisecond {
		t.Fatalf("durations = %s/%s/%s/%s", cfg.DialTimeout, cfg.EntryTTL, cfg.Grace, cfg.CallTimeout)
	}
}

// TestLoadConfig__AllowsZeroGraceAndRefusesNegative pins the one non-positive value the module
// accepts: a zero grace window is the documented "no outage grace" setting,
// while a negative one is refused like the other duration knobs.
func TestLoadConfig__AllowsZeroGraceAndRefusesNegative(t *testing.T) {
	cfg, err := LoadConfig(envMap(map[string]string{EnvGrace: "0s"}))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Grace != 0 {
		t.Fatalf("Grace = %s, want 0", cfg.Grace)
	}
	if _, err := LoadConfig(envMap(map[string]string{EnvGrace: "-1s"})); err == nil ||
		!strings.Contains(err.Error(), EnvGrace) {
		t.Fatalf("negative grace error = %v, want a %s error", err, EnvGrace)
	}
}

// TestLoadConfig__RefusesInvalidDurations pins the fail-fast parse: a non-duration
// or a non-positive value is refused with an error naming its variable, and no
// half-filled config is returned.
func TestLoadConfig__RefusesInvalidDurations(t *testing.T) {
	cases := []struct {
		env   string
		value string
	}{
		{EnvDialTimeout, "soon"},
		{EnvDialTimeout, "0s"},
		{EnvDialTimeout, "-1s"},
		{EnvTTL, "forever"},
		{EnvTTL, "0s"},
		{EnvTTL, "-1h"},
		{EnvCallTimeout, "later"},
		{EnvCallTimeout, "0s"},
		{EnvCallTimeout, "-2s"},
	}
	for _, tc := range cases {
		cfg, err := LoadConfig(envMap(map[string]string{tc.env: tc.value}))
		if err == nil {
			t.Fatalf("%s=%q was accepted: %+v", tc.env, tc.value, cfg)
		}
		if !strings.Contains(err.Error(), tc.env) {
			t.Fatalf("%s=%q error %q does not name the variable", tc.env, tc.value, err)
		}
		if cfg != (Config{}) {
			t.Fatalf("%s=%q returned a partial config %+v", tc.env, tc.value, cfg)
		}
	}
}

// TestLoadConfig__DefaultsFromTheProcessEnvironment pins the nil-getenv path: an
// unset environment yields the module defaults, which is the legal no-store
// deployment.
func TestLoadConfig__DefaultsFromTheProcessEnvironment(t *testing.T) {
	for _, key := range []string{EnvURL, EnvPassword, EnvDialTimeout, EnvTTL, EnvGrace, EnvCallTimeout} {
		t.Setenv(key, "")
	}
	cfg, err := LoadConfig(nil)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.URL != "" || cfg.Password != "" {
		t.Fatalf("connection = %q / %q, want the unset defaults", cfg.URL, cfg.Password)
	}
	if cfg.DialTimeout != DefaultDialTimeout || cfg.EntryTTL != DefaultTTL ||
		cfg.Grace != DefaultGrace || cfg.CallTimeout != DefaultCallTimeout {
		t.Fatalf("defaults = %s/%s/%s/%s",
			cfg.DialTimeout, cfg.EntryTTL, cfg.Grace, cfg.CallTimeout)
	}
}
