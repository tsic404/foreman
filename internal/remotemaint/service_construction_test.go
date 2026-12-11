package remotemaint

import (
	"strings"
	"testing"
	"time"

	"github.com/tsic404/foreman/internal/environment"
)

func TestNewWithoutRequiredDependencies__RejectsTheRound(t *testing.T) {
	cases := []struct {
		name    string
		cfg     Config
		wantMsg string
	}{
		{
			name:    "environment_ledger_missing",
			cfg:     Config{Inventory: &fakeInventory{}, TTL: testTTL, Quiet: testQuiet},
			wantMsg: "environment ledger is required",
		},
		{
			name:    "inventory_missing",
			cfg:     Config{Environments: &fakeEnvironments{}, TTL: testTTL, Quiet: testQuiet},
			wantMsg: "remote inventory is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			service, err := New(tc.cfg)
			if err == nil {
				t.Fatalf("New succeeded, want %q", tc.wantMsg)
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("New error = %q, want %q", err, tc.wantMsg)
			}
			if service != nil {
				t.Fatalf("New returned a service alongside the error")
			}
		})
	}
}

func TestNewWithNonPositivePeriods__RejectsTheRound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ttl   time.Duration
		quiet time.Duration
	}{
		{name: "zero_ttl", ttl: 0, quiet: testQuiet},
		{name: "negative_ttl", ttl: -time.Hour, quiet: testQuiet},
		{name: "zero_quiet", ttl: testTTL, quiet: 0},
		{name: "negative_quiet", ttl: testTTL, quiet: -time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(Config{
				Environments: &fakeEnvironments{},
				Inventory:    &fakeInventory{},
				TTL:          tc.ttl,
				Quiet:        tc.quiet,
			})
			if err == nil || !strings.Contains(err.Error(), "TTL and quiet period must be positive") {
				t.Fatalf("New error = %v, want the period validation", err)
			}
		})
	}
}

func TestNewWithOptionalDependenciesOmitted__RoundStillRuns(t *testing.T) {
	envs := &fakeEnvironments{views: []environment.EnvironmentView{reclaimableEnv("build-a", "tree-a")}}
	inventory := &fakeInventory{}
	service, err := New(Config{
		Environments: envs,
		Inventory:    inventory,
		TTL:          testTTL,
		Quiet:        testQuiet,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if service.cfg.Locks == nil || service.cfg.Now == nil || service.cfg.Logger == nil {
		t.Fatalf("defaults not installed: locks=%v logger=%v", service.cfg.Locks, service.cfg.Logger)
	}
	report, err := service.RunOnce(t.Context())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if len(report.Entries) != 0 {
		t.Fatalf("report = %+v, want an empty round", report)
	}
}
