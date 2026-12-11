package migration

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// TestNew__RefusesAnIncompleteConfiguration: a half-wired surface could pause
// claims without verifying the replacement, so every seam is required.
func TestNew__RefusesAnIncompleteConfiguration(t *testing.T) {
	base := Config{
		Store: NewMemoryStore(), Carrier: testCarrier,
		Environments: fakeEnvironments{}, CLIs: fakeCLIs{},
		Secrets: fakeSecrets{}, Capabilities: fakeCapabilities{},
		Registration: &fakeRegistration{facts: map[string]RegistrationFact{}},
		Claims:       &fakeClaims{}, Inflight: func() int { return 0 },
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{name: "store", mutate: func(c *Config) { c.Store = nil }, want: "a store is required"},
		{name: "carrier", mutate: func(c *Config) { c.Carrier = " " }, want: "carrier reference is required"},
		{name: "environments", mutate: func(c *Config) { c.Environments = nil }, want: "environment lookup is required"},
		{name: "clis", mutate: func(c *Config) { c.CLIs = nil }, want: "CLI lookup is required"},
		{name: "secrets", mutate: func(c *Config) { c.Secrets = nil }, want: "Secret lookup is required"},
		{name: "capabilities", mutate: func(c *Config) { c.Capabilities = nil }, want: "capability lookup is required"},
		{name: "registration", mutate: func(c *Config) { c.Registration = nil }, want: "registration lookup is required"},
		{name: "claims", mutate: func(c *Config) { c.Claims = nil }, want: "claim control is required"},
		{name: "inflight", mutate: func(c *Config) { c.Inflight = nil }, want: "in-flight reader is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("New = %v, want %q", err, tc.want)
			}
		})
	}
	if _, err := New(base); err != nil {
		t.Fatalf("New with every seam: %v", err)
	}
}

// TestImport__ReportsEachUnmappedShape: every refusal names the item and the
// reason, and the draft is kept blocked rather than dropping the item.
func TestImport__ReportsEachUnmappedShape(t *testing.T) {
	for _, tc := range []struct {
		name   string
		item   Item
		setup  func(*testSurface)
		reason string
	}{
		{name: "missing class", item: Item{}, reason: "missing class"},
		{name: "unknown class", item: Item{Class: "pod"}, reason: `unknown class "pod"`},
		{name: "foreign field", item: Item{Class: ClassCarrier, Image: testCarrier, ServerID: "atlas"}, reason: "unmapped field(s)"},
		{name: "missing image", item: Item{Class: ClassCarrier}, reason: "missing image"},
		{name: "tag image", item: Item{Class: ClassCarrier, Image: "foreman-job:latest"}, reason: "digest-pinned"},
		{name: "missing environment id", item: Item{Class: ClassEnvironment}, reason: "missing environment_id"},
		{name: "unknown environment", item: Item{Class: ClassEnvironment, EnvironmentID: "build-z"}, reason: "no registered environment"},
		{
			name: "unverified environment", item: Item{Class: ClassEnvironment, EnvironmentID: "build-a"},
			setup: func(s *testSurface) {
				s.environments.facts[0].Registered = false
				s.service.cfg.Environments = s.environments
			},
			reason: "never completed verification",
		},
		{name: "missing cli id", item: Item{Class: ClassCLI}, reason: "missing cli_id"},
		{name: "missing version", item: Item{Class: ClassCLI, CLIID: "multica"}, reason: "missing version"},
		{name: "missing platform", item: Item{Class: ClassCLI, CLIID: "multica", Version: "0.13.0"}, reason: "missing platform"},
		{name: "unknown cli", item: Item{Class: ClassCLI, CLIID: "codex", Version: "1.0.0", Platform: "linux/amd64"}, reason: "no CLI definition"},
		{
			name:   "unknown version",
			item:   Item{Class: ClassCLI, CLIID: "multica", Version: "9.9.9", Platform: "linux/amd64"},
			reason: "no registered version",
		},
		{
			name:   "unsupported platform",
			item:   Item{Class: ClassCLI, CLIID: "multica", Version: "0.13.0", Platform: "windows/arm64"},
			reason: "does not require platform",
		},
		{
			name: "inline content",
			item: Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp",
				SecretRef: "omp-config", Content: json.RawMessage(`"inline"`)},
			reason: "content cannot be imported",
		},
		{name: "missing server", item: Item{Class: ClassSecret}, reason: "missing server_id"},
		{
			name:   "missing workspace",
			item:   Item{Class: ClassSecret, ServerID: "atlas"},
			reason: "missing workspace_id",
		},
		{
			name:   "missing backend",
			item:   Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core"},
			reason: "missing backend",
		},
		{
			name:   "missing reference",
			item:   Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp"},
			reason: "missing secret_ref",
		},
		{
			name:   "unknown scope",
			item:   Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-other", Backend: "omp", SecretRef: "omp-config"},
			reason: "no recorded configuration revision",
		},
		{
			name: "revision mismatch",
			item: Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp",
				SecretRef: "omp-config", Revision: 5},
			reason: "recorded revision is 1",
		},
		{
			name: "reference changed",
			item: Item{Class: ClassSecret, ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp",
				SecretRef: "another-config"},
			reason: "recorded Secret reference",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			surface := newTestSurface(t)
			if tc.setup != nil {
				tc.setup(surface)
			}
			record, err := surface.service.Import(context.Background(),
				Inventory{ServerID: "atlas", Items: []Item{tc.item}}, "ops")
			if !errors.Is(err, ErrUnmapped) {
				t.Fatalf("Import = %v, want ErrUnmapped", err)
			}
			if record.Status != StatusBlocked {
				t.Fatalf("status = %s, want blocked", record.Status)
			}
			if !strings.Contains(record.LastError, "no mapping") {
				t.Fatalf("last error = %q, want the unmapped count", record.LastError)
			}
			if len(record.Unmapped) != 1 || !strings.Contains(record.Unmapped[0].Reason, tc.reason) {
				t.Fatalf("unmapped = %+v, want a reason containing %q", record.Unmapped, tc.reason)
			}
		})
	}
}

// TestCutover__RefusesAnInvalidDrainTimeout: only 1..3600 seconds is an explicit
// choice; anything else is refused before dispatch is touched.
func TestCutover__RefusesAnInvalidDrainTimeout(t *testing.T) {
	surface := newTestSurface(t)
	record, err := surface.service.Import(context.Background(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	for _, seconds := range []int{-1, 3601} {
		if _, err := surface.service.Cutover(context.Background(), record.ID, "ops",
			CutoverOptions{DrainTimeoutSeconds: seconds}); !errors.Is(err, ErrInvalidDrainTimeout) {
			t.Fatalf("drain timeout %d = %v, want ErrInvalidDrainTimeout", seconds, err)
		}
	}
	if surface.claims.wasPausedAtRead() {
		t.Fatal("an invalid timeout paused dispatch")
	}
}

// failingEnvironmentList answers Get but not List, which is the read a
// cutover needs before it may pause anything.
type failingEnvironmentList struct {
	fakeEnvironments
	err error
}

func (f failingEnvironmentList) List(context.Context) ([]EnvFact, error) {
	return nil, f.err
}

// TestCutover__DoesNotPauseWhenThePreviousConfigurationIsUnreadable: a switch
// that cannot name its fallback generation must stop before the pause.
func TestCutover__DoesNotPauseWhenThePreviousConfigurationIsUnreadable(t *testing.T) {
	surface := newTestSurface(t)
	record, err := surface.service.Import(context.Background(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	surface.service.cfg.Environments = failingEnvironmentList{
		fakeEnvironments: surface.environments,
		err:              errors.New("environment registry is down"),
	}
	if _, err := surface.service.Cutover(context.Background(), record.ID, "ops", CutoverOptions{}); err == nil ||
		!strings.Contains(err.Error(), "environment registry is down") {
		t.Fatalf("Cutover = %v, want the registry read error", err)
	}
	if surface.claims.wasPausedAtRead() {
		t.Fatal("the cutover paused dispatch before it could name a fallback")
	}
}

// TestCutover__ReportsAnUnavailableInstanceCount keeps a failed fleet read
// distinct from a definite multi-instance refusal.
func TestCutover__ReportsAnUnavailableInstanceCount(t *testing.T) {
	surface := newTestSurface(t)
	record, err := surface.service.Import(context.Background(), validInventory(), "ops")
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	surface.service.cfg.Instances = func(context.Context) (int, error) {
		return 0, errors.New("fleet registry is down")
	}
	_, err = surface.service.Cutover(context.Background(), record.ID, "ops", CutoverOptions{})
	if !errors.Is(err, ErrMultiInstance) || !strings.Contains(err.Error(), "fleet registry is down") {
		t.Fatalf("Cutover = %v, want the unavailable-instance refusal", err)
	}
}

// TestSortedItems__OrdersEveryClassByItsSubject keeps verification's per-class
// ordering deterministic for every target shape.
func TestSortedItems__OrdersEveryClassByItsSubject(t *testing.T) {
	items := []ItemView{
		{Class: ClassSecret, Target: Target{ServerID: "atlas", WorkspaceID: "ws-core", Backend: "omp"}},
		{Class: ClassCLI, Target: Target{CLIID: "multica", Version: "0.13.0", Platform: "linux/amd64"}},
		{Class: ClassCarrier, Target: Target{Carrier: testCarrier}},
		{Class: ClassEnvironment, Target: Target{EnvironmentID: "build-a"}},
	}
	ordered := sortedItems(items)
	want := []Class{ClassSecret, ClassEnvironment, ClassCarrier, ClassCLI}
	for index, class := range want {
		if ordered[index].Class != class {
			t.Fatalf("order = %+v, want %v at %d", ordered, want, index)
		}
	}
	original := items[0]
	if original.Class != ClassSecret || items[1].Class != ClassCLI {
		t.Fatal("sortedItems reordered the caller's slice")
	}
}
