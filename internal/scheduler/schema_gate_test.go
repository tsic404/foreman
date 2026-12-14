package scheduler

import (
	"encoding/json"
	"testing"

	"github.com/tsic404/foreman/internal/attempt"
)

// TestFixedNodeStateRootIsGatedByTheBindingSchema pins the upgrade gate: the
// node cache projection reaches a new claim only when the deployment declares
// its supervisors upgraded. The default is the pre-upgrade layout, so a rollout
// that updates the scheduler before the supervisors cannot strand claims
// (V2-C08).
func TestFixedNodeStateRootIsGatedByTheBindingSchema(t *testing.T) {
	for schema, want := range map[string]string{
		FixedBindingSchemaV1: "",
		FixedBindingSchemaV2: "/var/lib/foreman",
	} {
		cfg := Config{NodeStateRoot: "/var/lib/foreman", FixedBindingSchema: schema}
		if got := cfg.FixedNodeStateRoot(); got != want {
			t.Errorf("%s FixedNodeStateRoot = %q, want %q", schema, got, want)
		}
	}
}

// TestFixedClaimFreezesNoProjectionBeforeTheSupervisorsUpgrade pins the bytes a
// gated scheduler hands the renderer: no schema field, no node root and no
// frozen supervisor image, which is exactly what the released renderer and
// supervisor accept.
func TestFixedClaimFreezesNoProjectionBeforeTheSupervisorsUpgrade(t *testing.T) {
	raw, fixed, err := fixedAttemptSpec(fixedRegistryEntry(), completeEnvironmentBinding(),
		fixedTestImage, fixedTestRuntimeImage, fixedTestProxy, fixedTestBudget, "")
	if err != nil || !fixed {
		t.Fatalf("fixedAttemptSpec: fixed=%v err=%v", fixed, err)
	}
	var binding attempt.Binding
	if err := json.Unmarshal(raw, &binding); err != nil {
		t.Fatalf("decode the frozen binding: %v", err)
	}
	if binding.SchemaVersion != 0 || binding.NodeStateRoot != "" || binding.RuntimeImage != "" {
		t.Fatalf("the pre-upgrade claim froze a projection: %+v", binding)
	}
}

// TestFixedClaimFreezesTheProjectionAndItsSupervisor pins the schema-2 claim:
// the root, the schema that names it and the supervisor image that honours it
// are frozen together, so a later rollback of the deployment cannot hand this
// attempt's spec to an older supervisor.
func TestFixedClaimFreezesTheProjectionAndItsSupervisor(t *testing.T) {
	raw, fixed, err := fixedAttemptSpec(fixedRegistryEntry(), completeEnvironmentBinding(),
		fixedTestImage, fixedTestRuntimeImage, fixedTestProxy, fixedTestBudget, "/var/lib/foreman")
	if err != nil || !fixed {
		t.Fatalf("fixedAttemptSpec: fixed=%v err=%v", fixed, err)
	}
	var binding attempt.Binding
	if err := json.Unmarshal(raw, &binding); err != nil {
		t.Fatalf("decode the frozen binding: %v", err)
	}
	if binding.SchemaVersion != 2 {
		t.Errorf("schema = %d, want 2", binding.SchemaVersion)
	}
	if binding.NodeStateRoot != "/var/lib/foreman" {
		t.Errorf("node state root = %q, want the frozen deployment root", binding.NodeStateRoot)
	}
	if binding.RuntimeImage != fixedTestRuntimeImage {
		t.Errorf("supervisor image = %q, want the frozen supervisor %q", binding.RuntimeImage, fixedTestRuntimeImage)
	}
	if binding.RuntimeImage == binding.Image+"@"+binding.ImageDigest {
		t.Error("the supervisor image is the carrier artifact: the carrier carries no foreman-job")
	}
}

// TestSchedulerConfigRefusesAnUnservableSchema pins the configuration
// boundary: an unknown schema is a typo that would silently change what every
// claim freezes, so it is refused rather than defaulted.
func TestSchedulerConfigRefusesAnUnservableSchema(t *testing.T) {
	base := func(key string) string {
		switch key {
		case EnvFixedBindingSchema:
			return "v3"
		default:
			return ""
		}
	}
	if _, err := LoadConfig(base); err == nil {
		t.Error("LoadConfig accepted an unknown fixed binding schema")
	}

	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig defaults: %v", err)
	}
	if cfg.FixedBindingSchema != FixedBindingSchemaV1 {
		t.Errorf("default schema = %q, want the pre-upgrade %q", cfg.FixedBindingSchema, FixedBindingSchemaV1)
	}
}
