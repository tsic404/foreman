package testinfra

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestMulticaTestWrapperClearsTheTaskEnvOverlay pins the wrapper's job against
// the CLI 0.13.0 overlay: the host task exports MULTICA_TASK_ENV_FILE, and the
// CLI re-applies its task token/config root on every invocation unless the
// wrapper removes it. A leftover overlay points the command at the production
// server even after the wrapper cleared the direct variables.
func TestMulticaTestWrapperClearsTheTaskEnvOverlay(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("host has no sh: %v", err)
	}
	dir := t.TempDir()
	binDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("create bin: %v", err)
	}
	out := filepath.Join(dir, "out")
	writeExecutable(t, filepath.Join(binDir, "multica"), `#!/bin/sh
printf '%s|%s|%s|%s|%s\n' "${MULTICA_TASK_ENV_FILE-unset}" "${MULTICA_TASK_SLOT-unset}" "${MULTICA_TOKEN-unset}" "${MULTICA_TASK_CONFIG_ROOT-unset}" "$*" >"$WRAPPER_OUT"
`)
	cmd := exec.Command("sh", filepath.Join(libDir, "multica-test"), "runtime", "list")
	cmd.Env = envWith(
		map[string]string{
			"PATH": binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
			"HOME": dir,
		},
		map[string]string{
			"WRAPPER_OUT":              out,
			"TEST_MULTICA_PROFILE":     "test-multica",
			"MULTICA_TASK_ENV_FILE":    "/task/task-env.json",
			"MULTICA_TASK_SLOT":        "3",
			"MULTICA_TOKEN":            "mat_production",
			"MULTICA_TASK_CONFIG_ROOT": "/task/config",
		},
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wrapper failed: %v\n%s", err, output)
	}
	body, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read wrapper output: %v", err)
	}
	fields := strings.Split(strings.TrimSpace(string(body)), "|")
	if len(fields) != 5 {
		t.Fatalf("wrapper output = %q, want 5 fields", body)
	}
	for i, want := range []string{"unset", "unset", "unset", "unset"} {
		if fields[i] != want {
			t.Errorf("field %d = %q, want %q — the wrapper did not clear the task environment", i, fields[i], want)
		}
	}
	if fields[4] != "--profile test-multica runtime list" {
		t.Errorf("CLI args = %q, want the test profile and original args", fields[4])
	}
}
