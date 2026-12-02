package observability

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// The preview must scrub vendor credentials that appear in an agent
// environment even when no key marker names them. The values are built at run
// time so the test carries no credential-shaped literal of its own.
func TestRedactPayloadScrubsVendorCredentials(t *testing.T) {
	jwt := "eyJ" + strings.Repeat("a", 12) + "." + strings.Repeat("b", 12) + "." + strings.Repeat("c", 12)
	raw := []byte(fmt.Sprintf(`{
		"env": {
			"GITHUB_TOKEN": %q,
			"OPENAI_KEY": %q,
			"MODEL": %q,
			"RAW_JWT": %q,
			"AWS_ACCESS": %q,
			"SLACK": %q,
			"PROMPT": "hello world",
			"KEYBOARD_LAYOUT": "us"
		}
	}`,
		"ghp_"+strings.Repeat("A", 24),
		"sk-"+strings.Repeat("B", 20),
		"sk-"+strings.Repeat("Z", 20),
		jwt,
		"AKIA"+strings.Repeat("D", 16),
		"xoxb-"+strings.Repeat("E", 12),
	))
	var got map[string]any
	if err := json.Unmarshal(redactPayload(raw), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	env := got["env"].(map[string]any)
	for _, key := range []string{"GITHUB_TOKEN", "OPENAI_KEY", "MODEL", "RAW_JWT", "AWS_ACCESS", "SLACK"} {
		if env[key] != "[redacted]" {
			t.Errorf("%s = %v, want [redacted]", key, env[key])
		}
	}
	if env["PROMPT"] != "hello world" {
		t.Errorf("PROMPT = %v, a benign value must survive", env["PROMPT"])
	}
	if env["KEYBOARD_LAYOUT"] != "us" {
		t.Errorf("KEYBOARD_LAYOUT = %v, the bare key suffix must not over-match", env["KEYBOARD_LAYOUT"])
	}
}
