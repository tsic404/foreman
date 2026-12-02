package observability

import (
	"encoding/json"
	"strings"
)

// redactPayload is the ops payload-preview view: the claim's structure without
// the credentials it carries. The claim payload holds the task-scoped
// MULTICA_TOKEN and the remote-MCP daemon token, plus whatever custom_env and
// MCP config the agent was configured with; none of that belongs in an ops
// response.
func redactPayload(raw []byte) []byte {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return []byte(`{"error":"payload unavailable"}`)
	}
	value = redactValue("", value)
	out, err := json.Marshal(value)
	if err != nil {
		return []byte(`{"error":"payload unavailable"}`)
	}
	return out
}

func redactValue(key string, value any) any {
	switch v := value.(type) {
	case map[string]any:
		for k, child := range v {
			v[k] = redactValue(k, child)
		}
		return v
	case []any:
		for i, child := range v {
			v[i] = redactValue("", child)
		}
		return v
	case string:
		if secretKey(key) || tokenPattern.MatchString(v) {
			return "[redacted]"
		}
		return v
	default:
		return v
	}
}

func secretKey(key string) bool {
	key = strings.ToLower(key)
	for _, marker := range []string{
		"token", "secret", "password", "authorization", "api_key", "apikey",
		"credential", "private_key", "access_key",
	} {
		if strings.Contains(key, marker) {
			return true
		}
	}
	// Environment variables name their secrets with a trailing _KEY
	// (OPENAI_KEY, SIGNING_KEY); the bare word would over-match (keyboard).
	return key == "key" || strings.HasSuffix(key, "_key") ||
		strings.HasSuffix(key, "-key") || strings.HasSuffix(key, ".key")
}
