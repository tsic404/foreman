package gateway

import (
	"encoding/json"
	"strings"
)

// rewriteDaemonIDs rewrites the daemon identity fields of a JSON body to
// Foreman's upstream identity.
//
// The match is the field, not a known value: on the daemon face a daemon_id is
// the caller's own identity, which Foreman must never leak upstream. The bodies
// that carry it are register, claim and deregister; claim is answered locally,
// so this covers the registration handshake where the daemon's id is not known
// beforehand. An absent field is left absent, and a value already equal to to
// is untouched.
//
// legacy_daemon_ids is deliberately NOT rewritten. The server uses those ids
// to find and merge the daemon's own hostname-derived runtime rows into the
// freshly registered row; replacing them with Foreman's id would make every
// registration target Foreman's other runtime rows and fold them into one. An
// entry equal to Foreman's id is dropped for the same reason.
func rewriteDaemonIDs(body []byte, to string) (out []byte, changed bool) {
	if to == "" || len(body) == 0 {
		return body, false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return body, false
	}
	if raw, ok := fields["daemon_id"]; ok {
		var value string
		if err := json.Unmarshal(raw, &value); err == nil && value != "" && value != to {
			fields["daemon_id"] = mustJSON(to)
			changed = true
		}
	}
	if raw, ok := fields["legacy_daemon_ids"]; ok {
		var values []string
		if err := json.Unmarshal(raw, &values); err == nil {
			kept := values[:0]
			filtered := false
			for _, value := range values {
				if value == to {
					filtered = true
					continue
				}
				kept = append(kept, value)
			}
			if filtered {
				fields["legacy_daemon_ids"] = mustJSON(kept)
				changed = true
			}
		}
	}
	if !changed {
		return body, false
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return body, false
	}
	return encoded, true
}

// rewriteRegisterBody rewrites the daemon identity and pins device_name to
// Foreman. The upstream runtime row is shared by every daemon of the same
// (provider, profile_id); the last registering daemon must not rename the
// aggregate's device. Empty values leave the field untouched.
func rewriteRegisterBody(body []byte, daemonID, declaredDevice, deviceName string) ([]byte, bool) {
	out, changed := rewriteDaemonIDs(body, daemonID)
	if deviceName == "" || len(out) == 0 {
		return out, changed
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(out, &fields); err != nil {
		return out, changed
	}
	var current string
	if raw, ok := fields["device_name"]; ok {
		_ = json.Unmarshal(raw, &current)
	}
	if current != deviceName {
		fields["device_name"] = mustJSON(deviceName)
		changed = true
	}
	// The pinned daemon suffixes each runtime's display name with its own
	// device name: "<provider> (<DeviceName>)". Left verbatim, the last
	// registering daemon would rename the shared aggregate row. Replace that
	// suffix with Foreman's identity, keeping the provider/profile prefix.
	if declaredDevice != "" {
		if raw, ok := fields["runtimes"]; ok {
			var runtimes []map[string]string
			if json.Unmarshal(raw, &runtimes) == nil {
				suffix := " (" + declaredDevice + ")"
				rewritten := false
				for _, runtime := range runtimes {
					name := runtime["name"]
					switch {
					case strings.HasSuffix(name, suffix):
						runtime["name"] = strings.TrimSuffix(name, suffix) + " (" + deviceName + ")"
						rewritten = true
					case name == declaredDevice:
						runtime["name"] = deviceName
						rewritten = true
					}
				}
				if rewritten {
					fields["runtimes"] = mustJSON(runtimes)
					changed = true
				}
			}
		}
	}
	if !changed {
		return body, false
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return out, changed
	}
	return encoded, true
}

func mustJSON(v any) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return raw
}
