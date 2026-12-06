package release

import "strings"

// SelectDigest picks the artifact one client platform runs from a published
// release, keyed by Platform.Key(). A plain os/arch entry wins: it declares no
// runtime, which is what a static payload has. Otherwise the first runtime
// family the deployment provides that has an entry wins, in the deployment's
// preference order.
//
// It also reports the libc that qualified the choice, so the frozen attempt
// carries the runtime requirement the Job checks before it starts the CLI
// (V2-C08/C10).
func SelectDigest(digests map[string]string, platform string, libcs []string) (digest, libc string, ok bool) {
	platform = strings.ToLower(strings.TrimSpace(platform))
	if platform == "" {
		return "", "", false
	}
	if digest := digests[platform]; digest != "" {
		return digest, "", true
	}
	for _, provided := range libcs {
		provided = strings.ToLower(strings.TrimSpace(provided))
		if provided == "" {
			continue
		}
		if digest := digests[platform+"/"+provided]; digest != "" {
			return digest, provided, true
		}
	}
	return "", "", false
}
