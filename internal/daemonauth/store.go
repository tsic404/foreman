// Package daemonauth authenticates the long-lived multica daemons that register
// to Foreman. v1 minted one Job Token per task and verified it statelessly; v2
// has no per-task credential, so a daemon presents an operator-issued bearer
// token that names its identity and the workspace it may serve.
//
// The credential set is configuration, not state: it is loaded at startup,
// refused if malformed, and never rotated in place (a rotation restarts
// Foreman). Tokens are compared in constant time and never logged.
package daemonauth

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
)

// Environment variables of the daemon credential face.
const (
	// EnvDaemonTokens is the comma-separated "<daemon-id>=<token>" pair list.
	// Each pair names the daemon identity its token authenticates and the
	// workspace it may serve is taken from EnvDaemonTokenWorkspaces.
	EnvDaemonTokens = "FOREMAN_DAEMON_TOKENS"
	// EnvDaemonTokenWorkspaces binds a daemon identity to one workspace as
	// comma-separated "<daemon-id>=<workspace-id>" pairs. A daemon without a
	// binding is refused at registration: v2 never guesses the workspace.
	EnvDaemonTokenWorkspaces = "FOREMAN_DAEMON_TOKEN_WORKSPACES"
)

// Errors of the credential face.
var (
	// ErrMissingCredential reports a request with no bearer token.
	ErrMissingCredential = errors.New("missing daemon credential")
	// ErrUnknownCredential reports a token no configured pair matches.
	ErrUnknownCredential = errors.New("unknown daemon credential")
	// ErrWorkspaceUnbound reports a daemon identity with no workspace binding.
	ErrWorkspaceUnbound = errors.New("daemon identity has no workspace binding")
)

// Credential is one configured daemon identity.
type Credential struct {
	DaemonID string
	// Workspaces is the set this daemon token may act for. A daemon presents
	// one token, and the official daemon registers every workspace its
	// credential can reach; Foreman answers its workspace list from this set.
	Workspaces []string
	// AllWorkspaces records a "*" binding. It is expanded to the served set
	// once upstream workspace discovery has finished.
	AllWorkspaces bool
	// digest is the SHA-256 of the token, the form the comparison keeps so the
	// plaintext never sits in a map key.
	digest [32]byte
}

// Allows reports whether the credential may act for workspaceID.
func (c Credential) Allows(workspaceID string) bool {
	for _, id := range c.Workspaces {
		if id == workspaceID {
			return true
		}
	}
	return false
}

// Store is the loaded credential set.
type Store struct {
	byDigest map[[32]byte]Credential
}

// LoadUnbound reads the credential set from env without requiring a workspace
// binding. The discovery form uses it: the served workspace set is known only
// after the upstream workspace list is resolved, and the caller then binds the
// daemon identities to it.
func LoadUnbound(getenv func(string) string) (*Store, error) {
	return load(getenv, true)
}

// Load is the strict form: every daemon identity must name its workspace set
// (a concrete list, or "*" for the whole served set).
func Load(getenv func(string) string) (*Store, error) {
	return load(getenv, false)
}

func load(getenv func(string) string, allowUnbound bool) (*Store, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	tokens := strings.TrimSpace(getenv(EnvDaemonTokens))
	if tokens == "" {
		return nil, fmt.Errorf("%s is required: a daemon cannot register without a credential", EnvDaemonTokens)
	}
	workspaces := map[string][]string{}
	allWorkspaces := map[string]bool{}
	for _, pair := range splitPairs(getenv(EnvDaemonTokenWorkspaces)) {
		id, spec, ok := cutPair(pair)
		if !ok || id == "" {
			return nil, fmt.Errorf("%s: malformed pair %q (want <daemon-id>=<workspace-id>[|<workspace-id>...] or *)", EnvDaemonTokenWorkspaces, pair)
		}
		if spec == "*" {
			allWorkspaces[id] = true
			continue
		}
		ids, err := parseWorkspaceSet(spec)
		if err != nil {
			return nil, fmt.Errorf("%s: daemon %q: %w", EnvDaemonTokenWorkspaces, id, err)
		}
		workspaces[id] = ids
	}
	store := &Store{byDigest: map[[32]byte]Credential{}}
	for _, pair := range splitPairs(tokens) {
		id, token, ok := cutPair(pair)
		if !ok || id == "" || token == "" {
			return nil, fmt.Errorf("%s: malformed pair %q (want <daemon-id>=<token>)", EnvDaemonTokens, pair)
		}
		ws := workspaces[id]
		all := allWorkspaces[id]
		if len(ws) == 0 && !all && !allowUnbound {
			return nil, fmt.Errorf("%w: %s (set %s)", ErrWorkspaceUnbound, id, EnvDaemonTokenWorkspaces)
		}
		digest := sha256.Sum256([]byte(token))
		if _, dup := store.byDigest[digest]; dup {
			return nil, fmt.Errorf("%s: two daemon identities share one token", EnvDaemonTokens)
		}
		store.byDigest[digest] = Credential{
			DaemonID:      id,
			Workspaces:    append([]string(nil), ws...),
			AllWorkspaces: all,
			digest:        digest,
		}
	}
	if len(store.byDigest) == 0 {
		return nil, fmt.Errorf("%s: no credential configured", EnvDaemonTokens)
	}
	return store, nil
}

func parseWorkspaceSet(raw string) ([]string, error) {
	parts := strings.FieldsFunc(raw, func(r rune) bool { return r == '|' || r == ';' })
	out := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, part := range parts {
		id := strings.TrimSpace(part)
		if id == "" {
			return nil, fmt.Errorf("empty workspace id in %q", raw)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty workspace set")
	}
	sort.Strings(out)
	return out, nil
}

// Bind records the workspace a daemon identity serves (the single-workspace
// convenience used by tests and the legacy form) and reports whether a
// credential with that identity exists.
func (s *Store) Bind(daemonID, workspaceID string) bool {
	return s.SetWorkspaces(daemonID, []string{workspaceID})
}

// SetWorkspaces replaces a daemon identity's allowed workspace set. It is the
// discovery form's binding step; it returns false when the identity is not in
// the configured set.
func (s *Store) SetWorkspaces(daemonID string, workspaces []string) bool {
	if daemonID == "" {
		return false
	}
	set := make([]string, 0, len(workspaces))
	seen := map[string]bool{}
	for _, id := range workspaces {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		set = append(set, id)
	}
	for digest, cred := range s.byDigest {
		if cred.DaemonID == daemonID {
			cred.Workspaces = set
			cred.AllWorkspaces = false
			s.byDigest[digest] = cred
			return true
		}
	}
	return false
}

// Credentials returns a copy of the configured credentials, sorted by daemon
// identity. The discovery form uses it to expand "*" bindings after the served
// workspace set is known.
func (s *Store) Credentials() []Credential {
	out := make([]Credential, 0, len(s.byDigest))
	for _, cred := range s.byDigest {
		cred.Workspaces = append([]string(nil), cred.Workspaces...)
		out = append(out, cred)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DaemonID < out[j].DaemonID })
	return out
}

// Verify resolves a presented token to its credential. The comparison is a
// constant-time digest match: an unknown token costs one SHA-256 and one
// compare, and no per-entry loop leaks which prefix matched.
func (s *Store) Verify(token string) (Credential, error) {
	if token == "" {
		return Credential{}, ErrMissingCredential
	}
	digest := sha256.Sum256([]byte(token))
	if cred, ok := s.byDigest[digest]; ok {
		// Defensive: the map lookup already matched the digest, but keep the
		// explicit constant-time compare so the intent is visible and a future
		// map change cannot silently become a map-key oracle.
		if subtle.ConstantTimeCompare(cred.digest[:], digest[:]) == 1 {
			return cred, nil
		}
	}
	return Credential{}, ErrUnknownCredential
}

// ID returns a short stable identifier of the credential set for the startup
// log (never the tokens themselves).
func (s *Store) ID() string {
	h := sha256.New()
	for d := range s.byDigest {
		h.Write(d[:])
	}
	return hex.EncodeToString(h.Sum(nil))[:12]
}

func splitPairs(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// cutPair splits at the first '=' so a token may itself contain '='.
func cutPair(pair string) (string, string, bool) {
	left, right, found := strings.Cut(pair, "=")
	if !found {
		return "", "", false
	}
	return strings.TrimSpace(left), strings.TrimSpace(right), true
}
