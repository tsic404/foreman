package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/tsic404/foreman/internal/workspace"
)

// Identity is one workspace's upstream credential and daemon identity.
type Identity struct {
	WorkspaceID string
	Token       string
	DaemonID    string
}

// StatusError is a non-2xx upstream answer.
type StatusError struct {
	Code int
	Body []byte
}

func (e *StatusError) Error() string {
	if body := strings.TrimSpace(string(e.Body)); body != "" {
		return fmt.Sprintf("server returned %d: %s", e.Code, truncateForLog(e.Body))
	}
	return fmt.Sprintf("server returned %d", e.Code)
}

// ErrTaskNotFound reports an upstream 404 on a task-addressed call.
var ErrTaskNotFound = errors.New("task not found on server")

// Upstream is the typed client Foreman uses for its own control-plane calls
// (claim, lease renewal, token renewal, workspace discovery). Daemon traffic
// uses the same transport through Do, without any typed wrapper.
type Upstream struct {
	base    string
	version string
	// client is the streaming client used by the reverse proxy: no overall
	// deadline, so a long report body is not cut off mid-flight.
	client *http.Client
	// control bounds Foreman's own control-plane calls (claim, lease, token).
	control *http.Client
}

// NewUpstream builds the upstream client.
func NewUpstream(serverURL, version string) *Upstream {
	transport := passthroughTransport()
	return &Upstream{
		base:    strings.TrimRight(serverURL, "/"),
		version: version,
		client:  &http.Client{Transport: transport},
		control: &http.Client{Transport: transport, Timeout: controlTimeout},
	}
}

// HTTPClient is the streaming client the reverse proxy uses.
func (u *Upstream) HTTPClient() *http.Client { return u.client }

// Do sends one already-built request.
func (u *Upstream) Do(req *http.Request) (*http.Response, error) {
	return u.client.Do(req)
}

// Claim asks the server for up to maxTasks tasks of runtimeIDs. capabilities is
// the workspace's aggregated X-Client-Capabilities value; empty falls back to
// the pinned daemon set.
func (u *Upstream) Claim(ctx context.Context, id Identity, runtimeIDs []string, maxTasks int, capabilities string) ([]json.RawMessage, error) {
	if maxTasks < 1 || len(runtimeIDs) == 0 {
		return nil, nil
	}
	body, err := json.Marshal(map[string]any{
		"daemon_id":   id.DaemonID,
		"runtime_ids": runtimeIDs,
		"max_tasks":   maxTasks,
	})
	if err != nil {
		return nil, err
	}
	code, raw, err := u.doOnceCapabilities(ctx, id, http.MethodPost, "/api/daemon/tasks/claim", body, capabilities)
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	if code < 200 || code >= 300 {
		return nil, fmt.Errorf("claim: %w", &StatusError{Code: code, Body: raw})
	}
	var resp struct {
		Tasks []json.RawMessage `json:"tasks"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("claim: decode: %w", err)
	}
	return resp.Tasks, nil
}

// PrepareLease renews a claimed task's server lease. 200 means ready, 400
// means the task is no longer renewable, 404 means the server does not know it.
func (u *Upstream) PrepareLease(ctx context.Context, id Identity, runtimeID, taskID string) (bool, error) {
	path := fmt.Sprintf("/api/daemon/runtimes/%s/tasks/%s/prepare-lease",
		url.PathEscape(runtimeID), url.PathEscape(taskID))
	code, raw, err := u.doOnce(ctx, id, http.MethodPost, path, []byte("{}"))
	if err != nil {
		return false, err
	}
	switch {
	case code >= 200 && code < 300:
		return true, nil
	case code == http.StatusBadRequest:
		return false, nil
	case code == http.StatusNotFound:
		return false, ErrTaskNotFound
	default:
		return false, &StatusError{Code: code, Body: raw}
	}
}

// RenewToken extends Foreman's own upstream credential. A server that does not
// support rotation answers a 4xx; the caller treats that as non-fatal.
func (u *Upstream) RenewToken(ctx context.Context, id Identity) error {
	code, raw, err := u.doOnce(ctx, id, http.MethodPost, "/api/tokens/current/renew", []byte("{}"))
	if err != nil {
		return fmt.Errorf("renew token: %w", err)
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("renew token: %w", &StatusError{Code: code, Body: raw})
	}
	return nil
}

// ListWorkspaces is the user-scoped discovery call: the workspace set the
// credential can act for.
func (u *Upstream) ListWorkspaces(ctx context.Context, token, daemonID string) ([]workspace.Ref, error) {
	code, raw, err := u.doOnce(ctx, Identity{Token: token, DaemonID: daemonID},
		http.MethodGet, "/api/daemon/workspaces", nil)
	if err != nil {
		return nil, fmt.Errorf("list workspaces: %w", err)
	}
	if code < 200 || code >= 300 {
		return nil, fmt.Errorf("list workspaces: %w", &StatusError{Code: code, Body: raw})
	}
	var list []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, fmt.Errorf("list workspaces: decode: %w", err)
	}
	out := make([]workspace.Ref, 0, len(list))
	for _, ws := range list {
		if ws.ID == "" || ws.Name == "" {
			return nil, fmt.Errorf("workspace answer has no display name for workspace %q", ws.ID)
		}
		out = append(out, workspace.Ref{ID: ws.ID, Name: ws.Name})
	}
	return out, nil
}

// FailTask settles a task upstream whose daemon disappeared with the work in
// flight. A task the server no longer knows (or has already settled) is not an
// error: the verdict it needs is already recorded.
func (u *Upstream) FailTask(ctx context.Context, id Identity, taskID, reason string) error {
	body, err := json.Marshal(map[string]any{
		"status":         "cancelled",
		"failure_reason": reason,
	})
	if err != nil {
		return err
	}
	path := "/api/daemon/tasks/" + url.PathEscape(taskID) + "/fail"
	code, raw, err := u.doOnce(ctx, id, http.MethodPost, path, body)
	if err != nil {
		return fmt.Errorf("fail task: %w", err)
	}
	if code == http.StatusNotFound || code == http.StatusConflict {
		return nil
	}
	if code < 200 || code >= 300 {
		return fmt.Errorf("fail task: %w", &StatusError{Code: code, Body: raw})
	}
	return nil
}

// ConfirmCleanup clears the server's process-cleanup debt for a task Foreman
// settled on a vanished daemon's behalf. The daemon that would send this is
// gone, so the debt stays on the agent's next start claim as a 409
// "blocked by unconfirmed process cleanup". The body is the daemon's own C11
// confirmation, byte for byte.
func (u *Upstream) ConfirmCleanup(ctx context.Context, id Identity, taskID string) error {
	path := "/api/daemon/tasks/" + url.PathEscape(taskID) + "/cancel-ack"
	code, raw, err := u.doOnce(ctx, id, http.MethodPost, path, []byte(`{"process_cleanup_confirmed":true}`))
	if err != nil {
		return fmt.Errorf("confirm cleanup: %w", err)
	}
	if code < 200 || code >= 300 {
		if code == http.StatusNotFound || code == http.StatusConflict {
			// No debt left: the daemon or an operator already cleared it.
			return nil
		}
		return fmt.Errorf("confirm cleanup: %w", &StatusError{Code: code, Body: raw})
	}
	return nil
}

// GetWorkspace answers whether workspaceID exists upstream and, when it does,
// its display name. The list endpoint can report an id the detail endpoint
// does not know (the server answers its list from one instance and its data
// from another); that id cannot be served because everything scoped to it
// answers 404.
func (u *Upstream) GetWorkspace(ctx context.Context, token, workspaceID string) (workspace.Ref, bool, error) {
	code, raw, err := u.doOnce(ctx, Identity{Token: token},
		http.MethodGet, "/api/workspaces/"+url.PathEscape(workspaceID), nil)
	if err != nil {
		return workspace.Ref{}, false, fmt.Errorf("get workspace: %w", err)
	}
	if code == http.StatusNotFound {
		return workspace.Ref{}, false, nil
	}
	if code < 200 || code >= 300 {
		return workspace.Ref{}, false, fmt.Errorf("get workspace: %w", &StatusError{Code: code, Body: raw})
	}
	var ws struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &ws); err != nil {
		return workspace.Ref{}, false, fmt.Errorf("get workspace: decode: %w", err)
	}
	if ws.ID == "" {
		return workspace.Ref{}, false, fmt.Errorf("get workspace: empty id")
	}
	return workspace.Ref{ID: ws.ID, Name: ws.Name}, true, nil
}

func (u *Upstream) doOnce(ctx context.Context, id Identity, method, path string, body []byte) (int, []byte, error) {
	return u.doOnceCapabilities(ctx, id, method, path, body, "")
}

func (u *Upstream) doOnceCapabilities(ctx context.Context, id Identity, method, path string, body []byte, capabilities string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, u.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+id.Token)
	if capabilities == "" {
		capabilities = ClientCapabilities
	}
	req.Header.Set("X-Client-Capabilities", capabilities)
	req.Header.Set("X-Client-Version", u.version)
	if id.DaemonID != "" {
		req.Header.Set("X-Daemon-Id", id.DaemonID)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := u.control.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := readLimited(resp.Body, maxTypedBody)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

// passthroughTransport keeps compression negotiation and decompression off, so
// an upstream body reaches the daemon byte-for-byte.
func passthroughTransport() http.RoundTripper {
	base, ok := http.DefaultTransport.(*http.Transport)
	var t *http.Transport
	if ok {
		t = base.Clone()
	} else {
		t = &http.Transport{}
	}
	t.DisableCompression = true
	t.ResponseHeaderTimeout = controlTimeout
	return t
}

const (
	maxTypedBody   = 32 << 20
	maxInspectBody = 1 << 20
)

// errBodyTooLarge reports a body past the caller's inspection limit.
var errBodyTooLarge = errors.New("body exceeds the inspection limit")

func readLimited(r io.Reader, max int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(r, max+1))
	if int64(len(raw)) > max {
		return nil, fmt.Errorf("%w (%d bytes)", errBodyTooLarge, max)
	}
	return raw, err
}

func truncateForLog(raw []byte) string {
	const max = 512
	if len(raw) <= max {
		return string(raw)
	}
	return string(raw[:max]) + "…"
}
