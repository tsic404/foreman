package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/tsic404/foreman/internal/daemonauth"
)

// daemonKey is the registry's per-workspace daemon identity. One resident
// daemon serves every workspace its Foreman credential allows; each
// (daemon, workspace) pair is a separate scheduling row because a task
// belongs to exactly one workspace.
func daemonKey(daemonID, workspaceID string) string {
	return daemonID + "@" + workspaceID
}

// workspaceForRuntime resolves the workspace a runtime id belongs to. A
// runtime Foreman has not observed since its restart is unknown: the caller
// decides whether to fall back (a report) or answer 404 (a heartbeat, which
// the official daemon turns into a re-registration).
func (s *Server) workspaceForRuntime(cred daemonauth.Credential, runtimeID string) (string, int) {
	if runtimeID == "" {
		return "", http.StatusNotFound
	}
	if workspaceID, ok := s.reg.RuntimeWorkspace(runtimeID); ok {
		if !cred.Allows(workspaceID) {
			return "", http.StatusForbidden
		}
		return workspaceID, 0
	}
	if len(cred.Workspaces) == 1 {
		return cred.Workspaces[0], 0
	}
	return "", http.StatusNotFound
}

// heartbeatWorkspace turns a refusal into the 404 the daemon re-registers from.
// A runtime id mapped to a workspace this credential may not serve is, from
// the daemon's side, a runtime Foreman no longer knows: answering 403 leaves
// it beating a row it can never reclaim, while 404 "runtime not found" makes
// it register again and re-assert its own workspace.
func heartbeatWorkspace(workspaceID string, status int) (string, int) {
	if status == http.StatusForbidden {
		return "", http.StatusNotFound
	}
	return workspaceID, status
}

// requestWorkspace picks the upstream identity for one daemon request. A
// register names its workspace in the body, a heartbeat names a runtime, a
// task report names a task, and the workspace repos/profiles routes carry the
// workspace in the path. Anything without a hint (token renewal, an
// unclassifiable report after a restart) uses the first served workspace; the
// user-scoped form shares one upstream credential across all of them.
func (s *Server) requestWorkspace(cred daemonauth.Credential, r *http.Request) (string, int) {
	if len(cred.Workspaces) == 0 {
		return "", http.StatusForbidden
	}
	first := cred.Workspaces[0]
	body := peekJSONBody(r)
	var head struct {
		WorkspaceID string   `json:"workspace_id"`
		RuntimeID   string   `json:"runtime_id"`
		RuntimeIDs  []string `json:"runtime_ids"`
	}
	if len(body) > 0 {
		_ = json.Unmarshal(body, &head)
	}
	if r.URL.Path == "/api/daemon/register" {
		s.log.Debug("register.workspace_hint", "workspaces", len(cred.Workspaces),
			"body_len", len(body), "body_workspace", head.WorkspaceID)
	}
	heartbeat := r.URL.Path == "/api/daemon/heartbeat"
	if heartbeat {
		// A heartbeat names the runtime it keeps alive. Resolve that before
		// any workspace hint: after a Foreman restart the runtime is unknown,
		// and the official daemon only re-registers when the heartbeat
		// answers exactly 404 "runtime not found". Falling back to the
		// daemon's workspace would forward the beat upstream and leave the
		// workspace unregistered until its periodic sync.
		if runtimeID := runtimePath(r.URL.Path); runtimeID != "" {
			return heartbeatWorkspace(s.workspaceForRuntime(cred, runtimeID))
		}
		if head.RuntimeID != "" {
			return heartbeatWorkspace(s.workspaceForRuntime(cred, head.RuntimeID))
		}
	}
	if head.WorkspaceID != "" {
		if !cred.Allows(head.WorkspaceID) {
			return "", http.StatusForbidden
		}
		return head.WorkspaceID, 0
	}
	if workspaceID := workspacePath(r.URL.Path); workspaceID != "" {
		if !cred.Allows(workspaceID) {
			return "", http.StatusForbidden
		}
		return workspaceID, 0
	}
	if runtimeID := runtimePath(r.URL.Path); runtimeID != "" {
		workspaceID, status := s.workspaceForRuntime(cred, runtimeID)
		if status == 0 {
			return workspaceID, 0
		}
		if heartbeat {
			return "", status
		}
	}
	if taskID := taskPathID(r.URL.Path); taskID != "" {
		if entry, ok := s.reg.Get(taskID); ok {
			if !cred.Allows(entry.WorkspaceID) {
				return "", http.StatusForbidden
			}
			return entry.WorkspaceID, 0
		}
	}
	if head.RuntimeID != "" {
		workspaceID, status := s.workspaceForRuntime(cred, head.RuntimeID)
		if status == 0 {
			return workspaceID, 0
		}
		if heartbeat {
			return "", status
		}
	}
	for _, runtimeID := range head.RuntimeIDs {
		if workspaceID, status := s.workspaceForRuntime(cred, runtimeID); status == 0 {
			return workspaceID, 0
		}
	}
	if len(head.RuntimeIDs) > 0 && r.URL.Path == "/api/daemon/tasks/claim" {
		// A claim whose runtimes are all unknown must not be filed under the
		// first served workspace: that would bind the runtime there and stop
		// the daemon from re-registering. The handler answers an empty claim.
		return "", http.StatusNotFound
	}
	// The legacy per-runtime claim names its runtime in the path; the
	// runtimePath branch above already handled it, but keep this for a shape
	// the parser recognises without a runtime path.
	if shape := claimPath(r.URL.Path); shape != "" && shape != "-" {
		if workspaceID, status := s.workspaceForRuntime(cred, shape); status == 0 {
			return workspaceID, 0
		}
	}
	return first, 0
}

// peekJSONBody reads a small JSON body and puts it back for the downstream
// handler. A body with an unknown length (a chunked request through the
// ingress) is still peeked: the daemon's register and heartbeat bodies name
// the workspace/runtime there, and dropping the hint would file the request
// under the first served workspace. A body larger than the inspection cap is
// restored in front of its unread remainder so it still streams verbatim.
func peekJSONBody(r *http.Request) []byte {
	if r.Body == nil || r.ContentLength > maxInspectBody {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInspectBody+1))
	if err != nil {
		r.Body = io.NopCloser(bytes.NewReader(raw))
		return nil
	}
	if len(raw) > maxInspectBody {
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(raw), r.Body))
		return nil
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.ContentLength = int64(len(raw))
	return raw
}

func workspacePath(path string) string {
	for _, prefix := range []string{"/api/daemon/workspaces/", "/api/workspaces/"} {
		rest, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		part := strings.SplitN(rest, "/", 2)[0]
		if part != "" {
			return part
		}
	}
	return ""
}

func runtimePath(path string) string {
	rest, ok := strings.CutPrefix(path, "/api/daemon/runtimes/")
	if !ok {
		return ""
	}
	return strings.SplitN(rest, "/", 2)[0]
}

func taskPathID(path string) string {
	rest, ok := strings.CutPrefix(path, "/api/daemon/tasks/")
	if !ok {
		return ""
	}
	return strings.SplitN(rest, "/", 2)[0]
}
