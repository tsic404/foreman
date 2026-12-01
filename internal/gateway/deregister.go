package gateway

import (
	"encoding/json"
	"net/http"

	"github.com/tsic404/foreman/internal/daemonauth"
)

// handleDeregister decrements the aggregate before the upstream sees anything.
//
// The upstream runtime row is shared by every daemon that registered the same
// (provider, profile_id). Forwarding one daemon's deregister would take the
// row offline while the other daemons still serve it. Foreman keeps the local
// per-daemon runtime set, releases the leaving daemon's tasks, and forwards a
// deregister only for the runtimes that no online daemon holds any more.
func (s *Server) handleDeregister(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential) {
	identity, served := s.identities[cred.WorkspaceID]
	if !served {
		writeError(w, http.StatusBadGateway, "workspace is not served")
		return
	}
	body, ok := s.readBody(w, r, maxInspectBody)
	if !ok {
		return
	}
	var req struct {
		RuntimeIDs     []string                   `json:"runtime_ids"`
		OfflineReasons map[string]json.RawMessage `json:"offline_reasons"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid deregister body")
			return
		}
	}

	daemon, known := s.reg.RemoveDaemonRuntimes(cred.DaemonID, req.RuntimeIDs)
	for _, runtimeID := range req.RuntimeIDs {
		s.disp.RuntimeGone(cred.DaemonID, runtimeID)
	}
	if !known || !daemon.Online {
		// A daemon with no declared runtimes is leaving entirely.
		s.reg.SetDaemonOffline(cred.DaemonID)
		s.disp.DaemonOffline(cred.DaemonID)
	}

	forward := make([]string, 0, len(req.RuntimeIDs))
	seen := make(map[string]struct{}, len(req.RuntimeIDs))
	for _, runtimeID := range req.RuntimeIDs {
		if runtimeID == "" {
			continue
		}
		if _, duplicate := seen[runtimeID]; duplicate {
			continue
		}
		seen[runtimeID] = struct{}{}
		if len(s.reg.OnlineBackersOfRuntime(runtimeID)) == 0 {
			forward = append(forward, runtimeID)
		}
	}
	if len(forward) == 0 {
		s.log.Info("daemon.deregistered_partial", "daemon_id", cred.DaemonID,
			"workspace_id", cred.WorkspaceID, "runtime_ids", req.RuntimeIDs,
			"remaining", daemon.Runtimes, "online", daemon.Online)
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}

	payload := map[string]any{"runtime_ids": forward}
	if len(req.OfflineReasons) > 0 {
		reasons := make(map[string]json.RawMessage, len(forward))
		for _, runtimeID := range forward {
			if reason, ok := req.OfflineReasons[runtimeID]; ok {
				reasons[runtimeID] = reason
			}
		}
		if len(reasons) > 0 {
			payload["offline_reasons"] = reasons
		}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "deregister encode failed")
		return
	}
	code, raw, err := s.upstream.doOnce(r.Context(), identity, http.MethodPost,
		"/api/daemon/deregister", encoded)
	if err != nil {
		s.log.Warn("deregister forward failed", "daemon_id", cred.DaemonID,
			"runtime_ids", forward, "err", err)
		writeError(w, http.StatusBadGateway, "upstream unavailable")
		return
	}
	s.log.Info("daemon.deregistered", "daemon_id", cred.DaemonID,
		"workspace_id", cred.WorkspaceID, "runtime_ids", forward,
		"remaining", daemon.Runtimes, "online", daemon.Online)
	writeRaw(w, code, raw)
}
