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
// per-(daemon, workspace) runtime set, releases the leaving daemon's tasks,
// and forwards a deregister only for the runtimes that no online daemon holds
// any more. A daemon serving several workspaces sends one request; the
// runtimes are grouped by workspace so each upstream identity is used.
func (s *Server) handleDeregister(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential) {
	if len(cred.Workspaces) == 0 {
		writeError(w, http.StatusForbidden, "daemon credential has no workspace")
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
	if len(req.RuntimeIDs) == 0 {
		for _, workspaceID := range cred.Workspaces {
			daemonID := daemonKey(cred.DaemonID, workspaceID)
			s.reg.SetDaemonOffline(daemonID)
			s.disp.DaemonOffline(r.Context(), daemonID)
		}
		s.log.Info("daemon.deregistered_all", "daemon_id", cred.DaemonID,
			"workspaces", cred.Workspaces)
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}

	first := cred.Workspaces[0]
	groups := make(map[string][]string, len(cred.Workspaces))
	order := make([]string, 0, len(cred.Workspaces))
	for _, runtimeID := range req.RuntimeIDs {
		workspaceID, status := s.workspaceForRuntime(cred, runtimeID)
		if status != 0 {
			workspaceID = first
		}
		if _, seen := groups[workspaceID]; !seen {
			order = append(order, workspaceID)
		}
		groups[workspaceID] = append(groups[workspaceID], runtimeID)
	}

	failed := false
	for _, workspaceID := range order {
		runtimeIDs := groups[workspaceID]
		daemonID := daemonKey(cred.DaemonID, workspaceID)
		daemon, known := s.reg.RemoveDaemonRuntimes(daemonID, runtimeIDs)
		for _, runtimeID := range runtimeIDs {
			s.disp.RuntimeGone(r.Context(), daemonID, runtimeID)
		}
		if !known || !daemon.Online {
			s.reg.SetDaemonOffline(daemonID)
			s.disp.DaemonOffline(r.Context(), daemonID)
		}

		forward := make([]string, 0, len(runtimeIDs))
		seen := make(map[string]struct{}, len(runtimeIDs))
		for _, runtimeID := range runtimeIDs {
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
			s.log.Info("daemon.deregistered_partial", "daemon_id", daemonID,
				"workspace_id", workspaceID, "runtime_ids", runtimeIDs,
				"remaining", daemon.Runtimes, "online", daemon.Online)
			continue
		}
		identity, served := s.identities[workspaceID]
		if !served {
			failed = true
			continue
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
		if err != nil || code < 200 || code >= 300 {
			failed = true
			s.log.Warn("deregister forward failed", "daemon_id", daemonID,
				"workspace_id", workspaceID, "runtime_ids", forward,
				"status", code, "err", err, "body", truncateForLog(raw))
			continue
		}
		s.log.Info("daemon.deregistered", "daemon_id", daemonID,
			"workspace_id", workspaceID, "runtime_ids", forward,
			"remaining", daemon.Runtimes, "online", daemon.Online)
	}
	// A runtime id can sit on several of this daemon's rows, one per workspace
	// id the server exposes. The identity it resolves to names one row; drop it
	// from the rest as well so the deregistration is not half-applied and the
	// work bound to those rows is released.
	for _, runtimeID := range req.RuntimeIDs {
		if runtimeID == "" {
			continue
		}
		for _, workspaceID := range cred.Workspaces {
			daemonID := daemonKey(cred.DaemonID, workspaceID)
			daemon, ok := s.reg.Daemon(daemonID)
			if !ok || !daemon.HoldsRuntime(runtimeID) {
				continue
			}
			s.reg.RemoveDaemonRuntimes(daemonID, []string{runtimeID})
			s.disp.RuntimeGone(r.Context(), daemonID, runtimeID)
		}
	}
	if failed {
		writeError(w, http.StatusBadGateway, "deregister failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
