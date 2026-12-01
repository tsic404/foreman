package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"sort"
	"time"

	"github.com/tsic404/foreman/internal/daemonauth"
)

// A model list request is one question about a runtime row, but the row is an
// aggregate of every daemon that registered the same (provider, profile_id).
// The server hands the question to exactly one of them through its heartbeat
// answer; Foreman fans it out to every online backing daemon, collects the
// per-daemon reports and answers the server with one merged list.
//
// The server's pending request is identified by the id in
// pending_model_list. Foreman keeps that id for the triggering daemon and
// injects the same id into the other backers' next heartbeat answer; their
// results are local (they only feed the merge), and exactly one merged result
// is posted upstream with the original id.

const (
	defaultModelRoundTimeout  = 50 * time.Second
	defaultModelDoneRetention = 5 * time.Minute
	// A backer whose injection may have been lost is retried on a later
	// heartbeat, but not on every 15s beat: one discovery is normally running.
	modelInjectionRetry = 20 * time.Second
)

type modelRound struct {
	workspaceID string
	runtimeID   string
	requestID   string
	identity    Identity
	expected    map[string]struct{}
	results     map[string]json.RawMessage
	injected    map[string]time.Time
}

// handleModelResult serves /api/daemon/runtimes/{rid}/models/{req}/result.
// A report belonging to an active fan-out round is stored and answered 200
// locally; otherwise the report is a normal upstream report and is forwarded.
func (s *Server) handleModelResult(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential, runtimeID, requestID string) {
	if r.ContentLength > maxInspectBody {
		// A catalog too large to inspect still belongs to a live request. Let
		// the transparent path forward it; the server's request completes from
		// that daemon's list, which is the pre-fan-out behaviour.
		s.handleForward(w, r, cred)
		return
	}
	body, ok := s.readBody(w, r, maxInspectBody)
	if !ok {
		return
	}
	// Every report feeds the daemon's own model matrix, round or not. The
	// update is held-only so a report that crosses a deregister cannot add the
	// departed runtime back.
	held := s.reg.DaemonHoldsRuntime(cred.DaemonID, runtimeID)
	s.observeModelResult(cred, runtimeID, body)

	key := modelRoundKey(cred.WorkspaceID, runtimeID)
	s.modelMu.Lock()
	round := s.modelRounds[key]
	if round != nil && round.requestID == requestID {
		if held {
			if _, reported := round.results[cred.DaemonID]; !reported {
				round.results[cred.DaemonID] = append(json.RawMessage(nil), body...)
				round.expected[cred.DaemonID] = struct{}{}
			}
		} else {
			// The daemon left the aggregate after the round started; its
			// catalog must not be advertised for the shared runtime.
			delete(round.expected, cred.DaemonID)
		}
		complete := true
		for daemonID := range round.expected {
			if _, reported := round.results[daemonID]; !reported {
				complete = false
				break
			}
		}
		s.modelMu.Unlock()
		if complete {
			go s.finishModelRound(cred.WorkspaceID, runtimeID, requestID)
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	if until, ok := s.modelDone[modelDoneKey(cred.WorkspaceID, runtimeID, requestID)]; ok && s.now().Before(until) {
		s.modelMu.Unlock()
		// A late report from a finished round must not overwrite the merged
		// upstream list with one daemon's list.
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	s.modelMu.Unlock()

	// Not part of a round (for example a report that was already in flight
	// when Foreman restarted): keep the transparent path.
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	s.handleForward(w, r, cred)
}

// startModelRound registers the pending model list request for a runtime and
// snapshots its online backers. A newer request for the same runtime
// supersedes an older one.
func (s *Server) startModelRound(cred daemonauth.Credential, runtimeID, requestID string) {
	identity, ok := s.identities[cred.WorkspaceID]
	if !ok {
		return
	}
	backers := s.reg.OnlineBackersOfRuntime(runtimeID)
	expected := make(map[string]struct{}, len(backers)+1)
	for _, daemonID := range backers {
		expected[daemonID] = struct{}{}
	}
	expected[cred.DaemonID] = struct{}{}

	key := modelRoundKey(cred.WorkspaceID, runtimeID)
	var superseded *modelRound
	s.modelMu.Lock()
	if old := s.modelRounds[key]; old != nil {
		if old.requestID == requestID {
			s.modelMu.Unlock()
			return
		}
		// A newer server request for the same runtime supersedes the running
		// round. Finish the old one with what it has instead of dropping it:
		// its server-side request is already in "running" and would otherwise
		// wait out the 60s running timeout.
		delete(s.modelRounds, key)
		s.modelDone[modelDoneKey(old.workspaceID, old.runtimeID, old.requestID)] = s.now().Add(defaultModelDoneRetention)
		superseded = old
	}
	round := &modelRound{
		workspaceID: cred.WorkspaceID,
		runtimeID:   runtimeID,
		requestID:   requestID,
		identity:    identity,
		expected:    expected,
		results:     make(map[string]json.RawMessage, len(expected)),
		injected:    map[string]time.Time{cred.DaemonID: s.now()},
	}
	s.modelRounds[key] = round
	s.pruneModelDoneLocked()
	s.modelMu.Unlock()
	if superseded != nil {
		go s.sendModelRound(superseded)
	}

	timeout := s.modelRoundTimeout
	if timeout <= 0 {
		timeout = defaultModelRoundTimeout
	}
	time.AfterFunc(timeout, func() {
		s.finishModelRound(cred.WorkspaceID, runtimeID, requestID)
	})
}

// modelRoundResponse inspects one heartbeat answer. The daemon that receives
// the server's pending request starts a round; every other backer gets the
// round's id injected while it has not reported yet.
func (s *Server) modelRoundResponse(cred daemonauth.Credential, requestBody, responseBody []byte) []byte {
	if len(requestBody) == 0 || len(responseBody) == 0 {
		return responseBody
	}
	var req struct {
		RuntimeID string `json:"runtime_id"`
	}
	if json.Unmarshal(requestBody, &req) != nil || req.RuntimeID == "" {
		return responseBody
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(responseBody, &fields) != nil {
		return responseBody
	}
	if fields == nil {
		fields = map[string]json.RawMessage{}
	}
	if raw, ok := fields["pending_model_list"]; ok {
		var pending struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &pending) == nil && pending.ID != "" {
			s.startModelRound(cred, req.RuntimeID, pending.ID)
			return responseBody
		}
	}
	s.modelMu.Lock()
	round := s.modelRounds[modelRoundKey(cred.WorkspaceID, req.RuntimeID)]
	inject := ""
	if round != nil {
		if _, reported := round.results[cred.DaemonID]; !reported {
			now := s.now()
			last, injected := round.injected[cred.DaemonID]
			if !injected || now.Sub(last) >= modelInjectionRetry {
				inject = round.requestID
				round.injected[cred.DaemonID] = now
			}
		}
	}
	s.modelMu.Unlock()
	if inject == "" {
		return responseBody
	}
	fields["pending_model_list"] = mustJSON(map[string]string{"id": inject})
	encoded, err := json.Marshal(fields)
	if err != nil {
		return responseBody
	}
	return encoded
}

// finishModelRound merges the collected reports and posts exactly one result
// upstream. It is idempotent: the timer and the last report may race.
func (s *Server) finishModelRound(workspaceID, runtimeID, requestID string) {
	key := modelRoundKey(workspaceID, runtimeID)
	s.modelMu.Lock()
	round := s.modelRounds[key]
	if round == nil || round.requestID != requestID {
		s.modelMu.Unlock()
		return
	}
	delete(s.modelRounds, key)
	s.modelDone[modelDoneKey(workspaceID, runtimeID, requestID)] = s.now().Add(defaultModelDoneRetention)
	s.pruneModelDoneLocked()
	s.modelMu.Unlock()

	s.sendModelRound(round)
}

// sendModelRound merges one round's collected reports and answers the
// server's pending request exactly once. The round is already detached from
// the live map, so its result map is immutable here.
func (s *Server) sendModelRound(round *modelRound) {
	ids := make([]string, 0, len(round.results))
	for daemonID := range round.results {
		ids = append(ids, daemonID)
	}
	sort.Strings(ids)
	results := make([]json.RawMessage, 0, len(ids))
	for _, daemonID := range ids {
		results = append(results, round.results[daemonID])
	}
	merged := mergeModelResults(results)
	runtimeID, requestID, identity := round.runtimeID, round.requestID, round.identity
	path := "/api/daemon/runtimes/" + url.PathEscape(runtimeID) +
		"/models/" + url.PathEscape(requestID) + "/result"
	// The server's running request expires 60s after it was popped; the round
	// itself is bounded at 50s, so the final answer gets a short window. Retry
	// a transient 5xx once: the server's store can fail independently of the
	// merge, and the daemons' reports were already answered 200 locally.
	var code int
	var raw []byte
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Second)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		code, raw, err = s.upstream.doOnce(ctx, identity,
			http.MethodPost, path, merged)
		cancel()
		if err == nil && code >= 200 && code < 300 {
			s.log.Info("model list merged", "runtime_id", runtimeID,
				"request_id", requestID, "reports", len(results))
			return
		}
		if err == nil && code >= 400 && code < 500 &&
			code != http.StatusRequestTimeout && code != http.StatusTooManyRequests && code != http.StatusUnauthorized {
			s.log.Warn("merged model list rejected", "runtime_id", runtimeID,
				"request_id", requestID, "status", code, "body", truncateForLog(raw))
			return
		}
	}
	s.log.Warn("merged model list failed", "runtime_id", runtimeID,
		"request_id", requestID, "status", code, "err", err, "body", truncateForLog(raw))
}

func (s *Server) pruneModelDoneLocked() {
	now := s.now()
	for key, until := range s.modelDone {
		if now.After(until) {
			delete(s.modelDone, key)
		}
	}
}

type modelUnavailable struct {
	id  string
	raw json.RawMessage
}

type modelListWire struct {
	Status      string            `json:"status"`
	Models      []json.RawMessage `json:"models"`
	Supported   *bool             `json:"supported"`
	Unavailable []json.RawMessage `json:"unavailable_models"`
	Fallback    bool              `json:"fallback"`
	Error       string            `json:"error"`
}

// mergeModelResults answers the server's one question with the union of the
// backing daemons' lists. Model entries are kept verbatim and deduplicated by
// id (one runtime row has one provider); a model any daemon can run is
// selectable and removed from the advisory unavailable list, so the server's
// disjointness invariant holds. Selection support is the AND of the reports
// (the provider-level capability is the same across one runtime row), a
// fallback catalog anywhere makes the whole union non-authoritative, and a
// completed report anywhere makes the answer completed.
func mergeModelResults(results []json.RawMessage) []byte {
	models := make([]json.RawMessage, 0)
	unavailable := make([]modelUnavailable, 0)
	seenModels := map[string]bool{}
	seenUnavailable := map[string]bool{}
	supported := true
	fallback := false
	completed := false
	errMsg := ""
	for _, raw := range results {
		var report modelListWire
		if json.Unmarshal(raw, &report) != nil {
			continue
		}
		if report.Status != "completed" {
			if report.Error != "" && errMsg == "" {
				errMsg = report.Error
			}
			continue
		}
		completed = true
		if report.Supported != nil && !*report.Supported {
			supported = false
		}
		if report.Fallback {
			fallback = true
		}
		for _, model := range report.Models {
			var meta struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(model, &meta) != nil || meta.ID == "" {
				continue
			}
			// One runtime row has one provider, so the model id is the
			// identity. Keeping the first report also keeps the merge
			// deterministic (results are fed in sorted daemon order).
			if seenModels[meta.ID] {
				continue
			}
			seenModels[meta.ID] = true
			models = append(models, model)
		}
		for _, model := range report.Unavailable {
			var meta struct {
				ID string `json:"id"`
			}
			if json.Unmarshal(model, &meta) != nil || meta.ID == "" {
				continue
			}
			if seenUnavailable[meta.ID] {
				continue
			}
			seenUnavailable[meta.ID] = true
			unavailable = append(unavailable, modelUnavailable{id: meta.ID, raw: model})
		}
	}
	status := "failed"
	if completed {
		status = "completed"
	} else if errMsg == "" {
		errMsg = "no daemon answered the model list"
	}
	out := map[string]any{
		"status":    status,
		"models":    models,
		"supported": supported,
		"fallback":  fallback,
	}
	// The server's contract makes models and unavailable_models disjoint.
	// A model one backing daemon can run is selectable (dispatch routes it to
	// that daemon), so it must not be repeated in the advisory list.
	advisory := make([]json.RawMessage, 0, len(unavailable))
	for _, model := range unavailable {
		if seenModels[model.id] {
			continue
		}
		advisory = append(advisory, model.raw)
	}
	if len(advisory) > 0 {
		out["unavailable_models"] = advisory
	}
	if status == "failed" {
		out["error"] = errMsg
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return []byte(`{"status":"failed","models":[],"error":"merge failed"}`)
	}
	return encoded
}

func modelRoundKey(workspaceID, runtimeID string) string {
	return workspaceID + "\x00" + runtimeID
}

func modelDoneKey(workspaceID, runtimeID, requestID string) string {
	return workspaceID + "\x00" + runtimeID + "\x00" + requestID
}
