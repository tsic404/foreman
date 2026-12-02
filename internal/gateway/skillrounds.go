package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/tsic404/foreman/internal/daemonauth"
)

// A local-skill inventory request is one question about a runtime row, and the
// row is an aggregate of every daemon that registered the same (provider,
// profile_id). The server hands the question to exactly one of them through
// its heartbeat answer; Foreman fans it out to every online backing daemon,
// collects the per-daemon inventories and answers the server with one merged
// union.
//
// The request is identified by the id in pending_local_skills. Foreman keeps
// that id for the triggering daemon and injects the same id into the other
// backers' next heartbeat answer; their reports are local (they only feed the
// merge), and exactly one merged result is posted upstream with the original
// id.
//
// Local-skill *imports* stay single-consumer: an import installs a skill on
// the machine that answers, so fanning it out would install it everywhere.

const (
	defaultSkillRoundTimeout  = 50 * time.Second
	defaultSkillDoneRetention = 5 * time.Minute
	// A backer whose injection may have been lost is retried on a later
	// heartbeat, but not on every beat.
	skillInjectionRetry = 20 * time.Second
)

type skillRound struct {
	workspaceID string
	runtimeID   string
	requestID   string
	identity    Identity
	expected    map[string]struct{}
	results     map[string]json.RawMessage
	injected    map[string]time.Time
}

// localSkillListPath recognizes /api/daemon/runtimes/{rid}/local-skills/{req}/result.
func localSkillListPath(path string) (runtimeID, requestID string, ok bool) {
	rest, found := strings.CutPrefix(path, "/api/daemon/runtimes/")
	if !found {
		return "", "", false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 4 || parts[0] == "" || parts[1] != "local-skills" || parts[2] == "" || parts[3] != "result" {
		return "", "", false
	}
	return parts[0], parts[2], true
}

// handleLocalSkillList serves the inventory report. A report belonging to an
// active fan-out round is stored and answered locally; otherwise it is a
// normal upstream report and is forwarded.
func (s *Server) handleLocalSkillList(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential, workspaceID, runtimeID, requestID string) {
	if r.ContentLength > maxInspectBody {
		// An inventory too large to inspect still belongs to a live request;
		// the transparent path completes it from that daemon's list.
		s.handleForward(w, r, cred, workspaceID)
		return
	}
	body, ok := s.readBody(w, r, maxInspectBody)
	if !ok {
		return
	}
	daemonID := daemonKey(cred.DaemonID, workspaceID)

	key := skillRoundKey(workspaceID, runtimeID)
	s.skillMu.Lock()
	round := s.skillRounds[key]
	if round != nil && round.requestID == requestID {
		if s.reg.DaemonHoldsRuntime(daemonID, runtimeID) {
			if _, reported := round.results[daemonID]; !reported {
				round.results[daemonID] = append(json.RawMessage(nil), body...)
				round.expected[daemonID] = struct{}{}
			}
		} else {
			// The daemon left the aggregate after the round started; its
			// inventory must not be advertised for the shared runtime.
			delete(round.expected, daemonID)
		}
		complete := true
		for expected := range round.expected {
			if _, reported := round.results[expected]; !reported {
				complete = false
				break
			}
		}
		s.skillMu.Unlock()
		if complete {
			go s.finishSkillRound(workspaceID, runtimeID, requestID)
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	if until, done := s.skillDone[skillDoneKey(workspaceID, runtimeID, requestID)]; done && s.now().Before(until) {
		s.skillMu.Unlock()
		// A late report from a finished round must not overwrite the merged
		// upstream inventory with one daemon's list.
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	s.skillMu.Unlock()

	// Not part of a round (a report already in flight when Foreman
	// restarted): keep the transparent path.
	s.handleForward(w, r, cred, workspaceID)
}

// startSkillRound registers the pending inventory request and snapshots its
// online backers. A newer request for the same runtime supersedes an older one.
func (s *Server) startSkillRound(cred daemonauth.Credential, workspaceID, runtimeID, requestID string) {
	identity, ok := s.identities[workspaceID]
	if !ok {
		return
	}
	backers := s.reg.OnlineBackersOfRuntime(runtimeID)
	expected := make(map[string]struct{}, len(backers)+1)
	for _, daemonID := range backers {
		expected[daemonID] = struct{}{}
	}
	trigger := daemonKey(cred.DaemonID, workspaceID)
	expected[trigger] = struct{}{}

	key := skillRoundKey(workspaceID, runtimeID)
	var superseded *skillRound
	s.skillMu.Lock()
	if old := s.skillRounds[key]; old != nil {
		if old.requestID == requestID {
			s.skillMu.Unlock()
			return
		}
		delete(s.skillRounds, key)
		s.skillDone[skillDoneKey(old.workspaceID, old.runtimeID, old.requestID)] = s.now().Add(defaultSkillDoneRetention)
		superseded = old
	}
	round := &skillRound{
		workspaceID: workspaceID,
		runtimeID:   runtimeID,
		requestID:   requestID,
		identity:    identity,
		expected:    expected,
		results:     make(map[string]json.RawMessage, len(expected)),
		injected:    map[string]time.Time{trigger: s.now()},
	}
	s.skillRounds[key] = round
	s.pruneSkillDoneLocked()
	s.skillMu.Unlock()
	if superseded != nil {
		go s.sendSkillRound(superseded)
	}

	timeout := s.skillRoundTimeout
	if timeout <= 0 {
		timeout = defaultSkillRoundTimeout
	}
	time.AfterFunc(timeout, func() {
		s.finishSkillRound(workspaceID, runtimeID, requestID)
	})
}

// skillInjection answers the round's request id when this daemon still owes a
// report.
func (s *Server) skillInjection(cred daemonauth.Credential, workspaceID, runtimeID string) string {
	s.skillMu.Lock()
	defer s.skillMu.Unlock()
	round := s.skillRounds[skillRoundKey(workspaceID, runtimeID)]
	if round == nil {
		return ""
	}
	daemonID := daemonKey(cred.DaemonID, workspaceID)
	if _, reported := round.results[daemonID]; reported {
		return ""
	}
	now := s.now()
	if last, injected := round.injected[daemonID]; injected && now.Sub(last) < skillInjectionRetry {
		return ""
	}
	round.injected[daemonID] = now
	return round.requestID
}

// finishSkillRound merges the collected inventories and posts exactly one
// result upstream. It is idempotent: the timer and the last report may race.
func (s *Server) finishSkillRound(workspaceID, runtimeID, requestID string) {
	key := skillRoundKey(workspaceID, runtimeID)
	s.skillMu.Lock()
	round := s.skillRounds[key]
	if round == nil || round.requestID != requestID {
		s.skillMu.Unlock()
		return
	}
	delete(s.skillRounds, key)
	s.skillDone[skillDoneKey(workspaceID, runtimeID, requestID)] = s.now().Add(defaultSkillDoneRetention)
	s.pruneSkillDoneLocked()
	s.skillMu.Unlock()

	s.sendSkillRound(round)
}

func (s *Server) sendSkillRound(round *skillRound) {
	ids := make([]string, 0, len(round.results))
	for daemonID := range round.results {
		ids = append(ids, daemonID)
	}
	sort.Strings(ids)
	results := make([]json.RawMessage, 0, len(ids))
	for _, daemonID := range ids {
		results = append(results, round.results[daemonID])
	}
	merged := mergeSkillResults(results)
	runtimeID, requestID, identity := round.runtimeID, round.requestID, round.identity
	path := "/api/daemon/runtimes/" + url.PathEscape(runtimeID) +
		"/local-skills/" + url.PathEscape(requestID) + "/result"
	// The server's request expires 60s after it was popped; the round is
	// bounded at 50s. Retry a transient 5xx once.
	var code int
	var raw []byte
	var err error
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Second)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		code, raw, err = s.upstream.doOnce(ctx, identity, http.MethodPost, path, merged)
		cancel()
		if err == nil && code >= 200 && code < 300 {
			s.log.Info("local skills merged", "runtime_id", runtimeID,
				"request_id", requestID, "reports", len(results))
			return
		}
		if err == nil && code >= 400 && code < 500 &&
			code != http.StatusRequestTimeout && code != http.StatusTooManyRequests && code != http.StatusUnauthorized {
			s.log.Warn("merged local skills rejected", "runtime_id", runtimeID,
				"request_id", requestID, "status", code, "body", truncateForLog(raw))
			return
		}
	}
	s.log.Warn("merged local skills failed", "runtime_id", runtimeID,
		"request_id", requestID, "status", code, "err", err, "body", truncateForLog(raw))
}

// mergeSkillResults unions the per-daemon inventories. A skill is identified
// by its key and an MCP server by its name; the capability flags are the
// conservative AND, so a row that mixes a supporting and a non-supporting
// daemon never advertises what one of them cannot provide.
func mergeSkillResults(results []json.RawMessage) []byte {
	var (
		skills       []json.RawMessage
		mcpServers   []json.RawMessage
		seenSkills   = map[string]bool{}
		seenMCPServ  = map[string]bool{}
		supported    = true
		mcpSupported = true
		completed    = false
		errMsg       string
	)
	for _, raw := range results {
		var report struct {
			Status       string            `json:"status"`
			Skills       []json.RawMessage `json:"skills"`
			Supported    *bool             `json:"supported"`
			McpServers   []json.RawMessage `json:"mcp_servers"`
			McpSupported *bool             `json:"mcp_supported"`
			Error        string            `json:"error"`
		}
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
		if report.McpSupported != nil && !*report.McpSupported {
			mcpSupported = false
		}
		for _, skill := range report.Skills {
			if key := localSkillKey(skill); key != "" && !seenSkills[key] {
				seenSkills[key] = true
				skills = append(skills, skill)
			}
		}
		for _, server := range report.McpServers {
			if key := localMCPServerKey(server); key != "" && !seenMCPServ[key] {
				seenMCPServ[key] = true
				mcpServers = append(mcpServers, server)
			}
		}
	}
	status := "failed"
	if completed {
		status = "completed"
	} else if errMsg == "" {
		errMsg = "no daemon answered the local skill list"
	}
	out := map[string]any{
		"status":        status,
		"skills":        skills,
		"supported":     supported,
		"mcp_servers":   mcpServers,
		"mcp_supported": mcpSupported,
	}
	if status == "failed" {
		out["error"] = errMsg
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return []byte(`{"status":"failed","error":"merge failed"}`)
	}
	return encoded
}

func localSkillKey(raw json.RawMessage) string {
	var meta struct {
		Key string `json:"key"`
	}
	if json.Unmarshal(raw, &meta) != nil {
		return ""
	}
	return meta.Key
}

func localMCPServerKey(raw json.RawMessage) string {
	var meta struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &meta) != nil {
		return ""
	}
	return meta.Name
}

func (s *Server) pruneSkillDoneLocked() {
	now := s.now()
	for key, until := range s.skillDone {
		if now.After(until) {
			delete(s.skillDone, key)
		}
	}
}

func skillRoundKey(workspaceID, runtimeID string) string {
	return workspaceID + "\x00" + runtimeID
}

func skillDoneKey(workspaceID, runtimeID, requestID string) string {
	return workspaceID + "\x00" + runtimeID + "\x00" + requestID
}
