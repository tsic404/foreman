package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tsic404/foreman/internal/daemonauth"
	"github.com/tsic404/foreman/internal/dispatch"
	"github.com/tsic404/foreman/internal/registry"
)

// Metrics is the gateway's observability seam.
type Metrics interface {
	Forward(endpoint string, code int, d time.Duration)
	AuthFailure(reason string)
}

type noopMetrics struct{}

func (noopMetrics) Forward(string, int, time.Duration) {}
func (noopMetrics) AuthFailure(string)                 {}

// Options are the gateway server's dependencies.
type Options struct {
	Credentials    *daemonauth.Store
	Upstream       *Upstream
	Identities     map[string]Identity
	WorkspaceNames map[string]string
	DeviceName     string
	DaemonWS       bool
	Registry       *registry.Registry
	Dispatcher     *dispatch.Dispatcher
	Metrics        Metrics
	Logger         *slog.Logger
}

// Server is the daemon-facing HTTP handler.
type Server struct {
	creds          *daemonauth.Store
	upstream       *Upstream
	identities     map[string]Identity
	workspaceNames map[string]string
	deviceName     string
	daemonWS       bool
	reg            *registry.Registry
	disp           *dispatch.Dispatcher
	metrics        Metrics
	log            *slog.Logger
	now            func() time.Time

	// Model list fan-out state. The upstream runtime row is an aggregate of
	// every daemon that registered the same (provider, profile_id); one model
	// list question is answered with the union of their reports.
	modelMu           sync.Mutex
	modelRounds       map[string]*modelRound
	modelDone         map[string]time.Time
	modelRoundTimeout time.Duration

	// updateMu guards the CLI update replay. The server pops a pending_update
	// per heartbeat, so on a shared runtime row only the first backer to beat
	// would ever see it; Foreman replays the payload to the rest.
	updateMu     sync.Mutex
	updateRounds map[string]*updateRound

	// skillMu guards the local-skill inventory fan-out, which follows the
	// model-list round: the server asks one backer, Foreman asks them all and
	// merges the union.
	skillMu           sync.Mutex
	skillRounds       map[string]*skillRound
	skillDone         map[string]time.Time
	skillRoundTimeout time.Duration

	// wsSinkMu guards the websocket clients that can receive a task nudge. A
	// claim reaches the local queue after the server's own task_available has
	// already been relayed to the daemon, so without this nudge the daemon
	// wakes up, finds nothing here, and sleeps a whole poll interval.
	wsSinkMu sync.Mutex
	wsSinks  map[*wsBridge]struct{}
}

// New builds the daemon face.
func New(opts Options) *Server {
	identities := make(map[string]Identity, len(opts.Identities))
	for workspaceID, id := range opts.Identities {
		identities[workspaceID] = id
	}
	names := make(map[string]string, len(opts.WorkspaceNames))
	for workspaceID, name := range opts.WorkspaceNames {
		names[workspaceID] = name
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	metrics := opts.Metrics
	if metrics == nil {
		metrics = noopMetrics{}
	}
	return &Server{
		creds:          opts.Credentials,
		upstream:       opts.Upstream,
		identities:     identities,
		workspaceNames: names,
		deviceName:     opts.DeviceName,
		daemonWS:       opts.DaemonWS,
		reg:            opts.Registry,
		disp:           opts.Dispatcher,
		metrics:        metrics,
		log:            log.With("component", "gateway"),
		now:            time.Now,

		modelRounds:       make(map[string]*modelRound),
		modelDone:         make(map[string]time.Time),
		modelRoundTimeout: defaultModelRoundTimeout,
		updateRounds:      make(map[string]*updateRound),
		skillRounds:       make(map[string]*skillRound),
		skillDone:         make(map[string]time.Time),
		skillRoundTimeout: defaultSkillRoundTimeout,
		wsSinks:           make(map[*wsBridge]struct{}),
	}
}

// ServeHTTP splits the two credentials the daemon face carries:
//
//   - a Foreman daemon token is a control-plane caller: its liveness is
//     tracked, its identity is rewritten upstream, and the claim/workspace
//     answers are local;
//   - anything else (the task-scoped mat_ token the agent runs with, the
//     short-lived remote-MCP daemon token, a user PAT) is an upstream
//     credential Foreman does not own. The daemon injects
//     MULTICA_SERVER_URL=<Foreman> and MULTICA_TOKEN=<mat_> into the agent, so
//     these requests must reach the server verbatim or the agent cannot talk to
//     its own API.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/api/") {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	// The websocket push face is deliberately not proxied. Claim over the
	// daemon WS would bypass the local dispatcher, and the agent WS has no
	// part in dispatch. A daemon falls back to HTTP.
	if r.URL.Path == "/api/daemon/ws" || strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		if r.URL.Path == "/api/daemon/ws" && s.daemonWS {
			token, ok := bearerToken(r)
			if !ok {
				s.metrics.AuthFailure("missing")
				writeError(w, http.StatusUnauthorized, "authorization required")
				return
			}
			cred, err := s.creds.Verify(token)
			if err != nil {
				s.metrics.AuthFailure("invalid")
				writeError(w, http.StatusUnauthorized, "invalid token")
				return
			}
			s.handleDaemonWS(w, r, cred)
			return
		}
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	token, ok := bearerToken(r)
	if !ok {
		s.metrics.AuthFailure("missing")
		writeError(w, http.StatusUnauthorized, "authorization required")
		return
	}
	cred, err := s.creds.Verify(token)
	if err != nil {
		s.handleOpaqueForward(w, r)
		return
	}
	s.handleDaemon(w, r, cred)
}

// handleDaemon serves a request carrying a Foreman daemon credential.
func (s *Server) handleDaemon(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential) {
	if len(cred.Workspaces) == 0 {
		writeError(w, http.StatusForbidden, "daemon credential has no workspace")
		return
	}
	if r.Method == http.MethodGet && (r.URL.Path == "/api/daemon/workspaces" || r.URL.Path == "/api/workspaces") {
		// Answer exactly like the official daemon's workspace discovery: every
		// workspace the credential can reach. The daemon then registers once
		// per workspace, and each registration is forwarded under that
		// workspace's upstream identity.
		out := make([]map[string]string, 0, len(cred.Workspaces))
		for _, workspaceID := range cred.Workspaces {
			name := s.workspaceNames[workspaceID]
			if name == "" {
				name = workspaceID
			}
			out = append(out, map[string]string{"id": workspaceID, "name": name})
		}
		writeJSON(w, http.StatusOK, out)
		return
	}
	if r.Method == http.MethodPost && recoverOrphansPath(r.URL.Path) {
		// The daemon announces a restart by asking to recover the orphans of
		// a runtime row. That row is shared by every daemon behind Foreman,
		// so the upstream call is not forwarded: it would kill the other
		// daemons' in-flight runs. What this daemon lost is its own work, and
		// that is released here — a crash that the daemon restarts from
		// within the heartbeat window never expires, so nothing else would
		// ever settle those tasks.
		runtimeID := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/daemon/runtimes/"), "/")[0]
		released := s.releaseRestartedRuntime(r.Context(), cred, runtimeID)
		writeJSON(w, http.StatusOK, map[string]int{"orphaned": released, "retried": 0})
		return
	}

	workspaceID, status := s.requestWorkspace(cred, r)
	if status != 0 {
		if status == http.StatusNotFound && r.URL.Path == "/api/daemon/heartbeat" {
			// The official daemon's runtime-gone recovery matches 404 with a
			// "runtime not found" body exactly. Answering "workspace is not
			// served" instead leaves it beating a runtime this Foreman lost in
			// a restart, until its slow periodic workspace sync re-registers.
			writeError(w, http.StatusNotFound, "runtime not found")
			return
		}
		writeError(w, status, "workspace is not served")
		return
	}
	daemonID := daemonKey(cred.DaemonID, workspaceID)
	s.reg.TouchDaemon(daemonID, workspaceID, s.now())
	if capabilities := splitCapabilities(r.Header.Get("X-Client-Capabilities")); len(capabilities) > 0 {
		s.reg.SetDaemonCapabilities(daemonID, capabilities)
	}

	if r.Method == http.MethodPost {
		if runtimeID, requestID := modelResultPath(r.URL.Path); runtimeID != "" {
			s.handleModelResult(w, r, cred, workspaceID, runtimeID, requestID)
			return
		}
		if runtimeID, requestID, ok := localSkillListPath(r.URL.Path); ok {
			s.handleLocalSkillList(w, r, cred, workspaceID, runtimeID, requestID)
			return
		}
	}

	shape := claimPath(r.URL.Path)
	switch {
	case r.Method == http.MethodPost && shape != "":
		s.handleClaim(w, r, cred, shape)
	case r.Method == http.MethodPost && r.URL.Path == "/api/daemon/deregister":
		s.handleDeregister(w, r, cred)
	default:
		s.handleForward(w, r, cred, workspaceID)
	}
}

// splitCapabilities reads the daemon's comma-separated capability header.
func splitCapabilities(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" || wsOnlyCapabilities[part] {
			continue
		}
		out = append(out, part)
	}
	return out
}

// wsOnlyCapabilities never appear on Foreman's own HTTP claim. The pinned
// daemon advertises claim-poll-hints-v1 only on the WebSocket handshake, and
// Foreman does not proxy the WebSocket; letting a daemon request leak that
// value into the union Foreman presents upstream could change the claim
// answer to a shape the HTTP daemons cannot drive.
var wsOnlyCapabilities = map[string]bool{
	"claim-poll-hints-v1": true,
}

// releaseRestartedRuntime drops the work this daemon held on runtimeID when it
// announces a restart, reporting each started task upstream as failed so its
// session is not blocked by a run that will never finish. Tasks of the other
// daemons sharing the runtime row are untouched.
func (s *Server) releaseRestartedRuntime(ctx context.Context, cred daemonauth.Credential, runtimeID string) int {
	workspaceID, ok := s.reg.RuntimeWorkspace(runtimeID)
	if !ok {
		return 0
	}
	daemonID := daemonKey(cred.DaemonID, workspaceID)
	released := s.disp.RuntimeGone(ctx, daemonID, runtimeID)
	if released > 0 {
		s.log.Warn("daemon.restarted", "daemon_id", daemonID,
			"runtime_id", runtimeID, "released", released)
	}
	return released
}

// knownRuntimes keeps the ids Foreman has a registration mapping for. An id
// it has never seen is not evidence of anything and must not be recorded from
// a claim.
func (s *Server) knownRuntimes(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, known := s.reg.RuntimeWorkspace(id); known {
			out = append(out, id)
		}
	}
	return out
}

// recoverOrphansPath matches /api/daemon/runtimes/{rid}/recover-orphans.
func recoverOrphansPath(path string) bool {
	rest, ok := strings.CutPrefix(path, "/api/daemon/runtimes/")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "/")
	return len(parts) == 2 && parts[0] != "" && parts[1] == "recover-orphans"
}

// claimPath recognizes every claim shape the daemon protocol has used. The
// empty answer means "not a claim". The per-runtime shape returns its runtime
// id; the batch and alias shapes share the "-" marker.
func claimPath(path string) string {
	switch path {
	case "/api/daemon/tasks/claim", "/api/daemon/claim":
		return "-"
	}
	rest, ok := strings.CutPrefix(path, "/api/daemon/runtimes/")
	if !ok {
		return ""
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] != "tasks" || parts[2] != "claim" {
		return ""
	}
	return parts[0]
}

// handleClaim answers the daemon's claim locally from the dispatcher queues.
// shape is "-" for the batch answer ({"tasks":[...]}) or a runtime id for the
// legacy per-runtime answer ({"task":...}). A batch may name runtimes from
// several workspaces; each workspace has its own dispatcher queue and daemon
// row, so the claim is tried per workspace until one has a task.
func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential, shape string) {
	body, ok := s.readBody(w, r, maxInspectBody)
	if !ok {
		return
	}
	var req struct {
		DaemonID   string   `json:"daemon_id"`
		RuntimeIDs []string `json:"runtime_ids"`
		MaxTasks   int      `json:"max_tasks"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid claim body")
			return
		}
	}
	first := cred.Workspaces[0]
	if shape != "-" {
		req.RuntimeIDs = []string{shape}
		req.MaxTasks = 1
	}
	groups := make(map[string][]string, len(cred.Workspaces))
	order := make([]string, 0, len(cred.Workspaces))
	for _, runtimeID := range req.RuntimeIDs {
		workspaceID, status := s.workspaceForRuntime(cred, runtimeID)
		if status != 0 {
			// A runtime Foreman has not seen since its restart belongs to no
			// known workspace. Filing the claim under the first served
			// workspace would bind the runtime there and keep the daemon from
			// ever re-registering its real workspace; answer empty instead,
			// and let the 404 heartbeat drive the re-registration.
			continue
		}
		if _, seen := groups[workspaceID]; !seen {
			order = append(order, workspaceID)
		}
		groups[workspaceID] = append(groups[workspaceID], runtimeID)
	}
	if len(order) == 0 {
		order = []string{first}
	}
	// The claim is tried per workspace until one has a task. The workspaces
	// named by the claim's runtime ids come first; then every workspace the
	// credential serves, with only the runtime ids Foreman already knows. A
	// workspace can be exposed under two ids — the claim resolves to the id its
	// runtime row names while the queue holds tasks under the other — so the
	// remaining workspaces must still be tried or the alias split starves a
	// queue the daemon is allowed to serve. A raw id Foreman has never seen is
	// never named: the dispatcher would record it under this workspace and a
	// mistyped id would resolve here forever instead of being refused.
	candidates := make([]claimCandidate, 0, len(cred.Workspaces))
	named := make(map[string]bool, len(order))
	for _, workspaceID := range order {
		named[workspaceID] = true
		candidates = append(candidates, claimCandidate{workspaceID, groups[workspaceID]})
	}
	known := s.knownRuntimes(req.RuntimeIDs)
	for _, workspaceID := range cred.Workspaces {
		if named[workspaceID] {
			continue
		}
		candidates = append(candidates, claimCandidate{workspaceID, known})
	}
	for _, candidate := range candidates {
		daemonID := daemonKey(cred.DaemonID, candidate.workspaceID)
		if req.DaemonID != "" {
			s.reg.SetDeclaredID(daemonID, req.DaemonID)
		}
		delivery, err := s.disp.Deliver(r.Context(), candidate.workspaceID, daemonID, candidate.runtimeIDs, req.MaxTasks)
		if err != nil {
			s.log.Error("deliver failed", "daemon_id", daemonID,
				"workspace_id", candidate.workspaceID, "err", err)
			writeError(w, http.StatusInternalServerError, "deliver failed")
			return
		}
		if !delivery.Delivered {
			continue
		}
		if shape == "-" {
			writeRaw(w, http.StatusOK, mustJSON(map[string]any{"tasks": delivery.Tasks}))
			return
		}
		writeRaw(w, http.StatusOK, mustJSON(map[string]any{"task": delivery.Tasks[0]}))
		return
	}
	s.log.Debug("claim.empty", "daemon_id", cred.DaemonID, "runtime_ids", req.RuntimeIDs)
	if shape == "-" {
		writeRaw(w, http.StatusOK, mustJSON(map[string]any{"tasks": []json.RawMessage{}}))
		return
	}
	writeRaw(w, http.StatusOK, mustJSON(map[string]any{"task": nil}))
}

// claimCandidate is one workspace the claim may be served from, with the
// runtime ids to name there.
type claimCandidate struct {
	workspaceID string
	runtimeIDs  []string
}

// handleForward is the transparent path: the method, path, query, headers and
// body travel upstream as the daemon sent them, with only the credential and
// the daemon identity replaced.
func (s *Server) handleForward(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential, workspaceID string) {
	identity, ok := s.identities[workspaceID]
	if !ok {
		s.log.Error("no upstream identity for workspace",
			"workspace_id", workspaceID, "path", r.URL.Path)
		writeError(w, http.StatusBadGateway, "workspace is not served")
		return
	}
	body, contentLength, inspected, declaredID, declaredDevice, ok := s.readForwardBody(w, r, workspaceID)
	if !ok {
		return
	}
	if body != nil {
		defer body.Close()
	}
	target := s.upstream.base + r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid request")
		return
	}
	copyForwardHeaders(req.Header, r.Header)
	req.Header.Set("Authorization", "Bearer "+identity.Token)
	if r.URL.Path == "/api/daemon/register" || r.URL.Path == "/api/daemon/heartbeat" {
		// The register answer is parsed for the runtime ids Foreman must
		// claim; the heartbeat answer may carry a pending model list that has
		// to be fanned out. Ask for an identity encoding so both are readable
		// JSON; the body still reaches the daemon unchanged.
		req.Header.Set("Accept-Encoding", "identity")
	}
	if r.Header.Get("X-Daemon-Id") != "" {
		req.Header.Set("X-Daemon-Id", identity.DaemonID)
	}
	if contentLength >= 0 {
		req.ContentLength = contentLength
	}

	start := time.Now()
	resp, err := s.upstream.Do(req)
	if err != nil {
		s.metrics.Forward(endpointLabel(r.URL.Path), 0, time.Since(start))
		s.log.Warn("upstream request failed", "method", r.Method,
			"path", r.URL.Path, "err", err)
		writeError(w, http.StatusBadGateway, "upstream unavailable")
		return
	}
	defer resp.Body.Close()
	s.metrics.Forward(endpointLabel(r.URL.Path), resp.StatusCode, time.Since(start))

	if r.Method == http.MethodPost && r.URL.Path == "/api/daemon/register" {
		raw, rerr := readLimited(resp.Body, maxTypedBody)
		if rerr != nil {
			s.log.Warn("register response unreadable", "err", rerr)
			writeError(w, http.StatusBadGateway, "upstream unavailable")
			return
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			s.observeRegister(cred, workspaceID, declaredID, declaredDevice, inspected, raw)
		}
		s.writeResponse(w, resp, raw)
		return
	}
	s.observe(cred, workspaceID, r, inspected, resp.StatusCode)
	if r.Method == http.MethodPost && r.URL.Path == "/api/daemon/heartbeat" {
		raw, rerr := readLimited(resp.Body, maxTypedBody)
		if rerr != nil {
			s.log.Warn("heartbeat response unreadable", "err", rerr)
			writeError(w, http.StatusBadGateway, "upstream unavailable")
			return
		}
		out := raw
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			out = s.heartbeatAnswer(cred, workspaceID, inspected, raw)
		}
		s.writeResponse(w, resp, out)
		return
	}
	s.streamResponse(w, resp)
}

// handleOpaqueForward is the transparent path for credentials Foreman does not
// own. Method, path, query, headers and body go upstream as the caller sent
// them; Authorization is not replaced and no identity field is rewritten. The
// upstream is the only authority for these tokens.
func (s *Server) handleOpaqueForward(w http.ResponseWriter, r *http.Request) {
	target := s.upstream.base + r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid request")
		return
	}
	copyForwardHeaders(req.Header, r.Header)
	if auth := r.Header.Get("Authorization"); auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if daemonID := r.Header.Get("X-Daemon-Id"); daemonID != "" {
		req.Header.Set("X-Daemon-Id", daemonID)
	}
	if r.ContentLength >= 0 {
		req.ContentLength = r.ContentLength
	}

	start := time.Now()
	resp, err := s.upstream.Do(req)
	if err != nil {
		s.metrics.Forward(endpointLabel(r.URL.Path), 0, time.Since(start))
		s.log.Debug("opaque upstream request failed", "method", r.Method,
			"path", r.URL.Path, "err", err)
		writeError(w, http.StatusBadGateway, "upstream unavailable")
		return
	}
	defer resp.Body.Close()
	s.metrics.Forward(endpointLabel(r.URL.Path), resp.StatusCode, time.Since(start))
	s.streamResponse(w, resp)
}

// readForwardBody buffers a small JSON body so an identity field can be
// rewritten and the local observers can read it. The hot progress/messages/
// usage reports stream through untouched; every other body is small and is
// inspected, which keeps a daemon_id introduced by a newer client covered.
func (s *Server) readForwardBody(w http.ResponseWriter, r *http.Request, workspaceID string) (io.ReadCloser, int64, []byte, string, string, bool) {
	if !needsBodyInspection(r.URL.Path) || !isJSON(r.Header.Get("Content-Type")) || r.Body == nil {
		return r.Body, r.ContentLength, nil, "", "", true
	}
	if r.ContentLength > maxInspectBody {
		if r.URL.Path == "/api/daemon/register" {
			// The register body carries the daemon identity Foreman rewrites.
			// Forwarding a body this large untouched would let a caller pick
			// its own daemon_id upstream, so refuse it instead.
			writeError(w, http.StatusRequestEntityTooLarge, "register body too large")
			return nil, 0, nil, "", "", false
		}
		return r.Body, r.ContentLength, nil, "", "", true
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInspectBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "unreadable body")
		return nil, 0, nil, "", "", false
	}
	if len(raw) > maxInspectBody {
		if r.URL.Path == "/api/daemon/register" {
			writeError(w, http.StatusRequestEntityTooLarge, "register body too large")
			return nil, 0, nil, "", "", false
		}
		// Larger than the inspection window: leave it untouched and stream the
		// prefix plus the rest. Such a body is a payload report, never an
		// identity-bearing control body.
		return io.NopCloser(io.MultiReader(bytes.NewReader(raw), r.Body)), r.ContentLength, nil, "", "", true
	}
	_ = r.Body.Close()
	declaredID, declaredDevice := daemonIdentityFields(raw)
	target := s.upstreamDaemonID(workspaceID)
	deviceName := s.deviceName
	if deviceName == "" {
		deviceName = target
	}
	var rewritten []byte
	var changed bool
	if r.URL.Path == "/api/daemon/register" {
		// device_name is pinned to Foreman: the upstream runtime row is shared
		// by every daemon of the same provider/profile, so the last
		// registering daemon must not rename the aggregate.
		rewritten, changed = rewriteRegisterBody(raw, target, declaredDevice, deviceName)
	} else {
		rewritten, changed = rewriteDaemonIDs(raw, target)
	}
	if changed {
		raw = rewritten
	}
	return io.NopCloser(bytes.NewReader(raw)), int64(len(raw)), raw, declaredID, declaredDevice, true
}

// needsBodyInspection reports whether the request body is read for identity
// rewriting or local observation. The high-frequency report bodies stream
// untouched; every other daemon-token body is small enough to inspect, so a
// daemon_id introduced by a newer client is still rewritten.
func needsBodyInspection(path string) bool {
	_, verb := taskVerb(path)
	switch verb {
	case "progress", "messages", "usage":
		return false
	}
	return true
}

// daemonIdentityFields reads the daemon's own daemon_id and device_name
// before either is rewritten. The registry keeps them for logs and for
// accepting the daemon's post-restart claim.
func daemonIdentityFields(body []byte) (string, string) {
	var fields struct {
		DaemonID   string `json:"daemon_id"`
		DeviceName string `json:"device_name"`
	}
	if err := json.Unmarshal(body, &fields); err != nil {
		return "", ""
	}
	return fields.DaemonID, fields.DeviceName
}

func (s *Server) upstreamDaemonID(workspaceID string) string {
	return s.identities[workspaceID].DaemonID
}

// observe records the dispatch-side facts a forwarded request implies. A
// terminal report releases the slot whatever the upstream answered (the run is
// over either way); every other observation needs a successful answer.
func (s *Server) observe(cred daemonauth.Credential, workspaceID string, r *http.Request, body []byte, code int) {
	daemonID := daemonKey(cred.DaemonID, workspaceID)
	// Model discovery is per runtime row; the daemon's answer is forwarded
	// verbatim, and the observed list becomes that daemon's entry in the
	// aggregated model matrix.
	if runtimeID, _ := modelResultPath(r.URL.Path); runtimeID != "" {
		if code >= 200 && code < 300 {
			s.observeModelResult(daemonID, workspaceID, runtimeID, body)
		}
		return
	}
	// A terminal report releases the daemon slot whatever the upstream
	// answered: the daemon's run is over, and a rejected retry must not pin a
	// slot forever. The upstream remains the owner of the verdict.
	if taskID, verb := taskVerb(r.URL.Path); taskID != "" {
		switch verb {
		case "complete", "fail", "cancel-ack":
			if code >= 200 && code < 300 {
				s.disp.OnTerminal(taskID, verb)
			} else {
				s.disp.OnTerminalRejected(taskID)
			}
			return
		case "wait-local-directory":
			if code >= 200 && code < 300 {
				s.disp.OnWaitLocalDir(taskID)
			}
			return
		case "start":
			switch {
			case code >= 200 && code < 300:
				s.disp.OnStart(taskID, daemonID)
			case code == http.StatusConflict || code == http.StatusNotFound:
				s.disp.OnStartRejected(taskID)
			}
			return
		}
	}
	if code < 200 || code >= 300 {
		return
	}
	if r.Method == http.MethodPost && r.URL.Path == "/api/daemon/heartbeat" {
		var req struct {
			RuntimeID string `json:"runtime_id"`
		}
		if json.Unmarshal(body, &req) == nil && req.RuntimeID != "" {
			s.reg.AddDaemonRuntime(daemonID, req.RuntimeID, s.now())
		}
	}
}

func (s *Server) observeModelResult(daemonID, workspaceID, runtimeID string, body []byte) {
	var resp struct {
		Status string `json:"status"`
		Models []struct {
			ID       string `json:"id"`
			Label    string `json:"label"`
			Provider string `json:"provider"`
		} `json:"models"`
		Fallback bool `json:"fallback"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return
	}
	if resp.Status != "completed" || len(resp.Models) == 0 {
		s.log.Debug("model list not usable", "daemon_id", daemonID,
			"workspace_id", workspaceID, "runtime_id", runtimeID, "status", resp.Status)
		return
	}
	models := make([]registry.Model, 0, len(resp.Models))
	for _, m := range resp.Models {
		if m.ID == "" {
			continue
		}
		models = append(models, registry.Model{
			ID: m.ID, Label: m.Label, Provider: m.Provider,
			Authoritative: !resp.Fallback,
		})
	}
	if len(models) == 0 {
		return
	}
	if !s.reg.SetDaemonModelsIfHeld(daemonID, runtimeID, models, s.now()) {
		s.log.Debug("model list for an unheld runtime", "daemon_id", daemonID,
			"workspace_id", workspaceID, "runtime_id", runtimeID)
		return
	}
	s.log.Info("daemon.models", "daemon_id", daemonID,
		"workspace_id", workspaceID, "runtime_id", runtimeID,
		"models", len(models), "authoritative", !resp.Fallback)
}

// modelResultPath recognizes /api/daemon/runtimes/{rid}/models/{request}/result.
func modelResultPath(path string) (string, string) {
	rest, ok := strings.CutPrefix(path, "/api/daemon/runtimes/")
	if !ok {
		return "", ""
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 4 || parts[0] == "" || parts[1] != "models" || parts[3] != "result" || parts[2] == "" {
		return "", ""
	}
	return parts[0], parts[2]
}

// observeRegister learns the daemon's identity and the runtime ids the server
// assigned, which is what the claim loop names upstream.
func (s *Server) observeRegister(cred daemonauth.Credential, workspaceID, declaredID, declaredDevice string, requestBody, responseBody []byte) {
	var req struct {
		DaemonID    string `json:"daemon_id"`
		WorkspaceID string `json:"workspace_id"`
		DeviceName  string `json:"device_name"`
		Runtimes    []struct {
			Name      string `json:"name"`
			Type      string `json:"type"`
			ProfileID string `json:"profile_id"`
		} `json:"runtimes"`
	}
	var resp struct {
		Runtimes []struct {
			ID string `json:"id"`
		} `json:"runtimes"`
	}
	if err := json.Unmarshal(requestBody, &req); err != nil {
		s.log.Warn("register request unparseable", "daemon_id", cred.DaemonID, "err", err)
		return
	}
	if err := json.Unmarshal(responseBody, &resp); err != nil {
		s.log.Warn("register response unparseable", "daemon_id", cred.DaemonID, "err", err)
		return
	}
	ids := make([]string, 0, len(resp.Runtimes))
	for _, rt := range resp.Runtimes {
		if rt.ID != "" {
			ids = append(ids, rt.ID)
		}
	}
	daemonID := daemonKey(cred.DaemonID, workspaceID)
	if declaredID != "" {
		s.reg.SetDeclaredID(daemonID, declaredID)
	}
	s.reg.PutDaemon(registry.Daemon{
		ID:          daemonID,
		DeclaredID:  declaredID,
		WorkspaceID: workspaceID,
		DeviceName:  declaredDevice,
		Runtimes:    ids,
	})
	s.log.Info("daemon.registered",
		"daemon_id", daemonID, "declared_id", declaredID,
		"workspace_id", workspaceID, "runtimes", ids)
}

func (s *Server) writeResponse(w http.ResponseWriter, resp *http.Response, body []byte) {
	copyResponseHeaders(w.Header(), resp.Header)
	// The body may have been rewritten (registration observation, heartbeat
	// model-list injection); the upstream length is stale.
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(body)
}

func (s *Server) streamResponse(w http.ResponseWriter, resp *http.Response) {
	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	rc := http.NewResponseController(w)
	if _, err := io.Copy(flushWriter{w: w, rc: rc}, resp.Body); err != nil {
		s.log.Debug("upstream body copy failed", "err", err)
	}
}

// flushWriter pushes each upstream chunk to the daemon as it arrives instead
// of letting net/http hold the tail in its buffer.
type flushWriter struct {
	w  io.Writer
	rc *http.ResponseController
}

func (f flushWriter) Write(p []byte) (int, error) {
	n, err := f.w.Write(p)
	if n > 0 {
		_ = f.rc.Flush()
	}
	return n, err
}

func (s *Server) readBody(w http.ResponseWriter, r *http.Request, max int64) ([]byte, bool) {
	raw, err := readLimited(r.Body, max)
	if err != nil {
		// An unreadable body and one over the inspection limit are different
		// faults: the first is a broken request, the second is a body Foreman
		// refuses to buffer. Report the size one as 413 like the other bounded
		// routes, so a caller can tell retrying will not help.
		if errors.Is(err, errBodyTooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "body too large")
			return nil, false
		}
		writeError(w, http.StatusBadRequest, "unreadable body")
		return nil, false
	}
	return raw, true
}

// ---- helpers ----

var hopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
	"Host":                true,
	"Content-Length":      true,
	"Authorization":       true,
	"X-Daemon-Id":         true,
}

func copyForwardHeaders(dst, src http.Header) {
	named := connectionNamed(src)
	for k, vv := range src {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		if hopHeaders[ck] || named[ck] {
			continue
		}
		dst[ck] = append(dst[ck], vv...)
	}
}

func copyResponseHeaders(dst, src http.Header) {
	named := connectionNamed(src)
	for k, vv := range src {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		switch ck {
		case "Connection", "Keep-Alive", "Proxy-Authenticate",
			"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding",
			"Upgrade", "Host":
			continue
		}
		if named[ck] {
			continue
		}
		dst[ck] = append(dst[ck], vv...)
	}
}

func connectionNamed(h http.Header) map[string]bool {
	var named map[string]bool
	for _, v := range h.Values("Connection") {
		for _, field := range strings.Split(v, ",") {
			if field = textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(field)); field != "" {
				if named == nil {
					named = map[string]bool{}
				}
				named[field] = true
			}
		}
	}
	return named
}

func isJSON(contentType string) bool {
	return strings.Contains(strings.ToLower(contentType), "application/json")
}

// taskVerb splits /api/daemon/tasks/{id}/{verb}.
func taskVerb(path string) (taskID, verb string) {
	rest, ok := strings.CutPrefix(path, "/api/daemon/tasks/")
	if !ok {
		return "", ""
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", ""
	}
	return parts[0], parts[1]
}

func endpointLabel(path string) string {
	if _, verb := taskVerb(path); verb != "" {
		return verb
	}
	return "api"
}

func bearerToken(r *http.Request) (string, bool) {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if h == "" {
		return "", false
	}
	token, found := strings.CutPrefix(h, "Bearer ")
	if !found || strings.TrimSpace(token) == "" {
		return "", false
	}
	return strings.TrimSpace(token), true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	writeRaw(w, status, mustJSON(v))
}

func writeRaw(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
