package gateway

import (
	"bytes"
	"encoding/json"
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
	Credentials *daemonauth.Store
	Upstream    *Upstream
	Identities  map[string]Identity
	Registry    *registry.Registry
	Dispatcher  *dispatch.Dispatcher
	Metrics     Metrics
	Logger      *slog.Logger
}

// Server is the daemon-facing HTTP handler.
type Server struct {
	creds      *daemonauth.Store
	upstream   *Upstream
	identities map[string]Identity
	reg        *registry.Registry
	disp       *dispatch.Dispatcher
	metrics    Metrics
	log        *slog.Logger
	now        func() time.Time

	// Model list fan-out state. The upstream runtime row is an aggregate of
	// every daemon that registered the same (provider, profile_id); one model
	// list question is answered with the union of their reports.
	modelMu           sync.Mutex
	modelRounds       map[string]*modelRound
	modelDone         map[string]time.Time
	modelRoundTimeout time.Duration
}

// New builds the daemon face.
func New(opts Options) *Server {
	identities := make(map[string]Identity, len(opts.Identities))
	for workspaceID, id := range opts.Identities {
		identities[workspaceID] = id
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
		creds:      opts.Credentials,
		upstream:   opts.Upstream,
		identities: identities,
		reg:        opts.Registry,
		disp:       opts.Dispatcher,
		metrics:    metrics,
		log:        log.With("component", "gateway"),
		now:        time.Now,

		modelRounds:       make(map[string]*modelRound),
		modelDone:         make(map[string]time.Time),
		modelRoundTimeout: defaultModelRoundTimeout,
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
	s.reg.TouchDaemon(cred.DaemonID, cred.WorkspaceID, s.now())
	if capabilities := splitCapabilities(r.Header.Get("X-Client-Capabilities")); len(capabilities) > 0 {
		s.reg.SetDaemonCapabilities(cred.DaemonID, capabilities)
	}

	if r.Method == http.MethodPost {
		if runtimeID, requestID := modelResultPath(r.URL.Path); runtimeID != "" {
			s.handleModelResult(w, r, cred, runtimeID, requestID)
			return
		}
	}

	shape := claimPath(r.URL.Path)
	switch {
	case r.Method == http.MethodPost && shape != "":
		s.handleClaim(w, r, cred, shape)
	case r.Method == http.MethodGet &&
		(r.URL.Path == "/api/daemon/workspaces" || r.URL.Path == "/api/workspaces"):
		// The daemon credential is bound to one workspace; a user-scoped
		// upstream credential would otherwise show the daemon every workspace
		// the user belongs to and make it register outside its binding. The
		// legacy /api/workspaces fallback gets the same answer. The answer is
		// the identity boundary, not protocol logic: the daemon still sends
		// register/heartbeat/reports through the proxy.
		writeJSON(w, http.StatusOK, []map[string]string{{"id": cred.WorkspaceID, "name": ""}})
	case r.Method == http.MethodPost && recoverOrphansPath(r.URL.Path):
		// RecoverOrphanedTasks fails every dispatched/running task of the
		// runtime row. With one upstream runtime row shared by many daemons,
		// forwarding one daemon's startup recovery would kill the other
		// daemons' in-flight runs. The runtime heartbeat sweeper remains the
		// authority for genuinely orphaned work.
		writeJSON(w, http.StatusOK, map[string]int{"orphaned": 0, "retried": 0})
	case r.Method == http.MethodPost && r.URL.Path == "/api/daemon/deregister":
		s.handleDeregister(w, r, cred)
	default:
		s.handleForward(w, r, cred)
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
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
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

// handleClaim answers the daemon's claim locally from the dispatcher queue.
// shape is "-" for the batch answer ({"tasks":[...]}) or a runtime id for the
// legacy per-runtime answer ({"task":...}).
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
	if req.DaemonID != "" {
		// The credential authenticates the daemon; the body's daemon_id is the
		// name it calls itself. Learning it here keeps a post-restart claim
		// working before the daemon's next registration arrives.
		s.reg.SetDeclaredID(cred.DaemonID, req.DaemonID)
	}
	if shape != "-" {
		// The per-runtime shape names its runtime in the path and has no
		// max_tasks field; it always claims for one runtime.
		req.RuntimeIDs = []string{shape}
		req.MaxTasks = 1
	}
	delivery, err := s.disp.Deliver(r.Context(), cred.WorkspaceID, cred.DaemonID, req.RuntimeIDs, req.MaxTasks)
	if err != nil {
		s.log.Error("deliver failed", "daemon_id", cred.DaemonID,
			"workspace_id", cred.WorkspaceID, "err", err)
		writeError(w, http.StatusInternalServerError, "deliver failed")
		return
	}
	if !delivery.Delivered {
		s.log.Debug("claim.empty", "daemon_id", cred.DaemonID, "runtime_ids", req.RuntimeIDs)
	}
	if shape == "-" {
		tasks := delivery.Tasks
		if tasks == nil {
			tasks = []json.RawMessage{}
		}
		writeRaw(w, http.StatusOK, mustJSON(map[string]any{"tasks": tasks}))
		return
	}
	var task json.RawMessage
	if len(delivery.Tasks) > 0 {
		task = delivery.Tasks[0]
	}
	writeRaw(w, http.StatusOK, mustJSON(map[string]any{"task": task}))
}

// handleForward is the transparent path: the method, path, query, headers and
// body travel upstream as the daemon sent them, with only the credential and
// the daemon identity replaced.
func (s *Server) handleForward(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential) {
	identity, ok := s.identities[cred.WorkspaceID]
	if !ok {
		s.log.Error("no upstream identity for workspace",
			"workspace_id", cred.WorkspaceID, "path", r.URL.Path)
		writeError(w, http.StatusBadGateway, "workspace is not served")
		return
	}
	body, contentLength, inspected, declaredID, declaredDevice, ok := s.readForwardBody(w, r, cred.WorkspaceID)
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
			s.observeRegister(cred, declaredID, declaredDevice, inspected, raw)
		}
		s.writeResponse(w, resp, raw)
		return
	}
	s.observe(cred, r, inspected, resp.StatusCode)
	if r.Method == http.MethodPost && r.URL.Path == "/api/daemon/heartbeat" {
		raw, rerr := readLimited(resp.Body, maxTypedBody)
		if rerr != nil {
			s.log.Warn("heartbeat response unreadable", "err", rerr)
			writeError(w, http.StatusBadGateway, "upstream unavailable")
			return
		}
		out := raw
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			out = s.modelRoundResponse(cred, inspected, raw)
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
		return r.Body, r.ContentLength, nil, "", "", true
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInspectBody+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, "unreadable body")
		return nil, 0, nil, "", "", false
	}
	if len(raw) > maxInspectBody {
		// Larger than the inspection window: leave it untouched and stream the
		// prefix plus the rest. Such a body is a payload report, never an
		// identity-bearing control body.
		return io.NopCloser(io.MultiReader(bytes.NewReader(raw), r.Body)), r.ContentLength, nil, "", "", true
	}
	_ = r.Body.Close()
	declaredID, declaredDevice := daemonIdentityFields(raw)
	target := s.upstreamDaemonID(workspaceID)
	var rewritten []byte
	var changed bool
	if r.URL.Path == "/api/daemon/register" {
		// device_name is pinned to Foreman: the upstream runtime row is shared
		// by every daemon of the same provider/profile, so the last
		// registering daemon must not rename the aggregate.
		rewritten, changed = rewriteRegisterBody(raw, target, declaredDevice, target)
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
func (s *Server) observe(cred daemonauth.Credential, r *http.Request, body []byte, code int) {
	// Model discovery is per runtime row; the daemon's answer is forwarded
	// verbatim, and the observed list becomes that daemon's entry in the
	// aggregated model matrix.
	if runtimeID, _ := modelResultPath(r.URL.Path); runtimeID != "" {
		if code >= 200 && code < 300 {
			s.observeModelResult(cred, runtimeID, body)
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
				s.disp.OnStart(taskID)
			case code == http.StatusConflict || code == http.StatusNotFound:
				// The server refused the claim (stale or vanished); the daemon
				// abandons it, so the slot must not wait out the assign timeout.
				s.disp.OnStartRejected(taskID)
			}
			return
		}
	}
	if code < 200 || code >= 300 {
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/daemon/heartbeat":
		var req struct {
			RuntimeID string `json:"runtime_id"`
		}
		if json.Unmarshal(body, &req) == nil && req.RuntimeID != "" {
			s.reg.AddDaemonRuntime(cred.DaemonID, req.RuntimeID, s.now())
		}
	}
}

// observeModelResult records one daemon's model list for one runtime. A
// fallback catalog is stored non-authoritative: it is shown in the aggregate
// but never used to constrain dispatch.
func (s *Server) observeModelResult(cred daemonauth.Credential, runtimeID string, body []byte) {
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
		s.log.Debug("model list not usable", "daemon_id", cred.DaemonID,
			"runtime_id", runtimeID, "status", resp.Status)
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
	if !s.reg.SetDaemonModelsIfHeld(cred.DaemonID, runtimeID, models, s.now()) {
		s.log.Debug("model list for an unheld runtime", "daemon_id", cred.DaemonID,
			"runtime_id", runtimeID)
		return
	}
	s.log.Info("daemon.models", "daemon_id", cred.DaemonID,
		"runtime_id", runtimeID, "models", len(models), "authoritative", !resp.Fallback)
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
func (s *Server) observeRegister(cred daemonauth.Credential, declaredID, declaredDevice string, requestBody, responseBody []byte) {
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
	if declaredID != "" {
		s.reg.SetDeclaredID(cred.DaemonID, declaredID)
	}
	s.reg.PutDaemon(registry.Daemon{
		ID:          cred.DaemonID,
		DeclaredID:  declaredID,
		WorkspaceID: cred.WorkspaceID,
		DeviceName:  declaredDevice,
		Runtimes:    ids,
	})
	s.log.Info("daemon.registered",
		"daemon_id", cred.DaemonID, "declared_id", declaredID,
		"workspace_id", cred.WorkspaceID, "runtimes", ids)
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
