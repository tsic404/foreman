package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tsic404/foreman/internal/daemonauth"
)

// The daemon websocket is a push channel: the server wakes a daemon with
// daemon:task_available and answers heartbeats there instead of on the HTTP
// round trip. Foreman proxies it so a daemon stops retrying a dead endpoint,
// but the scheduling state stays local: this skeleton relays frames and keeps
// the claim out of the WS by stripping the WS-only capabilities from the
// upstream handshake.
//
// One daemon connection can span several workspaces, and each workspace has its
// own upstream identity, so the bridge opens one upstream socket per workspace
// and routes a client frame by its runtime id.
//
// Not wired yet (the frame is dropped and logged):
//   - daemon:register: its payload carries daemon_id/device_name, which the
//     HTTP path rewrites; forwarding it verbatim would leak the daemon's own
//     identity upstream.
//   - daemon:rpc_request/response: rpc-v1 is stripped from the handshake, so
//     the server should not use it; forwarding it would let a claim bypass the
//     local dispatcher.

const wsFrameLimit = 1 << 20

// nudgeWriteTimeout bounds one task nudge's write. A nudge is advisory — the
// daemon polls anyway — so a client that stops reading must not hold the claim
// loop or the relay's write lock for longer than this.
const nudgeWriteTimeout = 2 * time.Second

// dialRetryInterval keeps a lazy re-dial from running once per frame while the
// upstream is down.
const dialRetryInterval = 5 * time.Second

// bridgePingInterval is well inside the daemon's 60s read deadline and the
// upstream hub's ping period, so either side sees traffic on a quiet link.
const bridgePingInterval = 20 * time.Second

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  32 << 10,
	WriteBufferSize: 32 << 10,
	// The daemon face authenticates by bearer token, not by Origin; a daemon
	// CLI sends no Origin header at all.
	CheckOrigin: func(*http.Request) bool { return true },
}

// wsStrippedCapabilities are never presented on Foreman's upstream handshake:
// the HTTP dispatcher cannot drive the WS scheduler, and rpc-v1 would move
// claims into frames this bridge does not interpret.
var wsStrippedCapabilities = map[string]bool{
	"claim-poll-hints-v1": true,
	"rpc-v1":              true,
}

// wsFrame is the envelope every daemon websocket frame uses.
type wsFrame struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// wsBridge relays one daemon connection to its per-workspace upstream sockets.
type wsBridge struct {
	s      *Server
	client *websocket.Conn

	// upstreamMu guards upstreams: the client pump dials a workspace's socket
	// after the handshake when a frame names a runtime the registry had not
	// mapped to a workspace yet, instead of dropping the frame silently.
	upstreamMu sync.Mutex
	upstreams  map[string]*websocket.Conn
	dialWS     func(workspaceID string, runtimeIDs []string) (*websocket.Conn, error)
	// dialFail remembers a failed lazy dial so a dead upstream is retried on a
	// timer rather than once per frame. Guarded by upstreamMu.
	dialFail map[string]time.Time
	// runtimes is the set this connection releases task nudges for. Guarded by
	// upstreamMu.
	runtimes map[string]bool

	writeMu   sync.Mutex
	closeOnce sync.Once

	// A heartbeat's ack may omit runtime_id; remember the requests in flight
	// per upstream socket so the ack still resolves to the right runtime.
	pendingMu sync.Mutex
	pending   map[*websocket.Conn][]string
}

func (s *Server) handleDaemonWS(w http.ResponseWriter, r *http.Request, cred daemonauth.Credential) {
	ids := wsRuntimeIDs(r)
	if len(ids) == 0 {
		writeError(w, http.StatusBadRequest, "runtime_ids is required")
		return
	}
	byWorkspace := make(map[string][]string, len(cred.Workspaces))
	for _, runtimeID := range ids {
		workspaceID, known := s.reg.RuntimeWorkspace(runtimeID)
		if !known || !cred.Allows(workspaceID) {
			// A runtime Foreman has not observed yet is not proof of anything;
			// the daemon re-registers and reconnects.
			continue
		}
		byWorkspace[workspaceID] = append(byWorkspace[workspaceID], runtimeID)
	}
	if len(byWorkspace) == 0 {
		writeError(w, http.StatusForbidden, "no runtime served")
		return
	}

	// Dial upstream before upgrading: a dial failure is then a clean HTTP
	// error, not a dropped daemon connection.
	upstreams := make(map[string]*websocket.Conn, len(byWorkspace))
	for workspaceID, runtimeIDs := range byWorkspace {
		conn, err := s.dialDaemonWS(workspaceID, runtimeIDs, r.Header)
		if err != nil {
			for _, c := range upstreams {
				_ = c.Close()
			}
			s.log.Warn("daemon websocket upstream unavailable",
				"workspace_id", workspaceID, "err", err)
			writeError(w, http.StatusBadGateway, "upstream websocket unavailable")
			return
		}
		upstreams[workspaceID] = conn
	}

	client, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		for _, c := range upstreams {
			_ = c.Close()
		}
		// Upgrade already wrote the HTTP error.
		s.log.Warn("daemon websocket upgrade failed", "daemon_id", cred.DaemonID, "err", err)
		return
	}

	bridge := &wsBridge{
		s:         s,
		client:    client,
		upstreams: upstreams,
		dialWS: func(workspaceID string, runtimeIDs []string) (*websocket.Conn, error) {
			return s.dialDaemonWS(workspaceID, runtimeIDs, r.Header)
		},
		runtimes: servedRuntimes(byWorkspace),
		dialFail: make(map[string]time.Time),
		pending:  make(map[*websocket.Conn][]string),
	}
	s.addWSSink(bridge)
	defer s.removeWSSink(bridge)
	bridge.run(cred)
}

// dialDaemonWS opens one workspace's upstream socket under that workspace's
// Foreman identity.
func (s *Server) dialDaemonWS(workspaceID string, runtimeIDs []string, clientHeader http.Header) (*websocket.Conn, error) {
	identity, ok := s.identities[workspaceID]
	if !ok {
		return nil, fmt.Errorf("workspace %s is not served", workspaceID)
	}
	base, err := url.Parse(s.upstream.base)
	if err != nil {
		return nil, fmt.Errorf("upstream base: %w", err)
	}
	scheme := "ws"
	if base.Scheme == "https" {
		scheme = "wss"
	}
	query := url.Values{}
	query.Set("runtime_ids", strings.Join(runtimeIDs, ","))
	target := scheme + "://" + base.Host + "/api/daemon/ws?" + query.Encode()

	header := http.Header{}
	header.Set("Authorization", "Bearer "+identity.Token)
	header.Set("X-Daemon-Id", identity.DaemonID)
	if v := clientHeader.Get("X-Client-Version"); v != "" {
		header.Set("X-Client-Version", v)
	}
	if v := clientHeader.Get("X-Client-OS"); v != "" {
		header.Set("X-Client-OS", v)
	}
	if caps := wsUpstreamCapabilities(clientHeader.Get("X-Client-Capabilities")); caps != "" {
		header.Set("X-Client-Capabilities", caps)
	}

	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.Dial(target, header)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(wsFrameLimit)
	return conn, nil
}

// wsUpstreamCapabilities drops the WS-only values from the daemon's advertised
// set.
func wsUpstreamCapabilities(raw string) string {
	parts := strings.Split(raw, ",")
	out := parts[:0]
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" || wsStrippedCapabilities[part] {
			continue
		}
		out = append(out, part)
	}
	return strings.Join(out, ",")
}

// wsRuntimeIDs reads the runtime set from the handshake query, accepting both
// the repeated and the comma-separated form.
func wsRuntimeIDs(r *http.Request) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	for _, raw := range r.URL.Query()["runtime_ids"] {
		for _, id := range strings.Split(raw, ",") {
			add(id)
		}
	}
	return out
}

// run pumps frames until either side closes.
func (b *wsBridge) run(cred daemonauth.Credential) {
	done := make(chan struct{})
	var stopOnce sync.Once
	stop := func() { stopOnce.Do(func() { close(done) }) }
	b.upstreamMu.Lock()
	initial := make(map[string]*websocket.Conn, len(b.upstreams))
	for workspaceID, conn := range b.upstreams {
		initial[workspaceID] = conn
	}
	b.upstreamMu.Unlock()
	for workspaceID, conn := range initial {
		go b.pumpUpstream(workspaceID, conn, cred, stop)
	}
	go b.pumpClient(cred, stop)
	go b.keepalive(done)
	<-done
	b.close()
}

// keepalive pings both legs. The daemon's read deadline is extended by any
// frame including a ping, and it is what the official server's ping ticker
// provides: without it a quiet upstream makes every daemon drop the connection
// at the same 60s boundary. The upstream ping doubles as a liveness probe, so a
// socket the proxy dropped silently is replaced within one interval instead of
// starving the daemons of answers.
func (b *wsBridge) keepalive(done <-chan struct{}) {
	ticker := time.NewTicker(bridgePingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			b.writeMu.Lock()
			err := b.client.WriteControl(websocket.PingMessage, nil, time.Now().Add(nudgeWriteTimeout))
			b.writeMu.Unlock()
			if err != nil {
				b.s.log.Info("daemon websocket client ping failed", "err", err)
				return
			}
			b.upstreamMu.Lock()
			conns := make(map[string]*websocket.Conn, len(b.upstreams))
			for workspaceID, conn := range b.upstreams {
				conns[workspaceID] = conn
			}
			b.upstreamMu.Unlock()
			for workspaceID, conn := range conns {
				b.writeMu.Lock()
				err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(nudgeWriteTimeout))
				b.writeMu.Unlock()
				if err == nil {
					continue
				}
				b.s.log.Info("daemon websocket upstream ping failed",
					"workspace_id", workspaceID, "err", err)
				b.dropUpstream(workspaceID, conn)
			}
		}
	}
}

func (b *wsBridge) pumpClient(cred daemonauth.Credential, stop func()) {
	defer stop()
	for {
		kind, raw, err := b.client.ReadMessage()
		if err != nil {
			b.s.log.Info("daemon websocket client closed", "daemon_id", cred.DaemonID, "err", err)
			return
		}
		var frame wsFrame
		if json.Unmarshal(raw, &frame) != nil {
			b.s.log.Debug("daemon websocket frame unreadable", "daemon_id", cred.DaemonID)
			continue
		}
		switch frame.Type {
		case "daemon:register", "daemon:rpc_request", "daemon:rpc_response":
			// Identity rewriting and RPC interception are the next step; a
			// verbatim forward would leak the daemon's own id or move claims
			// past the dispatcher.
			b.s.log.Debug("daemon websocket frame held", "daemon_id", cred.DaemonID, "type", frame.Type)
			continue
		}
		workspaceID, ok := b.frameWorkspace(frame)
		if !ok {
			b.s.log.Debug("daemon websocket frame unrouted", "daemon_id", cred.DaemonID, "type", frame.Type)
			continue
		}
		if !b.forward(workspaceID, frame, kind, raw, cred, stop) {
			b.s.log.Debug("daemon websocket frame dropped: no upstream",
				"daemon_id", cred.DaemonID, "type", frame.Type, "workspace_id", workspaceID)
			continue
		}
	}
}

// forward writes one client frame upstream, re-dialing once when the socket
// turns out to be dead. A dead upstream must not cost the frame: a dropped
// heartbeat pushes that runtime back onto HTTP until the next beat.
func (b *wsBridge) forward(workspaceID string, frame wsFrame, kind int, raw []byte, cred daemonauth.Credential, stop func()) bool {
	for attempt := range 2 {
		conn := b.upstream(workspaceID, frame, cred, stop)
		if conn == nil {
			return false
		}
		if attempt == 0 && frame.Type == "daemon:heartbeat" {
			if runtimeID := frameRuntimeID(frame.Payload); runtimeID != "" {
				b.pushPending(conn, runtimeID)
			}
		}
		b.writeMu.Lock()
		// Bound the write: a dead upstream blocks WriteMessage for the whole TCP
		// retransmit window, and that stalls this pump, which is also the only
		// reader of the daemon connection — the daemon's own writes then time
		// out and it drops the connection.
		_ = conn.SetWriteDeadline(time.Now().Add(nudgeWriteTimeout))
		err := conn.WriteMessage(kind, raw)
		b.writeMu.Unlock()
		if err == nil {
			return true
		}
		// The upstream socket went away (an idle proxy, a server restart).
		// Forget it and re-dial instead of tearing down the daemon connection,
		// which spans every workspace and would take the others with it.
		b.s.log.Info("daemon websocket upstream write failed",
			"daemon_id", cred.DaemonID, "workspace_id", workspaceID, "err", err)
		b.dropUpstream(workspaceID, conn)
	}
	return false
}

// upstream returns the workspace's socket, dialing it when the handshake
// did not open one. A daemon may name a runtime Foreman mapped to a workspace
// after the connection started; dropping those frames would leave that
// runtime's heartbeat unanswered and push it back onto HTTP.
func (b *wsBridge) upstream(workspaceID string, frame wsFrame, cred daemonauth.Credential, stop func()) *websocket.Conn {
	// The grant is the boundary, not the registry: a frame may name any
	// workspace in its payload. Dialing (or reusing) another workspace's socket
	// under Foreman's identity for it would let one daemon's credential borrow
	// another workspace's upstream token.
	if !cred.Allows(workspaceID) {
		b.s.log.Debug("daemon websocket frame outside the credential",
			"daemon_id", cred.DaemonID, "workspace_id", workspaceID, "type", frame.Type)
		return nil
	}
	b.upstreamMu.Lock()
	conn := b.upstreams[workspaceID]
	b.upstreamMu.Unlock()
	if conn != nil || b.dialWS == nil {
		return conn
	}
	b.upstreamMu.Lock()
	retry, failed := b.dialFail[workspaceID]
	b.upstreamMu.Unlock()
	if failed && time.Since(retry) < dialRetryInterval {
		return nil
	}
	runtimeID := frameRuntimeID(frame.Payload)
	if runtimeID == "" {
		return nil
	}
	dialed, err := b.dialWS(workspaceID, []string{runtimeID})
	if err != nil {
		b.s.log.Debug("daemon websocket upstream unavailable",
			"daemon_id", cred.DaemonID, "workspace_id", workspaceID, "err", err)
		b.upstreamMu.Lock()
		b.dialFail[workspaceID] = time.Now()
		b.upstreamMu.Unlock()
		return nil
	}
	b.upstreamMu.Lock()
	delete(b.dialFail, workspaceID)
	existing := b.upstreams[workspaceID]
	if existing == nil {
		b.upstreams[workspaceID] = dialed
		b.runtimes[runtimeID] = true
	}
	b.upstreamMu.Unlock()
	if existing != nil {
		_ = dialed.Close()
		return existing
	}
	go b.pumpUpstream(workspaceID, dialed, cred, stop)
	return dialed
}

// dropUpstream forgets a workspace's socket so the next frame dials a fresh
// one. Closing the daemon connection instead would kill the workspaces that
// are still healthy.
func (b *wsBridge) dropUpstream(workspaceID string, conn *websocket.Conn) {
	b.upstreamMu.Lock()
	if b.upstreams[workspaceID] == conn {
		delete(b.upstreams, workspaceID)
	}
	b.upstreamMu.Unlock()
	// The in-flight queue belongs to that socket; a re-dial gets a new one, so
	// leaving it behind would keep one entry per reconnect forever.
	b.pendingMu.Lock()
	delete(b.pending, conn)
	b.pendingMu.Unlock()
	_ = conn.Close()
}

// servedRuntimes flattens the handshake's per-workspace groups.
func servedRuntimes(byWorkspace map[string][]string) map[string]bool {
	out := make(map[string]bool, len(byWorkspace))
	for _, runtimeIDs := range byWorkspace {
		for _, runtimeID := range runtimeIDs {
			out[runtimeID] = true
		}
	}
	return out
}

// NotifyTaskAvailable nudges the websocket daemons that serve runtimeID. The
// server's own task_available fires when the task is created, which is before
// this Foreman has claimed it: a daemon that woke on that frame finds an empty
// queue here and sleeps until its next poll. A nudge after the claim keeps the
// wakeup path honest without touching the daemon's protocol.
func (s *Server) NotifyTaskAvailable(runtimeID, taskID string) {
	if runtimeID == "" || taskID == "" || !s.daemonWS {
		return
	}
	s.wsSinkMu.Lock()
	sinks := make([]*wsBridge, 0, len(s.wsSinks))
	for sink := range s.wsSinks {
		if sink.serves(runtimeID) {
			sinks = append(sinks, sink)
		}
	}
	s.wsSinkMu.Unlock()
	if len(sinks) == 0 {
		return
	}
	payload, err := json.Marshal(map[string]string{"runtime_id": runtimeID, "task_id": taskID})
	if err != nil {
		return
	}
	frame, err := json.Marshal(wsFrame{Type: "daemon:task_available", Payload: payload})
	if err != nil {
		return
	}
	for _, sink := range sinks {
		go sink.send(frame)
	}
}

func (s *Server) addWSSink(b *wsBridge) {
	s.wsSinkMu.Lock()
	s.wsSinks[b] = struct{}{}
	s.wsSinkMu.Unlock()
}

func (s *Server) removeWSSink(b *wsBridge) {
	s.wsSinkMu.Lock()
	delete(s.wsSinks, b)
	s.wsSinkMu.Unlock()
}

func (b *wsBridge) serves(runtimeID string) bool {
	b.upstreamMu.Lock()
	defer b.upstreamMu.Unlock()
	return b.runtimes[runtimeID]
}

func (b *wsBridge) send(frame []byte) {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	_ = b.client.SetWriteDeadline(time.Now().Add(nudgeWriteTimeout))
	_ = b.client.WriteMessage(websocket.TextMessage, frame)
}

func (b *wsBridge) pumpUpstream(workspaceID string, conn *websocket.Conn, cred daemonauth.Credential, stop func()) {
	for {
		kind, raw, err := conn.ReadMessage()
		if err != nil {
			// Log the reason (a silent return left a reconnect loop with
			// nothing in the log) and forget this socket only: the daemon
			// connection spans every workspace, so closing it here would take
			// the healthy ones down too. The next frame re-dials.
			b.s.log.Info("daemon websocket upstream closed",
				"daemon_id", cred.DaemonID, "workspace_id", workspaceID, "err", err)
			b.dropUpstream(workspaceID, conn)
			return
		}
		var frame wsFrame
		if json.Unmarshal(raw, &frame) == nil {
			if frame.Type == "daemon:rpc_request" || frame.Type == "daemon:rpc_response" {
				continue
			}
			// The socket is per workspace, not per daemon: a frame that names a
			// runtime this connection does not serve belongs to a sibling daemon.
			// Relaying it here would put one daemon's answer on another's beat.
			if rid := frameRuntimeID(frame.Payload); rid != "" && !b.serves(rid) {
				b.s.log.Debug("daemon websocket upstream frame for another runtime",
					"daemon_id", cred.DaemonID, "runtime_id", rid, "type", frame.Type)
				continue
			}
			if frame.Type == "daemon:heartbeat_ack" {
				if payload, changed := b.rewriteHeartbeatAck(cred, workspaceID, conn, frame.Payload); changed {
					frame.Payload = payload
					if encoded, err := json.Marshal(frame); err == nil {
						raw = encoded
					}
				}
			}
		}
		b.writeMu.Lock()
		_ = b.client.SetWriteDeadline(time.Now().Add(nudgeWriteTimeout))
		err = b.client.WriteMessage(kind, raw)
		b.writeMu.Unlock()
		if err != nil {
			b.s.log.Info("daemon websocket client write failed",
				"daemon_id", cred.DaemonID, "workspace_id", workspaceID, "err", err)
			return
		}
	}
}

// frameWorkspace resolves the workspace a client frame belongs to from its
// payload: a heartbeat names its runtime, a register names its workspace.
func (b *wsBridge) frameWorkspace(frame wsFrame) (string, bool) {
	if len(frame.Payload) == 0 {
		return "", false
	}
	var probe struct {
		RuntimeID   string `json:"runtime_id"`
		WorkspaceID string `json:"workspace_id"`
	}
	if json.Unmarshal(frame.Payload, &probe) != nil {
		return "", false
	}
	if probe.WorkspaceID != "" {
		return probe.WorkspaceID, true
	}
	if probe.RuntimeID == "" {
		return "", false
	}
	return b.s.reg.RuntimeWorkspace(probe.RuntimeID)
}

// rewriteHeartbeatAck folds the three shared-runtime fan-outs into a websocket
// heartbeat answer, exactly as the HTTP path does: the server's pending work is
// recorded for the row and every other backer receives it on its next answer.
func (b *wsBridge) rewriteHeartbeatAck(cred daemonauth.Credential, workspaceID string, conn *websocket.Conn, payload json.RawMessage) (json.RawMessage, bool) {
	if len(payload) == 0 {
		return nil, false
	}
	var probe struct {
		RuntimeID   string `json:"runtime_id"`
		RuntimeGone bool   `json:"runtime_gone"`
		Status      string `json:"status"`
	}
	if json.Unmarshal(payload, &probe) != nil {
		return nil, false
	}
	runtimeID := probe.RuntimeID
	if runtimeID == "" {
		runtimeID = b.popPending(conn)
	} else {
		// The answer names its runtime, so the request it answers leaves the
		// queue here. Without this drain the FIFO only ever grows: one entry
		// per heartbeat for the life of the connection.
		b.popPending(conn)
	}
	// The strip runs before the early exits: a runtime the server has declared
	// gone, or an answer that names no runtime and matches no queued beat, still
	// reaches the daemon verbatim when this returns false. Relay those with
	// rpc-v1 in place and the daemon moves claims onto a socket this bridge
	// holds.
	downstream, stripped := stripServerCapabilities(payload)
	if runtimeID == "" || probe.RuntimeGone || probe.Status == "runtime_gone" {
		if stripped {
			return downstream, true
		}
		return nil, false
	}
	request := mustJSON(map[string]string{"runtime_id": runtimeID})
	out := b.s.heartbeatAnswer(cred, workspaceID, request, downstream)
	if !stripped && bytes.Equal(out, downstream) {
		return nil, false
	}
	return out, true
}

// stripServerCapabilities removes the values Foreman must not relay in a
// heartbeat answer. A daemon takes an ack's rpc-v1 as permission to move claims
// onto the socket, and this bridge holds those request frames, so every claim
// cycle would spend its full budget waiting for an answer that never comes
// before falling back to HTTP.
func stripServerCapabilities(payload []byte) ([]byte, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || fields == nil {
		return payload, false
	}
	raw, ok := fields["server_capabilities"]
	if !ok {
		return payload, false
	}
	var caps []string
	if json.Unmarshal(raw, &caps) != nil {
		return payload, false
	}
	kept := make([]string, 0, len(caps))
	for _, capability := range caps {
		if wsStrippedCapabilities[capability] {
			continue
		}
		kept = append(kept, capability)
	}
	if len(kept) == len(caps) {
		return payload, false
	}
	fields["server_capabilities"] = mustJSON(kept)
	encoded, err := json.Marshal(fields)
	if err != nil {
		return payload, false
	}
	return encoded, true
}

func frameRuntimeID(payload json.RawMessage) string {
	var probe struct {
		RuntimeID string `json:"runtime_id"`
	}
	if json.Unmarshal(payload, &probe) != nil {
		return ""
	}
	return probe.RuntimeID
}

func (b *wsBridge) pushPending(conn *websocket.Conn, runtimeID string) {
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	b.pending[conn] = append(b.pending[conn], runtimeID)
}

func (b *wsBridge) popPending(conn *websocket.Conn) string {
	b.pendingMu.Lock()
	defer b.pendingMu.Unlock()
	queue := b.pending[conn]
	if len(queue) == 0 {
		return ""
	}
	head := queue[0]
	b.pending[conn] = queue[1:]
	return head
}

func (b *wsBridge) close() {
	b.closeOnce.Do(func() {
		_ = b.client.Close()
		b.upstreamMu.Lock()
		for _, conn := range b.upstreams {
			_ = conn.Close()
		}
		b.upstreamMu.Unlock()
	})
}
