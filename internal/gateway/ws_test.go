package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/tsic404/foreman/internal/daemonauth"
	"github.com/tsic404/foreman/internal/dispatch"
	"github.com/tsic404/foreman/internal/registry"
)

// wsRig wires a Foreman server to a scripted upstream websocket.
type wsRig struct {
	server    *httptest.Server
	upstream  *httptest.Server
	mu        sync.Mutex
	headers   http.Header
	query     string
	frames    []wsFrame
	upConn    *websocket.Conn
	beats     int
	dials     int
	disp      *dispatch.Dispatcher
	upWriteMu sync.Mutex
}

func newWSRig(t *testing.T) *wsRig {
	t.Helper()
	rig := &wsRig{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	rig.upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rig.mu.Lock()
		rig.headers = r.Header.Clone()
		rig.query = r.URL.RawQuery
		rig.mu.Unlock()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		rig.mu.Lock()
		rig.upConn = conn
		rig.dials++
		rig.mu.Unlock()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame wsFrame
			_ = json.Unmarshal(raw, &frame)
			rig.mu.Lock()
			rig.frames = append(rig.frames, frame)
			rig.beats++
			first := rig.beats == 1
			rig.mu.Unlock()
			if frame.Type != "daemon:heartbeat" {
				continue
			}
			// The server pops pending work on the first heartbeat only.
			payload := `{"runtime_id":"rt-1","status":"ok","server_capabilities":["rpc-v1"]}`
			if first {
				payload = `{"runtime_id":"rt-1","status":"ok","server_capabilities":["rpc-v1"],` +
					`"pending_update":{"version":"9.9.9"},` +
					`"pending_model_list":{"id":"m-1"},` +
					`"pending_local_skills":{"id":"sk-1"}}`
			}
			ack, _ := json.Marshal(wsFrame{Type: "daemon:heartbeat_ack", Payload: json.RawMessage(payload)})
			rig.upWriteMu.Lock()
			_ = conn.WriteMessage(websocket.TextMessage, ack)
			rig.upWriteMu.Unlock()
		}
	}))
	t.Cleanup(rig.upstream.Close)

	creds, err := daemonauth.Load(func(key string) string {
		switch key {
		case daemonauth.EnvDaemonTokens:
			return "worker-a=daemon-token,worker-b=daemon-token-b"
		case daemonauth.EnvDaemonTokenWorkspaces:
			return "worker-a=ws-1,worker-b=ws-1"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("daemonauth.Load: %v", err)
	}
	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "worker-a@ws-1", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}, Online: true})
	reg.PutDaemon(registry.Daemon{ID: "worker-b@ws-1", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}, Online: true})
	disp := dispatch.New(dispatch.Config{}, reg, nopLease{}, nil)
	server := New(Options{
		Credentials: creds,
		Upstream:    NewUpstream(rig.upstream.URL, "test"),
		Identities: map[string]Identity{
			"ws-1": {WorkspaceID: "ws-1", Token: "mul_upstream", DaemonID: "foreman-ws-1"},
			// A second served workspace the rig's credential is NOT bound to:
			// it makes a cross-workspace dial possible if the bridge ever tries.
			"ws-2": {WorkspaceID: "ws-2", Token: "mul_upstream_2", DaemonID: "foreman-ws-2"},
		},
		Registry:   reg,
		Dispatcher: disp,
		DaemonWS:   true,
	})
	rig.server = httptest.NewServer(server)
	disp.SetWakeup(server.NotifyTaskAvailable)
	rig.disp = disp
	t.Cleanup(rig.server.Close)
	return rig
}

func (r *wsRig) dial(t *testing.T) *websocket.Conn {
	t.Helper()
	return r.dialAs(t, "daemon-token")
}

func (r *wsRig) dialAs(t *testing.T, token string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(r.server.URL, "http") + "/api/daemon/ws?runtime_ids=rt-1"
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	header.Set("X-Client-Capabilities", "claim-poll-hints-v1,rpc-v1,skill-bundles-v1")
	header.Set("X-Client-Version", "9.9.9")
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestDaemonWebSocketRelaysFramesAndStripsWSCapabilities(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dial(t)

	// The client's heartbeat is relayed under Foreman's identity.
	beat := wsFrame{Type: "daemon:heartbeat", Payload: json.RawMessage(`{"runtime_id":"rt-1"}`)}
	raw, _ := json.Marshal(beat)
	if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		rig.mu.Lock()
		n := len(rig.frames)
		rig.mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	rig.mu.Lock()
	if len(rig.frames) != 1 || rig.frames[0].Type != "daemon:heartbeat" {
		t.Fatalf("upstream frames = %+v, want the heartbeat", rig.frames)
	}
	headers, query := rig.headers, rig.query
	rig.mu.Unlock()

	if got := headers.Get("X-Client-Capabilities"); got != "skill-bundles-v1" {
		t.Fatalf("upstream capabilities = %q, want only the HTTP capability", got)
	}
	if got := headers.Get("Authorization"); got != "Bearer mul_upstream" {
		t.Fatalf("upstream authorization = %q", got)
	}
	if got := headers.Get("X-Daemon-Id"); got != "foreman-ws-1" {
		t.Fatalf("upstream daemon id = %q", got)
	}
	if !strings.Contains(query, "runtime_ids=rt-1") {
		t.Fatalf("upstream query = %q", query)
	}

	// A server push reaches the daemon.
	push := wsFrame{Type: "daemon:task_available", Payload: json.RawMessage(`{"runtime_id":"rt-1","task_id":"t-1"}`)}
	rawPush, _ := json.Marshal(push)
	rig.mu.Lock()
	up := rig.upConn
	rig.mu.Unlock()
	if up == nil {
		t.Fatal("upstream connection missing")
	}
	rig.upWriteMu.Lock()
	err := up.WriteMessage(websocket.TextMessage, rawPush)
	rig.upWriteMu.Unlock()
	if err != nil {
		t.Fatalf("upstream write: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	// The scripted upstream also answers the heartbeat; skip those frames and
	// wait for the push.
	for {
		_, got, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client read: %v", err)
		}
		var frame wsFrame
		if json.Unmarshal(got, &frame) == nil && frame.Type == "daemon:task_available" {
			return
		}
	}
}

func TestDaemonWebSocketHoldsRegisterAndRPCFrames(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dial(t)

	for _, frame := range []wsFrame{
		{Type: "daemon:register", Payload: json.RawMessage(`{"workspace_id":"ws-1","daemon_id":"leaky"}`)},
		{Type: "daemon:rpc_request", Payload: json.RawMessage(`{"runtime_id":"rt-1","method":"claim"}`)},
	} {
		raw, _ := json.Marshal(frame)
		if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	time.Sleep(150 * time.Millisecond)
	rig.mu.Lock()
	defer rig.mu.Unlock()
	if len(rig.frames) != 0 {
		t.Fatalf("upstream frames = %+v, register/rpc must be held back", rig.frames)
	}
}

func TestDaemonWebSocketRequiresARuntimeForemanServes(t *testing.T) {
	rig := newWSRig(t)
	url := "ws" + strings.TrimPrefix(rig.server.URL, "http") + "/api/daemon/ws?runtime_ids=rt-unknown"
	header := http.Header{}
	header.Set("Authorization", "Bearer daemon-token")
	if _, resp, err := websocket.DefaultDialer.Dial(url, header); err == nil {
		t.Fatal("dial must be refused for an unknown runtime")
	} else if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %v, want 403", resp)
	}
}

func TestDaemonWebSocketIsRefusedWhenDisabled(t *testing.T) {
	rig := newWSRig(t)
	rig.server.Close()
	// Rebuild the same server with the flag off.
	creds, err := daemonauth.Load(func(key string) string {
		switch key {
		case daemonauth.EnvDaemonTokens:
			return "worker-a=daemon-token"
		case daemonauth.EnvDaemonTokenWorkspaces:
			return "worker-a=ws-1"
		default:
			return ""
		}
	})
	if err != nil {
		t.Fatalf("daemonauth.Load: %v", err)
	}
	reg := registry.New()
	reg.PutDaemon(registry.Daemon{ID: "worker-a@ws-1", WorkspaceID: "ws-1", Runtimes: []string{"rt-1"}, Online: true})
	off := httptest.NewServer(New(Options{
		Credentials: creds,
		Upstream:    NewUpstream(rig.upstream.URL, "test"),
		Identities:  map[string]Identity{"ws-1": {WorkspaceID: "ws-1", Token: "mul_upstream", DaemonID: "foreman-ws-1"}},
		Registry:    reg,
		Dispatcher:  dispatch.New(dispatch.Config{}, reg, nopLease{}, nil),
	}))
	t.Cleanup(off.Close)

	url := "ws" + strings.TrimPrefix(off.URL, "http") + "/api/daemon/ws?runtime_ids=rt-1"
	header := http.Header{}
	header.Set("Authorization", "Bearer daemon-token")
	if _, resp, err := websocket.DefaultDialer.Dial(url, header); err == nil {
		t.Fatal("dial must be refused while the flag is off")
	} else if resp == nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %v, want 404", resp)
	}
}

// A websocket heartbeat answer goes through the same three fan-outs as the HTTP
// one: the daemon that popped the server's request keeps it, and every other
// backer of the row receives it on its next answer.
func TestDaemonWebSocketHeartbeatReusesTheFanOuts(t *testing.T) {
	rig := newWSRig(t)
	a := rig.dialAs(t, "daemon-token")
	writeBeat := func(conn *websocket.Conn) wsFrame {
		raw, _ := json.Marshal(wsFrame{Type: "daemon:heartbeat", Payload: json.RawMessage(`{"runtime_id":"rt-1"}`)})
		if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("deadline: %v", err)
		}
		_, got, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var frame wsFrame
		if json.Unmarshal(got, &frame) != nil || frame.Type != "daemon:heartbeat_ack" {
			t.Fatalf("ack = %s", got)
		}
		return frame
	}

	first := writeBeat(a)
	for _, want := range []string{"pending_update", "pending_model_list", "pending_local_skills", "9.9.9", "m-1", "sk-1"} {
		if !strings.Contains(string(first.Payload), want) {
			t.Fatalf("first ack = %s, missing %s", first.Payload, want)
		}
	}

	b := rig.dialAs(t, "daemon-token-b")
	second := writeBeat(b)
	for _, want := range []string{"pending_update", "pending_model_list", "pending_local_skills", "9.9.9", "m-1", "sk-1"} {
		if !strings.Contains(string(second.Payload), want) {
			t.Fatalf("second ack = %s, missing the replayed %s", second.Payload, want)
		}
	}
	for _, ack := range []wsFrame{first, second} {
		if strings.Contains(string(ack.Payload), "rpc-v1") {
			t.Fatalf("ack relays rpc-v1: %s", ack.Payload)
		}
	}
}

// A task is nudged to the socket after the claim lands locally: the server's
// own task_available fires before Foreman has the task, so a daemon woken by
// that frame alone finds an empty queue and sleeps a whole poll interval.
func TestDaemonWebSocketNudgesAClaimedTask(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dialAs(t, "daemon-token")
	claimed := json.RawMessage(`{"id":"task-9","workspace_id":"ws-1","runtime_id":"rt-1",` +
		`"agent":{"name":"worker","model":"m-1"}}`)
	if err := rig.disp.OnClaim(context.Background(), "ws-1", claimed); err != nil {
		t.Fatalf("OnClaim: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var frame wsFrame
	if json.Unmarshal(raw, &frame) != nil || frame.Type != "daemon:task_available" {
		t.Fatalf("frame = %s", raw)
	}
	for _, want := range []string{`"runtime_id":"rt-1"`, `"task_id":"task-9"`} {
		if !strings.Contains(string(frame.Payload), want) {
			t.Fatalf("payload = %s, missing %s", frame.Payload, want)
		}
	}
}

// One workspace's upstream socket dropping must not close the daemon
// connection: the connection spans every workspace, so a single failure would
// otherwise reconnect the daemon (and all its other workspaces) with it. A
// write into the dead socket can succeed locally, so the frame that notices the
// drop is lost; the next beat must reach a freshly dialed socket.
func TestDaemonWebSocketRedialsAfterAnUpstreamDrop(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dialAs(t, "daemon-token")
	beat := func() error {
		raw, _ := json.Marshal(wsFrame{Type: "daemon:heartbeat", Payload: json.RawMessage(`{"runtime_id":"rt-1"}`)})
		if err := conn.WriteMessage(websocket.TextMessage, raw); err != nil {
			return err
		}
		if err := conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
			return err
		}
		_, got, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var frame wsFrame
		if json.Unmarshal(got, &frame) != nil || frame.Type != "daemon:heartbeat_ack" {
			return fmt.Errorf("ack = %s", got)
		}
		return nil
	}

	if err := beat(); err != nil {
		t.Fatalf("first beat: %v", err)
	}
	rig.mu.Lock()
	first := rig.upConn
	rig.mu.Unlock()
	if first == nil {
		t.Fatal("upstream connection missing")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close upstream: %v", err)
	}

	var lastErr error
	for range 6 {
		if lastErr = beat(); lastErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("no ack after the upstream drop: %v", lastErr)
	}
	rig.mu.Lock()
	second := rig.upConn
	rig.mu.Unlock()
	if second == nil || second == first {
		t.Fatal("upstream socket was not re-dialed")
	}
}

// A daemon credential is bound to a workspace set. A frame that names another
// workspace must not make the bridge dial that workspace's upstream socket
// under Foreman's identity for it: that would let one daemon's token borrow
// another workspace's upstream credential.
func TestDaemonWebSocketRefusesAForeignWorkspace(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dialAs(t, "daemon-token")
	rig.mu.Lock()
	before := rig.dials
	rig.mu.Unlock()
	if before != 1 {
		t.Fatalf("upstream dials after handshake = %d, want 1", before)
	}

	foreign, _ := json.Marshal(wsFrame{
		Type:    "daemon:heartbeat",
		Payload: json.RawMessage(`{"workspace_id":"ws-2","runtime_id":"rt-2"}`),
	})
	if err := conn.WriteMessage(websocket.TextMessage, foreign); err != nil {
		t.Fatalf("write: %v", err)
	}
	time.Sleep(200 * time.Millisecond)

	rig.mu.Lock()
	after := rig.dials
	frames := append([]wsFrame(nil), rig.frames...)
	rig.mu.Unlock()
	if after != before {
		t.Fatalf("upstream dials = %d, want %d (no dial for a workspace this credential cannot reach)", after, before)
	}
	for _, f := range frames {
		if strings.Contains(string(f.Payload), "rt-2") {
			t.Fatalf("foreign frame reached upstream: %s", f.Payload)
		}
	}
}

// A heartbeat answer carries rpc-v1 unconditionally, and a daemon takes it as
// permission to move claims onto the socket the bridge will not serve. Every
// answer must leave without it — including the ones that take the early exits
// (a runtime the server has declared gone, or an answer that names no runtime).
func TestDaemonWebSocketStripsCapabilitiesFromEveryAck(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dial(t)

	// The scripted upstream answers each beat; the first answer is the ordinary
	// shape, the early-exit ones are pushed by hand below.
	beat, _ := json.Marshal(wsFrame{Type: "daemon:heartbeat", Payload: json.RawMessage(`{"runtime_id":"rt-1"}`)})
	if err := conn.WriteMessage(websocket.TextMessage, beat); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, raw, err := conn.ReadMessage(); err != nil {
		t.Fatalf("client read: %v", err)
	} else if strings.Contains(string(raw), "rpc-v1") {
		t.Fatalf("ordinary ack relayed rpc-v1: %s", raw)
	}

	rig.mu.Lock()
	up := rig.upConn
	rig.mu.Unlock()
	if up == nil {
		t.Fatal("upstream connection missing")
	}
	gone, _ := json.Marshal(wsFrame{
		Type: "daemon:heartbeat_ack",
		Payload: json.RawMessage(`{"runtime_id":"rt-1","status":"ok",` +
			`"runtime_gone":true,"server_capabilities":["rpc-v1"]}`),
	})
	rig.upWriteMu.Lock()
	err := up.WriteMessage(websocket.TextMessage, gone)
	rig.upWriteMu.Unlock()
	if err != nil {
		t.Fatalf("upstream write: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client read: %v", err)
		}
		var frame wsFrame
		if json.Unmarshal(raw, &frame) != nil || frame.Type != "daemon:heartbeat_ack" {
			continue
		}
		if !strings.Contains(string(frame.Payload), "runtime_gone") {
			continue
		}
		if strings.Contains(string(frame.Payload), "rpc-v1") {
			t.Fatalf("runtime_gone ack relayed rpc-v1: %s", frame.Payload)
		}
		return
	}
}

// The upstream socket is per workspace and carries every runtime's frames.
// A frame that names a runtime this connection does not serve belongs to a
// sibling daemon; relaying it here would let one daemon's answer land on
// another's beat.
func TestDaemonWebSocketDropsUpstreamFramesForAnotherRuntime(t *testing.T) {
	rig := newWSRig(t)
	conn := rig.dial(t)

	rig.mu.Lock()
	up := rig.upConn
	rig.mu.Unlock()
	if up == nil {
		t.Fatal("upstream connection missing")
	}
	foreign, _ := json.Marshal(wsFrame{
		Type:    "daemon:task_available",
		Payload: json.RawMessage(`{"runtime_id":"rt-2","task_id":"t-foreign"}`),
	})
	mine, _ := json.Marshal(wsFrame{
		Type:    "daemon:task_available",
		Payload: json.RawMessage(`{"runtime_id":"rt-1","task_id":"t-mine"}`),
	})
	rig.upWriteMu.Lock()
	_ = up.WriteMessage(websocket.TextMessage, foreign)
	_ = up.WriteMessage(websocket.TextMessage, mine)
	rig.upWriteMu.Unlock()

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("client read: %v", err)
		}
		if strings.Contains(string(raw), "t-foreign") {
			t.Fatalf("a sibling runtime's frame reached the client: %s", raw)
		}
		if strings.Contains(string(raw), "t-mine") {
			return
		}
	}
}
