package main

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const testServerID = "srv_demo+1"

type arrival struct {
	socket *websocket.Conn
	query  url.Values
}

type relayStub struct {
	URL        url.URL
	arrivals   chan arrival
	RejectNext atomic.Bool
}

func newRelay(t *testing.T) *relayStub {
	relay := &relayStub{arrivals: make(chan arrival, 16)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			http.NotFound(w, r)
			return
		}
		if relay.RejectNext.Swap(false) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		relay.arrivals <- arrival{ws, r.URL.Query()}
	}))
	t.Cleanup(srv.Close)
	target, err := parseRelay(strings.Replace(srv.URL, "http", "ws", 1))
	if err != nil {
		t.Fatal(err)
	}
	relay.URL = target
	return relay
}

func (s *relayStub) Accept(t *testing.T, connectionID string) *websocket.Conn {
	t.Helper()
	select {
	case a := <-s.arrivals:
		t.Cleanup(func() { a.socket.CloseNow() })
		if a.query.Get("v") != "2" || a.query.Get("role") != "server" ||
			a.query.Get("serverId") != testServerID || a.query.Get("connectionId") != connectionID {
			t.Fatalf("unexpected upstream query: %v", a.query)
		}
		return a.socket
	case <-time.After(4 * time.Second):
		t.Fatalf("no upstream socket for %q", connectionID)
		return nil
	}
}

func startMux(t *testing.T, targets ...url.URL) (context.Context, url.URL) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	handler := newMux(ctx, targets)
	srv := httptest.NewServer(handler)
	t.Cleanup(func() {
		cancel()
		srv.Close()
		handler.Wait()
	})
	u, err := url.Parse(srv.URL + "/ws")
	if err != nil {
		t.Fatal(err)
	}
	return ctx, *u
}

func dial(t *testing.T, ctx context.Context, u url.URL) *websocket.Conn {
	t.Helper()
	ws, _, err := websocket.Dial(ctx, u.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.CloseNow() })
	return ws
}

func wantRejected(t *testing.T, ctx context.Context, u url.URL, status int) {
	t.Helper()
	ws, resp, err := websocket.Dial(ctx, u.String(), nil)
	if ws != nil {
		ws.CloseNow()
	}
	if err == nil || resp == nil || resp.StatusCode != status {
		t.Fatalf("expected HTTP %d for %s, got %v", status, u.String(), err)
	}
}

func exchange(t *testing.T, ctx context.Context, from, to *websocket.Conn, event controlMessage) controlMessage {
	t.Helper()
	if err := wsjson.Write(ctx, from, event); err != nil {
		t.Fatal(err)
	}
	return receive(t, ctx, to)
}

func receive(t *testing.T, ctx context.Context, ws *websocket.Conn) controlMessage {
	t.Helper()
	var msg controlMessage
	if err := wsjson.Read(ctx, ws, &msg); err != nil {
		t.Fatal(err)
	}
	return msg
}

func transfer(t *testing.T, ctx context.Context, from, to *websocket.Conn, kind websocket.MessageType, body []byte) {
	t.Helper()
	to.SetReadLimit(2 << 20)
	if err := from.Write(ctx, kind, body); err != nil {
		t.Fatal(err)
	}
	gotKind, got, err := to.Read(ctx)
	if err != nil || gotKind != kind || !bytes.Equal(body, got) {
		t.Fatalf("expected %v with %d bytes, got %v with %d bytes: %v", kind, len(body), gotKind, len(got), err)
	}
}

func TestIndependentRelays(t *testing.T) {
	a, b := newRelay(t), newRelay(t)
	ctx, endpoint := startMux(t, a.URL, b.URL)
	daemon := dial(t, ctx, relayURL(endpoint, testServerID, ""))
	left, right := a.Accept(t, ""), b.Accept(t, "")

	const shared = "same/id + ?&"
	sync := controlMessage{Type: "sync", ConnectionIDs: []string{shared}}
	first := exchange(t, ctx, left, daemon, sync)
	if first.Type != "sync" || len(first.ConnectionIDs) != 1 {
		t.Fatalf("unexpected sync: %+v", first)
	}
	leftID := first.ConnectionIDs[0]
	event := controlMessage{Type: "connected", ConnectionID: shared}
	second := exchange(t, ctx, right, daemon, event)
	rightID := second.ConnectionID
	if second.Type != "connected" || leftID == "" || rightID == "" || leftID == rightID {
		t.Fatalf("expected two distinct routes, got %q and %q", leftID, rightID)
	}

	localA := dial(t, ctx, relayURL(endpoint, testServerID, leftID))
	remoteA := a.Accept(t, shared)
	localB := dial(t, ctx, relayURL(endpoint, testServerID, rightID))
	remoteB := b.Accept(t, shared)
	if got := exchange(t, ctx, left, daemon, event); got.ConnectionID != leftID {
		t.Fatalf("duplicate event changed route: %+v", got)
	}
	transfer(t, ctx, localA, remoteA, websocket.MessageBinary, bytes.Repeat([]byte{0, 255, 5}, 65536))
	transfer(t, ctx, remoteB, localB, websocket.MessageText, []byte("来自另一条线路"))
	transfer(t, ctx, remoteA, localA, websocket.MessageText, []byte("from A"))

	gone := exchange(t, ctx, left, daemon, controlMessage{Type: "disconnected", ConnectionID: shared})
	if gone.Type != "disconnected" || gone.ConnectionID != leftID {
		t.Fatalf("wrong disconnect: %+v", gone)
	}
	if _, _, err := localA.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("disconnected data socket was not closed")
	}
	wantRejected(t, ctx, relayURL(endpoint, testServerID, leftID), http.StatusNotFound)
	transfer(t, ctx, localB, remoteB, websocket.MessageBinary, []byte{0, 1, 255})
}

func TestControlReconnectAndCleanup(t *testing.T) {
	a, b := newRelay(t), newRelay(t)
	ctx, endpoint := startMux(t, a.URL, b.URL)
	daemon := dial(t, ctx, relayURL(endpoint, testServerID, ""))
	left, right := a.Accept(t, ""), b.Accept(t, "")
	event := controlMessage{Type: "connected", ConnectionID: "client"}
	leftID := exchange(t, ctx, left, daemon, event).ConnectionID
	rightID := exchange(t, ctx, right, daemon, event).ConnectionID
	leftData := dial(t, ctx, relayURL(endpoint, testServerID, leftID))
	a.Accept(t, "client")
	rightData := dial(t, ctx, relayURL(endpoint, testServerID, rightID))
	peer := b.Accept(t, "client")

	left.CloseNow()
	if msg := receive(t, ctx, daemon); msg.Type != "disconnected" || msg.ConnectionID != leftID {
		t.Fatalf("wrong disconnect: %+v", msg)
	}
	if _, _, err := leftData.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatal("stale data socket survived control loss")
	}
	transfer(t, ctx, peer, rightData, websocket.MessageText, []byte("still connected"))
	replacement := a.Accept(t, "")
	next := exchange(t, ctx, replacement, daemon, controlMessage{Type: "sync", ConnectionIDs: []string{"client"}})
	if len(next.ConnectionIDs) != 1 || next.ConnectionIDs[0] == leftID {
		t.Fatalf("expected fresh ID, got %+v", next)
	}
	wantRejected(t, ctx, relayURL(endpoint, testServerID, leftID), http.StatusNotFound)
	recovered := dial(t, ctx, relayURL(endpoint, testServerID, next.ConnectionIDs[0]))
	transfer(t, ctx, recovered, a.Accept(t, "client"), websocket.MessageText, []byte("recovered"))
	transfer(t, ctx, rightData, peer, websocket.MessageText, []byte("uninterrupted"))

	daemon.CloseNow()
	for _, ws := range []*websocket.Conn{right, replacement, peer, recovered} {
		if _, _, err := ws.Read(ctx); err == nil || ctx.Err() != nil {
			t.Fatal("connection survived daemon shutdown")
		}
	}
}

func TestAdmissionAndHeartbeat(t *testing.T) {
	relay := newRelay(t)
	ctx, endpoint := startMux(t, relay.URL)
	control := relayURL(endpoint, testServerID, "")
	invalid := control
	invalid.RawQuery = "v=2&serverId=srv&role=client"
	wantRejected(t, ctx, invalid, http.StatusBadRequest)
	invalid.RawQuery = "v=1&serverId=srv&role=server"
	wantRejected(t, ctx, invalid, http.StatusBadRequest)
	wantRejected(t, ctx, relayURL(endpoint, testServerID, "unknown"), http.StatusNotFound)
	daemon := dial(t, ctx, control)
	remote := relay.Accept(t, "")
	wantRejected(t, ctx, control, http.StatusConflict)
	for _, ws := range []*websocket.Conn{daemon, remote} {
		if got := exchange(t, ctx, ws, ws, controlMessage{Type: "ping"}); got.Type != "pong" {
			t.Fatalf("expected pong, got %+v", got)
		}
	}
	msg := exchange(t, ctx, remote, daemon, controlMessage{Type: "connected", ConnectionID: "a"})
	wantRejected(t, ctx, relayURL(endpoint, "other", msg.ConnectionID), http.StatusNotFound)
	data := relayURL(endpoint, testServerID, msg.ConnectionID)
	local := dial(t, ctx, data)
	peer := relay.Accept(t, "a")
	wantRejected(t, ctx, data, http.StatusConflict)
	transfer(t, ctx, local, peer, websocket.MessageText, []byte("original"))
}

func TestSyncAfterFailedUpgrade(t *testing.T) {
	relay := newRelay(t)
	ctx, endpoint := startMux(t, relay.URL)
	daemon := dial(t, ctx, relayURL(endpoint, testServerID, ""))
	remote := relay.Accept(t, "")
	msg := exchange(t, ctx, remote, daemon, controlMessage{Type: "connected", ConnectionID: "retry"})
	data := relayURL(endpoint, testServerID, msg.ConnectionID)
	relay.RejectNext.Store(true)
	wantRejected(t, ctx, data, http.StatusBadGateway)
	sync := exchange(t, ctx, remote, daemon, controlMessage{Type: "sync", ConnectionIDs: []string{"retry"}})
	if len(sync.ConnectionIDs) != 1 || sync.ConnectionIDs[0] != msg.ConnectionID {
		t.Fatalf("missing retry route: %+v", sync)
	}
	local := dial(t, ctx, data)
	transfer(t, ctx, relay.Accept(t, "retry"), local, websocket.MessageBinary, []byte{0, 1})
}

type pipeWriter struct {
	*httptest.ResponseRecorder
	Conn net.Conn
}

func (w pipeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.Conn, bufio.NewReadWriter(bufio.NewReader(w.Conn), bufio.NewWriter(w.Conn)), nil
}

func TestCancelStalledDataWriter(t *testing.T) {
	// An unbuffered pipe stalls the proxy as soon as the daemon stops reading.
	relay := newRelay(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	local, daemon := net.Pipe()
	defer daemon.Close()
	daemon.SetReadDeadline(time.Now().Add(4 * time.Second))
	req := httptest.NewRequestWithContext(ctx, "GET", "/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxyData(pipeWriter{httptest.NewRecorder(), local}, req, relayURL(relay.URL, testServerID, "slow"), cancel)
	}()
	reader := bufio.NewReader(daemon)
	res, err := http.ReadResponse(reader, req)
	if err != nil || res.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade failed: %v", err)
	}
	defer res.Body.Close()
	if err := relay.Accept(t, "slow").Write(ctx, websocket.MessageBinary, make([]byte, 64<<10)); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadByte(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy still blocked writing to daemon after cancellation")
	}
}

func TestRelayURL(t *testing.T) {
	for raw, want := range map[string]string{
		"wss://Example.org":      "https://example.org:443/ws",
		"ws://[::1]:5000/":       "http://[::1]:5000/ws",
		"ws://localhost/path/ws": "http://localhost:80/path/ws",
	} {
		got, err := parseRelay(raw)
		if err != nil || got.String() != want {
			t.Errorf("%q: got %q and %v, want %q", raw, got.String(), err, want)
		}
	}
	for _, raw := range []string{"", "ws://", "http://host", "ws://host:65536", "ws://a@host", "ws://host?x=1", "ws://host#x"} {
		if _, err := parseRelay(raw); err == nil {
			t.Errorf("unexpectedly accepted %q", raw)
		}
	}
}
