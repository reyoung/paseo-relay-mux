package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// One control connection owns the local listener. A data socket may only
// claim an ID that this daemon received on that control connection.
type mux struct {
	ctx      context.Context
	targets  []url.URL
	handlers sync.WaitGroup

	mu       sync.Mutex
	serverID string
	routes   map[string]*route
}

type route struct {
	Target url.URL
	Cancel context.CancelFunc // non-nil while a data socket is attached
}

func newMux(ctx context.Context, targets []url.URL) *mux {
	return &mux{ctx: ctx, targets: targets, routes: make(map[string]*route)}
}

// Wait is called after HTTP shutdown, which does not wait for upgraded sockets.
func (m *mux) Wait() {
	m.handlers.Wait()
}

func (m *mux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/ws" {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Origin") != "" {
		http.Error(w, "daemon connections only", http.StatusForbidden)
		return
	}
	q := r.URL.Query()
	id := q.Get("serverId")
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") ||
		q.Get("role") != "server" || q.Get("v") != "2" || strings.TrimSpace(id) == "" {
		http.Error(w, "expected a Paseo v2 server WebSocket", http.StatusBadRequest)
		return
	}
	m.handlers.Add(1)
	defer m.handlers.Done()

	if q.Has("connectionId") {
		m.serveData(w, r, id, q.Get("connectionId"))
		return
	}
	m.serveControl(w, r, id)
}

func (m *mux) serveControl(w http.ResponseWriter, r *http.Request, id string) {
	m.mu.Lock()
	if m.serverID != "" {
		m.mu.Unlock()
		http.Error(w, "a daemon is already connected", http.StatusConflict)
		return
	}
	m.serverID = id
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.serverID = ""
		m.mu.Unlock()
	}()

	daemon, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer daemon.CloseNow()
	log.Print("daemon connected")
	ctx, cancel := context.WithCancel(m.ctx)
	var workers sync.WaitGroup
	for _, target := range m.targets {
		workers.Go(func() {
			m.runRelay(ctx, daemon, target, id)
		})
	}
	readControl(ctx, daemon, nil)
	cancel()
	workers.Wait()
	log.Print("daemon disconnected")
}

func (m *mux) addRoute(target url.URL) string {
	localID := rand.Text()
	m.mu.Lock()
	m.routes[localID] = &route{Target: target}
	m.mu.Unlock()
	return localID
}

func (m *mux) removeRoute(localID string) {
	m.mu.Lock()
	data := m.routes[localID]
	delete(m.routes, localID)
	if data.Cancel != nil {
		data.Cancel()
	}
	m.mu.Unlock()
}

func (m *mux) serveData(w http.ResponseWriter, r *http.Request, serverID, localID string) {
	m.mu.Lock()
	data := m.routes[localID]
	if data == nil || m.serverID != serverID {
		m.mu.Unlock()
		http.Error(w, "unknown connection", http.StatusNotFound)
		return
	}
	if data.Cancel != nil {
		m.mu.Unlock()
		http.Error(w, "connection already attached", http.StatusConflict)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	data.Cancel = cancel
	m.mu.Unlock()
	defer func() {
		cancel()
		m.mu.Lock()
		data.Cancel = nil
		m.mu.Unlock()
	}()

	proxyData(w, r.WithContext(ctx), data.Target, cancel)
}

// ReverseProxy closes the upstream on cancellation. A write to a stalled
// daemon can still block its copy loop, so close the local socket as well.
type dataWriter struct {
	http.ResponseWriter
	Context context.Context
}

func (w dataWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		context.AfterFunc(w.Context, func() { conn.Close() })
	}
	return conn, rw, err
}

// Only rewrite the upgrade. The standard library tunnels WebSocket frames
// directly, including binary, fragmented, ping and close frames.
func proxyData(w http.ResponseWriter, r *http.Request, target url.URL, cancel context.CancelFunc) {
	timeout := time.AfterFunc(10*time.Second, cancel)
	defer timeout.Stop()
	proxy := httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL = &target
			pr.Out.Host = ""
			pr.Out.Header = http.Header{"Connection": {"Upgrade"}, "Upgrade": {"websocket"}}
			for key, values := range pr.In.Header {
				if strings.HasPrefix(key, "Sec-Websocket-") {
					pr.Out.Header[key] = values
				}
			}
		},
		ModifyResponse: func(res *http.Response) error {
			timeout.Stop()
			if res.StatusCode != http.StatusSwitchingProtocols {
				return errors.New("relay refused upgrade")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.Printf("relay %s: data upgrade failed", target.Host)
			http.Error(w, "relay data connection failed", http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(dataWriter{w, r.Context()}, r)
}
