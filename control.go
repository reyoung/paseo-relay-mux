package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type controlMessage struct {
	Type          string   `json:"type"`
	ConnectionID  string   `json:"connectionId"`
	ConnectionIDs []string `json:"connectionIds"`
}

func (m *mux) runRelay(ctx context.Context, daemon *websocket.Conn, target url.URL, serverID string) {
	control := relayURL(target, serverID, "")
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	delay := time.Second
	for ctx.Err() == nil {
		upstream, response, err := websocket.Dial(ctx, control.String(), &websocket.DialOptions{HTTPClient: client})
		if err == nil {
			log.Printf("relay %s: connected", target.Host)
			started := time.Now()
			m.bridge(ctx, daemon, upstream, target, serverID)
			if time.Since(started) >= 10*time.Second {
				delay = time.Second
			}
		} else if response != nil {
			log.Printf("relay %s: control upgrade returned HTTP %d", target.Host, response.StatusCode)
		} else if cause, ok := errors.AsType[*url.Error](err); ok && ctx.Err() == nil {
			// The outer error includes the request URL and the daemon's server ID.
			log.Printf("relay %s: %v", target.Host, cause.Err)
		}
		if ctx.Err() != nil {
			return
		}
		log.Printf("relay %s: disconnected, retrying in %s", target.Host, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
			delay = min(2*delay, 30*time.Second)
		}
	}
}

// Each relay owns a separate ID namespace. Only its control reader mutates
// aliases. A reconnect gets fresh IDs, so late data requests cannot attach
// to a new client that reused an old upstream ID.
func (m *mux) bridge(ctx context.Context, daemon, upstream *websocket.Conn, target url.URL, serverID string) {
	aliases := make(map[string]string)
	register := func(id string) string {
		if aliases[id] == "" {
			aliases[id] = m.addRoute(relayURL(target, serverID, id))
		}
		return aliases[id]
	}
	disconnect := func(id string) error {
		localID, ok := aliases[id]
		if !ok {
			return nil
		}
		delete(aliases, id)
		m.removeRoute(localID)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return sendControl(ctx, daemon, map[string]string{"type": "disconnected", "connectionId": localID})
	}
	readControl(ctx, upstream, func(msg controlMessage) error {
		switch msg.Type {
		case "sync":
			ids := make([]string, 0, len(msg.ConnectionIDs))
			for _, raw := range msg.ConnectionIDs {
				if id := strings.TrimSpace(raw); id != "" {
					ids = append(ids, register(id))
				}
			}
			return sendControl(ctx, daemon, map[string]any{"type": "sync", "connectionIds": ids})
		case "connected":
			if id := strings.TrimSpace(msg.ConnectionID); id != "" {
				return sendControl(ctx, daemon, map[string]string{"type": "connected", "connectionId": register(id)})
			}
		case "disconnected":
			return disconnect(strings.TrimSpace(msg.ConnectionID))
		}
		return nil
	})
	upstream.CloseNow()
	for id := range aliases {
		disconnect(id)
	}
}

func sendControl(ctx context.Context, socket *websocket.Conn, message any) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return wsjson.Write(deadline, socket, message)
}

func readControl(ctx context.Context, socket *websocket.Conn, handle func(controlMessage) error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	socket.SetReadLimit(1 << 20)
	go func() {
		defer cancel()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				deadline, stop := context.WithTimeout(ctx, 20*time.Second)
				err := socket.Ping(deadline)
				stop()
				if err != nil {
					return
				}
			}
		}
	}()

	for {
		var msg controlMessage
		if err := wsjson.Read(ctx, socket, &msg); err != nil {
			return
		}
		// Older relays and daemons also use application-level heartbeats.
		if msg.Type == "ping" {
			if err := sendControl(ctx, socket, map[string]any{"type": "pong", "ts": time.Now().UnixMilli()}); err != nil {
				return
			}
		} else if handle != nil && handle(msg) != nil {
			return
		}
	}
}
