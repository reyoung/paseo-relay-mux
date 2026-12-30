// Command paseo-relay-mux connects one local Paseo daemon to independent v2 relays.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8787", "loopback IP:port for the Paseo daemon")
	var targets []url.URL
	flag.Func("upstream", "ws:// or wss:// relay URL (repeat for each independent relay)", func(raw string) error {
		u, err := parseRelay(raw)
		if err != nil {
			return err
		}
		for _, target := range targets {
			if target.String() == u.String() {
				return errors.New("duplicate upstream")
			}
		}
		targets = append(targets, u)
		return nil
	})
	flag.Parse()
	if len(targets) == 0 || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	addr, err := netip.ParseAddrPort(*listen)
	if err != nil || !addr.Addr().IsLoopback() {
		log.Fatal("--listen requires a loopback IP and port")
	}
	listener, err := net.Listen("tcp", addr.String())
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mux := newMux(ctx, targets)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("listening on %s for one daemon, %d upstream(s)", listener.Addr(), len(targets))
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		log.Fatal(err)
	}
	mux.Wait()
}

// Both websocket.Dial and ReverseProxy accept HTTP(S) upgrade URLs.
func parseRelay(raw string) (url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "ws" && u.Scheme != "wss") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return url.URL{}, errors.New("expected ws://host[:port] or wss://host[:port] without credentials, query or fragment")
	}
	port := "80"
	if u.Scheme == "wss" {
		u.Scheme = "https"
		port = "443"
	} else {
		u.Scheme = "http"
	}
	if u.Port() != "" || strings.HasSuffix(u.Host, ":") {
		n, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || n == 0 {
			return url.URL{}, errors.New("invalid relay port")
		}
		port = strconv.FormatUint(n, 10)
	}
	u.Host = net.JoinHostPort(strings.ToLower(u.Hostname()), port)
	if u.Path == "" || u.Path == "/" {
		u.Path = "/ws"
	}
	return *u, nil
}

func relayURL(target url.URL, serverID, connectionID string) url.URL {
	q := url.Values{"v": {"2"}, "role": {"server"}, "serverId": {serverID}}
	if connectionID != "" {
		q.Set("connectionId", connectionID)
	}
	target.RawQuery = q.Encode()
	return target
}
