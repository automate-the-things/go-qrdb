// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package keydelivery

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// ProtocolV1 is the TLS ALPN identifier (RFC 7301) of the first key-delivery
// wire version: an HTTP/1.1 POST of a JSON Envelope to /v1/cluster/keydelivery
// on the REST listener, answered with a JSON acknowledgement.
const ProtocolV1 = "qrdb-keydelivery/1"

// Protocols is the ordered list of TLS ALPN identifiers a key-delivery peer
// offers and accepts, current first. It is the wire-version negotiation of
// the key-delivery channel (SPEC row rolling-upgrades, clause (2)): a release
// that changes the envelope or its framing prepends its new identifier and
// keeps exactly the previous one, which the release after deletes: nodes one
// release apart always share a version. A sender that offers none of these is
// refused by crypto/tls with the no_application_protocol alert (120), never a
// decode failure. Callers must not modify it.
var Protocols = []string{ProtocolV1}

// Negotiated reports whether proto, a connection's negotiated ALPN protocol,
// is one of Protocols.
func Negotiated(proto string) bool {
	return slices.Contains(Protocols, proto)
}

// HeaderWireVersions is the request header in which a key-delivery sender
// carries the wire versions it speaks, comma-separated, current first (SPEC
// row rolling-upgrades clause (2): the HTTP-carried key-delivery channel
// carries its version in a request header as well as ALPN). The receiver
// refuses a request whose header names none of Protocols before it reads
// the body.
const HeaderWireVersions = "X-Qrdb-Keydelivery-Wire"

// HeaderValue is the HeaderWireVersions value a sender of this build sends.
func HeaderValue() string { return strings.Join(Protocols, ", ") }

// SpeaksHeader parses a HeaderWireVersions value into the versions the
// sender offered and reports whether any is one of Protocols. An absent or
// empty header offers nothing.
func SpeaksHeader(value string) (offered []string, ok bool) {
	for _, p := range strings.Split(value, ",") {
		if p = strings.TrimSpace(p); p != "" {
			offered = append(offered, p)
			if Negotiated(p) {
				ok = true
			}
		}
	}
	return offered, ok
}

// ServeProtocols makes srv serve a TLS connection that negotiated one of
// Protocols as HTTP/1.1, the key-delivery framing. net/http closes a TLS
// connection whose negotiated ALPN protocol has no srv.TLSNextProto entry,
// so each of Protocols gets one that serves the connection with srv's
// handler. Registering a TLSNextProto entry turns off net/http's default
// HTTP/2, so a server with no explicit Protocols keeps HTTP/1 and HTTP/2.
// Call it before srv serves.
//
// Each negotiated connection is served by an inner HTTP/1.1 server, which
// srv.Shutdown drains with srv: an idle kept-alive connection is closed at
// once, an active one after its request, and a connection handed over once
// the shutdown has begun is closed unserved.
func ServeProtocols(srv *http.Server) {
	ServeHTTP1Protocols(srv, Protocols...)
}

// ServeHTTP1Protocols makes srv serve a TLS connection that negotiated one
// of protos, ALPN identifiers of a node-to-node channel framed as HTTP/1.1
// (Protocols, and the cluster-enrolment ones of pkg/clusterenroll), as
// HTTP/1.1 with srv's handler, exactly as ServeProtocols describes. The
// REST listener calls it once with every such protocol it offers.
func ServeHTTP1Protocols(srv *http.Server, protos ...string) {
	if srv.Protocols == nil && srv.TLSNextProto == nil {
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetHTTP2(true)
		srv.Protocols = &p
	}
	if srv.TLSNextProto == nil {
		srv.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	}
	inner := &innerServers{live: make(map[*http.Server]struct{})}
	srv.RegisterOnShutdown(inner.shutdown)
	for _, proto := range protos {
		srv.TLSNextProto[proto] = inner.serveHTTP1
	}
}

// innerServers tracks the inner servers of one outer server's negotiated
// connections, so the outer server's Shutdown reaches them.
type innerServers struct {
	mu     sync.Mutex
	closed bool
	live   map[*http.Server]struct{}
}

// add registers s; it reports false once the outer server is shutting down.
func (i *innerServers) add(s *http.Server) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed {
		return false
	}
	i.live[s] = struct{}{}
	return true
}

func (i *innerServers) remove(s *http.Server) {
	i.mu.Lock()
	delete(i.live, s)
	i.mu.Unlock()
}

// shutdown runs when the outer server's Shutdown starts: it refuses later
// handovers and shuts every live inner server down. The outer Shutdown waits
// for the handed-over connections, so its deadline bounds this; Close on the
// outer server closes those connections outright.
func (i *innerServers) shutdown() {
	i.mu.Lock()
	i.closed = true
	live := make([]*http.Server, 0, len(i.live))
	for s := range i.live {
		live = append(live, s)
	}
	i.mu.Unlock()
	for _, s := range live {
		go func() { _ = s.Shutdown(context.Background()) }()
	}
}

// serveHTTP1 serves conn, a TLS connection that negotiated a key-delivery
// protocol, as HTTP/1.1 with h until the connection closes: net/http closes
// conn when a TLSNextProto function returns. The connection reaches the
// inner server behind a plain net.Conn, so it does not dispatch on the
// negotiated protocol again; h (net/http's ALPN handler) still sets each
// request's TLS state from conn.
func (i *innerServers) serveHTTP1(outer *http.Server, conn *tls.Conn, h http.Handler) {
	done := make(chan struct{})
	var once sync.Once
	inner := &http.Server{
		Handler:           h,
		ReadTimeout:       outer.ReadTimeout,
		ReadHeaderTimeout: outer.ReadHeaderTimeout,
		WriteTimeout:      outer.WriteTimeout,
		IdleTimeout:       outer.IdleTimeout,
		MaxHeaderBytes:    outer.MaxHeaderBytes,
		ErrorLog:          outer.ErrorLog,
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateClosed || state == http.StateHijacked {
				once.Do(func() { close(done) })
			}
		},
	}
	if !i.add(inner) {
		return
	}
	defer i.remove(inner)
	l := &oneConnListener{conn: plainConn{conn}}
	_ = inner.Serve(l)
	if !l.handed.Load() {
		// The inner server was shut down before it took the connection.
		return
	}
	<-done
}

// plainConn hides a *tls.Conn's type from the inner HTTP/1.1 server.
type plainConn struct{ net.Conn }

// oneConnListener hands out its connection once, then reports itself
// closed, which ends Serve while the connection's own goroutine serves on.
type oneConnListener struct {
	conn   net.Conn
	once   sync.Once
	handed atomic.Bool
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	var c net.Conn
	l.once.Do(func() { c = l.conn })
	if c == nil {
		return nil, net.ErrClosed
	}
	l.handed.Store(true)
	return c, nil
}

func (l *oneConnListener) Close() error { return nil }

func (l *oneConnListener) Addr() net.Addr { return l.conn.LocalAddr() }
