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
	"crypto/tls"
	"net"
	"net/http"
	"slices"
	"sync"
)

// ProtocolV1 is the TLS ALPN identifier (RFC 7301) of the first key-delivery
// wire version: an HTTP/1.1 POST of a JSON Envelope to /v1/cluster/keydelivery
// on the REST listener, answered with a JSON acknowledgement.
const ProtocolV1 = "qrdb-keydelivery/1"

// Protocols is the ordered list of TLS ALPN identifiers a key-delivery peer
// offers and accepts, current first. It is the wire-version negotiation of
// the key-delivery channel (SPEC row rolling-upgrades, clause (2)): a release
// that changes the envelope or its framing prepends its new identifier and
// keeps exactly the previous one, which the release after deletes (ruling
// 913, engineering note Q4). A sender that offers none of these is refused by
// crypto/tls with the no_application_protocol alert (120), never a decode
// failure. Callers must not modify it.
var Protocols = []string{ProtocolV1}

// Negotiated reports whether proto, a connection's negotiated ALPN protocol,
// is one of Protocols.
func Negotiated(proto string) bool {
	return slices.Contains(Protocols, proto)
}

// ServeProtocols makes srv serve a TLS connection that negotiated one of
// Protocols as HTTP/1.1, the key-delivery framing. net/http closes a TLS
// connection whose negotiated ALPN protocol has no srv.TLSNextProto entry,
// so each of Protocols gets one that serves the connection with srv's
// handler. Registering a TLSNextProto entry turns off net/http's default
// HTTP/2, so a server with no explicit Protocols keeps HTTP/1 and HTTP/2.
// Call it before srv serves.
func ServeProtocols(srv *http.Server) {
	if srv.Protocols == nil && srv.TLSNextProto == nil {
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetHTTP2(true)
		srv.Protocols = &p
	}
	if srv.TLSNextProto == nil {
		srv.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	}
	for _, proto := range Protocols {
		srv.TLSNextProto[proto] = serveHTTP1
	}
}

// serveHTTP1 serves conn, a TLS connection that negotiated a key-delivery
// protocol, as HTTP/1.1 with h until the connection closes: net/http closes
// conn when a TLSNextProto function returns. The connection reaches the
// inner server behind a plain net.Conn, so it does not dispatch on the
// negotiated protocol again; h (net/http's ALPN handler) still sets each
// request's TLS state from conn.
func serveHTTP1(outer *http.Server, conn *tls.Conn, h http.Handler) {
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
	_ = inner.Serve(&oneConnListener{conn: plainConn{conn}})
	<-done
}

// plainConn hides a *tls.Conn's type from the inner HTTP/1.1 server.
type plainConn struct{ net.Conn }

// oneConnListener hands out its connection once, then reports itself
// closed, which ends Serve while the connection's own goroutine serves on.
type oneConnListener struct {
	conn net.Conn
	once sync.Once
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	var c net.Conn
	l.once.Do(func() { c = l.conn })
	if c == nil {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l *oneConnListener) Close() error { return nil }

func (l *oneConnListener) Addr() net.Addr { return l.conn.LocalAddr() }
