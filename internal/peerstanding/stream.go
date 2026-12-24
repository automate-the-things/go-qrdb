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

package peerstanding

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"

	"google.golang.org/grpc/credentials"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ConnState returns the http.Server.ConnState hook that tracks the TLS
// connections of an HTTP/1.1 and HTTP/2 listener by the peer's certificate. A
// nil registry returns nil, which is a server without the hook.
//
// A connection is tracked from its first active state, which net/http reports
// after the handshake and before any handler runs, until it is closed or
// hijacked. One without a client certificate has no peer and is not tracked.
func (r *Registry) ConnState() func(net.Conn, http.ConnState) {
	if r == nil {
		return nil
	}
	// open maps a net.Conn to its untrack call. net/http reports the states of
	// one connection in order, so one key is never written concurrently.
	var open sync.Map
	return func(conn net.Conn, state http.ConnState) {
		switch state {
		case http.StateActive:
			tlsConn, ok := conn.(*tls.Conn)
			if !ok {
				return
			}
			if _, seen := open.Load(conn); seen {
				return
			}
			// The connection beneath TLS is the one closed: tls.Conn.Close
			// first sends an alert, and can wait seconds for a peer that
			// does not read.
			open.Store(conn, r.trackTLS(tlsConn.ConnectionState(), tlsConn.NetConn()))
		case http.StateClosed, http.StateHijacked:
			tracked, _ := open.LoadAndDelete(conn)
			if untrack, ok := tracked.(func()); ok {
				untrack()
			}
		}
	}
}

// Credentials wraps a gRPC server's transport credentials so every connection
// they handshake is tracked by the peer's certificate until it is closed. A nil
// registry returns c unchanged.
//
// The credentials are wrapped and not the listener because grpc-go sets its
// TCP options only on the *net.TCPConn it accepted itself.
func (r *Registry) Credentials(c credentials.TransportCredentials) credentials.TransportCredentials {
	if r == nil {
		return c
	}
	return &trackingCredentials{TransportCredentials: c, registry: r}
}

// trackTLS tracks raw, the connection beneath a finished TLS handshake, and
// returns its untrack call, which does nothing when the peer presented no
// certificate.
func (r *Registry) trackTLS(state tls.ConnectionState, raw net.Conn) (untrack func()) {
	if len(state.PeerCertificates) == 0 {
		return func() {}
	}
	return r.Track(user.ComputeSPKIThumbprint(state.PeerCertificates[0]), func(error) error {
		// The server may be closing the same connection at this moment.
		if err := raw.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})
}

// trackingCredentials tracks every connection it handshakes.
type trackingCredentials struct {
	credentials.TransportCredentials
	registry *Registry
}

// ServerHandshake handshakes raw and tracks it.
func (c *trackingCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ServerHandshake(raw)
	if err != nil {
		return conn, info, err
	}
	tlsInfo, ok := info.(credentials.TLSInfo)
	if !ok {
		return conn, info, nil
	}
	return &untrackingConn{Conn: conn, untrack: c.registry.trackTLS(tlsInfo.State, raw)}, info, nil
}

// Clone keeps the wrapper.
func (c *trackingCredentials) Clone() credentials.TransportCredentials {
	return &trackingCredentials{TransportCredentials: c.TransportCredentials.Clone(), registry: c.registry}
}

// untrackingConn forgets its connection when it is closed.
type untrackingConn struct {
	net.Conn
	untrack func()
}

// Close closes the connection and forgets it.
func (c *untrackingConn) Close() error {
	defer c.untrack()
	return c.Conn.Close()
}
