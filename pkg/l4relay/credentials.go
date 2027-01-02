// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package l4relay

import (
	"context"
	"crypto/tls"
	"net"
	"time"

	"google.golang.org/grpc/credentials"
)

// handshakeTimeout bounds the TLS handshake of a gRPC connection served here.
// It is grpc-go's default, which reading the ClientHello has cleared.
const handshakeTimeout = 120 * time.Second

// Credentials is Listener for a gRPC server. It wraps the server's transport
// credentials and not its listener, because grpc-go sets TCP_USER_TIMEOUT only
// on a *net.TCPConn it accepted itself. A connection from Relayed goes to creds
// unread. It returns creds unchanged when s has no Decider.
func (s *Server) Credentials(ctx context.Context, creds credentials.TransportCredentials, target string, cfg *tls.Config) credentials.TransportCredentials {
	if s.Decider == nil {
		return creds
	}
	return &relayCredentials{
		TransportCredentials: creds,
		relayer:              &relayer{ctx: ctx, server: s, target: target, tls: cfg},
	}
}

// relayCredentials handshakes only the connections this node serves itself.
type relayCredentials struct {
	credentials.TransportCredentials
	relayer *relayer
}

// ServerHandshake handshakes raw, or takes it from the server and relays it,
// which the server is told by credentials.ErrConnDispatched. grpc-go calls it
// on a goroutine for each connection.
func (c *relayCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	if isRelayed(raw) {
		return c.TransportCredentials.ServerHandshake(raw)
	}
	local, relay, err := c.relayer.admit(raw)
	if err != nil {
		return nil, nil, err
	}
	if relay != nil {
		go relay()
		return nil, nil, credentials.ErrConnDispatched
	}
	if err := raw.SetReadDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return nil, nil, err
	}
	return c.TransportCredentials.ServerHandshake(local)
}

// Clone clones the wrapped credentials and keeps the relay.
func (c *relayCredentials) Clone() credentials.TransportCredentials {
	return &relayCredentials{TransportCredentials: c.TransportCredentials.Clone(), relayer: c.relayer}
}
