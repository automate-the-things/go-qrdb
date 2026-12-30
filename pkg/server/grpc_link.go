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

package server

import (
	"context"
	"crypto/x509"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
)

// errLinkBeforeStart ends a link session that came before Start.
var errLinkBeforeStart = errors.New("the gRPC server is not started")

// LinkSessionAuthorizer decides on one party behind a link peer, by the peer
// that carries its TLS session and the party's verified chain, leaf first. An
// error ends the session before any call is served; the party is not told the
// reason. ctx ends with the session. It is called concurrently.
type LinkSessionAuthorizer func(ctx context.Context, peer *quiclink.Peer, party []*x509.Certificate) error

// GRPCLinkHandler returns the handler to register with
// quiclink.Endpoint.Handle under the LinkProtocol of package pkg/api/grpc. It
// serves the node's gRPC API, modules included, to a party behind a link peer:
// the peer copies the party's own TLS session onto the stream, and can neither
// read nor change it. The party presents a client certificate and is the
// caller of its calls, under the authentication, permissions, limits and audit
// of the gRPC listener.
//
// authorize is required and is asked once for each session, after its
// handshake and before its first call. A session that comes before Start or
// after Stop is refused.
//
// It returns false when the server has no gRPC API (protocols.grpc is off).
func (s *Server) GRPCLinkHandler(authorize LinkSessionAuthorizer) (quiclink.StreamHandler, bool) {
	if !s.config.Protocols.GRPC {
		return nil, false
	}
	return func(peer *quiclink.Peer, stream *quiclink.Stream) {
		err := errLinkBeforeStart
		if srv := s.grpcWebBackend.Load(); srv != nil {
			err = srv.ServeLinkSession(peer, stream, authorize)
		}
		if err != nil {
			s.logger.Warn("gRPC link session refused", "peer", peer.RemoteAddr().String(), "error", err)
		}
	}, true
}
