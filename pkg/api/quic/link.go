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

package quic

import (
	"crypto/tls"
	"crypto/x509"
	"net"

	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
)

// linkPeer is the streamPeer of a link connection. Its TLS state carries the
// chains the listener's trust gives the peer's certificate, not the link's.
type linkPeer struct {
	state tls.ConnectionState
	addr  net.Addr
}

// TLSState returns the link connection's TLS state.
func (p linkPeer) TLSState() tls.ConnectionState { return p.state }

// RemoteAddr returns the link connection's remote address.
func (p linkPeer) RemoteAddr() net.Addr { return p.addr }

var (
	_ streamPeer   = linkPeer{}
	_ servedStream = (*quiclink.Stream)(nil)
)

// ServeLinkStream serves one request of the node API on a stream of a QUIC
// link, as the listener serves one on a stream it accepted, and returns when
// the request has ended. It is a quiclink.StreamHandler, registered under
// wire.ProtocolV3 on the embedder's endpoint; which end dialled the connection
// makes no difference.
//
// The caller is the peer's certificate, authenticated as on the listener: the
// link's own verification of it does not count, so a certificate the
// listener's trust does not reach is refused here too. The certificate needs
// the client-authentication key usage at either end of the connection, also
// when the node dialled and the peer was the TLS server.
//
// A stream is served between the server's Start and its Stop, and is reset
// before and after. Stop waits for a stream in progress as it does for a
// listener's, and resets the stream when the grace period ends. The link's
// connection is the embedder's: the server never closes it.
func (s *Server) ServeLinkStream(peer *quiclink.Peer, stream *quiclink.Stream) {
	if !s.admitLinkStream(stream) {
		stream.CancelWrite(0)
		stream.CancelRead(0)
		return
	}
	defer s.linkStreams.Delete(stream)

	state := peer.TLS()
	state.VerifiedChains = s.listenerChains(&state)
	s.handleStream(linkPeer{state: state, addr: peer.RemoteAddr()}, stream)
}

// admitLinkStream counts stream in the wait groups handleStream releases and
// records it for Stop's close pass, or reports false when the server is not
// serving. All of it is under acceptClosingMu: see its doc comment.
func (s *Server) admitLinkStream(stream servedStream) bool {
	s.acceptClosingMu.Lock()
	defer s.acceptClosingMu.Unlock()
	if !s.started || s.acceptClosing {
		return false
	}
	s.wg.Add(1)
	s.streamWG.Add(1)
	s.linkStreams.Store(stream, struct{}{})
	return true
}

// listenerChains returns the chains a handshake on the listener would have
// verified for the peer's certificate. None is returned when a chain verifier
// is bound: every request then asks it, as on a connection the trust pool's
// handshake accepted. None is also what a listener that verifies no client
// certificate gives, and no chain authenticates no one.
//
// Without a chain verifier, a configuration with VerifyPeerCertificate,
// VerifyConnection or GetConfigForClient gives none either: the hook may refuse
// a certificate ClientCAs accepts, or choose another pool, and it cannot be
// asked here, since it belongs to a handshake on the listener.
//
// The certificate must carry the client-authentication key usage also when the
// node dialled and the peer was the TLS server: on the stream the peer is the
// caller, and the listener takes no caller without it.
func (s *Server) listenerChains(state *tls.ConnectionState) [][]*x509.Certificate {
	if len(state.PeerCertificates) == 0 || s.chainVerifier() != nil {
		return nil
	}
	// Verify reads nil roots as the system's; the listener names its own.
	if s.tlsConfig.ClientAuth < tls.VerifyClientCertIfGiven || s.tlsConfig.ClientCAs == nil {
		return nil
	}
	if s.tlsConfig.VerifyPeerCertificate != nil || s.tlsConfig.VerifyConnection != nil || s.tlsConfig.GetConfigForClient != nil {
		return nil
	}
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	chains, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{
		Roots:         s.tlsConfig.ClientCAs,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	if err != nil {
		return nil
	}
	return chains
}
