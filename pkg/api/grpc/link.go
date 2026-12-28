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

package grpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"

	"github.com/jeremyhahn/go-qrdb/pkg/api/connlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// LinkProtocol names the link streams that carry a party's own TLS session to
// the gRPC API (SPEC row quic-link). The link peer opens one with
// quiclink.Peer.OpenStream and copies the party's bytes onto it and back.
const LinkProtocol = "qrdb-grpc-tls/1"

var (
	errLinkNoAuthorizer = errors.New("gRPC link session: no authorizer")
	errLinkNotServing   = errors.New("gRPC link session: the gRPC server is not serving")
	errLinkPeerLimit    = errors.New("gRPC link session: the link peer holds its limit of connections")
	errLinkEnded        = errors.New("gRPC link session: ended before it was admitted")
	errLinkNoTLS        = errors.New("gRPC link session: the handshake gave no TLS state")
)

// linkAuthorizer decides on one party, by the link peer that carries it and
// the party's verified chain, leaf first.
type linkAuthorizer = func(ctx context.Context, peer *quiclink.Peer, party []*x509.Certificate) error

// ServeLinkSession ends the TLS session a party behind peer opened, on stream,
// and serves it this server's gRPC API, modules included. It returns when the
// session has ended: nil once it was served, and the reason when it was
// refused. It is refused before Start and after Stop.
//
// The session is TLS 1.3 with a full handshake and a client certificate,
// whatever the listener asks for. The caller of its calls is the party that
// ended it, never peer, which sees and forwards only TLS records. What
// authenticates, authorizes, limits and audits a call is the listener's; the
// address of the caller, which the limits count by, is peer's.
//
// authorize is required. It is asked once, after the handshake and before the
// first call, with peer and the party's verified chain, leaf first. An error
// ends the session. ctx ends with the session, and the session with the link
// connection that carries it.
func (s *Server) ServeLinkSession(peer *quiclink.Peer, stream *quiclink.Stream, authorize func(ctx context.Context, peer *quiclink.Peer, party []*x509.Certificate) error) error {
	if authorize == nil {
		return errLinkNoAuthorizer
	}
	ln := s.links.Load()
	if ln == nil {
		return errLinkNotServing
	}
	return ln.serve(peer, stream, authorize)
}

// linkListener hands the sessions of link streams to the running gRPC server.
type linkListener struct {
	addr net.Addr
	// tls ends the sessions; tlsErr is why there is none.
	tls    *tls.Config
	tlsErr error
	// verifier resolves a party's chain when the handshake built none.
	verifier auth.IssuerVerifier
	// perPeer is the listener's cap on connections of one address, counted
	// for the sessions of the link.
	perPeer *connlimit.Counter
	conns   chan net.Conn
	// open ends when the listener is closed.
	open  context.Context
	close context.CancelFunc
}

// newLinkListener returns the listener of the link sessions of a server that
// listens at addr with cfg.
func newLinkListener(addr net.Addr, cfg *tls.Config, verifier auth.IssuerVerifier, maxPerPeer int) *linkListener {
	open, closeFn := context.WithCancel(context.Background())
	ln := &linkListener{
		addr:     addr,
		verifier: verifier,
		perPeer:  connlimit.NewCounter(maxPerPeer),
		conns:    make(chan net.Conn),
		open:     open,
		close:    closeFn,
	}
	ln.tls, ln.tlsErr = linkTLSConfig(cfg, verifier)
	return ln
}

// Accept returns the next session handed to serve.
func (l *linkListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.open.Done():
		return nil, net.ErrClosed
	}
}

// Close refuses further sessions and ends those not admitted yet, so that a
// graceful stop does not wait for a handshake or for an authorizer.
func (l *linkListener) Close() error {
	l.close()
	return nil
}

// Addr returns the address of the server's own listener.
func (l *linkListener) Addr() net.Addr { return l.addr }

// serve hands one session to the gRPC server and waits for its end.
func (l *linkListener) serve(peer *quiclink.Peer, stream *quiclink.Stream, authorize linkAuthorizer) error {
	if l.tlsErr != nil {
		return fmt.Errorf("gRPC link session: TLS configuration: %w", l.tlsErr)
	}
	release, ok := l.perPeer.Admit(peer.RemoteAddr())
	if !ok {
		return errLinkPeerLimit
	}
	defer release()

	ctx, cancel := context.WithCancelCause(peer.Context())
	c := &linkConn{peer: peer, stream: stream, local: l.addr, authorize: authorize, ctx: ctx, cancel: cancel}
	c.unwatch = context.AfterFunc(l.open, func() { c.end(errLinkNotServing) })
	defer c.unwatch()

	select {
	case l.conns <- c:
	case <-l.open.Done():
	case <-ctx.Done():
	}
	// A session never handed over ends here too: what ends the listener ends
	// it, and the link's end ends ctx.
	<-ctx.Done()
	cause := context.Cause(ctx)
	c.end(cause)
	if c.wasAdmitted() {
		return nil
	}
	return cause
}

// linkConn is the connection beneath a party's TLS session: one link stream.
type linkConn struct {
	peer      *quiclink.Peer
	stream    *quiclink.Stream
	local     net.Addr
	authorize linkAuthorizer

	// ctx ends with the session, its cause the reason.
	ctx    context.Context
	cancel context.CancelCauseFunc
	// unwatch stops the listener's close from ending the session.
	unwatch func() bool

	// writeMu keeps the stream's Close from meeting a Write.
	writeMu sync.Mutex

	// mu guards what follows, and the deadlines against end's.
	mu       sync.Mutex
	ended    bool
	admitted bool
}

// Read reads from the stream.
func (c *linkConn) Read(p []byte) (int, error) { return c.stream.Read(p) }

// Write writes to the stream.
func (c *linkConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.hasEnded() {
		return 0, net.ErrClosed
	}
	return c.stream.Write(p)
}

// Close ends the session. It does not wait for the peer: a Read or Write that
// is running returns.
func (c *linkConn) Close() error {
	c.end(errLinkEnded)
	return nil
}

// LocalAddr returns the address of the server's own listener.
func (c *linkConn) LocalAddr() net.Addr { return c.local }

// RemoteAddr returns the address of the link peer.
func (c *linkConn) RemoteAddr() net.Addr { return c.peer.RemoteAddr() }

// SetDeadline sets the deadlines of Read and Write.
func (c *linkConn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.SetWriteDeadline(t))
}

// SetReadDeadline sets the deadline of Read.
func (c *linkConn) SetReadDeadline(t time.Time) error {
	return c.setDeadline(c.stream.SetReadDeadline, t)
}

// SetWriteDeadline sets the deadline of Write.
func (c *linkConn) SetWriteDeadline(t time.Time) error {
	return c.setDeadline(c.stream.SetWriteDeadline, t)
}

// setDeadline sets one deadline unless the session has ended: end's own must
// stay, or the Write it waits for would run on.
func (c *linkConn) setDeadline(set func(time.Time) error, t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return net.ErrClosed
	}
	return set(t)
}

// end ends the session for cause; the first cause stays. When it returns, no
// Write is running and the stream is closed, with what was written before
// still delivered.
func (c *linkConn) end(cause error) {
	c.mu.Lock()
	c.ended = true
	c.cancel(cause)
	c.stream.CancelRead(0)
	// A deadline that has passed makes a running Write return. Neither this
	// nor Close can fail on a stream that is still open.
	_ = c.stream.SetWriteDeadline(time.Unix(1, 0))
	c.mu.Unlock()

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.stream.Close()
}

// admit marks the session as served, and reports false when it has ended.
func (c *linkConn) admit() bool {
	if !c.unwatch() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended || c.ctx.Err() != nil {
		return false
	}
	c.admitted = true
	return true
}

func (c *linkConn) hasEnded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ended
}

func (c *linkConn) wasAdmitted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.admitted
}

// linkTLSCredentials handshakes a link session with its own configuration and
// every other connection with the listener's.
type linkTLSCredentials struct {
	credentials.TransportCredentials
	link credentials.TransportCredentials
}

// ServerHandshake handshakes raw.
func (c *linkTLSCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	if _, ok := raw.(*linkConn); ok {
		return c.link.ServerHandshake(raw)
	}
	return c.TransportCredentials.ServerHandshake(raw)
}

// Clone keeps the choice.
func (c *linkTLSCredentials) Clone() credentials.TransportCredentials {
	return &linkTLSCredentials{TransportCredentials: c.TransportCredentials.Clone(), link: c.link.Clone()}
}

// linkAdmission asks a link session's authorizer about the party once the
// credentials it wraps have handshaked and tracked the session. It is the
// outermost wrapper, so a party that loses its standing while the authorizer
// runs is cut off as well.
type linkAdmission struct {
	credentials.TransportCredentials
	verifier auth.IssuerVerifier
}

// ServerHandshake handshakes raw and, for a link session, admits the party.
func (c *linkAdmission) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ServerHandshake(raw)
	lc, ok := raw.(*linkConn)
	if !ok {
		return conn, info, err
	}
	if err != nil {
		err = fmt.Errorf("gRPC link session: handshake: %w", err)
		lc.end(err)
		return nil, nil, err
	}
	if err := c.admit(lc, info); err != nil {
		lc.end(err)
		// Closing what the wrapped credentials returned makes them forget it.
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, info, nil
}

// admit resolves the party's verified chain and asks the authorizer.
func (c *linkAdmission) admit(lc *linkConn, info credentials.AuthInfo) error {
	tlsInfo, ok := info.(credentials.TLSInfo)
	if !ok {
		return errLinkNoTLS
	}
	chains, err := auth.ResolveVerifiedChains(lc.ctx, &tlsInfo.State, c.verifier)
	if err != nil {
		return fmt.Errorf("gRPC link session: party certificate: %w", err)
	}
	if err := lc.authorize(lc.ctx, lc.peer, chains[0]); err != nil {
		return fmt.Errorf("gRPC link session: party refused: %w", err)
	}
	if !lc.admit() {
		return errLinkEnded
	}
	return nil
}

// Clone keeps the wrapper.
func (c *linkAdmission) Clone() credentials.TransportCredentials {
	return &linkAdmission{TransportCredentials: c.TransportCredentials.Clone(), verifier: c.verifier}
}

// linkTLSConfig returns the configuration that ends a link session on a server
// whose listener has base: base's certificates, trust and checks under the
// policy of package tlsconfig, with a client certificate required.
func linkTLSConfig(base *tls.Config, verifier auth.IssuerVerifier) (*tls.Config, error) {
	opts := tlsconfig.ServerOptions{
		Certificates:          base.Certificates,
		GetCertificate:        base.GetCertificate,
		ClientAuth:            linkClientAuth(base, verifier),
		ClientCAs:             base.ClientCAs,
		NextProtos:            base.NextProtos,
		VerifyPeerCertificate: base.VerifyPeerCertificate,
		VerifyConnection:      base.VerifyConnection,
	}
	if choose := base.GetConfigForClient; choose != nil {
		opts.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			got, err := choose(hello)
			if err != nil || got == nil {
				return nil, err
			}
			// A clone: the hook may return the listener's own.
			own := got.Clone()
			own.ClientAuth = linkClientAuth(got, verifier)
			return own, nil
		}
	}
	return tlsconfig.Server(opts)
}

// linkClientAuth returns the policy that requires a client certificate where
// cfg may only ask for one. The handshake verifies the certificate against
// cfg's pool, except where that pool is not the whole trust of the listener:
// there, linkAdmission verifies it with verifier before any call, and refuses
// it when there is none.
func linkClientAuth(cfg *tls.Config, verifier auth.IssuerVerifier) tls.ClientAuthType {
	if cfg.ClientCAs == nil {
		return tls.RequireAnyClientCert
	}
	if verifier == nil || cfg.ClientAuth >= tls.VerifyClientCertIfGiven {
		return tls.RequireAndVerifyClientCert
	}
	return tls.RequireAnyClientCert
}
