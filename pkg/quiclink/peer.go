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

package quiclink

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

// The application codes a link closes a connection with.
const (
	// closedCode says the endpoint was closed.
	closedCode quicgo.ApplicationErrorCode = 0
	// refusedCode says this end refuses the peer. It is a number no other
	// protocol is likely to use: the far end may not be a link endpoint.
	refusedCode quicgo.ApplicationErrorCode = 0x716c7265
)

// Peer is one connection to another party, whichever end dialled it. It is
// safe for concurrent use.
type Peer struct {
	conn *quicgo.Conn
	// ctx ends with the connection; its cause is the typed error.
	ctx context.Context
	end context.CancelCauseFunc
	// closing lets one close through, so that both ends are told the same.
	closing sync.Once
	// confirmed is closed when the far end is known to have completed the
	// handshake; it is nil on the end that accepted, which completes last.
	confirmed <-chan struct{}
	// hurry is closed when the endpoint closes.
	hurry <-chan struct{}
}

// newPeer returns the peer of an established connection.
func newPeer(conn *quicgo.Conn, confirmed, hurry <-chan struct{}) *Peer {
	p := &Peer{conn: conn, confirmed: confirmed, hurry: hurry}
	p.ctx, p.end = context.WithCancelCause(context.Background())
	context.AfterFunc(conn.Context(), func() {
		err := context.Cause(conn.Context())
		if refused := refusal(p.addr(), err); refused != nil {
			err = refused
		}
		p.end(err)
	})
	return p
}

// TLS returns the state of the connection's handshake, with the peer's
// certificate and its verified chains.
func (p *Peer) TLS() tls.ConnectionState { return p.conn.ConnectionState().TLS }

// RemoteAddr returns the address the peer is reached at. Behind address
// translation it is the translator's.
func (p *Peer) RemoteAddr() net.Addr { return p.conn.RemoteAddr() }

// Context returns a context that ends when the connection does. Its
// context.Cause is a *PeerRefusedError when either end refused the other, an
// *EndpointClosedError when this endpoint was closed, and the error of the
// connection otherwise.
func (p *Peer) Context() context.Context { return p.ctx }

// Close cuts the peer off. Both ends get a *PeerRefusedError. Closing a peer
// whose connection already ended does nothing. Right after Dial it may wait a
// round trip, so that the far end has the peer it is told about.
//
// Endpoint.Dial returns one peer to every caller of an address, and Close ends
// it for all of them, with its streams. The next Dial makes a new connection. A
// caller that is only done with its own work closes its streams instead.
func (p *Peer) Close() error {
	p.close(refusedCode, &PeerRefusedError{Addr: p.addr()})
	return nil
}

// close ends the connection with code; cause is what this end is told. Only
// the first close counts, and none does once the connection ended.
func (p *Peer) close(code quicgo.ApplicationErrorCode, cause error) {
	p.closing.Do(func() {
		p.end(cause)
		if code == refusedCode {
			p.awaitConfirmed()
		}
		_ = p.conn.CloseWithError(code, "")
	})
}

// confirmLimit bounds the wait for a far end that does not complete the
// handshake.
const confirmLimit = 3 * time.Second

// awaitConfirmed waits until the far end completed the handshake. The end that
// dialled completes first; a refusal it sent at once would end the handshake
// at the far end, which would then have no peer and no typed error.
func (p *Peer) awaitConfirmed() {
	if p.confirmed == nil {
		return
	}
	limit := time.NewTimer(confirmLimit)
	defer limit.Stop()
	select {
	case <-p.confirmed:
	case <-p.conn.Context().Done():
	case <-p.hurry:
	case <-limit.C:
	}
}

// confirmation learns that the far end completed the handshake: only then does
// it send an address token (RFC 9000 section 8.1.3), and a QUIC connection
// tells of that nowhere but in its token store.
type confirmation struct {
	quicgo.TokenStore
	once sync.Once
	done chan struct{}
}

// newConfirmation returns the confirmation of one dialled connection. Tokens
// go to store, or nowhere when it is nil.
func newConfirmation(store quicgo.TokenStore) *confirmation {
	if store == nil {
		store = quicgo.NewLRUTokenStore(1, 1)
	}
	return &confirmation{TokenStore: store, done: make(chan struct{})}
}

// Put implements quicgo.TokenStore.
func (c *confirmation) Put(key string, token *quicgo.ClientToken) {
	c.once.Do(func() { close(c.done) })
	c.TokenStore.Put(key, token)
}

func (p *Peer) addr() string { return p.conn.RemoteAddr().String() }

// authorize asks hook about the peer and closes the connection when it is
// refused. ctx bounds the hook, which also ends with the connection. The
// error is typed.
func (p *Peer) authorize(ctx context.Context, hook func(context.Context, *Peer, []*x509.Certificate) error) error {
	undecided, err := p.ask(ctx, hook)
	switch {
	case undecided:
		p.close(closedCode, p.givenUp())
	case err != nil:
		p.close(refusedCode, &PeerRefusedError{Addr: p.addr(), Err: err})
	}
	// The connection may have ended while the hook ran: refused by the other
	// end, closed by the hook, or lost.
	cause := context.Cause(p.ctx)
	var (
		refused *PeerRefusedError
		closed  *EndpointClosedError
	)
	switch {
	case cause == nil:
		return nil
	case errors.As(cause, &refused), errors.As(cause, &closed):
		return cause
	case err != nil && !undecided:
		return &PeerRefusedError{Addr: p.addr(), Err: err}
	default:
		return &PeerUnreachableError{Addr: p.addr(), Err: cause}
	}
}

// ask returns what hook answers about the peer, and whether that is no decision.
// ctx bounds the hook, which also ends with the connection.
func (p *Peer) ask(ctx context.Context, hook func(context.Context, *Peer, []*x509.Certificate) error) (undecided bool, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(p.ctx, func() { cancel(context.Cause(p.ctx)) })()

	chain, err := verifiedChain(p.conn.ConnectionState())
	if err == nil {
		err = hook(ctx, p, chain)
	}
	return p.undecided(ctx, err), err
}

// undecided reports whether err, which a hook returned, says no more than that
// ctx or the connection ended: the hook has not refused the peer.
func (p *Peer) undecided(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() == nil && p.ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(p.ctx))
}

// givenUp returns why this end leaves a peer it has not decided on.
func (p *Peer) givenUp() error {
	select {
	case <-p.hurry:
		return &EndpointClosedError{}
	default:
		return context.Canceled
	}
}

// errNotFull and errNoChain refuse a connection the configuration New checked
// does not make; a hook in it that swaps the configuration could.
var (
	errNotFull = errors.New("the handshake was resumed or carried early data")
	errNoChain = errors.New("the peer's certificate was not verified")
)

// verifiedChain returns the peer's verified certificate chain, leaf first. It
// fails for a connection that did not verify one in a full handshake.
func verifiedChain(state quicgo.ConnectionState) ([]*x509.Certificate, error) {
	if state.TLS.DidResume || state.Used0RTT {
		return nil, errNotFull
	}
	if len(state.TLS.VerifiedChains) == 0 {
		return nil, errNoChain
	}
	return state.TLS.VerifiedChains[0], nil
}

// cryptoErrorBase is the QUIC transport error of TLS alert 0 (RFC 9001
// section 4.8).
const cryptoErrorBase quicgo.TransportErrorCode = 0x100

// refusal returns err as a *PeerRefusedError when it says that one end
// refused the other: the link's refusal code, or a TLS alert about a
// certificate. It returns nil for any other error.
func refusal(addr string, err error) *PeerRefusedError {
	var app *quicgo.ApplicationError
	if errors.As(err, &app) && app.ErrorCode == refusedCode {
		return &PeerRefusedError{Addr: addr, Remote: app.Remote, Err: err}
	}
	var transport *quicgo.TransportError
	if errors.As(err, &transport) && certificateAlert(transport.ErrorCode) {
		return &PeerRefusedError{Addr: addr, Remote: transport.Remote, Err: err}
	}
	return nil
}

// certificateAlert reports whether code is a TLS alert about the certificate
// of the end that receives it (RFC 8446 section 6.2).
func certificateAlert(code quicgo.TransportErrorCode) bool {
	switch code {
	case cryptoErrorBase + 42, // bad_certificate
		cryptoErrorBase + 43,  // unsupported_certificate
		cryptoErrorBase + 44,  // certificate_revoked
		cryptoErrorBase + 45,  // certificate_expired
		cryptoErrorBase + 46,  // certificate_unknown
		cryptoErrorBase + 48,  // unknown_ca
		cryptoErrorBase + 49,  // access_denied
		cryptoErrorBase + 51,  // decrypt_error: not signed with the certificate's key
		cryptoErrorBase + 116: // certificate_required
		return true
	default:
		return false
	}
}
