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

// Package quiclink is a QUIC link for an embedder's own protocols between two
// parties that each hold a certificate (SPEC row quic-link). One Endpoint
// listens and dials on one UDP socket. Both ends present a certificate and
// verify the other's, every connection makes a full handshake, and
// Config.Authorize decides on each peer before anything is delivered. Either
// end then opens named streams with Peer.OpenStream, each served by the handler
// the other end registered for the name with Endpoint.Handle, and sends
// datagrams beside them with Peer.SendDatagram.
//
// The TLS configuration comes from package tlsconfig; the link builds none and
// changes none. The link relays nothing: no call reaches a third party through
// a peer.
//
// Embedders import it as github.com/jeremyhahn/go-qrdb/sdk/go/quiclink.
package quiclink

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// Config configures an Endpoint.
type Config struct {
	// PacketConn is the UDP socket the endpoint listens and dials on. Nothing
	// else may read it while the endpoint is open. Close leaves it open: who
	// opened it closes it.
	PacketConn net.PacketConn
	// TLS is what tlsconfig.QUIC built. Its Server role is required with
	// Accept and must require and verify a client certificate
	// (tls.RequireAndVerifyClientCert). Its Client role is required to dial
	// and must present a certificate; the peer's certificate is checked for
	// its ServerName, or for the dialled IP address when that is empty.
	TLS *tlsconfig.QUICEndpoint
	// Accept makes the endpoint answer inbound handshakes. Without it the
	// endpoint only dials.
	Accept bool
	// Authorize is asked about the peer and its verified chain, leaf first:
	// once for every handshake on the end that accepted, and on the end that
	// dialled once for every call of Dial that a connection is there for. It is
	// required and is called concurrently.
	//
	// An error refuses the peer: the connection is closed and both ends get a
	// *PeerRefusedError; the other end is not told the reason. Asked about a
	// connection the endpoint already keeps, an error refuses it to that call
	// of Dial alone, and the connection stays open. An error that wraps the one
	// of an ended ctx is no refusal.
	//
	// ctx ends with the connection and with the endpoint. On the end that
	// dialled it carries the values of the context given to Dial. For a kept
	// connection it also ends with that context; for a new one, which other
	// calls may wait for too, when the last of them has left.
	Authorize func(ctx context.Context, peer *Peer, chain []*x509.Certificate) error
	// KeepAlive is how long a connection may be silent before this end sends
	// something to hold it, and an address translator's mapping, open. It is
	// at most half of the idle timeout. Zero means what TLS.Transport sets
	// and, without that, a third of the idle timeout and at most 10 seconds. It
	// cannot be turned off.
	KeepAlive time.Duration
	// IdleTimeout is how long a peer may leave this end without an answer
	// before the connection is dropped. The lower value of the two ends
	// counts. Zero means what TLS.Transport sets and, without that, 30 seconds.
	IdleTimeout time.Duration
	// MaxIncomingStreams bounds the streams one peer holds open to this
	// endpoint, and with them the handlers that run for it. A peer that wants
	// one more waits until one ends. Zero means the MaxIncomingStreams of
	// TLS.Transport, or 100 when that is zero too.
	MaxIncomingStreams int
	// Logger receives the refusals of inbound peers and, at debug level, the
	// datagrams dropped for want of a handler. Nil means slog.Default.
	Logger *slog.Logger
}

// Endpoint listens and dials on one UDP socket. It is safe for concurrent use.
type Endpoint struct {
	cfg      Config
	quic     *quicgo.Config
	tr       *quicgo.Transport
	listener *quicgo.Listener // nil when the endpoint only dials
	// datagrams is the handler of HandleDatagrams.
	datagrams atomic.Pointer[DatagramHandler]

	// ctx ends when Close begins.
	ctx    context.Context
	cancel context.CancelFunc
	// accepting ends with the accept loop.
	accepting sync.WaitGroup
	closing   sync.Once
	closeErr  error
	// handlers serve the streams the peers open.
	handlers streamHandlers

	// peers holds the open connections, closed with the endpoint. It is nil
	// once Close began.
	mu    sync.Mutex
	peers map[*Peer]struct{}

	// keep holds the connection to each dialled address.
	keep keeper
}

// New returns an endpoint on cfg.PacketConn. With cfg.Accept it answers
// handshakes from now on. A configuration that would leave a peer unverified
// or unasked is refused with a *ConfigError.
func New(cfg Config) (*Endpoint, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	e := &Endpoint{
		cfg:   cfg,
		quic:  &quicgo.Config{},
		tr:    &quicgo.Transport{Conn: cfg.PacketConn},
		peers: map[*Peer]struct{}{},
	}
	if cfg.TLS.Transport != nil {
		e.quic = cfg.TLS.Transport.Clone()
	}
	if err := cfg.keepOpen(e.quic); err != nil {
		return nil, err
	}
	// The link has no unidirectional stream, so a peer may open none.
	e.quic.MaxIncomingUniStreams = -1
	e.quic.EnableDatagrams = true
	if cfg.MaxIncomingStreams > 0 {
		e.quic.MaxIncomingStreams = int64(cfg.MaxIncomingStreams)
	} else if e.quic.MaxIncomingStreams == 0 {
		e.quic.MaxIncomingStreams = defaultMaxIncomingStreams
	}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	if cfg.Accept {
		ln, err := e.tr.Listen(cfg.TLS.Server, e.quic)
		if err != nil {
			e.cancel()
			_ = e.tr.Close()
			return nil, fmt.Errorf("quiclink: listen: %w", err)
		}
		e.listener = ln
		e.accepting.Go(e.accept)
	}
	return e, nil
}

// check refuses a configuration under which a peer could connect without
// presenting a certificate, without a full handshake or without being asked
// about.
func (c *Config) check() error {
	refuse := func(field, reason string) error { return &ConfigError{Field: field, Reason: reason} }
	switch {
	case c.PacketConn == nil:
		return refuse("PacketConn", "required")
	case c.Authorize == nil:
		return refuse("Authorize", "required: every peer is asked about")
	case c.MaxIncomingStreams < 0:
		return refuse("MaxIncomingStreams", "must not be negative")
	case c.TLS == nil:
		return refuse("TLS", "required")
	case c.TLS.Transport != nil && c.TLS.Transport.Allow0RTT:
		return refuse("TLS.Transport", "early data is never allowed")
	case c.Accept && c.TLS.Server == nil:
		return refuse("TLS.Server", "required to accept")
	case !c.Accept && c.TLS.Client == nil:
		return refuse("TLS.Client", "required by an endpoint that only dials")
	}
	if srv := c.TLS.Server; c.Accept {
		if srv.ClientAuth != tls.RequireAndVerifyClientCert {
			return refuse("TLS.Server", "must require and verify a client certificate")
		}
		if !srv.SessionTicketsDisabled {
			return refuse("TLS.Server", "must issue no session ticket")
		}
	}
	if cl := c.TLS.Client; cl != nil {
		if cl.GetClientCertificate == nil {
			return refuse("TLS.Client", "must present a certificate")
		}
		if cl.InsecureSkipVerify {
			return refuse("TLS.Client", "must verify the peer's chain")
		}
		if cl.ClientSessionCache != nil {
			return refuse("TLS.Client", "must keep no session")
		}
	}
	return nil
}

// Addr returns the local address of the endpoint's socket.
func (e *Endpoint) Addr() net.Addr { return e.cfg.PacketConn.LocalAddr() }

// Dial returns the connection to the endpoint at addr, a host and port. The
// endpoint keeps one for each addr, as it is written: while it lives, Dial
// returns it. When there is none Dial makes one, and tries again after a growing
// wait until a peer answers or ctx ends. Calls that wait for the same addr share
// one dial, which goes on until the last of them has left.
//
// Dial has no bound of its own: with a ctx that never ends it waits for a peer
// that is down for as long as the endpoint is open. Give ctx a deadline.
//
// The callers of one addr get the same *Peer, and Peer.Close ends it for all of
// them. addr is not resolved again while its connection lives: a changed DNS
// record counts from the next connection on, and a host name and its IP address
// are two addrs with a connection each.
//
// Every call asks Config.Authorize about the peer with the values of its own
// ctx, also when the connection was there before. A refusal is returned to the
// call it was decided for and to no other.
//
// It returns a *PeerRefusedError when either end refused the other, which is
// final, a *PeerUnreachableError when no connection was made, and an
// *EndpointClosedError once the endpoint is closed. A certificate that fails the
// check of either end is a refusal. An address that is none, a peer with no
// protocol in common, or one whose certificate this end cannot use at all, is
// unreachable at once.
//
// The far end decides on this one after its own side of the handshake, so its
// refusal may come after Dial returned: it then ends Peer.Context, and the next
// Dial makes a new connection.
func (e *Endpoint) Dial(ctx context.Context, addr string) (*Peer, error) {
	if e.cfg.TLS.Client == nil {
		return nil, &ConfigError{Field: "TLS.Client", Reason: "required to dial"}
	}
	if e.ctx.Err() != nil {
		return nil, &EndpointClosedError{}
	}
	return e.dialKept(ctx, addr)
}

// dialOnce makes one attempt to connect to addr. A peer beside an error is one
// that Config.Authorize was asked about; its connection is closed.
func (e *Endpoint) dialOnce(ctx context.Context, addr string) (*Peer, error) {
	raddr, err := resolve(ctx, addr)
	if err != nil {
		return nil, &PeerUnreachableError{Addr: addr, Err: err}
	}
	quic, confirmed := e.quic.Clone(), newConfirmation(e.quic.TokenStore)
	quic.TokenStore = confirmed
	conn, err := e.tr.Dial(ctx, raddr, e.cfg.TLS.Client, quic)
	if err != nil {
		if e.ctx.Err() != nil {
			return nil, &EndpointClosedError{}
		}
		if refused := refusal(raddr.String(), err); refused != nil {
			return nil, refused
		}
		return nil, &PeerUnreachableError{Addr: addr, Err: err}
	}
	peer := newPeer(conn, confirmed.done, e.ctx.Done())
	if !e.track(peer) {
		return nil, &EndpointClosedError{}
	}
	if err := peer.decide(ctx, e.cfg.Authorize); err != nil {
		return peer, err
	}
	go e.receiveDatagrams(peer)
	go e.serveStreams(peer)
	return peer, nil
}

// Close closes every connection and stops listening. Each peer's context ends
// with an *EndpointClosedError. It does not wait for a Config.Authorize, a
// StreamHandler or a DatagramHandler that is running; the context of that call,
// stream or peer has ended.
func (e *Endpoint) Close() error {
	e.closing.Do(func() {
		e.cancel()
		e.mu.Lock()
		peers := e.peers
		e.peers = nil
		e.mu.Unlock()
		if e.listener != nil {
			_ = e.listener.Close()
		}
		for p := range peers {
			p.close(closedCode, &EndpointClosedError{})
		}
		// The loop first closes the connections still in the listener's
		// queue: the transport would drop them without telling the far end.
		e.accepting.Wait()
		e.closeErr = e.tr.Close()
	})
	return e.closeErr
}

// accept asks about every inbound peer until the listener is closed.
func (e *Endpoint) accept() {
	for {
		// Not e.ctx: Accept hands out what is queued before it reports that
		// the listener is closed.
		conn, err := e.listener.Accept(context.Background())
		if err != nil {
			if e.ctx.Err() == nil {
				e.cfg.Logger.Error("quiclink: endpoint stopped accepting", "addr", e.Addr().String(), "error", err)
			}
			return
		}
		peer := newPeer(conn, nil, e.ctx.Done())
		if !e.track(peer) {
			continue
		}
		go func() {
			// Close ends the hook through the peer, which carries the cause.
			if err := peer.authorize(context.Background(), e.cfg.Authorize); err != nil {
				if e.ctx.Err() == nil {
					e.cfg.Logger.Warn("quiclink: inbound peer not admitted", "peer", peer.addr(), "error", err)
				}
				return
			}
			go e.receiveDatagrams(peer)
			e.serveStreams(peer)
		}()
	}
}

// track keeps p until its connection ends. Once the endpoint is closed it
// closes p instead and returns false.
func (e *Endpoint) track(p *Peer) bool {
	e.mu.Lock()
	open := e.peers != nil
	if open {
		e.peers[p] = struct{}{}
	}
	e.mu.Unlock()
	if !open {
		p.close(closedCode, &EndpointClosedError{})
		return false
	}
	// Not p.ctx, which ends before the far end is told: Close waits for that.
	context.AfterFunc(p.conn.Context(), func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		delete(e.peers, p)
	})
	return true
}

// resolve returns the UDP address of addr, an IPv4 one when the host has both
// kinds, as net.ResolveUDPAddr does; unlike it, it ends with ctx.
func resolve(ctx context.Context, addr string) (*net.UDPAddr, error) {
	host, service, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "udp", service)
	if err != nil {
		// Unlike a host, a port that is not known now will not be later.
		return nil, &net.AddrError{Err: err.Error(), Addr: addr}
	}
	// An address without a host or a port names no peer, now or later.
	if host == "" {
		return nil, &net.AddrError{Err: "missing host in address", Addr: addr}
	}
	if port == 0 {
		return nil, &net.AddrError{Err: "missing port in address", Addr: addr}
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	ip := ips[0].Unmap()
	for _, candidate := range ips {
		if candidate = candidate.Unmap(); candidate.Is4() {
			ip = candidate
			break
		}
	}
	return &net.UDPAddr{IP: ip.AsSlice(), Port: port, Zone: ip.Zone()}, nil
}
