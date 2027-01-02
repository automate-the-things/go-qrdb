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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"
)

const (
	// nodeTimeout bounds the time one serving node has to accept the tunnel
	// and answer the client's hello, before the next node is tried.
	nodeTimeout = 5 * time.Second

	// alertLinger bounds the wait for a refused client to close its end. A
	// close with the client's bytes unread resets the connection, and a reset
	// can discard the alert before the client has read it.
	alertLinger = 500 * time.Millisecond

	// answerBytes is the size of the first read from a serving node.
	answerBytes = 16 << 10
)

// The TLS alerts a refused client gets (RFC 8446, 6).
const (
	recordTypeAlert       = 21
	alertLevelFatal       = 2
	alertInternalError    = 80
	alertUnrecognizedName = 112
)

var (
	errNameRefused   = errors.New("l4relay: no tenant is served by the client's server name")
	errNoServingNode = errors.New("l4relay: the tenant has no serving node to relay to")
)

// Decider says what becomes of a client's connection by the server name in its
// ClientHello.
type Decider interface {
	// Decide is asked for every name a client sends, in lower case and as
	// often as clients connect. A connection that names no server is served
	// here without asking. ctx ends when the listener stops.
	Decide(ctx context.Context, serverName string) Decision
}

// Decision is what becomes of one connection. The zero value refuses it with
// the TLS alert unrecognized_name.
type Decision struct {
	// Local serves the connection on this node, as without a relay.
	Local bool
	// Tenant is the tenant the name belongs to. Set without Local, it relays
	// the connection to one of Nodes.
	Tenant string
	// Nodes are the REST listener addresses of the tenant's serving nodes, in
	// the order to try them. When none answers, the client gets the TLS alert
	// internal_error.
	Nodes []string
}

// relayer decides on the connections of one listener and carries the ones that
// go to another node.
type relayer struct {
	ctx    context.Context
	server *Server
	target string
	tls    *tls.Config
}

// admit reads the ClientHello from conn and decides on the connection:
//
//   - local is the connection to serve here, from its first byte;
//   - relay, when a serving node has answered, carries the connection until it
//     ends, and closes it;
//   - err says why the connection was refused. The client has its alert, and
//     closing conn is left to the caller.
func (r *relayer) admit(conn net.Conn) (local net.Conn, relay func(), err error) {
	release := context.AfterFunc(r.ctx, func() { _ = conn.Close() })
	name, sent, hello, startsTLS, err := r.hello(conn)
	decision := Decision{Local: true}
	var unreadable *MalformedHelloError
	switch {
	case err == nil && !startsTLS:
		// The client goes on in the clear and names no server.
	case err == nil:
		decision = r.server.Decider.Decide(r.ctx, name)
	case errors.Is(err, ErrNoSNI), errors.As(err, &unreadable):
		// This node's own TLS answers these, as it does without a relay.
	default:
		release()
		return nil, nil, err
	}
	if decision.Local {
		if !release() {
			return nil, nil, context.Cause(r.ctx)
		}
		return r.local(conn, sent, hello, startsTLS), nil, nil
	}
	if decision.Tenant == "" {
		refuse(conn, alertUnrecognizedName)
		release()
		return nil, nil, errNameRefused
	}
	node, answer, err := r.connect(conn.RemoteAddr(), decision, sent, hello)
	if err != nil {
		slog.Warn("No serving node took a relayed connection", "tenant", decision.Tenant, "listener", r.target, "error", err)
		refuse(conn, alertInternalError)
		release()
		return nil, nil, err
	}
	return nil, func() {
		defer release()
		stop := context.AfterFunc(r.ctx, func() { _ = node.Close() })
		defer stop()
		// A listener that greeted the client may have left its deadlines on.
		err := conn.SetDeadline(time.Time{})
		if err == nil {
			_, err = conn.Write(answer)
		}
		if err != nil {
			_ = conn.Close()
			_ = node.Close()
			return
		}
		splice(conn, node)
	}, nil
}

// connect opens a tunnel to the first of the tenant's serving nodes that
// answers hello, and returns it with that answer. A tunnel carries no
// acknowledgement, so only the answer proves the node took the connection.
// Until then nothing but hello was read from the client, and the next node can
// be given the same bytes.
func (r *relayer) connect(client net.Addr, d Decision, sent, hello []byte) (net.Conn, []byte, error) {
	cfg, err := r.dialConfig()
	if err != nil {
		return nil, nil, err
	}
	h := Header{Tenant: d.Tenant, ClientAddr: addrPort(client), Target: r.target, Preamble: sent}
	failed := errNoServingNode
	for _, node := range d.Nodes {
		conn, answer, err := r.open(node, cfg, h, hello)
		if err == nil {
			return conn, answer, nil
		}
		failed = errors.Join(failed, fmt.Errorf("%s: %w", node, err))
	}
	return nil, nil, failed
}

// open gives one serving node the client's hello and waits for its answer.
func (r *relayer) open(node string, cfg *tls.Config, h Header, hello []byte) (net.Conn, []byte, error) {
	ctx, cancel := context.WithTimeout(r.ctx, nodeTimeout)
	defer cancel()
	conn, err := Dial(ctx, node, cfg, h)
	if err != nil {
		return nil, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	answer := make([]byte, answerBytes)
	n := 0
	if _, err = conn.Write(hello); err == nil {
		n, err = conn.Read(answer)
	}
	if !stop() {
		// The deadline is set or about to be: the connection is of no use.
		_ = conn.Close()
		return nil, nil, fmt.Errorf("l4relay: wait for the serving node: %w", context.Cause(ctx))
	}
	if n == 0 {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("l4relay: serving node did not answer: %w", err)
	}
	return conn, answer[:n], nil
}

// dialConfig is the node-to-node TLS configuration of a tunnel: this node's
// certificate, as its listener presents it, and the cluster CA alone.
func (r *relayer) dialConfig() (*tls.Config, error) {
	if r.tls == nil {
		return nil, errNoTLSConfig
	}
	if r.server.ClusterCAs == nil {
		// Without it the system's roots would vouch for the serving node.
		return nil, errNoClusterCA
	}
	return &tls.Config{
		Certificates:         r.tls.Certificates,
		GetClientCertificate: r.tls.GetClientCertificate,
		RootCAs:              r.server.ClusterCAs,
		MinVersion:           tls.VersionTLS13,
	}, nil
}

// addrPort returns a TCP connection's address, or the zero value, which no
// header is sent with.
func addrPort(addr net.Addr) netip.AddrPort {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return netip.AddrPort{}
	}
	ap := tcp.AddrPort()
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// refuse sends the client a fatal TLS alert in the clear, the only form a
// client reads before its handshake has keys, and waits briefly for the client
// to have read it.
func refuse(conn net.Conn, alert byte) {
	if err := conn.SetDeadline(time.Now().Add(alertLinger)); err != nil {
		return
	}
	if _, err := conn.Write([]byte{recordTypeAlert, 3, 3, 0, 2, alertLevelFatal, alert}); err != nil {
		return
	}
	if half, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	}
	_, _ = io.Copy(io.Discard, conn)
}

// peekedConn is a connection some bytes were read from; it reads them again.
type peekedConn struct {
	net.Conn
	head []byte
}

// Read returns the bytes read before, then the connection's.
func (c *peekedConn) Read(p []byte) (int, error) {
	if len(c.head) > 0 {
		n := copy(p, c.head)
		c.head = c.head[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

// Listener wraps ln, a listener clients connect to, so that Accept returns only
// the connections this node serves itself. The others are relayed to a node the
// Decider names, or refused, without ending the client's TLS. Wrap it beneath
// tls.NewListener. It returns ln unchanged when s has no Decider.
//
// target is the name the serving node knows the same listener by (Relayed), and
// cfg the listener's TLS configuration, whose certificate this node dials the
// serving node with. ctx ends the connections being relayed; closing the
// listener only stops new ones.
//
// The targets "pgsql" and "mysql" are the SQL listeners, whose clients ask for
// TLS inside their protocol. ln has to be that protocol's listener, with TLS on
// offer. A MySQL client is greeted before it says anything, so Accept returns
// every connection to "mysql"; one that is relayed then ends for the server
// where its first packet is due. A SQL client that does not ask for TLS is
// served here.
//
// A client that is slow to send its ClientHello holds up no other: each one is
// read on a goroutine of its own, for a bounded time.
func (s *Server) Listener(ctx context.Context, ln net.Listener, target string, cfg *tls.Config) net.Listener {
	if s.Decider == nil {
		return ln
	}
	l := &listener{
		Listener: ln,
		relayer:  &relayer{ctx: ctx, server: s, target: target, tls: cfg},
		conns:    make(chan net.Conn),
		errs:     make(chan error),
		done:     make(chan struct{}),
	}
	go l.run()
	return l
}

// listener hands Accept the connections of an inner listener that are served
// on this node.
type listener struct {
	net.Listener
	relayer *relayer
	conns   chan net.Conn
	errs    chan error
	done    chan struct{}
	end     sync.Once
}

// run accepts until the inner listener is closed. An error waits for an Accept
// to take it, so that a caller that backs off slows this loop too.
func (l *listener) run() {
	for {
		conn, err := l.Listener.Accept()
		switch {
		case err == nil:
			go l.serve(conn)
		case errors.Is(err, net.ErrClosed):
			l.finish()
			return
		default:
			select {
			case l.errs <- err:
			case <-l.done:
				return
			}
		}
	}
}

func (l *listener) serve(conn net.Conn) {
	if greeted := l.relayer.greeted(conn); greeted != nil {
		l.accepted(greeted)
		return
	}
	local, relay, err := l.relayer.admit(conn)
	switch {
	case err != nil:
		_ = conn.Close()
	case relay != nil:
		relay()
	default:
		l.accepted(local)
	}
}

// accepted hands conn to Accept.
func (l *listener) accepted(conn net.Conn) {
	select {
	case l.conns <- conn:
	case <-l.done:
		_ = conn.Close()
	}
}

// Accept returns the next connection this node serves itself.
func (l *listener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case err := <-l.errs:
		return nil, err
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close stops accepting. The connections being relayed go on.
func (l *listener) Close() error {
	l.finish()
	return l.Listener.Close()
}

func (l *listener) finish() { l.end.Do(func() { close(l.done) }) }
