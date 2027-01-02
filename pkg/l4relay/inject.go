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
	"fmt"
	"net"
	"sync"
	"time"
)

// Relayed returns the listener whose connections are the clients' that other
// nodes relay to this node's listener target. A server serves it next to its
// own listener, with the same TLS configuration, and never puts it under
// Listener: a relayed connection is not relayed again.
//
// Its connections report the client's address as their remote address. It
// takes connections until it is closed; a later call for the same target takes
// its place.
func (s *Server) Relayed(target string) net.Listener {
	l := &relayedListener{
		server: s,
		target: target,
		conns:  make(chan net.Conn),
		done:   make(chan struct{}),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.relayed == nil {
		s.relayed = make(map[string]*relayedListener)
	}
	s.relayed[target] = l
	return l
}

// takesTunnels reports whether an accepted tunnel can go anywhere.
func (s *Server) takesTunnels() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Handle != nil || len(s.relayed) > 0
}

// deliver hands conn to the listener h names and returns when that listener's
// server has closed it, or ctx ends.
func (s *Server) deliver(ctx context.Context, h Header, conn net.Conn) error {
	s.mu.Lock()
	l := s.relayed[h.Target]
	s.mu.Unlock()
	if l == nil {
		return &headerError{reason: fmt.Sprintf("no listener %q on this node", h.Target)}
	}
	rc := &relayedConn{Conn: conn, client: net.TCPAddrFromAddrPort(h.ClientAddr), closed: make(chan struct{})}
	var accepted net.Conn = rc
	if p := preambles[h.Target]; p != nil {
		if !p.startsTLS(h.Preamble) {
			return errNoPreamble
		}
		accepted = replay(p, rc, h.Preamble)
	}
	select {
	case l.conns <- accepted:
	case <-l.done:
		return fmt.Errorf("l4relay: listener %q: %w", h.Target, net.ErrClosed)
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	select {
	case <-rc.closed:
	case <-ctx.Done():
	}
	return nil
}

// relayedListener accepts the connections delivered for one target.
type relayedListener struct {
	server *Server
	target string
	conns  chan net.Conn
	done   chan struct{}
	end    sync.Once
}

// Accept returns the next relayed connection.
func (l *relayedListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close stops taking connections. Those accepted before go on.
func (l *relayedListener) Close() error {
	l.end.Do(func() {
		close(l.done)
		l.server.mu.Lock()
		defer l.server.mu.Unlock()
		if l.server.relayed[l.target] == l {
			delete(l.server.relayed, l.target)
		}
	})
	return nil
}

// Addr names the target; the listener has no socket of its own.
func (l *relayedListener) Addr() net.Addr { return targetAddr(l.target) }

// targetAddr is the address of a relayedListener.
type targetAddr string

func (targetAddr) Network() string  { return "l4relay" }
func (a targetAddr) String() string { return string(a) }

// relayedConn is a client's connection that arrived through a tunnel.
type relayedConn struct {
	net.Conn
	client net.Addr
	closed chan struct{}
	end    sync.Once
}

// RemoteAddr returns the client's address, not the relaying node's.
func (c *relayedConn) RemoteAddr() net.Addr { return c.client }

// LocalAddr marks the connection as relayed: see isRelayed.
func (c *relayedConn) LocalAddr() net.Addr { return relayedAddr{c.Conn.LocalAddr()} }

// Close ends the connection. It does not wait for the relaying node: reads and
// writes fail from here on, and the tunnel's own goroutine closes the tunnel.
func (c *relayedConn) Close() error {
	var err error
	c.end.Do(func() {
		err = c.SetDeadline(time.Now())
		close(c.closed)
	})
	return err
}

// relayedAddr is the local address of a relayed connection.
type relayedAddr struct{ net.Addr }

// isRelayed reports whether another node relayed conn to this one. It asks by
// the local address because a listener that wraps connections, as the per-peer
// connection cap does, passes that through and hides the connection's type.
func isRelayed(conn net.Conn) bool {
	_, ok := conn.LocalAddr().(relayedAddr)
	return ok
}
