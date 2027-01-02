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
// own listener, with the same TLS configuration.
//
// Its connections report the client's address as their remote address. It
// takes connections until it is closed. A later call for the same target takes
// its place and closes it; a connection it had not accepted goes to the new
// one.
func (s *Server) Relayed(target string) net.Listener {
	l := &relayedListener{
		server: s,
		target: target,
		conns:  make(chan net.Conn),
		done:   make(chan struct{}),
	}
	s.mu.Lock()
	before := s.relayed[target]
	if s.relayed == nil {
		s.relayed = make(map[string]*relayedListener)
	}
	s.relayed[target] = l
	s.mu.Unlock()
	if before != nil {
		_ = before.Close()
	}
	return l
}

// takesTunnels reports whether an accepted tunnel can go anywhere.
func (s *Server) takesTunnels() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.relayed) > 0
}

// taker returns the listener that takes target's tunnels, nil without one.
func (s *Server) taker(target string) *relayedListener {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.relayed[target]
}

// deliver hands conn to the listener h names and returns when that listener's
// server has closed it, or ctx ends. A target nobody takes, or whose listener
// closes before it accepts conn, is refused.
func (s *Server) deliver(ctx context.Context, h Header, conn net.Conn) error {
	rc := &relayedConn{Conn: conn, header: h, closed: make(chan struct{})}
	for {
		l := s.taker(h.Target)
		if l == nil {
			return &headerError{reason: fmt.Sprintf("no listener %q on this node", h.Target)}
		}
		select {
		case l.conns <- rc:
			select {
			case <-rc.closed:
			case <-ctx.Done():
			}
			return nil
		case <-l.done:
			// Closed, and so no longer the target's: see who is.
		case <-ctx.Done():
			return fmt.Errorf("l4relay: hand tunnel to listener %q: %w", h.Target, context.Cause(ctx))
		}
	}
}

// relayedListener accepts the connections delivered for one target.
type relayedListener struct {
	server *Server
	target string
	conns  chan net.Conn
	done   chan struct{} // closed once the listener is not the target's any more
	end    sync.Once
}

// Accept returns the next relayed connection.
func (l *relayedListener) Accept() (net.Conn, error) {
	// A closed listener accepts nothing, also when a delivery is waiting.
	select {
	case <-l.done:
		return nil, net.ErrClosed
	default:
	}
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
		l.server.mu.Lock()
		if l.server.relayed[l.target] == l {
			delete(l.server.relayed, l.target)
		}
		l.server.mu.Unlock()
		close(l.done)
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
	header Header
	closed chan struct{}
	end    sync.Once
}

// RemoteAddr returns the client's address, not the relaying node's.
func (c *relayedConn) RemoteAddr() net.Addr { return net.TCPAddrFromAddrPort(c.header.ClientAddr) }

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
