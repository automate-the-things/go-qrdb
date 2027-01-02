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

//go:build qrdb_sql

// Package sqlrelay puts a relay (pkg/l4relay) in front of a SQL listener.
package sqlrelay

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

// Listen returns the one listener a SQL server serves when it has a relay. It
// accepts ln's connections, less those relay sends to other nodes, and the
// connections other nodes relay to this node's listener target. Closing it
// closes ln and ends the connections this node is relaying.
//
// target names the protocol, as l4relay.Server.Listener wants it, and cfg is
// the TLS configuration the server offers its clients.
func Listen(relay *l4relay.Server, ln net.Listener, target string, cfg *tls.Config) net.Listener {
	ctx, cancel := context.WithCancel(context.Background())
	l := &listener{
		Listener: relay.Listener(ctx, ln, target, cfg),
		relayed:  relay.Relayed(target),
		accepted: make(chan accepted),
		done:     make(chan struct{}),
		cancel:   cancel,
	}
	go l.run(l.Listener)
	go l.run(l.relayed)
	return l
}

// listener is a SQL server's own listener, embedded for its address, joined
// with the relayed connections.
type listener struct {
	net.Listener
	relayed  net.Listener
	accepted chan accepted
	done     chan struct{}
	cancel   context.CancelFunc
	end      sync.Once
}

// accepted is what one Accept returned.
type accepted struct {
	conn net.Conn
	err  error
}

// run hands what from accepts to Accept until from is closed. An error waits
// for an Accept to take it, so that a caller that backs off slows from too.
func (l *listener) run(from net.Listener) {
	for {
		conn, err := from.Accept()
		if errors.Is(err, net.ErrClosed) {
			// One half is of no use to the server without the other.
			_ = l.Close()
			return
		}
		select {
		case l.accepted <- accepted{conn, err}:
		case <-l.done:
			if conn != nil {
				_ = conn.Close()
			}
			return
		}
	}
}

// Accept returns the next connection for this node, from a client or relayed.
func (l *listener) Accept() (net.Conn, error) {
	select {
	case a := <-l.accepted:
		return a.conn, a.err
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// Close stops both listeners and ends the connections being relayed. Those
// Accept returned go on.
func (l *listener) Close() error {
	var err error
	l.end.Do(func() {
		close(l.done)
		l.cancel()
		err = errors.Join(l.relayed.Close(), l.Listener.Close())
	})
	return err
}
