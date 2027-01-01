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
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// translator is the socket of a party behind address translation. The embedded
// socket is the inner one. Every address the inner party sends to is a flow
// with an outer socket of its own, which is what the far end sees. Inbound
// passes only on the outer socket of a flow and only from the flow's address;
// everything else, also what is sent to the inner socket itself, is dropped.
type translator struct {
	net.PacketConn
	t *testing.T

	mu    sync.Mutex
	flows map[string]*flow // by the address the inner party sends to
	// dropped counts the datagrams nobody inside had asked for.
	dropped atomic.Int32
}

// flow is one mapping of a translator.
type flow struct {
	remote net.Addr
	outer  net.PacketConn
	// inside hands inbound datagrams to the inner socket, where its address
	// stands for remote.
	inside net.PacketConn
}

func newTranslator(t *testing.T) *translator {
	t.Helper()
	return &translator{PacketConn: newSocket(t), t: t, flows: map[string]*flow{}}
}

// WriteTo sends through the outer socket of the flow to addr.
func (n *translator) WriteTo(b []byte, addr net.Addr) (int, error) {
	f, err := n.flowTo(addr)
	if err != nil {
		return 0, err
	}
	return f.outer.WriteTo(b, addr)
}

// ReadFrom returns what came in through a flow, with the far end's address.
func (n *translator) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		size, from, err := n.PacketConn.ReadFrom(b)
		if err != nil {
			return size, from, err
		}
		if remote := n.remoteOf(from); remote != nil {
			return size, remote, nil
		}
		n.dropped.Add(1)
	}
}

func (n *translator) flowTo(addr net.Addr) (*flow, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if f := n.flows[addr.String()]; f != nil {
		return f, nil
	}
	outer, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	inside, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		return nil, errors.Join(err, outer.Close())
	}
	f := &flow{remote: addr, outer: outer, inside: inside}
	n.flows[addr.String()] = f
	n.t.Cleanup(func() {
		_ = outer.Close()
		_ = inside.Close()
	})
	go n.inbound(f)
	return f, nil
}

// inbound passes on what the flow's own address sends, until the test ends.
func (n *translator) inbound(f *flow) {
	b := make([]byte, 1<<16)
	for {
		size, from, err := f.outer.ReadFrom(b)
		if err != nil {
			return
		}
		if from.String() != f.remote.String() {
			n.dropped.Add(1)
			continue
		}
		if _, err := f.inside.WriteTo(b[:size], n.LocalAddr()); err != nil {
			return
		}
	}
}

func (n *translator) remoteOf(inside net.Addr) net.Addr {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, f := range n.flows {
		if f.inside.LocalAddr().String() == inside.String() {
			return f.remote
		}
	}
	return nil
}

// waitDropped waits until the translator dropped a datagram after the first
// seen ones.
func (n *translator) waitDropped(t *testing.T, seen int32) {
	t.Helper()
	for deadline := time.Now().Add(waitFor); n.dropped.Load() <= seen; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the translator dropped nothing")
		}
	}
}
