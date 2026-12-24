// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
)

// fwdProxiedHost is the loopback address the API listeners of a node behind
// proxies bind; its proxies listen on the same ports of 127.0.0.1, the
// address the node advertises.
const fwdProxiedHost = "127.0.0.2"

// fwdLossyProxy passes one API listener's traffic, and loses what the node
// sends once told to: a TCP connection is closed, a datagram is dropped. What
// is sent to the node always passes, so a request the node applied is one
// whose answer alone was lost.
type fwdLossyProxy struct {
	mu      sync.Mutex
	applied func() bool
	closers map[io.Closer]struct{}
	closed  bool
	wg      sync.WaitGroup
}

// set makes the proxy lose the node's answers once applied reports true; nil
// passes them.
func (p *fwdLossyProxy) set(applied func() bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied = applied
}

// loses reports whether the node's next bytes are to be lost. It is asked
// before they are passed on: an answer follows what it reports, so once the
// request is applied its answer never passes.
func (p *fwdLossyProxy) loses() bool {
	p.mu.Lock()
	applied := p.applied
	p.mu.Unlock()
	return applied != nil && applied()
}

// track keeps c to be closed with the proxy; false means the proxy is closed
// already, and so is c.
func (p *fwdLossyProxy) track(c io.Closer) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = c.Close()
		return false
	}
	p.closers[c] = struct{}{}
	return true
}

func (p *fwdLossyProxy) release(c io.Closer) {
	_ = c.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.closers, c)
}

func (p *fwdLossyProxy) close() {
	p.mu.Lock()
	p.closed = true
	for c := range p.closers {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func newFwdLossyProxy(t *testing.T, listener io.Closer) *fwdLossyProxy {
	t.Helper()
	p := &fwdLossyProxy{closers: map[io.Closer]struct{}{listener: {}}}
	t.Cleanup(p.close)
	return p
}

// startFwdTCPProxy passes 127.0.0.1:port to the node's own listener.
func startFwdTCPProxy(t *testing.T, port int) *fwdLossyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	p := newFwdLossyProxy(t, ln)
	p.wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Go(func() { p.passTCP(client, port) })
		}
	})
	return p
}

// passTCP passes one connection until either side ends it or the node's bytes
// are lost.
func (p *fwdLossyProxy) passTCP(client net.Conn, port int) {
	if !p.track(client) {
		return
	}
	defer p.release(client)
	// A node not listening yet refuses, and the client sees its connection
	// closed, as it would without the proxy.
	node, err := net.Dial("tcp", net.JoinHostPort(fwdProxiedHost, strconv.Itoa(port)))
	if err != nil || !p.track(node) {
		return
	}
	defer p.release(node)

	p.wg.Go(func() {
		_, _ = io.Copy(node, client)
		_ = node.(*net.TCPConn).CloseWrite()
	})
	buf := make([]byte, 32<<10)
	for {
		n, err := node.Read(buf)
		if n > 0 {
			if p.loses() {
				return
			}
			if _, werr := client.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// startFwdUDPProxy is startFwdTCPProxy for the node's QUIC listener. Each
// client address gets a socket of its own towards the node, so the node tells
// the clients apart.
func startFwdUDPProxy(t *testing.T, port int) *fwdLossyProxy {
	t.Helper()
	ln, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	p := newFwdLossyProxy(t, ln)
	node := &net.UDPAddr{IP: net.ParseIP(fwdProxiedHost), Port: port}
	p.wg.Go(func() {
		sessions := map[string]*net.UDPConn{}
		buf := make([]byte, 64<<10)
		for {
			n, client, err := ln.ReadFromUDP(buf)
			if err != nil {
				return
			}
			session, ok := sessions[client.String()]
			if !ok {
				session, err = net.DialUDP("udp", nil, node)
				if err != nil || !p.track(session) {
					return
				}
				sessions[client.String()] = session
				p.wg.Go(func() { p.passDatagrams(ln, session, client) })
			}
			// A node not listening yet loses the datagram, as UDP may.
			_, _ = session.Write(buf[:n])
		}
	})
	return p
}

// passDatagrams passes what the node sends on session back to client.
func (p *fwdLossyProxy) passDatagrams(ln, session *net.UDPConn, client *net.UDPAddr) {
	buf := make([]byte, 64<<10)
	for {
		n, err := session.Read(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		// Any other error is the refusal of a node that is not listening.
		if err != nil || p.loses() {
			continue
		}
		_, _ = ln.WriteToUDP(buf[:n], client)
	}
}
