// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build etcdconformance

// Package forward lets the upstream suites that only speak plaintext reach
// the etcd listener, which only speaks mutual TLS. A Forwarder listens in
// plaintext on loopback, opens one mutual-TLS connection to a node for each
// connection it accepts, and copies the bytes both ways unchanged. Whoever can
// reach it acts as the admin certificate it presents, so it refuses to listen
// anywhere but loopback.
package forward

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
)

const (
	// alpn is the protocol the etcd listener speaks, gRPC's HTTP/2.
	alpn = "h2"
	// dialTimeout bounds the connection and the handshake with a node.
	dialTimeout = 10 * time.Second
	// acceptRetry is the pause after an accept that failed while listening.
	acceptRetry = 50 * time.Millisecond
)

// errNotLoopback refuses a listen address other machines could reach.
var errNotLoopback = errors.New("not a loopback address")

// Forwarder is a running forwarder. Close ends it.
type Forwarder struct {
	ln     net.Listener
	nodes  []string // host:port, in node order
	tls    *tls.Config
	logf   func(format string, args ...any)
	ctx    context.Context // done once Close is called
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
}

// network is what Start asks of the network before it serves.
type network struct {
	lookup func(ctx context.Context, network, host string) ([]netip.Addr, error)
	listen func(ctx context.Context, network, address string) (net.Listener, error)
}

// Start listens on listen, a loopback host:port, and forwards each accepted
// connection to one of c's endpoints in turn. A node's certificate is always
// verified against c's CA. logf is told of each connection that could not be
// forwarded.
func Start(ctx context.Context, listen string, c cluster.Config, logf func(format string, args ...any)) (*Forwarder, error) {
	return start(ctx, listen, c, logf, network{
		lookup: net.DefaultResolver.LookupNetIP,
		listen: (&net.ListenConfig{}).Listen,
	})
}

func start(ctx context.Context, listen string, c cluster.Config, logf func(format string, args ...any), n network) (*Forwarder, error) {
	nodes, err := hostPorts(c.Endpoints)
	if err != nil {
		return nil, err
	}
	tc, err := c.TLS()
	if err != nil {
		return nil, err
	}
	tc.NextProtos = []string{alpn}
	addr, err := loopback(ctx, listen, n)
	if err != nil {
		return nil, fmt.Errorf("listen address %q: %w", listen, err)
	}
	ln, err := n.listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	f := &Forwarder{ln: ln, nodes: nodes, tls: tc, logf: logf, conns: map[net.Conn]struct{}{}}
	f.ctx, f.cancel = context.WithCancel(context.Background())
	f.wg.Go(f.serve)
	return f, nil
}

// hostPorts is each endpoint URL's host:port.
func hostPorts(endpoints []string) ([]string, error) {
	if len(endpoints) == 0 {
		return nil, errors.New("no endpoint to forward to")
	}
	nodes := make([]string, 0, len(endpoints))
	for _, e := range endpoints {
		u, err := url.Parse(e)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Port() == "" {
			return nil, fmt.Errorf("endpoint %q is not an https URL with a port", e)
		}
		nodes = append(nodes, u.Host)
	}
	return nodes, nil
}

// loopback resolves listen's host once and returns the address to bind. Every
// address the name has must be loopback. The result is an IP address, so a
// second lookup cannot give another answer.
func loopback(ctx context.Context, listen string, n network) (string, error) {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", err
	}
	if host == "" {
		return "", fmt.Errorf("%w: it names every interface", errNotLoopback)
	}
	addrs, err := n.lookup(ctx, "ip", host)
	if err != nil {
		return "", err
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("%w: %s has no address", errNotLoopback, host)
	}
	for _, a := range addrs {
		if !a.Unmap().IsLoopback() {
			return "", fmt.Errorf("%w: %s is %s", errNotLoopback, host, a)
		}
	}
	return net.JoinHostPort(addrs[0].Unmap().String(), port), nil
}

// Addr is the host:port the forwarder listens on.
func (f *Forwarder) Addr() string { return f.ln.Addr().String() }

// Close closes the listener and every open connection, and returns once every
// goroutine of the forwarder has ended.
func (f *Forwarder) Close() error {
	f.cancel()
	f.mu.Lock()
	var err error
	if !f.closed {
		f.closed = true
		err = f.ln.Close()
	}
	for c := range f.conns {
		_ = c.Close()
	}
	f.mu.Unlock()
	f.wg.Wait()
	return err
}

// track has Close close c. It reports false, having closed c, when the
// forwarder is already closed.
func (f *Forwarder) track(c net.Conn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		_ = c.Close()
		return false
	}
	f.conns[c] = struct{}{}
	return true
}

// release closes c and forgets it.
func (f *Forwarder) release(c net.Conn) {
	_ = c.Close()
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.conns, c)
}

func (f *Forwarder) serve() {
	for next := 0; ; {
		client, err := f.ln.Accept()
		if err != nil {
			if f.ctx.Err() == nil {
				f.logf("accept: %v", err)
			}
			select {
			case <-f.ctx.Done():
				return
			case <-time.After(acceptRetry):
				continue
			}
		}
		node := f.nodes[next%len(f.nodes)]
		next++
		f.wg.Go(func() { f.forward(client, node) })
	}
}

// forward carries one accepted connection to node. When node cannot be
// reached the client's connection is closed; its next one goes to the next
// node.
func (f *Forwarder) forward(client net.Conn, node string) {
	if !f.track(client) {
		return
	}
	defer f.release(client)
	upstream, err := f.dial(node)
	if err != nil {
		if f.ctx.Err() == nil {
			f.logf("node %s: %v", node, err)
		}
		return
	}
	// The TCP connection is what Close closes: closing the TLS one waits for
	// a peer that has stopped reading.
	raw := upstream.NetConn()
	if !f.track(raw) {
		return
	}
	defer f.release(raw)

	var wg sync.WaitGroup
	pipe := func(dst, src net.Conn) {
		if _, err := io.Copy(dst, src); err == nil {
			// src has no more to send; the other direction may.
			if dst.(interface{ CloseWrite() error }).CloseWrite() == nil {
				return
			}
		}
		_ = client.Close()
		_ = raw.Close()
	}
	wg.Go(func() { pipe(upstream, client) })
	pipe(client, upstream)
	wg.Wait()
}

// dial opens a mutual-TLS connection to node and checks that node speaks
// HTTP/2 on it.
func (f *Forwarder) dial(node string) (*tls.Conn, error) {
	ctx, cancel := context.WithTimeout(f.ctx, dialTimeout)
	defer cancel()
	c, err := (&tls.Dialer{Config: f.tls}).DialContext(ctx, "tcp", node)
	if err != nil {
		return nil, err
	}
	conn := c.(*tls.Conn)
	if got := conn.ConnectionState().NegotiatedProtocol; got != alpn {
		_ = conn.Close()
		return nil, fmt.Errorf("negotiated protocol %q, want %q", got, alpn)
	}
	return conn, nil
}
