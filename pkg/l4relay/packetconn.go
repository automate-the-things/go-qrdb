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
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"net/netip"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/net/ipv4"
)

const (
	// defaultIdleTimeout ends a relayed QUIC connection nobody uses. It is the
	// time RFC 4787 has a NAT keep a UDP mapping, and longer than the idle
	// timeout and the keep-alive of the QUIC listeners.
	defaultIdleTimeout = 2 * time.Minute

	// tunnelQueue is how many datagrams wait for a tunnel. One more is lost,
	// as on a full link, and QUIC sends less.
	tunnelQueue = 256

	// injectedQueue is how many datagrams wait for the QUIC transport's next
	// read, beside those in the socket's own buffer.
	injectedQueue = 4096

	// injectedRun is how many injected datagrams are read in a row before the
	// socket has its turn, for which a read waits injectedPause at most.
	injectedRun   = 64
	injectedPause = 100 * time.Microsecond

	// maxPaths is how many client addresses one connection may use. A datagram
	// from one more is lost, so a stranger who repeats a connection's packets
	// from other addresses fills no memory.
	maxPaths = 64

	// tunnelLinger is how long the addresses of an ended tunnel are known, so
	// what the QUIC transport still sends to them does not leave from this
	// node's socket. It is longer than a QUIC connection outlives its last
	// write.
	tunnelLinger = 2 * time.Minute
)

var errNotUDP = errors.New("l4relay: the QUIC listener's socket is no UDP socket")

// PacketRelay is how a node relays QUIC connections. It is not changed after
// the first NewPacketConn.
type PacketRelay struct {
	// Route says what becomes of a connection for serverName, which is in
	// lower case and never empty. Without an error and without nodes this node
	// serves the connection itself. Otherwise the connection is tunnelled, for
	// tenant, to the first of nodes that answers; each is the address of a
	// REST listener. An error refuses the connection with the tls.AlertError
	// it wraps, or with internal_error when it wraps none. Route is called on
	// a goroutine of its own. Nil relays nothing.
	Route func(ctx context.Context, serverName string) (tenant string, nodes []string, err error)
	// ClusterTLS is this node's node-to-node TLS configuration, as Dial takes
	// it.
	ClusterTLS *tls.Config
	// IdleTimeout ends a relayed connection after that long without a
	// datagram. Zero is two minutes.
	IdleTimeout time.Duration
}

// PacketConn is the UDP socket of a QUIC listener with the relay beneath it.
// On the relaying node it takes the datagrams of connections another node
// serves out of what the QUIC transport reads. On the serving node it adds
// those of tunnelled connections, and sends the answers back into the tunnel.
// Every other datagram passes as on the socket.
//
// It carries what quic-go asks of a socket for batched reads, segmentation
// offload and ECN, so a direct connection keeps all three.
type PacketConn struct {
	socket    *net.UDPConn
	readBatch func(ms []ipv4.Message, flags int) (int, error)
	target    string
	relay     PacketRelay

	ctx    context.Context // ends with Close
	cancel context.CancelFunc
	work   sync.WaitGroup
	local  atomic.Uint64

	flows flowTable

	readMu   sync.Mutex
	injected []injectedDatagram
	run      int       // how many were read since the socket's last turn
	deadline time.Time // the reader's own
	waking   bool      // the socket's deadline is not the reader's own

	// clients maps the address value handed to the QUIC transport with a
	// tunnelled datagram to its tunnel. The transport hands the same value back
	// with each answer. The address itself would not do: the client may have a
	// direct connection to this node from the same one.
	clientsMu sync.RWMutex
	clients   map[*net.UDPAddr]*tunnelClient
	tunnelled atomic.Int64 // the size of clients
}

// injectedDatagram is a datagram for the QUIC transport's next read. oob is
// the control data the socket gave with it, empty for one from a tunnel.
type injectedDatagram struct {
	addr      *net.UDPAddr
	data, oob []byte
}

// tunnelClient is one address of a tunnelled connection's client.
type tunnelClient struct {
	addr   netip.AddrPort
	tunnel *servedTunnel
}

// servedTunnel is the serving node's end of one tunnelled connection.
type servedTunnel struct {
	out   chan datagram
	ended atomic.Int64 // when, in Unix nanoseconds; 0 while it runs
}

// NewPacketConn puts relay beneath the QUIC listener that reads from conn.
// target is the listener's name in the tunnel header and the same on every
// node. The PacketConn owns conn: Close closes it. A conn that is no
// *net.UDPConn is an error, and stays the caller's.
func NewPacketConn(conn net.PacketConn, target string, relay PacketRelay) (*PacketConn, error) {
	socket, ok := conn.(*net.UDPConn)
	if !ok {
		return nil, fmt.Errorf("%w: %T", errNotUDP, conn)
	}
	if relay.IdleTimeout <= 0 {
		relay.IdleTimeout = defaultIdleTimeout
	}
	c := &PacketConn{
		socket:    socket,
		readBatch: ipv4.NewPacketConn(socket).ReadBatch,
		target:    target,
		relay:     relay,
		clients:   make(map[*net.UDPAddr]*tunnelClient),
	}
	c.flows.init()
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.work.Go(c.sweep)
	return c, nil
}

// LocalConns counts the connections whose server name was read and which were
// left to this node's own TLS. A relayed or refused one never counts.
func (c *PacketConn) LocalConns() uint64 { return c.local.Load() }

// ServeTunnel serves a tunnelled connection until the tunnel or ctx ends: the
// QUIC transport reads its datagrams as if they had come from the client's
// address, and its answers go back into the tunnel. Its datagrams are never
// relayed onward. It has the form of Server.Handle, and returns at once for a
// header that names another listener.
func (c *PacketConn) ServeTunnel(ctx context.Context, h Header, conn net.Conn) {
	if h.Target != c.target || c.ctx.Err() != nil {
		return
	}
	stop := context.AfterFunc(c.ctx, func() { _ = conn.Close() })
	defer stop()

	t := &servedTunnel{out: make(chan datagram, tunnelQueue)}
	paths := make(map[netip.AddrPort]*net.UDPAddr)
	exchangeDatagrams(ctx, conn, t.out, func(d datagram) {
		addr := paths[d.addr]
		if addr == nil {
			if len(paths) == maxPaths {
				return
			}
			addr = net.UDPAddrFromAddrPort(d.addr)
			paths[d.addr] = addr
			c.clientsMu.Lock()
			c.clients[addr] = &tunnelClient{addr: d.addr, tunnel: t}
			c.clientsMu.Unlock()
			c.tunnelled.Add(1)
		}
		c.inject(injectedDatagram{addr: addr, data: d.data})
	})
	t.ended.Store(time.Now().UnixNano())
}

// client returns the tunnelled client behind an address value, or nil.
func (c *PacketConn) client(addr *net.UDPAddr) *tunnelClient {
	if c.tunnelled.Load() == 0 {
		return nil
	}
	c.clientsMu.RLock()
	defer c.clientsMu.RUnlock()
	return c.clients[addr]
}

// send hands an answer to the tunnel. b holds several datagrams of size bytes,
// the last one shorter, or one when size is 0. Once the tunnel has ended it
// fails, which ends the QUIC connection.
func (t *tunnelClient) send(b []byte, size int) error {
	if t.tunnel.ended.Load() != 0 {
		return net.ErrClosed
	}
	if size <= 0 || size > len(b) {
		size = len(b)
	}
	b = append([]byte(nil), b...) // the caller reuses its buffer
	for {
		n := min(size, len(b))
		select {
		case t.tunnel.out <- datagram{addr: t.addr, data: b[:n:n]}:
		default: // lost
		}
		if b = b[n:]; len(b) == 0 {
			return nil
		}
	}
}

// inject hands d to the next read, and ends a read that is waiting.
func (c *PacketConn) inject(d injectedDatagram) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if len(c.injected) >= injectedQueue {
		return
	}
	c.injected = append(c.injected, d)
	if !c.waking {
		c.waking = true
		_ = c.socket.SetReadDeadline(time.Unix(1, 0))
	}
}

// takeInjected fills ms from the injected datagrams. It returns 0 when it is
// the socket's turn, whose deadline it then sets.
func (c *PacketConn) takeInjected(ms []ipv4.Message) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if !c.waking {
		return 0, nil
	}
	if !c.deadline.IsZero() && !time.Now().Before(c.deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	if len(c.injected) == 0 {
		c.waking, c.run, c.injected = false, 0, nil
		return 0, c.socket.SetReadDeadline(c.deadline)
	}
	if c.run >= injectedRun {
		c.run = 0
		return 0, c.socket.SetReadDeadline(time.Now().Add(injectedPause))
	}
	n := min(len(ms), len(c.injected))
	for i, d := range c.injected[:n] {
		m := &ms[i]
		m.N = copy(m.Buffers[0], d.data)
		m.NN = copy(m.OOB, d.oob)
		m.Flags, m.Addr = 0, d.addr
		c.injected[i] = injectedDatagram{}
	}
	c.injected = c.injected[n:]
	c.run += n
	return n, nil
}

// woken reports whether a read that failed with err was only ended for an
// injected datagram, or for the end of the socket's turn.
func (c *PacketConn) woken(err error) bool {
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		return false
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()
	return c.deadline.IsZero() || time.Now().Before(c.deadline)
}

// read returns the datagrams the QUIC transport is to have, injected ones or
// those fill reads. One that is relayed leaves an empty datagram among the
// others: quic-go ties a message to its buffer by position, and skips an empty
// one.
func (c *PacketConn) read(ms []ipv4.Message, flags int, fill func([]ipv4.Message, int) (int, error)) (int, error) {
	for {
		if n, err := c.takeInjected(ms); n > 0 || err != nil {
			return n, err
		}
		n, err := fill(ms, flags)
		if err != nil {
			if c.woken(err) {
				continue
			}
			return n, err
		}
		if c.relay.Route == nil {
			return n, nil
		}
		kept := false
		for i := range ms[:n] {
			m := &ms[i]
			addr, ok := m.Addr.(*net.UDPAddr)
			if ok && c.relayed(m.Buffers[0][:m.N], m.OOB[:m.NN], addr) {
				m.N, m.NN = 0, 0
				continue
			}
			kept = true
		}
		if kept {
			return n, nil
		}
	}
}

// ReadBatch reads several datagrams at once. quic-go prefers it to reading the
// socket itself, which would pass the relay by.
func (c *PacketConn) ReadBatch(ms []ipv4.Message, flags int) (int, error) {
	return c.read(ms, flags, c.readBatch)
}

// ReadMsgUDP reads one datagram and its control data, as net.UDPConn does.
func (c *PacketConn) ReadMsgUDP(b, oob []byte) (n, oobn, flags int, addr *net.UDPAddr, err error) {
	ms := []ipv4.Message{{Buffers: [][]byte{b}, OOB: oob}}
	_, err = c.read(ms, 0, func(ms []ipv4.Message, _ int) (int, error) {
		m := &ms[0]
		var from *net.UDPAddr
		var err error
		m.N, m.NN, m.Flags, from, err = c.socket.ReadMsgUDP(b, oob)
		m.Addr = from
		return 1, err
	})
	if err != nil {
		return 0, 0, 0, nil, err
	}
	addr, _ = ms[0].Addr.(*net.UDPAddr)
	return ms[0].N, ms[0].NN, ms[0].Flags, addr, nil
}

// ReadFrom reads one datagram.
func (c *PacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, _, _, addr, err := c.ReadMsgUDP(b, nil)
	if err != nil {
		return 0, nil, err
	}
	return n, addr, nil
}

// WriteMsgUDP sends b, which holds several datagrams when oob asks for
// segmentation, to addr or into the tunnel addr belongs to.
func (c *PacketConn) WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (n, oobn int, err error) {
	if t := c.client(addr); t != nil {
		if err := t.send(b, segmentSize(oob)); err != nil {
			return 0, 0, err
		}
		return len(b), len(oob), nil
	}
	return c.socket.WriteMsgUDP(b, oob, addr)
}

// WriteTo sends one datagram.
func (c *PacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if ua, ok := addr.(*net.UDPAddr); ok {
		if t := c.client(ua); t != nil {
			if err := t.send(b, 0); err != nil {
				return 0, err
			}
			return len(b), nil
		}
	}
	return c.socket.WriteTo(b, addr)
}

// Close ends every relayed and tunnelled connection and closes the socket.
func (c *PacketConn) Close() error {
	c.cancel()
	err := c.socket.Close()
	c.work.Wait()
	return err
}

// LocalAddr returns the socket's address.
func (c *PacketConn) LocalAddr() net.Addr { return c.socket.LocalAddr() }

// SetReadDeadline sets the deadline of the reads, injected datagrams included.
func (c *PacketConn) SetReadDeadline(t time.Time) error {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	c.deadline = t
	if c.waking {
		return nil // takeInjected sets it once the injected ones are read
	}
	return c.socket.SetReadDeadline(t)
}

// SetWriteDeadline sets the deadline of the socket's writes. A write into a
// tunnel never waits.
func (c *PacketConn) SetWriteDeadline(t time.Time) error { return c.socket.SetWriteDeadline(t) }

// SetDeadline sets both deadlines.
func (c *PacketConn) SetDeadline(t time.Time) error {
	return errors.Join(c.SetReadDeadline(t), c.SetWriteDeadline(t))
}

// SetReadBuffer sets the size of the socket's receive buffer.
func (c *PacketConn) SetReadBuffer(n int) error { return c.socket.SetReadBuffer(n) }

// SetWriteBuffer sets the size of the socket's send buffer.
func (c *PacketConn) SetWriteBuffer(n int) error { return c.socket.SetWriteBuffer(n) }

// SyscallConn returns the socket for setting its options.
func (c *PacketConn) SyscallConn() (syscall.RawConn, error) { return c.socket.SyscallConn() }

// sweepClients forgets the addresses of tunnels that ended a while ago.
func (c *PacketConn) sweepClients(now time.Time) {
	if c.tunnelled.Load() == 0 {
		return
	}
	limit := now.Add(-tunnelLinger).UnixNano()
	c.clientsMu.Lock()
	defer c.clientsMu.Unlock()
	for addr, t := range c.clients {
		if ended := t.tunnel.ended.Load(); ended != 0 && ended < limit {
			delete(c.clients, addr)
			c.tunnelled.Add(-1)
		}
	}
}

// The control message that asks Linux to cut one write into datagrams of a
// given size (linux/udp.h). quic-go sends it on no other system.
const (
	solUDP     = 17
	udpSegment = 103
)

// segmentSize returns the datagram size oob asks for, 0 for none. A control
// message is a header, of the length in a word of the machine's size and the
// level and type in 32 bits each, and its data, padded to that word.
func segmentSize(oob []byte) int {
	if runtime.GOOS != "linux" {
		return 0
	}
	const word = bits.UintSize / 8
	const header = word + 8
	for len(oob) >= header {
		var n int
		if word == 8 {
			n = int(binary.NativeEndian.Uint64(oob))
		} else {
			n = int(binary.NativeEndian.Uint32(oob))
		}
		if n < header || n > len(oob) {
			return 0
		}
		level, typ := binary.NativeEndian.Uint32(oob[word:]), binary.NativeEndian.Uint32(oob[word+4:])
		if level == solUDP && typ == udpSegment && n >= header+2 {
			return int(binary.NativeEndian.Uint16(oob[header:]))
		}
		oob = oob[min(len(oob), (n+word-1)&^(word-1)):]
	}
	return 0
}
