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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const testTarget = "quic"

// issuedID is a connection id the scripted serving node chose.
var issuedID = []byte{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8}

func udpSocket(tb testing.TB, addr string) *net.UDPConn {
	tb.Helper()
	conn, err := net.ListenPacket("udp", addr)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = conn.Close() })
	return conn.(*net.UDPConn)
}

func packetConn(tb testing.TB, relay PacketRelay) *PacketConn {
	tb.Helper()
	c, err := NewPacketConn(udpSocket(tb, "127.0.0.1:0"), testTarget, relay)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = c.Close() })
	return c
}

func TestNewPacketConn_RefusesWhatIsNoUDPSocket(t *testing.T) {
	socket := udpSocket(t, "127.0.0.1:0")
	_, err := NewPacketConn(struct{ net.PacketConn }{socket}, testTarget, PacketRelay{})
	require.ErrorIs(t, err, errNotUDP)
	require.NoError(t, socket.Close(), "the socket stays open")
}

// scriptedTunnel is the serving node's end of a tunnel, played by the test.
type scriptedTunnel struct {
	Header
	conn net.Conn
	done chan struct{}
}

func (s *scriptedTunnel) next(t *testing.T) datagram {
	t.Helper()
	require.NoError(t, s.conn.SetReadDeadline(time.Now().Add(testWait)))
	d, err := readDatagram(s.conn)
	require.NoError(t, err)
	return d
}

func (s *scriptedTunnel) answer(t *testing.T, addr netip.AddrPort, data []byte) {
	t.Helper()
	b, err := datagram{addr: addr, data: data}.append(nil)
	require.NoError(t, err)
	_, err = s.conn.Write(b)
	require.NoError(t, err)
}

func (s *scriptedTunnel) requireEnded(t *testing.T) {
	t.Helper()
	require.NoError(t, s.conn.SetReadDeadline(time.Now().Add(testWait)))
	_, err := readDatagram(s.conn)
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
}

// tunnelListener accepts tunnels as a REST listener does.
func tunnelListener(t *testing.T, ca *testCA, handle func(context.Context, Header, net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	srv := &Server{ClusterCAs: ca.pool(), TrustDomain: testTrustDomain, Handle: handle}
	cfg := ca.serverConfig(t, Protocols...)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { _ = srv.ServeConn(t.Context(), tls.Server(conn, cfg)) }()
		}
	}()
	return ln.Addr().String()
}

func scriptedNode(t *testing.T, ca *testCA) (addr string, tunnels <-chan *scriptedTunnel) {
	t.Helper()
	ch := make(chan *scriptedTunnel, 16)
	return tunnelListener(t, ca, func(_ context.Context, h Header, conn net.Conn) {
		s := &scriptedTunnel{Header: h, conn: conn, done: make(chan struct{})}
		ch <- s
		<-s.done
	}), ch
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testWait):
		require.FailNow(t, "nothing arrived")
		panic("unreachable")
	}
}

// relaying is a relaying node whose QUIC transport, client and serving node
// are played by the test.
type relaying struct {
	*PacketConn
	client  *net.UDPConn
	addr    netip.AddrPort // the client's
	local   <-chan []byte  // what the QUIC transport reads
	tunnels <-chan *scriptedTunnel
}

// startRelaying relays every name but "local.example", which this node serves,
// and those in refused.
func startRelaying(t *testing.T, idle time.Duration, refused map[string]error) *relaying {
	t.Helper()
	ca := newTestCA(t)
	node, tunnels := scriptedNode(t, ca)
	c := packetConn(t, PacketRelay{
		ClusterTLS:  ca.dialConfig(ca.node(t)),
		IdleTimeout: idle,
		Route: func(_ context.Context, name string) (string, []string, error) {
			if err := refused[name]; err != nil {
				return "", nil, err
			}
			if name == "local.example" {
				return "", nil, nil
			}
			return "acme", []string{node}, nil
		},
	})
	local := make(chan []byte, 1024)
	go func() {
		for {
			b := make([]byte, 2048)
			n, _, err := c.ReadFrom(b)
			if err != nil {
				return
			}
			local <- b[:n]
		}
	}()
	client := udpSocket(t, "127.0.0.1:0")
	return &relaying{
		PacketConn: c, client: client, local: local, tunnels: tunnels,
		addr: clientAddr(client.LocalAddr().(*net.UDPAddr)),
	}
}

// table looks into the flow table under its mutex.
func (c *PacketConn) table(look func(t *flowTable)) {
	c.flows.mu.RLock()
	defer c.flows.mu.RUnlock()
	look(&c.flows)
}

func (r *relaying) from(t *testing.T, client *net.UDPConn, data []byte) {
	t.Helper()
	_, err := client.WriteTo(data, r.LocalAddr())
	require.NoError(t, err)
}

func (r *relaying) reply(t *testing.T, client *net.UDPConn) []byte {
	t.Helper()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(testWait)))
	b := make([]byte, 2048)
	n, from, err := client.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, r.LocalAddr().String(), from.String())
	return b[:n]
}

// barrier proves the transport has read everything sent before.
func (r *relaying) barrier(t *testing.T) {
	t.Helper()
	mark := []byte("\x01barrier") // no QUIC packet
	r.from(t, r.client, mark)
	require.Equal(t, mark, receive(t, r.local), "the QUIC transport read something else")
}

func firstInitial(t *testing.T, name string, dcid []byte) []byte {
	t.Helper()
	return initial{dcid: dcid, payload: cryptoFrame(0, hello(sniExt(name)))}.seal(t)
}

// handshakePacket is a Handshake packet, which the relay cannot open.
func handshakePacket(dcid, scid []byte) []byte {
	return slices.Concat([]byte{0xe0, 0, 0, 0, 1}, vec(1, dcid), vec(1, scid), qvar(30), make([]byte, 30))
}

func shortPacket(id []byte, body string) []byte {
	return slices.Concat([]byte{0x40}, id, []byte(body))
}

// relayOne has a connection relayed whose serving node chose issuedID.
func (r *relaying) relayOne(t *testing.T, dcid []byte) *scriptedTunnel {
	t.Helper()
	first := firstInitial(t, "tenant.example", dcid)
	r.from(t, r.client, first)
	tun := receive(t, r.tunnels)
	t.Cleanup(func() { close(tun.done) })
	require.Equal(t, Header{Tenant: "acme", ClientAddr: r.addr, Target: testTarget}, tun.Header)
	require.Equal(t, datagram{addr: r.addr, data: first}, tun.next(t))
	return tun
}

func (r *relaying) issue(t *testing.T, tun *scriptedTunnel, id []byte) {
	t.Helper()
	answer := handshakePacket([]byte{1, 2, 3}, id)
	tun.answer(t, r.addr, answer)
	require.Equal(t, answer, r.reply(t, r.client))
}

func TestPacketConn_FlowFollowsConnectionIDs(t *testing.T) {
	r := startRelaying(t, 0, nil)
	tun := r.relayOne(t, testDCID)

	again := initial{pn: 1, payload: []byte{framePing}}.seal(t)
	r.from(t, r.client, again)
	require.Equal(t, again, tun.next(t).data, "a second Initial with the client's first id")
	r.issue(t, tun, issuedID)

	long := handshakePacket(issuedID, []byte{1, 2, 3})
	r.from(t, r.client, long)
	require.Equal(t, long, tun.next(t).data)
	r.from(t, r.client, shortPacket(issuedID, "one"))
	require.Equal(t, shortPacket(issuedID, "one"), tun.next(t).data)
	r.barrier(t)

	// The same id from another address: the serving node hears of the address,
	// and its answer goes there.
	moved := udpSocket(t, "127.0.0.1:0")
	movedAddr := clientAddr(moved.LocalAddr().(*net.UDPAddr))
	r.from(t, moved, shortPacket(issuedID, "two"))
	require.Equal(t, datagram{addr: movedAddr, data: shortPacket(issuedID, "two")}, tun.next(t))
	r.barrier(t)
	tun.answer(t, movedAddr, []byte("Challenge"))
	require.Equal(t, []byte("Challenge"), r.reply(t, moved))

	// An id not yet seen, from a known address: the tunnel and this node's
	// transport both get it, as either may have issued it.
	fresh := shortPacket([]byte("87654321"), "three")
	r.from(t, r.client, fresh)
	require.Equal(t, datagram{addr: r.addr, data: fresh}, tun.next(t))
	require.Equal(t, fresh, receive(t, r.local))

	// That id is now followed to a new address.
	third := udpSocket(t, "127.0.0.1:0")
	r.from(t, third, fresh)
	require.Equal(t, datagram{addr: clientAddr(third.LocalAddr().(*net.UDPAddr)), data: fresh}, tun.next(t))
	require.Equal(t, fresh, receive(t, r.local))

	// The same in a long header, during the handshake: this node's transport
	// would take the packet for a new connection's and does not see it.
	early := handshakePacket([]byte("new-id-1"), nil)
	r.from(t, r.client, early)
	require.Equal(t, early, tun.next(t).data)
	r.barrier(t)

	// With a connection of its own at that address it does.
	local := firstInitial(t, "local.example", []byte("local-id"))
	r.from(t, r.client, local)
	require.Equal(t, local, receive(t, r.local))
	require.Eventually(t, func() (entered bool) {
		r.table(func(tab *flowTable) { entered = tab.localAt[r.addr] == 1 })
		return entered
	}, testWait, time.Millisecond)
	r.from(t, r.client, early)
	require.Equal(t, early, tun.next(t).data)
	require.Equal(t, early, receive(t, r.local))

	// Both changed at once: not followed.
	stranger := udpSocket(t, "127.0.0.1:0")
	r.from(t, stranger, shortPacket([]byte("abcdefgh"), "four"))
	require.Equal(t, shortPacket([]byte("abcdefgh"), "four"), receive(t, r.local))

	// The serving node cannot have this node send to anyone else.
	tun.answer(t, clientAddr(stranger.LocalAddr().(*net.UDPAddr)), []byte("Astray"))
	tun.answer(t, r.addr, []byte("Home"))
	require.Equal(t, []byte("Home"), r.reply(t, r.client))
	require.EqualValues(t, 1, r.LocalConns())
}

func TestPacketConn_LocalConnectionReachesTheTransportWhole(t *testing.T) {
	msg := hello(sniExt("local.example"))
	first := initial{payload: cryptoFrame(0, msg[:20])}.seal(t)
	second := initial{pn: 1, payload: cryptoFrame(20, msg[20:])}.seal(t)
	noName := initial{dcid: []byte("no name!"), payload: cryptoFrame(0, hello())}.seal(t)

	r := startRelaying(t, 0, nil)
	r.from(t, r.client, first)
	r.from(t, r.client, second)
	require.Equal(t, first, receive(t, r.local))
	require.Equal(t, second, receive(t, r.local))
	// Its later Initials pass at once.
	r.from(t, r.client, second)
	require.Equal(t, second, receive(t, r.local))
	require.EqualValues(t, 1, r.LocalConns())

	r.from(t, r.client, noName)
	require.Equal(t, noName, receive(t, r.local), "no server name is this node's own")
	require.EqualValues(t, 2, r.LocalConns())
	require.Empty(t, r.tunnels)
}

func TestPacketConn_RefusesWithAnInitial(t *testing.T) {
	ca := newTestCA(t)
	hangUp := tunnelListener(t, ca, func(context.Context, Header, net.Conn) {})
	c := packetConn(t, PacketRelay{
		ClusterTLS: ca.dialConfig(ca.node(t)),
		Route: func(_ context.Context, name string) (string, []string, error) {
			switch name {
			case "unknown.example":
				return "", nil, fmt.Errorf("no tenant: %w", tls.AlertError(112))
			case "failed.example":
				return "", nil, errors.New("read failed")
			case "hangup.example":
				return "acme", []string{hangUp}, nil
			}
			return "acme", []string{"127.0.0.1:1"}, nil
		},
	})
	go func() {
		for b := make([]byte, 2048); ; {
			if _, _, err := c.ReadFrom(b); err != nil {
				return
			}
		}
	}()
	for name, code := range map[string]quic.TransportErrorCode{
		"unknown.example": 0x100 + 112,
		"failed.example":  0x100 + 80,
		"nobody.example":  0x100 + 80,
		"hangup.example":  0x100 + 80,
	} {
		for title, version := range map[string]quic.Version{"v1": quic.Version1, "v2": quic.Version2} {
			t.Run(name+" "+title, func(t *testing.T) {
				_, err := quic.DialAddr(t.Context(), c.LocalAddr().String(),
					&tls.Config{ServerName: name, NextProtos: []string{"test"}},
					&quic.Config{Versions: []quic.Version{version}, HandshakeIdleTimeout: testWait})
				var refused *quic.TransportError
				require.ErrorAs(t, err, &refused)
				require.True(t, refused.Remote)
				require.Equal(t, code, refused.ErrorCode)
			})
		}
	}
	require.Zero(t, c.LocalConns())
	c.table(func(tab *flowTable) { require.Empty(t, tab.byFirst) })
}

func TestPacketConn_DropsWhatItCannotDecide(t *testing.T) {
	r := startRelaying(t, 0, nil)
	msg := hello(sniExt("tenant.example"))
	r.from(t, r.client, initial{payload: []byte{frameConnectionClose}}.seal(t))
	r.barrier(t)
	r.table(func(tab *flowTable) { require.Empty(t, tab.byFirst, "a broken hello leaves no flow") })

	// The hello never becomes whole, however much is sent.
	part := initial{payload: cryptoFrame(0, msg[:20])}.seal(t)
	for range maxHeldDatagrams + 2 {
		r.from(t, r.client, part)
	}
	r.barrier(t)
	var f *flow
	r.table(func(tab *flowTable) {
		f = tab.byFirst[string(testDCID)]
		require.Len(t, f.held, maxHeldDatagrams)
	})

	r.sweepFlows(time.Now().Add(helloTimeout / 2))
	r.table(func(*flowTable) { require.Equal(t, flowHello, f.state) })
	r.sweepFlows(time.Now().Add(2 * helloTimeout))
	r.table(func(tab *flowTable) {
		require.Equal(t, flowGone, f.state)
		require.Zero(t, tab.counts[flowHello])
	})
	require.Empty(t, r.tunnels)
}

func TestPacketConn_UnfinishedHellosMakeRoom(t *testing.T) {
	c := packetConn(t, PacketRelay{})
	msg := hello(sniExt("tenant.example"))
	addr := net.UDPAddrFromAddrPort(testHeader().ClientAddr)
	// Filled by hand, with hellos too young for the sweep: to seal this many
	// packets can take longer than helloTimeout.
	c.flows.mu.Lock()
	for i := range maxHelloFlows {
		f := &flow{first: fmt.Sprint(i), since: time.Now().Add(time.Hour), cancel: func() {}}
		c.flows.byFirst[f.first], c.flows.hellos[f] = f, struct{}{}
	}
	c.flows.counts[flowHello] = maxHelloFlows
	c.flows.mu.Unlock()
	for i := range 10 {
		dcid := binary.BigEndian.AppendUint64(nil, uint64(i))
		require.True(t, c.relayed(initial{dcid: dcid, payload: cryptoFrame(0, msg[:20])}.seal(t), nil, addr))
	}
	c.flows.mu.RLock()
	defer c.flows.mu.RUnlock()
	require.Len(t, c.flows.byFirst, maxHelloFlows)
	require.Len(t, c.flows.hellos, maxHelloFlows)
}

func TestPacketConn_IdleFlowExpires(t *testing.T) {
	const idle = time.Second
	r := startRelaying(t, idle, nil)
	tun := r.relayOne(t, testDCID)
	r.issue(t, tun, issuedID)
	for range 8 { // in use for twice the timeout
		time.Sleep(idle / 4)
		r.from(t, r.client, shortPacket(issuedID, "alive"))
		require.Equal(t, shortPacket(issuedID, "alive"), tun.next(t).data)
	}
	tun.requireEnded(t)

	r.from(t, r.client, shortPacket(issuedID, "late"))
	require.Equal(t, shortPacket(issuedID, "late"), receive(t, r.local), "the id is still a relayed one")
	r.flows.mu.RLock()
	defer r.flows.mu.RUnlock()
	require.Empty(t, r.flows.byFirst)
	require.Empty(t, r.flows.byID)
	require.Empty(t, r.flows.byNote)
	require.Empty(t, r.flows.byAddr)
	require.Zero(t, r.flows.relayed.Load())
}

// A client that uses only ids the relay cannot read is not taken for a forged
// address once the serving node goes on after the handshake.
func TestPacketConn_KeepsAClientOfUnseenIDs(t *testing.T) {
	r := startRelaying(t, time.Hour, nil)
	tun := r.relayOne(t, testDCID)
	early := shortPacket(nil, "early")
	tun.answer(t, r.addr, early)
	require.Equal(t, early, r.reply(t, r.client))
	proven := func() (is bool) {
		r.table(func(tab *flowTable) { is = tab.byFirst[string(testDCID)].proven.Load() })
		return is
	}
	require.False(t, proven(), "an answer alone proves nothing")

	reply := handshakePacket([]byte("new-id-1"), nil)
	r.from(t, r.client, reply)
	require.Equal(t, reply, tun.next(t).data)
	tun.answer(t, r.addr, early)
	require.Equal(t, early, r.reply(t, r.client))
	require.True(t, proven())
	r.sweepFlows(time.Now().Add(helloTimeout + time.Second))
	r.table(func(tab *flowTable) { require.Len(t, tab.byFirst, 1) })
}

func TestPacketConn_SweepsByState(t *testing.T) {
	r := startRelaying(t, time.Hour, nil)
	tun := r.relayOne(t, testDCID)
	r.from(t, r.client, firstInitial(t, "local.example", []byte("local-id")))
	receive(t, r.local)
	require.Eventually(t, func() (entered bool) {
		r.table(func(tab *flowTable) { entered = tab.counts[flowLocal] == 1 })
		return entered
	}, testWait, time.Millisecond)

	r.sweepFlows(time.Now())
	r.table(func(tab *flowTable) { require.Len(t, tab.byFirst, 2) })
	// The client never used an id of the serving node.
	r.sweepFlows(time.Now().Add(helloTimeout + time.Second))
	tun.requireEnded(t)
	require.Eventually(t, func() (empty bool) {
		r.table(func(tab *flowTable) { empty = len(tab.byFirst) == 0 })
		return empty
	}, testWait, time.Millisecond)
}

func TestFlowTable_Bounds(t *testing.T) {
	c := packetConn(t, PacketRelay{})
	tab := &c.flows
	relayedFlow := func(first string) *flow {
		f := &flow{first: first, paths: map[netip.AddrPort][]byte{}, state: flowRelayed, out: make(chan datagram, 1)}
		f.ctx, f.cancel = context.WithCancel(c.ctx)
		tab.counts[flowRelayed]++
		tab.byFirst[first] = f
		return f
	}
	addr := func(i int) netip.AddrPort { return netip.AddrPortFrom(netip.MustParseAddr("192.0.2.1"), uint16(i)) }

	f := relayedFlow("f")
	for i := range maxPaths {
		require.True(t, tab.addPath(f, addr(i+1), nil))
	}
	require.True(t, tab.addPath(f, addr(1), nil), "a known address")
	require.False(t, tab.addPath(f, addr(999), nil))
	c.forward(f, []byte("x"), nil, addr(999))
	require.Empty(t, f.out)
	for range 3 { // more than the queue holds
		c.forward(f, []byte("x"), nil, addr(1))
	}
	require.Len(t, f.out, 1)

	tab.note(f, shortPacket(issuedID, ""), nil) // before the length of ids is known
	require.Empty(t, tab.byNote)
	for i := range maxIssuedIDs + 3 {
		tab.issued(f, binary.BigEndian.AppendUint64(nil, uint64(i)))
	}
	tab.issued(f, nil)
	require.Len(t, tab.byID, maxIssuedIDs)
	for i := range maxNotedIDs + 3 {
		tab.note(f, shortPacket(binary.BigEndian.AppendUint64(nil, uint64(1000+i)), ""), nil)
	}
	tab.note(f, shortPacket(binary.BigEndian.AppendUint64(nil, 1005), "known"), nil)
	require.Len(t, tab.byNote, maxNotedIDs)
	require.Len(t, f.noted, maxNotedIDs)

	for i := range maxAddrFlows + 3 {
		require.True(t, tab.addPath(relayedFlow(fmt.Sprint(i)), addr(1), nil))
	}
	require.Len(t, tab.byAddr[addr(1)], maxAddrFlows)

	tab.remove(f)
	tab.remove(f)
	require.Empty(t, tab.byID)
	require.Empty(t, tab.byNote)
	require.Len(t, tab.byAddr, 1)
	tab.issued(f, issuedID)
	require.Empty(t, tab.byID, "a flow that is gone takes no id")
	c.serveHere(f)
	require.Zero(t, c.LocalConns())
	c.refuse(f, alertInternalError)
}

func TestPacketConn_FullTablesRefuse(t *testing.T) {
	r := startRelaying(t, 0, nil)
	set := func(state flowState, n int) {
		r.flows.mu.Lock()
		r.flows.counts[state] += n
		r.flows.mu.Unlock()
	}
	set(flowRelayed, maxRelayedFlows)
	r.from(t, r.client, firstInitial(t, "tenant.example", testDCID))
	_, _, _, ok := longHeaderIDs(r.reply(t, r.client))
	require.True(t, ok, "not a refusal")
	set(flowRelayed, -maxRelayedFlows)

	set(flowLocal, maxLocalFlows)
	first := firstInitial(t, "local.example", testDCID)
	for range 2 {
		r.from(t, r.client, first)
		require.Equal(t, first, receive(t, r.local))
	}
	set(flowLocal, -maxLocalFlows)

	set(flowDeciding, maxDecidingFlows)
	r.from(t, r.client, first)
	r.barrier(t)
	set(flowDeciding, -maxDecidingFlows)
}

func TestPacketConn_ServingNode(t *testing.T) {
	ca := newTestCA(t)
	c := packetConn(t, PacketRelay{Route: func(context.Context, string) (string, []string, error) {
		return "", nil, errors.New("a tunnelled connection was routed")
	}})
	returned := make(chan struct{}, 4)
	addr := tunnelListener(t, ca, func(ctx context.Context, h Header, conn net.Conn) {
		c.ServeTunnel(ctx, h, conn)
		returned <- struct{}{}
	})
	h := Header{Tenant: "acme", ClientAddr: testHeader().ClientAddr, Target: testTarget}
	dial := func(h Header) *scriptedTunnel {
		conn, err := Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), h)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return &scriptedTunnel{conn: conn}
	}

	other := h
	other.Target = "h3"
	dial(other).requireEnded(t)
	receive(t, returned)

	tun := dial(h)
	first := firstInitial(t, "tenant.example", testDCID)
	b := make([]byte, 2048)
	tun.answer(t, h.ClientAddr, first)
	n, from, err := c.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, first, b[:n], "never relayed onward")
	require.Equal(t, h.ClientAddr.String(), from.String())

	n, err = c.WriteTo([]byte("answer"), from)
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.Equal(t, datagram{addr: h.ClientAddr, data: []byte("answer")}, tun.next(t))

	if runtime.GOOS == "linux" {
		segmented := bytes.Repeat([]byte("0123456789"), 25)
		n, oobn, err := c.WriteMsgUDP(segmented, segmentControl(100), from.(*net.UDPAddr))
		require.NoError(t, err)
		require.Equal(t, []int{250, len(segmentControl(100))}, []int{n, oobn})
		for _, want := range [][]byte{segmented[:100], segmented[100:200], segmented[200:]} {
			require.Equal(t, want, tun.next(t).data)
		}
	}

	// Addresses beyond the bound are lost, the first one works on.
	for i := range maxPaths + 5 {
		tun.answer(t, netip.AddrPortFrom(h.ClientAddr.Addr(), uint16(i+1)), []byte("x"))
	}
	tun.answer(t, h.ClientAddr, []byte("last"))
	seen := 0
	for ; string(b[:n]) != "last"; seen++ {
		n, _, err = c.ReadFrom(b)
		require.NoError(t, err)
	}
	require.Equal(t, maxPaths, seen)

	require.NoError(t, tun.conn.Close())
	receive(t, returned)
	_, err = c.WriteTo([]byte("late"), from)
	require.ErrorIs(t, err, net.ErrClosed)
	_, _, err = c.WriteMsgUDP([]byte("late"), nil, from.(*net.UDPAddr))
	require.ErrorIs(t, err, net.ErrClosed)
	c.sweepClients(time.Now())
	require.Len(t, c.clients, maxPaths)
	c.sweepClients(time.Now().Add(2 * tunnelLinger))
	require.Empty(t, c.clients)
	c.sweepClients(time.Now())

	// A tunnel ends with the listener, and none begins after.
	tun = dial(h)
	tun.answer(t, h.ClientAddr, []byte("up"))
	_, _, err = c.ReadFrom(b)
	require.NoError(t, err)
	require.NoError(t, c.Close())
	tun.requireEnded(t)
	receive(t, returned)
	dial(h).requireEnded(t)
}

func TestPacketConn_Deadlines(t *testing.T) {
	c := packetConn(t, PacketRelay{})
	b := make([]byte, 100)
	require.NoError(t, c.SetDeadline(time.Now().Add(20*time.Millisecond)))
	_, _, err := c.ReadFrom(b)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	// The reader's deadline holds with injected datagrams waiting, and they are
	// read once it is lifted.
	d := injectedDatagram{addr: net.UDPAddrFromAddrPort(testHeader().ClientAddr), data: []byte("in")}
	c.inject(d)
	_, _, err = c.ReadFrom(b)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.NoError(t, c.SetReadDeadline(time.Time{}))
	n, _, err := c.ReadFrom(b)
	require.NoError(t, err)
	require.Equal(t, "in", string(b[:n]))

	// A read that waits on the socket is woken.
	got := make(chan string, 1)
	go func() {
		b := make([]byte, 100)
		n, _, _ := c.ReadFrom(b)
		got <- string(b[:n])
	}()
	time.Sleep(20 * time.Millisecond)
	c.inject(d)
	require.Equal(t, "in", receive(t, got))

	for range injectedQueue + 5 {
		c.inject(d)
	}
	require.Len(t, c.injected, injectedQueue)
	// The socket has its turn between them.
	peer := udpSocket(t, "127.0.0.1:0")
	_, err = peer.WriteTo([]byte("direct"), c.LocalAddr())
	require.NoError(t, err)
	for i := 0; ; i++ {
		require.Less(t, i, injectedQueue, "the socket had no turn")
		n, _, err := c.ReadFrom(b)
		require.NoError(t, err)
		if string(b[:n]) == "direct" {
			break
		}
	}
	require.NoError(t, c.Close())
}

// udpReadWriter is what a socket and the wrapper around one have in common.
type udpReadWriter interface {
	net.PacketConn
	ReadMsgUDP(b, oob []byte) (n, oobn, flags int, addr *net.UDPAddr, err error)
	WriteMsgUDP(b, oob []byte, addr *net.UDPAddr) (n, oobn int, err error)
}

func TestPacketConn_DirectPacketsUntouched(t *testing.T) {
	never := func(context.Context, string) (string, []string, error) {
		return "", nil, errors.New("a direct packet was routed")
	}
	packets := map[string][]byte{
		"not QUIC":                       []byte("\x01hello"),
		"empty":                          {},
		"short header":                   shortPacket([]byte("87654321"), "body"),
		"short header of three bytes":    {0x40, 1, 2},
		"an unknown version":             slices.Concat([]byte{0xc0, 9, 9, 9, 9}, vec(1, testDCID), vec(1), make([]byte, 1200)),
		"a later Initial":                damaged(initial{}.seal(t)),
		"a short Initial":                initial{size: 300}.seal(t),
		"a Handshake packet":             handshakePacket(issuedID, nil),
		"a long header without its ids":  {0xc0, 0, 0, 0, 1},
		"an Initial with a short dcid":   slices.Concat([]byte{0xc0, 0, 0, 0, 1}, vec(1, testDCID[:7]), vec(1), make([]byte, 1200)),
		"a datagram as long as MTU lets": append([]byte{0x40}, make([]byte, 1400)...),
	}
	check := func(t *testing.T, c udpReadWriter) {
		peer := udpSocket(t, "127.0.0.1:0")
		b, oob := make([]byte, 2048), make([]byte, 128)
		for title, p := range packets {
			_, err := peer.WriteTo(p, c.LocalAddr())
			require.NoError(t, err)
			n, oobn, _, from, err := c.ReadMsgUDP(b, oob)
			require.NoError(t, err)
			require.Equal(t, p, b[:n], title)
			require.Equal(t, peer.LocalAddr().String(), from.String())
			require.NotZero(t, oobn, "the control data is lost")

			_, _, err = c.WriteMsgUDP(p, nil, from)
			require.NoError(t, err)
			n, _, err = peer.ReadFrom(b)
			require.NoError(t, err)
			require.Equal(t, p, b[:n], title)
			_, err = c.WriteTo(p, from)
			require.NoError(t, err)
			n, _, err = peer.ReadFrom(b)
			require.NoError(t, err)
			require.Equal(t, p, b[:n], title)
		}
	}
	withInfo := func(t *testing.T, relay PacketRelay) *PacketConn {
		c := packetConn(t, relay)
		require.NoError(t, ipv4.NewPacketConn(c.socket).SetControlMessage(ipv4.FlagDst, true))
		return c
	}
	t.Run("without a route", func(t *testing.T) { check(t, withInfo(t, PacketRelay{})) })
	t.Run("without a relayed connection", func(t *testing.T) { check(t, withInfo(t, PacketRelay{Route: never})) })
	t.Run("beside a relayed and a tunnelled connection", func(t *testing.T) {
		c := withInfo(t, PacketRelay{Route: never})
		besideOthers(c)
		check(t, c)
	})
	t.Run("in a batch", func(t *testing.T) {
		c := withInfo(t, PacketRelay{Route: never})
		peer := udpSocket(t, "127.0.0.1:0")
		// The first belongs to a relayed connection and leaves an empty message.
		f := besideOthers(c)
		c.flows.issued(f, issuedID)
		for _, p := range [][]byte{shortPacket(issuedID, "relayed"), []byte("direct")} {
			_, err := peer.WriteTo(p, c.LocalAddr())
			require.NoError(t, err)
		}
		ms := make([]ipv4.Message, 4)
		for i := range ms {
			ms[i] = ipv4.Message{Buffers: [][]byte{make([]byte, 100)}, OOB: make([]byte, 64)}
		}
		var got []byte
		for len(got) == 0 {
			n, err := c.ReadBatch(ms, 0)
			require.NoError(t, err)
			for _, m := range ms[:n] {
				got = append(got, m.Buffers[0][:m.N]...)
			}
		}
		require.Equal(t, "direct", string(got))
		require.Equal(t, shortPacket(issuedID, "relayed"), (<-f.out).data)
	})
	t.Run("socket options", func(t *testing.T) {
		c := packetConn(t, PacketRelay{})
		require.NoError(t, c.SetReadBuffer(1<<16))
		require.NoError(t, c.SetWriteBuffer(1<<16))
		_, err := c.SyscallConn()
		require.NoError(t, err)
	})
}

// besideOthers gives c one relayed flow and one tunnelled client.
func besideOthers(c *PacketConn) *flow {
	addr := netip.MustParseAddrPort("192.0.2.9:9")
	f := &flow{
		first: "other", state: flowRelayed, since: time.Now(),
		paths: map[netip.AddrPort][]byte{}, out: make(chan datagram, 8),
	}
	f.used.Store(time.Now().UnixNano())
	f.ctx, f.cancel = context.WithCancel(c.ctx)
	c.flows.mu.Lock()
	c.flows.counts[flowRelayed]++
	c.flows.relayed.Add(1)
	c.flows.byFirst[f.first] = f
	c.flows.addPath(f, addr, nil)
	c.flows.mu.Unlock()
	c.flows.issued(f, []byte("otherids"))
	c.clientsMu.Lock()
	c.clients[net.UDPAddrFromAddrPort(addr)] = &tunnelClient{addr: addr, tunnel: &servedTunnel{}}
	c.clientsMu.Unlock()
	c.tunnelled.Add(1)
	return f
}

// segmentControl is the control message quic-go adds to a segmented write.
func segmentControl(size uint16) []byte {
	word := 8
	if runtime.GOARCH == "386" || runtime.GOARCH == "arm" {
		word = 4
	}
	b := make([]byte, word+8+8)
	if word == 8 {
		binary.NativeEndian.PutUint64(b, uint64(word+8+2))
	} else {
		binary.NativeEndian.PutUint32(b, uint32(word+8+2))
	}
	binary.NativeEndian.PutUint32(b[word:], solUDP)
	binary.NativeEndian.PutUint32(b[word+4:], udpSegment)
	binary.NativeEndian.PutUint16(b[word+8:], size)
	return b
}

func TestSegmentSize(t *testing.T) {
	if runtime.GOOS != "linux" {
		require.Zero(t, segmentSize(segmentControl(1200)))
		return
	}
	info := (&ipv4.ControlMessage{Src: net.IPv4(127, 0, 0, 1)}).Marshal()
	require.Equal(t, 1200, segmentSize(segmentControl(1200)))
	require.Equal(t, 1200, segmentSize(slices.Concat(info, segmentControl(1200))), "after another message")
	require.Zero(t, segmentSize(nil))
	require.Zero(t, segmentSize(info))
	require.Zero(t, segmentSize(segmentControl(1200)[:10]))
	require.Zero(t, segmentSize(make([]byte, 64)))
	require.Zero(t, segmentSize(bytes.Repeat([]byte{0xff}, 64)))
}

func TestReplyControl(t *testing.T) {
	require.Nil(t, replyControl(nil))
	require.Nil(t, replyControl([]byte{1}))
	require.Nil(t, replyControl(segmentControl(1200)))

	// A message as sent has the form of one received: its source is then the
	// address the datagram was sent to.
	v4 := (&ipv4.ControlMessage{Src: net.IPv4(192, 0, 2, 1), IfIndex: 3}).Marshal()
	binaryAddr := v4[len(v4)-4:]
	copy(binaryAddr, net.IPv4(192, 0, 2, 1).To4())
	var got ipv4.ControlMessage
	require.NoError(t, got.Parse(replyControl(v4)))
	require.Equal(t, 3, got.IfIndex)

	v6 := (&ipv6.ControlMessage{Src: net.ParseIP("2001:db8::1"), IfIndex: 4}).Marshal()
	require.Equal(t, v6, replyControl(v6))
}

func TestDatagram_Frame(t *testing.T) {
	want := []datagram{
		{addr: netip.MustParseAddrPort("192.0.2.7:1"), data: []byte("one")},
		{addr: netip.MustParseAddrPort("[fe80::1%eth0]:65535"), data: []byte{}},
		{addr: netip.MustParseAddrPort("[2001:db8::1]:443"), data: make([]byte, 65535)},
	}
	var b []byte
	for _, d := range want {
		var err error
		b, err = d.append(b)
		require.NoError(t, err)
	}
	r := bytes.NewReader(b)
	for _, d := range want {
		got, err := readDatagram(r)
		require.NoError(t, err)
		require.Equal(t, d, got)
	}
	_, err := readDatagram(r)
	require.ErrorIs(t, err, io.EOF)

	_, err = readDatagram(bytes.NewReader(b[:11]))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = readDatagram(bytes.NewReader([]byte{0, 1, 0, 'x'}))
	require.ErrorIs(t, err, errDatagramAddress)
	_, err = readDatagram(bytes.NewReader([]byte{0, 0, 3, 1, 2, 3}))
	require.ErrorIs(t, err, errDatagramAddress)
	_, err = datagram{addr: want[0].addr, data: make([]byte, 65536)}.append(nil)
	require.ErrorIs(t, err, errDatagramSize)
}

// quic-go at both ends, with enough data for segmentation offload and batched
// reads: a relayed connection ends at the serving node and a direct one here.
func TestPacketConn_CarriesQUIC(t *testing.T) {
	cluster := newTestCA(t)
	clients := newTestCA(t)
	peers := make(chan *x509.Certificate, 4)
	start := func(relay PacketRelay) (*PacketConn, *x509.Certificate) {
		cert := cluster.node(t)
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		require.NoError(t, err)
		c := packetConn(t, relay)
		tr := &quic.Transport{Conn: c, ConnectionIDLength: 8}
		ln, err := tr.Listen(&tls.Config{
			Certificates: []tls.Certificate{cert}, NextProtos: []string{"echo"},
			ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients.pool(),
		}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tr.Close() })
		go func() {
			for {
				conn, err := ln.Accept(context.Background())
				if err != nil {
					return
				}
				peers <- conn.ConnectionState().TLS.PeerCertificates[0]
				go func() {
					if s, err := conn.AcceptStream(context.Background()); err == nil {
						_, _ = io.Copy(s, s)
						_ = s.Close()
					}
				}()
			}
		}()
		return c, leaf
	}
	serving, servingLeaf := start(PacketRelay{})
	node := tunnelListener(t, cluster, serving.ServeTunnel)
	relay, relayLeaf := start(PacketRelay{
		ClusterTLS: cluster.dialConfig(cluster.node(t)),
		Route: func(_ context.Context, name string) (string, []string, error) {
			if name == "localhost" {
				return "", nil, nil
			}
			// The first node does not answer.
			return "acme", []string{"127.0.0.1:1", node}, nil
		},
	})

	clientCert := clients.issue(t, "", x509.ExtKeyUsageClientAuth)
	data := make([]byte, 2<<20)
	_, _ = rand.Read(data)
	for _, c := range []struct {
		name  string
		leaf  *x509.Certificate
		local uint64
	}{
		{"tenant.example", servingLeaf, 0},
		{"localhost", relayLeaf, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			conn, err := quic.DialAddr(t.Context(), relay.LocalAddr().String(), &tls.Config{
				ServerName: c.name, NextProtos: []string{"echo"}, Certificates: []tls.Certificate{clientCert},
				InsecureSkipVerify: true, // the test compares the certificate itself
			}, nil)
			require.NoError(t, err)
			defer func() { _ = conn.CloseWithError(0, "") }()
			require.Equal(t, c.leaf.Raw, conn.ConnectionState().TLS.PeerCertificates[0].Raw)
			require.Equal(t, clientCert.Certificate[0], receive(t, peers).Raw)

			s, err := conn.OpenStreamSync(t.Context())
			require.NoError(t, err)
			go func() {
				_, _ = s.Write(data)
				_ = s.Close()
			}()
			got, err := io.ReadAll(s)
			require.NoError(t, err)
			require.True(t, bytes.Equal(data, got), "the echo differs")
			require.Equal(t, c.local, relay.LocalConns())
		})
	}
}

// BenchmarkPacketConn_Direct is the cost of the wrapper for a packet of a
// direct connection, against the socket alone.
func BenchmarkPacketConn_Direct(b *testing.B) {
	route := func(context.Context, string) (string, []string, error) { return "", nil, nil }
	packet := append(shortPacket([]byte("87654321"), ""), make([]byte, 1200)...)
	run := func(b *testing.B, c udpReadWriter) {
		peer := udpSocket(b, "127.0.0.1:0")
		buf, oob := make([]byte, 2048), make([]byte, 128)
		b.ReportAllocs()
		b.SetBytes(int64(len(packet)))
		for b.Loop() {
			if _, err := peer.WriteTo(packet, c.LocalAddr()); err != nil {
				b.Fatal(err)
			}
			if _, _, _, _, err := c.ReadMsgUDP(buf, oob); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.Run("socket", func(b *testing.B) { run(b, udpSocket(b, "127.0.0.1:0")) })
	b.Run("wrapped", func(b *testing.B) { run(b, packetConn(b, PacketRelay{Route: route})) })
	b.Run("wrapped beside relayed connections", func(b *testing.B) {
		c := packetConn(b, PacketRelay{Route: route})
		besideOthers(c)
		run(b, c)
	})
}
