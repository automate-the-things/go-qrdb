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
	"crypto/aes"
	"crypto/cipher"
	"crypto/fips140"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const (
	// decideTimeout bounds the time from a whole hello to a tunnel, and
	// dialTimeout one node's part of it. A QUIC client gives up after five to
	// ten seconds, so a node that does not answer leaves time for the next.
	decideTimeout = 10 * time.Second
	dialTimeout   = 3 * time.Second

	// localMemory is how long a connection this node serves is remembered by
	// its first connection id, for the Initials a client repeats.
	localMemory = 10 * time.Second

	// The bounds of the flow table. Anyone can send an Initial from an address
	// that is not theirs, so none of them may hold up a direct connection: a
	// new hello takes the place of an unfinished one, and a connection served
	// here that is not remembered is only decided twice.
	maxHelloFlows    = 1024
	maxDecidingFlows = 2048
	maxLocalFlows    = 16 << 10
	maxRelayedFlows  = 16 << 10

	// maxHeldDatagrams bounds what a client sends before its flow is decided.
	maxHeldDatagrams = 32

	// maxIssuedIDs and maxNotedIDs bound the connection ids kept for a flow.
	maxIssuedIDs = 8
	maxNotedIDs  = 8

	// maxAddrFlows bounds the flows of one client address that a connection id
	// not yet seen is sent to.
	maxAddrFlows = 32
)

// errAlertInternal is the TLS alert of a refusal that Route gave no alert for
// (RFC 8446, section 6.2).
const errAlertInternal tls.AlertError = 80

// cryptoErrorBase plus an alert is the QUIC error code that carries the alert
// (RFC 9001, section 4.8).
const cryptoErrorBase = 0x100

// flowState is how far the relaying node is with a connection.
type flowState uint8

const (
	flowHello    flowState = iota // the hello is not whole
	flowDeciding                  // Route or Dial is running
	flowLocal                     // this node serves it
	flowRelayed                   // a tunnel carries it
	flowGone                      // removed from the table
	flowStates
)

// flow is one client connection on the relaying node, from its first Initial.
type flow struct {
	version  uint32
	first    string         // the client's first destination connection id
	source   []byte         // the client's own connection id
	from     netip.AddrPort // where the first datagram came from
	replyOOB []byte

	ctx      context.Context // ends when the flow leaves the table
	cancel   context.CancelFunc
	out      chan datagram // set before the flow enters flowRelayed
	used     atomic.Int64  // when a datagram last passed, as UnixNano
	proven   atomic.Bool   // the client is known to receive the answers
	answered atomic.Bool
	replied  atomic.Bool // the client used an id only an answer can have given it

	// The flow table's mutex guards the rest.
	state flowState
	since time.Time // when state was entered
	hello initialAssembler
	held  []injectedDatagram
	paths map[netip.AddrPort][]byte // the client's addresses, with the control data for an answer
	ids   []string                  // in flowTable.byID
	noted []string                  // in flowTable.byNote, oldest first
	idLen int                       // the length of the serving node's ids
}

// flowTable finds the flow a datagram belongs to.
type flowTable struct {
	mu     sync.RWMutex
	closed bool
	// byFirst holds every flow by its client's first destination id. Only a
	// long header packet is looked up here, as the client chose the id.
	byFirst map[string]*flow
	// byID holds the ids the serving nodes chose, seen in their long header
	// packets.
	byID map[string]*flow
	// byNote holds ids first seen from an address with one relayed connection.
	// The serving node announces such ids under encryption, so they are a
	// guess: a datagram found by one goes to this node's transport as well.
	byNote map[string]*flow
	// byAddr holds the relayed flows of a client address. A slice in it is
	// replaced, never changed.
	byAddr map[netip.AddrPort][]*flow
	// localAt counts the flows in flowLocal by client address.
	localAt map[netip.AddrPort]int
	idLens  [maxConnectionID + 1]int // how many ids of byID have each length
	hellos  map[*flow]struct{}       // those in flowHello
	counts  [flowStates]int

	relayed atomic.Int64 // counts[flowRelayed], for a look without the mutex
}

func (t *flowTable) init() {
	t.byFirst = make(map[string]*flow)
	t.byID = make(map[string]*flow)
	t.byNote = make(map[string]*flow)
	t.byAddr = make(map[netip.AddrPort][]*flow)
	t.localAt = make(map[netip.AddrPort]int)
	t.hellos = make(map[*flow]struct{})
}

// enter moves f to another state. The caller holds the mutex.
func (t *flowTable) enter(f *flow, state flowState) {
	t.counts[f.state]--
	delete(t.hellos, f)
	if f.state == flowLocal {
		if t.localAt[f.from]--; t.localAt[f.from] == 0 {
			delete(t.localAt, f.from)
		}
	}
	if state == flowLocal {
		t.localAt[f.from]++
	}
	f.state, f.since = state, time.Now()
	t.counts[state]++
	t.relayed.Store(int64(t.counts[flowRelayed]))
}

// remove takes f out of the table and ends its tunnel. The caller holds the
// mutex.
func (t *flowTable) remove(f *flow) {
	if f.state == flowGone {
		return
	}
	t.enter(f, flowGone)
	delete(t.byFirst, f.first)
	for _, id := range f.ids {
		delete(t.byID, id)
		t.idLens[len(id)]--
	}
	for _, id := range f.noted {
		delete(t.byNote, id)
	}
	for addr := range f.paths {
		rest := slices.DeleteFunc(slices.Clone(t.byAddr[addr]), func(o *flow) bool { return o == f })
		if len(rest) == 0 {
			delete(t.byAddr, addr)
		} else {
			t.byAddr[addr] = rest
		}
	}
	f.held, f.hello, f.paths = nil, initialAssembler{}, nil
	f.cancel()
}

// addPath lets f answer addr, and reports whether it may. The caller holds the
// mutex.
func (t *flowTable) addPath(f *flow, addr netip.AddrPort, oob []byte) bool {
	if _, known := f.paths[addr]; known {
		return true
	}
	if f.state != flowRelayed || len(f.paths) >= maxPaths {
		return false
	}
	f.paths[addr] = replyControl(oob)
	if at := t.byAddr[addr]; len(at) < maxAddrFlows {
		t.byAddr[addr] = append(slices.Clone(at), f)
	}
	return true
}

// issued keys f by an id its serving node chose.
func (t *flowTable) issued(f *flow, id []byte) {
	t.mu.RLock()
	known := t.byID[string(id)] != nil
	t.mu.RUnlock()
	if known || len(id) == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if f.state != flowRelayed || len(f.ids) >= maxIssuedIDs || t.byID[string(id)] != nil {
		return
	}
	f.ids, f.idLen = append(f.ids, string(id)), len(id)
	t.byID[string(id)] = f
	t.idLens[len(id)]++
}

// note remembers the destination id of a packet as one of f's. A short header
// packet does not say how long its id is; dcid is then nil.
func (t *flowTable) note(f *flow, d, dcid []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if dcid == nil && f.idLen > 0 && len(d) > f.idLen {
		dcid = d[1 : 1+f.idLen]
	}
	id := string(dcid)
	if f.state != flowRelayed || id == "" || t.byNote[id] != nil {
		return
	}
	if len(f.noted) == maxNotedIDs {
		delete(t.byNote, f.noted[0])
		f.noted = f.noted[1:]
	}
	f.noted = append(f.noted, id)
	t.byNote[id] = f
}

// lookup finds the destination id of a short header packet in ids. The packet
// does not say how long the id is, so every length in use is tried. The caller
// holds the mutex.
func (t *flowTable) lookup(ids map[string]*flow, d []byte) *flow {
	for n, used := range t.idLens {
		if used > 0 && len(d) > n {
			if f := ids[string(d[1:1+n])]; f != nil {
				return f
			}
		}
	}
	return nil
}

// longHeaderIDs reads the part of a long header packet that is not protected
// (RFC 8999, section 5.1), of a QUIC version the relay reads.
func longHeaderIDs(d []byte) (version uint32, dcid, scid []byte, ok bool) {
	c := cursor{b: d}
	first := c.uint(1)
	if v := c.take(4); v != nil {
		version = binary.BigEndian.Uint32(v)
	}
	dcid, scid = c.vector(1), c.vector(1)
	_, known := quicVersions[version]
	ok = known && !c.failed && first&0xc0 == 0xc0 &&
		len(dcid) <= maxConnectionID && len(scid) <= maxConnectionID
	return version, dcid, scid, ok
}

// replyControl returns the control data that sends an answer from the address
// a datagram was sent to, given the control data it came with. A node with
// several addresses would otherwise answer from any of them.
func replyControl(oob []byte) []byte {
	if len(oob) == 0 {
		return nil
	}
	var v4 ipv4.ControlMessage
	if v4.Parse(oob) == nil && v4.Dst != nil {
		return (&ipv4.ControlMessage{Src: v4.Dst, IfIndex: v4.IfIndex}).Marshal()
	}
	var v6 ipv6.ControlMessage
	if v6.Parse(oob) == nil && v6.Dst != nil {
		return (&ipv6.ControlMessage{Src: v6.Dst, IfIndex: v6.IfIndex}).Marshal()
	}
	return nil
}

// clientAddr is addr in the one form used as a key.
func clientAddr(addr *net.UDPAddr) netip.AddrPort {
	a := addr.AddrPort()
	return netip.AddrPortFrom(a.Addr().Unmap(), a.Port())
}

// relayed takes a datagram off the socket. It reports true when the QUIC
// transport must not see it: it belongs to a relayed connection, or to one not
// decided yet.
func (c *PacketConn) relayed(d, oob []byte, addr *net.UDPAddr) bool {
	switch {
	case len(d) == 0 || d[0]&0xc0 == 0:
		return false // not QUIC
	case d[0]&0x80 == 0:
		return c.relayedShort(d, oob, addr)
	}
	return c.relayedLong(d, oob, addr)
}

// relayedShort finds the flow of a short header packet by its connection id.
// For an id not yet seen it goes by the client's address. That may also be the
// address of a direct connection, so this node's transport gets the datagram
// too: the one that did not issue the id drops it.
func (c *PacketConn) relayedShort(d, oob []byte, addr *net.UDPAddr) bool {
	t := &c.flows
	if t.relayed.Load() == 0 {
		return false
	}
	from := clientAddr(addr)
	t.mu.RLock()
	f := t.lookup(t.byID, d)
	var at []*flow
	var noted *flow
	if f == nil {
		at, noted = t.byAddr[from], t.lookup(t.byNote, d)
	}
	t.mu.RUnlock()

	if f != nil {
		f.proven.Store(true)
		c.forward(f, d, oob, from)
		return true
	}
	c.forwardGuess(noted, at, d, nil, oob, from)
	return false
}

// forwardGuess forwards a packet with an id not seen in a long header packet of
// a serving node: to noted, the flow that id was noted for, or else to at,
// those of the client's address. It reports whether there was any.
func (c *PacketConn) forwardGuess(noted *flow, at []*flow, d, dcid, oob []byte, from netip.AddrPort) bool {
	if noted != nil {
		at = []*flow{noted}
	}
	for _, f := range at {
		f.replied.Store(true)
		c.forward(f, d, oob, from)
	}
	if noted == nil && len(at) == 1 {
		c.flows.note(at[0], d, dcid)
	}
	return len(at) > 0
}

// relayedLong finds the flow of a long header packet, or begins one with an
// Initial that opens under its own destination id: the first of a connection.
func (c *PacketConn) relayedLong(d, oob []byte, addr *net.UDPAddr) bool {
	version, dcid, scid, ok := longHeaderIDs(d)
	if !ok {
		return false // the transport's to drop, or to negotiate the version of
	}
	t := &c.flows
	from := clientAddr(addr)
	t.mu.RLock()
	f := t.byID[string(dcid)]
	issued := f != nil
	if !issued {
		f = t.byFirst[string(dcid)]
	}
	state := flowHello
	if f != nil {
		state = f.state
	}
	noted, at, localToo := t.byNote[string(dcid)], t.byAddr[from], t.localAt[from] > 0
	t.mu.RUnlock()

	switch {
	case issued:
		f.proven.Store(true)
		c.forward(f, d, oob, from)
		return true
	case state == flowLocal:
		return false
	case state == flowRelayed:
		c.forward(f, d, oob, from)
		return true
	}

	if f == nil {
		// Tried on a scratch assembler first: most Initials that reach this
		// point are later ones of a direct connection, which do not open.
		var probe initialAssembler
		if len(d) >= minInitialDatagram && len(dcid) >= minInitialDestinationID {
			_ = probe.datagram(d)
		}
		if probe.keys == nil {
			// The serving node can give the client a new id with its first
			// answer, and the client may use it for the rest of the handshake.
			// This node's transport would take such an Initial for a new
			// connection, so it sees one only when it has a connection with
			// that address too.
			return c.forwardGuess(noted, at, d, dcid, oob, from) && !localToo
		}
		f = &flow{
			version: version, first: string(probe.dcid), source: bytes.Clone(scid),
			from: from, replyOOB: replyControl(oob),
			paths: make(map[netip.AddrPort][]byte),
		}
		f.ctx, f.cancel = context.WithCancel(c.ctx)
	}
	return c.hold(f, d, oob, addr)
}

// hold keeps a datagram of a connection that is not decided, and has it
// decided once its hello is whole. A broken hello is dropped with its flow.
func (c *PacketConn) hold(f *flow, d, oob []byte, addr *net.UDPAddr) bool {
	t := &c.flows
	t.mu.Lock()
	defer t.mu.Unlock()
	if known := t.byFirst[f.first]; known == nil {
		if t.closed || f.state != flowHello {
			return true
		}
		if len(t.hellos) >= maxHelloFlows {
			for old := range t.hellos {
				t.remove(old)
				break
			}
		}
		f.since = time.Now()
		t.counts[flowHello]++
		t.byFirst[f.first] = f
		t.hellos[f] = struct{}{}
	} else if known != f {
		f.cancel()
		f = known
	}
	if f.state > flowDeciding {
		return true // decided meanwhile; the client sends the datagram again
	}
	if len(f.held) >= maxHeldDatagrams {
		return true
	}
	d = bytes.Clone(d)
	f.held = append(f.held, injectedDatagram{addr: addr, data: d, oob: bytes.Clone(oob)})
	if f.state == flowDeciding {
		return true
	}
	name, whole, err := f.hello.add(d)
	switch {
	case whole && (err == nil || errors.Is(err, ErrNoSNI)) && t.counts[flowDeciding] < maxDecidingFlows:
		t.enter(f, flowDeciding)
		c.work.Go(func() { c.decide(f, name) })
	case whole || err != nil:
		t.remove(f)
	}
	return true
}

// forward puts a client's datagram into its flow's tunnel.
func (c *PacketConn) forward(f *flow, d, oob []byte, from netip.AddrPort) {
	t := &c.flows
	t.mu.RLock()
	_, known := f.paths[from]
	t.mu.RUnlock()
	if !known {
		t.mu.Lock()
		known = t.addPath(f, from, oob)
		t.mu.Unlock()
		if !known {
			return
		}
	}
	f.used.Store(time.Now().UnixNano())
	select {
	case f.out <- datagram{addr: from, data: bytes.Clone(d)}:
	default: // lost
	}
}

// decide settles what becomes of a connection, and carries it when it is
// relayed. A connection without a server name is this node's own.
func (c *PacketConn) decide(f *flow, name string) {
	ctx, cancel := context.WithTimeout(f.ctx, decideTimeout)
	defer cancel()
	var tenant string
	var nodes []string
	if name != "" {
		var err error
		if tenant, nodes, err = c.relay.Route(ctx, name); err != nil {
			alert := errAlertInternal
			_ = errors.As(err, &alert)
			c.refuse(f, alert)
			return
		}
	}
	if len(nodes) == 0 {
		c.serveHere(f)
		return
	}
	h := Header{Tenant: tenant, ClientAddr: f.from, Target: c.target}
	for _, node := range nodes {
		dialCtx, done := context.WithTimeout(ctx, dialTimeout)
		conn, err := Dial(dialCtx, node, c.relay.ClusterTLS, h)
		done()
		if err == nil {
			c.carry(f, conn)
			return
		}
	}
	c.refuse(f, errAlertInternal)
}

// serveHere leaves the connection to this node's QUIC transport, from its
// first datagram on.
func (c *PacketConn) serveHere(f *flow) {
	t := &c.flows
	t.mu.Lock()
	defer t.mu.Unlock()
	if f.state != flowDeciding {
		return
	}
	c.local.Add(1)
	for _, d := range f.held {
		c.inject(d)
	}
	if t.counts[flowLocal] >= maxLocalFlows {
		t.remove(f)
		return
	}
	t.enter(f, flowLocal)
	f.held, f.hello = nil, initialAssembler{}
}

// carry passes the connection's datagrams through the tunnel conn until either
// end is done with it. The serving node says nothing when it refuses a tunnel,
// so one that ends without an answer is a node that does not serve.
func (c *PacketConn) carry(f *flow, conn net.Conn) {
	t := &c.flows
	t.mu.Lock()
	started := f.state == flowDeciding && t.counts[flowRelayed] < maxRelayedFlows
	if started {
		f.out = make(chan datagram, tunnelQueue)
		t.enter(f, flowRelayed)
		f.used.Store(time.Now().UnixNano())
		for _, d := range f.held {
			if from := clientAddr(d.addr); t.addPath(f, from, d.oob) {
				f.out <- datagram{addr: from, data: d.data} // room for all held
			}
		}
		f.held, f.hello = nil, initialAssembler{}
	}
	t.mu.Unlock()
	if !started {
		_ = conn.Close()
		c.refuse(f, errAlertInternal)
		return
	}

	exchangeDatagrams(f.ctx, conn, f.out, func(d datagram) { c.answer(f, d) })
	if f.answered.Load() {
		t.mu.Lock()
		t.remove(f)
		t.mu.Unlock()
		return
	}
	c.refuse(f, errAlertInternal)
}

// answer sends a datagram of the serving node to the client, at one of the
// addresses the client itself used.
func (c *PacketConn) answer(f *flow, d datagram) {
	t := &c.flows
	t.mu.RLock()
	oob, known := f.paths[d.addr]
	t.mu.RUnlock()
	if !known {
		return
	}
	f.answered.Store(true)
	if len(d.data) > 0 && d.data[0]&0x80 == 0 && f.replied.Load() {
		// Past the handshake, for which the serving node needed the client's
		// replies.
		f.proven.Store(true)
	}
	f.used.Store(time.Now().UnixNano())
	if _, _, scid, ok := longHeaderIDs(d.data); ok {
		// Before the client can use the id.
		t.issued(f, scid)
	}
	// A failure is a lost datagram. One too long for the path is how the
	// serving node finds the path's size.
	_, _, _ = c.socket.WriteMsgUDPAddrPort(d.data, oob, d.addr)
}

// refuse answers the client's first Initial with alert and forgets the flow,
// so a client that repeats its Initial is answered again. A flow that has left
// the table already is not answered.
func (c *PacketConn) refuse(f *flow, alert tls.AlertError) {
	t := &c.flows
	t.mu.Lock()
	gone := f.state == flowGone
	t.remove(f)
	t.mu.Unlock()
	if gone {
		return
	}
	d, err := refusal(f.version, []byte(f.first), f.source, alert)
	if err != nil {
		return // the client times out
	}
	_, _, _ = c.socket.WriteMsgUDPAddrPort(d, f.replyOOB, f.from)
}

// sweep drops what is over, until Close.
func (c *PacketConn) sweep() {
	tick := time.NewTicker(max(time.Millisecond, min(time.Second, c.relay.IdleTimeout/4)))
	defer tick.Stop()
	for {
		select {
		case <-c.ctx.Done():
			t := &c.flows
			t.mu.Lock()
			t.closed = true // hold starts no goroutine after this
			t.mu.Unlock()
			return
		case now := <-tick.C:
			c.sweepFlows(now)
			c.sweepClients(now)
		}
	}
}

// sweepFlows drops the flows whose time is up. A relayed one whose client has
// not shown it receives the answers may be from a forged address and gets no
// more time than a handshake takes.
func (c *PacketConn) sweepFlows(now time.Time) {
	t := &c.flows
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, f := range t.byFirst {
		over := false
		switch f.state {
		case flowHello:
			over = now.Sub(f.since) > helloTimeout
		case flowLocal:
			over = now.Sub(f.since) > localMemory
		case flowRelayed:
			idle := now.Sub(time.Unix(0, f.used.Load()))
			over = idle > c.relay.IdleTimeout ||
				!f.proven.Load() && now.Sub(f.since) > helloTimeout
		}
		if over {
			t.remove(f)
		}
	}
}

// refusal builds the datagram that closes a connection with a TLS alert before
// its handshake: a server's Initial packet with a CONNECTION_CLOSE frame (RFC
// 9000, sections 10.2.3 and 19.19). dcid and scid are those of the client's
// first Initial.
func refusal(version uint32, dcid, scid []byte, alert tls.AlertError) ([]byte, error) {
	const (
		pnLen  = 1 // the packet number, 0
		tagLen = 16
	)
	v := quicVersions[version]
	key, iv, hp, err := initialKeyBytes(v, dcid, serverInitial)
	if err != nil {
		return nil, err
	}
	frame := []byte{frameConnectionClose}
	frame = binary.BigEndian.AppendUint16(frame, 0x4000|(cryptoErrorBase+uint16(alert)))
	frame = append(frame, frameCrypto, 0) // the frame at fault; no reason phrase

	d := []byte{0xc0 | v.initialType<<4 | (pnLen - 1)}
	d = binary.BigEndian.AppendUint32(d, version)
	d = append(d, byte(len(scid)))
	d = append(d, scid...)
	d = append(d, byte(len(dcid)))
	d = append(d, dcid...)
	d = append(d, 0) // no token
	d = binary.BigEndian.AppendUint16(d, 0x4000|uint16(pnLen+len(frame)+tagLen))
	pnOffset := len(d)
	d = append(d, 0)

	// The keys follow from the connection id in the packet and protect no
	// secret, so this is no use of cryptography FIPS 140-3 speaks of. FIPS mode
	// refuses a nonce the caller chose, which RFC 9001 section 5.3 requires.
	fips140.WithoutEnforcement(func() {
		var block cipher.Block
		var aead cipher.AEAD
		if block, err = aes.NewCipher(key); err != nil {
			return
		}
		if aead, err = cipher.NewGCM(block); err != nil {
			return
		}
		d = aead.Seal(d, iv, frame, d) // packet number 0 leaves the nonce as iv
	})
	if err != nil {
		return nil, fmt.Errorf("l4relay: seal a QUIC refusal: %w", err)
	}
	header, err := aes.NewCipher(hp)
	if err != nil {
		return nil, fmt.Errorf("l4relay: QUIC header protection: %w", err)
	}
	var mask [aes.BlockSize]byte
	header.Encrypt(mask[:], d[pnOffset+maxPacketNumberLen:][:headerSampleLen])
	d[0] ^= mask[0] & 0x0f
	d[pnOffset] ^= mask[1]
	return d, nil
}
