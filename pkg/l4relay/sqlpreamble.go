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
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"
)

// SQL clients ask for TLS inside their protocol, after a preamble in the clear.
// The relaying node goes through the preamble with the client, and the serving
// node goes through it again with its own listener: the listener reads the
// client's bytes from the tunnel's header, and what it answers is dropped,
// because the client has had its answer.

const (
	// A PostgreSQL client opens with a length and a code. These two codes come
	// alone, in a message of pgRequestBytes.
	pgRequestBytes  = 8
	pgSSLRequest    = 80877103
	pgGSSENCRequest = 80877104

	// A MySQL packet is a three byte length, a sequence number and a payload.
	// The client's request for TLS is the first part of its handshake
	// response, its capability flags in front, and nothing after it.
	mysqlHeaderBytes     = 4
	mysqlFlagBytes       = 4
	mysqlSSLRequestBytes = 32
	mysqlClientSSL       = 1 << 11
	mysqlProtocolVersion = 10
)

var (
	errNoPreamble    = &headerError{reason: "the preamble does not ask for TLS"}
	errPreambleReply = errors.New("l4relay: the listener did not agree to TLS")
)

// preamble is what a protocol exchanges in the clear before the client's TLS.
type preamble interface {
	// read takes the client's part from conn, answering where the client waits
	// for an answer. sent is what the listener has to read in its place, and
	// startsTLS whether a ClientHello comes next.
	read(conn net.Conn) (sent []byte, startsTLS bool, err error)
	// startsTLS reports whether sent is the whole of a client's part that
	// ends with a ClientHello coming next.
	startsTLS(sent []byte) bool
	// skipReply returns the filter that drops the listener's part.
	skipReply() replyFilter
	// greets reports whether the listener speaks before the client.
	greets() bool
}

// replyFilter is given what a listener writes, in order. It returns how many
// bytes of p to drop, and whether there is nothing to drop after them.
type replyFilter func(p []byte) (n int, done bool, err error)

// preambles holds the listener targets whose protocol has a preamble.
var preambles = map[string]preamble{
	"pgsql": pgPreamble{},
	"mysql": mysqlPreamble{},
}

// pgPreamble is PostgreSQL's: the client sends an SSLRequest, and the listener
// answers with the single byte S.
type pgPreamble struct{}

func (pgPreamble) greets() bool { return false }

func (p pgPreamble) read(conn net.Conn) ([]byte, bool, error) {
	head := make([]byte, pgRequestBytes)
	for {
		if _, err := io.ReadFull(conn, head); err != nil {
			return nil, false, err
		}
		if binary.BigEndian.Uint32(head) == pgRequestBytes && binary.BigEndian.Uint32(head[4:]) == pgGSSENCRequest {
			// No listener here speaks GSSAPI. Told so, the client goes on as
			// if it had not asked.
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return nil, false, err
			}
			continue
		}
		if !p.startsTLS(head) {
			return head, false, nil
		}
		_, err := conn.Write([]byte{'S'})
		return head, err == nil, err
	}
}

func (pgPreamble) startsTLS(sent []byte) bool {
	return len(sent) == pgRequestBytes &&
		binary.BigEndian.Uint32(sent) == pgRequestBytes &&
		binary.BigEndian.Uint32(sent[4:]) == pgSSLRequest
}

func (pgPreamble) skipReply() replyFilter {
	return func(p []byte) (int, bool, error) {
		if len(p) == 0 {
			return 0, false, nil
		}
		if p[0] != 'S' {
			return 0, false, errPreambleReply
		}
		return 1, true, nil
	}
}

// mysqlPreamble is MySQL's: the listener sends its greeting, and the client
// answers with an SSL request.
type mysqlPreamble struct{}

func (mysqlPreamble) greets() bool { return true }

func (p mysqlPreamble) read(conn net.Conn) ([]byte, bool, error) {
	packet := make([]byte, mysqlHeaderBytes+mysqlSSLRequestBytes)
	const start = mysqlHeaderBytes + mysqlFlagBytes
	if _, err := io.ReadFull(conn, packet[:start]); err != nil {
		return nil, false, err
	}
	if !asksForTLS(packet[:start]) {
		return packet[:start], false, nil
	}
	if _, err := io.ReadFull(conn, packet[start:]); err != nil {
		return nil, false, err
	}
	return packet, true, nil
}

func (mysqlPreamble) startsTLS(sent []byte) bool {
	return len(sent) == mysqlHeaderBytes+mysqlSSLRequestBytes && asksForTLS(sent)
}

// asksForTLS reports whether start, a packet's header and capability flags,
// begins an SSL request.
func asksForTLS(start []byte) bool {
	return packetSize(start) == mysqlSSLRequestBytes &&
		binary.LittleEndian.Uint32(start[mysqlHeaderBytes:])&mysqlClientSSL != 0
}

// packetSize is the payload length in a MySQL packet's header.
func packetSize(header []byte) int {
	return int(header[0]) | int(header[1])<<8 | int(header[2])<<16
}

func (mysqlPreamble) skipReply() replyFilter {
	// The payload's first byte tells a greeting from an error packet. Dropping
	// an error would leave the client waiting for a TLS that never comes.
	start := make([]byte, 0, mysqlHeaderBytes+1)
	left := 0
	return func(p []byte) (int, bool, error) {
		n := 0
		if missing := cap(start) - len(start); missing > 0 {
			n = min(missing, len(p))
			start = append(start, p[:n]...)
			if n < missing {
				return n, false, nil
			}
			if packetSize(start) == 0 || start[mysqlHeaderBytes] != mysqlProtocolVersion {
				return 0, false, errPreambleReply
			}
			left = packetSize(start) - 1
		}
		rest := min(left, len(p)-n)
		left -= rest
		return n + rest, left == 0, nil
	}
}

// readPreamble goes through p's preamble with the client on conn, for a
// bounded time.
func readPreamble(p preamble, conn net.Conn) ([]byte, bool, error) {
	if err := conn.SetDeadline(time.Now().Add(helloTimeout)); err != nil {
		return nil, false, err
	}
	sent, startsTLS, err := p.read(conn)
	if err != nil {
		return nil, false, err
	}
	return sent, startsTLS, conn.SetDeadline(time.Time{})
}

// replay returns conn as a listener has to see it when the client on it is
// past p's preamble, having sent sent. The bytes of sent are never read
// together with conn's, so a listener that buffers what it reads in the clear
// takes nothing of the ClientHello.
func replay(p preamble, conn net.Conn, sent []byte) net.Conn {
	return &replayedConn{Conn: &peekedConn{Conn: conn, head: sent}, skip: p.skipReply()}
}

// replayedConn is a connection whose listener's first words the client already
// has from elsewhere.
type replayedConn struct {
	net.Conn
	skip replyFilter
}

// Write drops the listener's part of the preamble and writes the rest.
func (c *replayedConn) Write(p []byte) (int, error) {
	dropped := 0
	if c.skip != nil {
		n, done, err := c.skip(p)
		if err != nil {
			return 0, err
		}
		if done {
			c.skip = nil
		}
		if n == len(p) {
			return n, nil
		}
		dropped = n
	}
	n, err := c.Conn.Write(p[dropped:])
	return dropped + n, err
}

// greetedConn is a client's connection that the listener greets before the
// client has said anything, so that it is with the listener's server before it
// can be decided on. The first Read decides. A connection that goes elsewhere
// ends for the server there, as if the client had closed it.
type greetedConn struct {
	net.Conn
	relayer *relayer
	// local is the connection to go on with, once it is known to stay.
	local net.Conn
	// gone is set once the connection is no longer the server's to use.
	gone atomic.Bool
}

// Read decides on the connection the first time, then reads from it.
func (c *greetedConn) Read(p []byte) (int, error) {
	if c.gone.Load() {
		return 0, io.EOF
	}
	if c.local == nil {
		local, relay, err := c.relayer.admit(c.Conn)
		if err != nil {
			_ = c.Conn.Close()
			return 0, io.EOF
		}
		if relay != nil {
			c.gone.Store(true)
			go relay()
			return 0, io.EOF
		}
		c.local = local
	}
	return c.local.Read(p)
}

// Write writes to the client until the connection is relayed.
func (c *greetedConn) Write(p []byte) (int, error) {
	if c.gone.Load() {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

// Close closes the connection unless it is relayed: the relay closes it then.
func (c *greetedConn) Close() error {
	if c.gone.Load() {
		return nil
	}
	return c.Conn.Close()
}

// hello reads what a client sends up to the end of its ClientHello. sent is its
// part of the preamble, for a target that has one, and startsTLS is false when
// that part says the client goes on in the clear.
func (r *relayer) hello(conn net.Conn) (name string, sent, hello []byte, startsTLS bool, err error) {
	if p := preambles[r.target]; p != nil {
		sent, startsTLS, err = readPreamble(p, conn)
		if err != nil || !startsTLS {
			return "", sent, nil, false, err
		}
	}
	name, hello, err = ClientHelloSNI(conn)
	return name, sent, hello, true, err
}

// local returns conn as this node's own listener has to see it, after hello
// read sent and hello from it.
func (r *relayer) local(conn net.Conn, sent, hello []byte, startsTLS bool) net.Conn {
	if len(hello) > 0 {
		conn = &peekedConn{Conn: conn, head: hello}
	}
	p := preambles[r.target]
	if p == nil {
		return conn
	}
	if startsTLS && !p.greets() {
		return replay(p, conn, sent)
	}
	// Nothing was said to the client in the listener's place.
	return &peekedConn{Conn: conn, head: sent}
}

// greeted returns conn for the listener to greet and then decide on, or nil
// when the target's listener does not speak first.
func (r *relayer) greeted(conn net.Conn) net.Conn {
	if p := preambles[r.target]; p == nil || !p.greets() {
		return nil
	}
	return &greetedConn{Conn: conn, relayer: r}
}
