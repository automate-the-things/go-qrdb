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

// Package l4relay relays a strict tenant's connection, unterminated, from a
// node outside the tenant's serving set to a node inside it (SPEC row
// tenant-l4-passthrough). The tenant is read from the server name the client
// sends in the clear: the server_name extension (RFC 6066, section 3) of its
// TLS ClientHello, on TCP and in the Initial packets of QUIC.
//
// The package holds the two parsers of that name. They only read: neither
// answers the client, and neither changes the bytes it is given.
package l4relay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

const (
	// maxHelloBytes bounds what ClientHelloSNI reads. It is the longest
	// handshake message crypto/tls accepts, so a longer hello would be
	// refused by the serving node too.
	maxHelloBytes = 64 << 10

	// helloTimeout bounds how long ClientHelloSNI waits for a whole hello.
	helloTimeout = 10 * time.Second

	// maxServerNameBytes is the longest DNS name (RFC 1035, section 2.3.4).
	maxServerNameBytes = 255
)

// TLS wire constants (RFC 9846, sections 4 and 5.1; RFC 6066, section 3).
const (
	recordHeaderLen     = 5
	recordTypeHandshake = 22
	maxRecordPayload    = 16 << 10

	handshakeHeaderLen  = 4
	typeClientHello     = 1
	extensionServerName = 0
	nameTypeHostName    = 0
)

// ErrNoSNI reports a whole, well-formed ClientHello that names no server.
var ErrNoSNI = errors.New("l4relay: the ClientHello carries no server name")

// MalformedHelloError reports bytes that hold no ClientHello a server would
// accept: another protocol, a broken or oversized message, or a QUIC packet
// that cannot be opened.
type MalformedHelloError struct {
	// Reason says what is wrong. It never quotes the client's bytes.
	Reason string
}

// Error implements error.
func (e *MalformedHelloError) Error() string {
	return "l4relay: malformed ClientHello: " + e.Reason
}

func malformed(format string, args ...any) error {
	return &MalformedHelloError{Reason: fmt.Sprintf(format, args...)}
}

// readDeadliner is the part of net.Conn that bounds a blocked read.
type readDeadliner interface {
	SetReadDeadline(t time.Time) error
}

// ClientHelloSNI reads the ClientHello that opens a TLS connection from r and
// returns the server name in it, in lower case. It returns ErrNoSNI when the
// hello names none and a *MalformedHelloError when r carries no valid hello.
//
// read holds every byte taken from r, whatever the error, so the caller can
// replay the connection from its first byte. ClientHelloSNI never reads past
// the TLS record in which the hello ends.
//
// It reads a bounded number of bytes; a longer hello is a
// *MalformedHelloError. It also gives up after a fixed time, with an error
// that wraps os.ErrDeadlineExceeded. On an r with a SetReadDeadline method,
// as every net.Conn has, a blocked read is cut off too, and the read deadline
// is cleared before ClientHelloSNI returns; on any other r the time is
// checked between reads only.
//
// An r that ends or fails first gives an error that wraps the read error:
// io.EOF when it held no byte at all, io.ErrUnexpectedEOF when it ended
// inside the hello.
func ClientHelloSNI(r io.Reader) (name string, read []byte, err error) {
	deadline := time.Now().Add(helloTimeout)
	if d, ok := r.(readDeadliner); ok {
		if err := d.SetReadDeadline(deadline); err != nil {
			return "", nil, fmt.Errorf("l4relay: set the read deadline: %w", err)
		}
		defer func() {
			if cerr := d.SetReadDeadline(time.Time{}); cerr != nil && err == nil {
				name, err = "", fmt.Errorf("l4relay: clear the read deadline: %w", cerr)
			}
		}()
	}
	h := helloReader{r: r, deadline: deadline}
	msg, err := h.message()
	if err != nil {
		return "", h.read, err
	}
	name, err = serverName(msg)
	return name, h.read, err
}

// helloReader takes the first handshake message off a TLS record stream and
// keeps every byte it read.
type helloReader struct {
	r        io.Reader
	deadline time.Time
	read     []byte
}

// message returns the body of the ClientHello, joined across records.
func (h *helloReader) message() ([]byte, error) {
	var msg []byte
	for {
		payload, err := h.record()
		if err != nil {
			return nil, err
		}
		msg = append(msg, payload...)
		body, whole, err := helloBody(msg, maxHelloBytes)
		if err != nil || whole {
			return body, err
		}
	}
}

// record reads one TLS record and returns its payload.
func (h *helloReader) record() ([]byte, error) {
	hdr, err := h.next(recordHeaderLen)
	if err != nil {
		return nil, err
	}
	// The record version is 3.x in every version of TLS (RFC 9846, 5.1).
	if hdr[0] != recordTypeHandshake || hdr[1] != 3 {
		return nil, malformed("not a TLS handshake record")
	}
	n := int(binary.BigEndian.Uint16(hdr[3:]))
	if n == 0 || n > maxRecordPayload {
		return nil, malformed("a TLS record of %d bytes", n)
	}
	return h.next(n)
}

// next reads exactly n more bytes, unless that passes the byte bound.
func (h *helloReader) next(n int) ([]byte, error) {
	start := len(h.read)
	if start+n > maxHelloBytes {
		return nil, malformed("longer than %d bytes", maxHelloBytes)
	}
	h.read = append(h.read, make([]byte, n)...)
	for got := start; got < start+n; {
		if !time.Now().Before(h.deadline) {
			h.read = h.read[:got]
			return nil, fmt.Errorf("l4relay: read the ClientHello: %w", os.ErrDeadlineExceeded)
		}
		m, err := h.r.Read(h.read[got : start+n])
		got += m
		if err != nil && got < start+n {
			h.read = h.read[:got]
			if errors.Is(err, io.EOF) && got > 0 {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("l4relay: read the ClientHello: %w", err)
		}
	}
	return h.read[start : start+n], nil
}

// helloBody returns the body of the ClientHello msg starts with. whole is
// false while msg ends before the message does. A message of another type, or
// one longer than limit, is refused from its header alone.
func helloBody(msg []byte, limit int) (body []byte, whole bool, err error) {
	if len(msg) > 0 && msg[0] != typeClientHello {
		return nil, false, malformed("handshake message type %d", msg[0])
	}
	if len(msg) < handshakeHeaderLen {
		return nil, false, nil
	}
	n := int(msg[1])<<16 | int(msg[2])<<8 | int(msg[3])
	if n > limit-handshakeHeaderLen {
		return nil, false, malformed("longer than %d bytes", limit)
	}
	if len(msg) < handshakeHeaderLen+n {
		return nil, false, nil
	}
	return msg[handshakeHeaderLen : handshakeHeaderLen+n], true, nil
}

// serverName returns the host name in a ClientHello body (RFC 9846, 4.2.2).
func serverName(body []byte) (string, error) {
	c := cursor{b: body}
	c.take(2 + 32) // legacy_version, random
	sessionID := c.vector(1)
	suites := c.vector(2)
	compression := c.vector(1)
	if c.failed || len(sessionID) > 32 || len(suites) == 0 || len(suites)%2 != 0 || len(compression) == 0 {
		return "", malformed("a broken field before the extensions")
	}
	if len(c.b) == 0 {
		return "", ErrNoSNI // a TLS 1.2 hello may end here
	}
	exts := cursor{b: c.vector(2)}
	if c.failed || len(c.b) != 0 {
		return "", malformed("a broken extension block")
	}
	var list []byte
	found := false
	for len(exts.b) > 0 {
		typ := exts.uint(2)
		data := exts.vector(2)
		if exts.failed {
			return "", malformed("a broken extension")
		}
		if typ != extensionServerName {
			continue
		}
		if found {
			return "", malformed("two server_name extensions")
		}
		found, list = true, data
	}
	if !found {
		return "", ErrNoSNI
	}
	return hostName(list)
}

// hostName returns the host_name entry of a server_name extension.
func hostName(ext []byte) (string, error) {
	c := cursor{b: ext}
	names := cursor{b: c.vector(2)}
	if c.failed || len(c.b) != 0 || len(names.b) == 0 {
		return "", malformed("a broken server_name extension")
	}
	host := ""
	for len(names.b) > 0 {
		typ := names.uint(1)
		name := names.vector(2)
		if names.failed || len(name) == 0 {
			return "", malformed("a broken server_name entry")
		}
		if typ != nameTypeHostName {
			continue
		}
		if host != "" {
			return "", malformed("two host names")
		}
		if err := checkHostName(name); err != nil {
			return "", err
		}
		host = strings.ToLower(string(name))
	}
	if host == "" {
		return "", ErrNoSNI
	}
	return host, nil
}

// checkHostName refuses what RFC 6066, section 3 keeps out of a host name: a
// trailing dot and anything but printable ASCII. Whether a tenant holds the
// name is not decided here.
func checkHostName(name []byte) error {
	if len(name) > maxServerNameBytes {
		return malformed("a host name of %d bytes", len(name))
	}
	for _, b := range name {
		if b <= ' ' || b > '~' {
			return malformed("a host name with a byte that is not printable ASCII")
		}
	}
	if name[len(name)-1] == '.' {
		return malformed("a host name with a trailing dot")
	}
	return nil
}

// cursor reads big-endian TLS and QUIC fields off the front of b. A read past
// the end sets failed and returns nothing, and so does every read after it.
type cursor struct {
	b      []byte
	failed bool
}

// take returns the next n bytes.
func (c *cursor) take(n int) []byte {
	if c.failed || n > len(c.b) {
		c.failed, c.b = true, nil
		return nil
	}
	out := c.b[:n:n]
	c.b = c.b[n:]
	return out
}

// uint returns the next size bytes as a number.
func (c *cursor) uint(size int) int {
	v := 0
	for _, b := range c.take(size) {
		v = v<<8 | int(b)
	}
	return v
}

// vector returns the next field whose length is in its first size bytes.
func (c *cursor) vector(size int) []byte {
	return c.take(c.uint(size))
}
