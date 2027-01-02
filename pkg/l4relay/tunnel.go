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

// Package l4relay carries a client's connection from the node it reached to a
// node that serves the client's tenant, without ending the client's TLS.
//
// The tunnel is one node-to-node mTLS connection for each relayed client
// connection, to the serving node's REST listener, under an ALPN protocol of
// its own. It begins with one Header; every byte after it is the client's or
// the serving node's, unchanged. For a QUIC listener the bytes are the UDP
// datagrams of the connection, each in a frame of its own.
package l4relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

// ProtocolV1 is the ALPN identifier of the tunnel's first wire version.
const ProtocolV1 = "qrdb-l4relay/1"

// Protocols lists the wire versions this build speaks, most preferred first.
// Peers with none in common fail the TLS handshake.
var Protocols = []string{ProtocolV1}

const (
	// maxHeaderBytes bounds the encoded header, its length prefix apart.
	maxHeaderBytes = 16 << 10

	// headerTimeout bounds the time from accepting a tunnel to having read
	// its header.
	headerTimeout = 10 * time.Second

	// datagramBuffer is the size of a tunnel's read and write buffers.
	datagramBuffer = 32 << 10
)

var (
	errNoTLSConfig = errors.New("l4relay: no TLS configuration to dial with")
	errNoHandler   = errors.New("l4relay: no handler for accepted tunnels")
	errNoPeerCert  = errors.New("no client certificate")
	errNoClusterCA = errors.New("no cluster CA to verify it against")

	errDatagramSize    = errors.New("l4relay: a datagram too long for its frame")
	errDatagramAddress = errors.New("l4relay: a tunnelled datagram without a client address")
)

// headerError reports a header that cannot be sent or was not accepted.
type headerError struct {
	reason string
}

func (e *headerError) Error() string { return "l4relay: tunnel header: " + e.reason }

// wireVersionError reports a connection that negotiated no version of the
// tunnel this build speaks.
type wireVersionError struct {
	negotiated string
}

func (e *wireVersionError) Error() string {
	return fmt.Sprintf("l4relay: peer negotiated %q, not a tunnel protocol of this node", e.negotiated)
}

// peerError reports a peer that is not proven to be a node of the cluster.
type peerError struct {
	err error
}

func (e *peerError) Error() string { return "l4relay: peer is not a cluster node: " + e.err.Error() }
func (e *peerError) Unwrap() error { return e.err }

// Header is what the relaying node tells the serving node about the client
// connection it hands on.
type Header struct {
	// Tenant is the tenant the client's server name belongs to.
	Tenant string
	// ClientAddr is the address the client connected from.
	ClientAddr netip.AddrPort
	// Target names the listener of the serving node the connection is for.
	Target string
	// Preamble holds the bytes the relaying node exchanged with the client
	// before the client's TLS began. Empty for a protocol that starts with TLS.
	Preamble []byte
}

// encode returns the header as sent: a big-endian uint32 length, then tenant,
// client address, target and preamble, each a big-endian uint16 length and its
// bytes.
func (h Header) encode() ([]byte, error) {
	switch {
	case h.Tenant == "":
		return nil, &headerError{reason: "no tenant"}
	case h.Target == "":
		return nil, &headerError{reason: "no target"}
	case !h.ClientAddr.IsValid():
		return nil, &headerError{reason: "no client address"}
	}
	fields := [][]byte{[]byte(h.Tenant), []byte(h.ClientAddr.String()), []byte(h.Target), h.Preamble}
	size := 0
	for _, f := range fields {
		size += 2 + len(f)
	}
	// The bound also keeps every field's length within its uint16.
	if size > maxHeaderBytes {
		return nil, oversize(uint64(size))
	}
	out := binary.BigEndian.AppendUint32(make([]byte, 0, 4+size), uint32(size))
	for _, f := range fields {
		out = binary.BigEndian.AppendUint16(out, uint16(len(f)))
		out = append(out, f...)
	}
	return out, nil
}

func oversize(size uint64) error {
	return &headerError{reason: fmt.Sprintf("%d bytes, over the limit of %d", size, maxHeaderBytes)}
}

// readHeader reads one header from r and not a byte more. A length over the
// bound is refused before anything is allocated or read for it.
func readHeader(r io.Reader) (Header, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return Header{}, fmt.Errorf("l4relay: read tunnel header length: %w", err)
	}
	size := binary.BigEndian.Uint32(prefix[:])
	if size > maxHeaderBytes {
		return Header{}, oversize(uint64(size))
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(r, body); err != nil {
		return Header{}, fmt.Errorf("l4relay: read tunnel header: %w", err)
	}
	return decodeHeader(body)
}

// decodeHeader parses the bytes that follow the length prefix.
func decodeHeader(body []byte) (Header, error) {
	var fields [4][]byte
	for i := range fields {
		if len(body) < 2 {
			return Header{}, &headerError{reason: "truncated"}
		}
		n := int(binary.BigEndian.Uint16(body))
		body = body[2:]
		if len(body) < n {
			return Header{}, &headerError{reason: "truncated"}
		}
		fields[i], body = body[:n], body[n:]
	}
	if len(body) != 0 {
		return Header{}, &headerError{reason: "trailing bytes"}
	}
	h := Header{Tenant: string(fields[0]), Target: string(fields[2])}
	if h.Tenant == "" {
		return Header{}, &headerError{reason: "no tenant"}
	}
	if h.Target == "" {
		return Header{}, &headerError{reason: "no target"}
	}
	addr, err := netip.ParseAddrPort(string(fields[1]))
	if err != nil {
		return Header{}, &headerError{reason: "malformed client address"}
	}
	h.ClientAddr = addr
	if len(fields[3]) > 0 {
		h.Preamble = bytes.Clone(fields[3])
	}
	return h, nil
}

// Dial opens a tunnel to the REST listener at addr and sends h. cfg is this
// node's node-to-node TLS configuration: its certificate, which must name a
// cluster node, and the cluster CA; Dial offers the tunnel's protocols in place
// of cfg's own. ctx bounds the dial and the header, not the connection
// returned, which carries the client's bytes from its first one on and can be
// half-closed with CloseWrite.
//
// The serving node sends no acknowledgement: one that refuses the peer or the
// header closes the connection, which the caller sees at its first read.
func Dial(ctx context.Context, addr string, cfg *tls.Config, h Header) (net.Conn, error) {
	head, err := h.encode()
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		return nil, errNoTLSConfig
	}
	dialCfg := cfg.Clone()
	dialCfg.NextProtos = slices.Clone(Protocols)
	dialCfg.MinVersion = tls.VersionTLS13

	dialer := &tls.Dialer{Config: dialCfg}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("l4relay: dial serving node: %w", err)
	}
	if err := sendHeader(ctx, conn, head); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

// sendHeader writes head on a connection Dial opened, once it is known to
// speak the tunnel's protocol, and gives up when ctx ends.
func sendHeader(ctx context.Context, conn net.Conn, head []byte) error {
	if tc, ok := conn.(*tls.Conn); ok {
		if err := checkNegotiated(tc.ConnectionState()); err != nil {
			return err
		}
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.SetWriteDeadline(time.Now()) })
	_, err := conn.Write(head)
	if !stop() {
		// The deadline is set or about to be: the connection is of no use.
		return fmt.Errorf("l4relay: send tunnel header: %w", context.Cause(ctx))
	}
	if err != nil {
		return fmt.Errorf("l4relay: send tunnel header: %w", err)
	}
	return nil
}

func checkNegotiated(cs tls.ConnectionState) error {
	if !slices.Contains(Protocols, cs.NegotiatedProtocol) {
		return &wireVersionError{negotiated: cs.NegotiatedProtocol}
	}
	return nil
}

// Server is the serving node's end of the tunnel. Its fields are set before
// the first ServeConn and not changed after.
type Server struct {
	// ClusterCAs verifies the peer's certificate. The listener's own
	// verification is not enough: a listener that also trusts tenants' client
	// CAs completes the handshake of a certificate one of them signed. Nil
	// refuses every peer.
	ClusterCAs *x509.CertPool
	// TrustDomain is the cluster's SPIFFE trust domain, which the peer's node
	// identity must be in. Empty accepts any trust domain ClusterCAs signed.
	TrustDomain string
	// CheckRevocation refuses a revoked peer certificate by returning an
	// error. Nil means revocation is not enforced.
	CheckRevocation func(ctx context.Context, cert *x509.Certificate) error
	// Handle takes an accepted tunnel, positioned after its header, and
	// returns when it is done with it. ctx ends with the tunnel's server.
	// Required.
	Handle func(ctx context.Context, h Header, conn net.Conn)
}

// ServeConn serves one connection that negotiated one of Protocols: it proves
// the peer is a node of the cluster, reads the header and hands the connection
// to Handle. It closes conn when Handle returns or ctx ends, and in every case
// before it returns. The error says why a connection was refused.
func (s *Server) ServeConn(ctx context.Context, conn *tls.Conn) error {
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if s.Handle == nil {
		return errNoHandler
	}
	if err := conn.SetDeadline(time.Now().Add(headerTimeout)); err != nil {
		return fmt.Errorf("l4relay: bound tunnel header: %w", err)
	}
	if err := conn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("l4relay: tunnel handshake: %w", err)
	}
	cs := conn.ConnectionState()
	if err := checkNegotiated(cs); err != nil {
		return err
	}
	if err := s.checkPeer(ctx, cs); err != nil {
		return &peerError{err: err}
	}
	h, err := readHeader(conn)
	if err != nil {
		return err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("l4relay: clear tunnel header bound: %w", err)
	}
	s.Handle(ctx, h, conn)
	return nil
}

// checkPeer proves the peer is a node of this cluster: a client certificate the
// cluster CA signed, carrying a node identity of the cluster's trust domain,
// and not revoked. A user's certificate from the same CA names no node, and a
// tenant's CA can sign a node identity but not under the cluster CA.
func (s *Server) checkPeer(ctx context.Context, cs tls.ConnectionState) error {
	if len(cs.PeerCertificates) == 0 {
		return errNoPeerCert
	}
	if s.ClusterCAs == nil {
		return errNoClusterCA
	}
	leaf := cs.PeerCertificates[0]
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:     s.ClusterCAs,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return err
	}
	if _, err := spiffe.NodeFromCert(leaf, s.TrustDomain); err != nil {
		return err
	}
	if s.CheckRevocation != nil {
		return s.CheckRevocation(ctx, leaf)
	}
	return nil
}

// datagram is one UDP datagram of a client connection. addr is the client's
// address: where a datagram to the serving node came from, and where one from
// it goes. It is with each datagram because a QUIC connection may change it.
type datagram struct {
	addr netip.AddrPort
	data []byte
}

// append encodes d after b: a big-endian uint16 length of the data, a uint8
// length of the address, the address in netip's binary form, and the data.
func (d datagram) append(b []byte) ([]byte, error) {
	addr, err := d.addr.MarshalBinary()
	if err != nil {
		return b, fmt.Errorf("l4relay: encode a client address: %w", err)
	}
	if len(d.data) > math.MaxUint16 || len(addr) > math.MaxUint8 {
		return b, errDatagramSize
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(d.data)))
	b = append(b, byte(len(addr)))
	b = append(b, addr...)
	return append(b, d.data...), nil
}

// readDatagram reads one frame append wrote.
func readDatagram(r io.Reader) (datagram, error) {
	var lengths [3]byte
	if _, err := io.ReadFull(r, lengths[:]); err != nil {
		return datagram{}, fmt.Errorf("l4relay: read a tunnelled datagram: %w", err)
	}
	n := int(lengths[2])
	body := make([]byte, n+int(binary.BigEndian.Uint16(lengths[:])))
	if _, err := io.ReadFull(r, body); err != nil {
		return datagram{}, fmt.Errorf("l4relay: read a tunnelled datagram: %w", err)
	}
	d := datagram{data: body[n:]}
	if err := d.addr.UnmarshalBinary(body[:n]); err != nil || !d.addr.IsValid() {
		return datagram{}, errDatagramAddress
	}
	return d, nil
}

// exchangeDatagrams writes what arrives on out to the tunnel conn and hands
// each datagram read from it to receive, until either direction fails or ctx
// ends. It closes conn.
func exchangeDatagrams(ctx context.Context, conn net.Conn, out <-chan datagram, receive func(datagram)) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Closing conn is what ends a read or a write in progress.
	context.AfterFunc(ctx, func() { _ = conn.Close() })

	var wg sync.WaitGroup
	wg.Go(func() {
		defer cancel()
		writeDatagrams(ctx, conn, out)
	})
	r := bufio.NewReaderSize(conn, datagramBuffer)
	for {
		d, err := readDatagram(r)
		if err != nil {
			break
		}
		receive(d)
	}
	cancel()
	wg.Wait()
}

// writeDatagrams writes what arrives on out until a write fails or ctx ends.
// It gathers what is waiting into one write.
func writeDatagrams(ctx context.Context, conn net.Conn, out <-chan datagram) {
	var buf []byte
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-out:
			// One that has no frame is lost, as any datagram may be.
			if framed, err := d.append(buf); err == nil {
				buf = framed
			}
		}
		if len(out) > 0 && len(buf) < datagramBuffer {
			continue
		}
		if _, err := conn.Write(buf); err != nil {
			return
		}
		buf = buf[:0]
	}
}

// splice copies each connection into the other until both directions have
// ended, then closes both. The end of one direction is passed on as a
// half-close, so an answer still being sent arrives whole; a direction that
// fails ends both.
func splice(a, b net.Conn) {
	var wg sync.WaitGroup
	wg.Go(func() { forward(a, b) })
	wg.Go(func() { forward(b, a) })
	wg.Wait()
	_ = a.Close()
	_ = b.Close()
}

// forward copies src to dst and half-closes dst at src's end. Where the copy
// fails or dst cannot be half-closed it closes both, which ends the other
// direction too.
func forward(dst, src net.Conn) {
	if _, err := io.Copy(dst, src); err == nil {
		if half, ok := dst.(interface{ CloseWrite() error }); ok && half.CloseWrite() == nil {
			return
		}
	}
	_ = dst.Close()
	_ = src.Close()
}
