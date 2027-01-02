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
// the serving node's, unchanged.
package l4relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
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
)

var (
	errNoTLSConfig = errors.New("l4relay: no TLS configuration to dial with")
	errNotMade     = errors.New("l4relay: this relay was not made by NewServer and refuses every peer")
	errNoListener  = errors.New("l4relay: no listener of this node takes tunnels")
	errNoPeerCert  = errors.New("no certificate")
	errNoClusterCA = errors.New("no cluster CA to verify it against")
	errNoOwnCert   = errors.New("l4relay: this node presented no certificate, so the cluster's trust domain is not known")
)

// missingPartError reports a part NewServer requires and was not given.
type missingPartError struct {
	part string
}

func (e *missingPartError) Error() string { return "l4relay: a relay needs a " + e.part }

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
// Nothing of h is sent before the peer is proven to be a node of this node's
// cluster: its certificate chains to cfg.RootCAs and names a node in the trust
// domain of the certificate this node presented.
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
	// A resumed connection does not report the certificate this node presented.
	dialCfg.ClientSessionCache = nil

	dialer := &tls.Dialer{Config: dialCfg}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("l4relay: dial serving node: %w", err)
	}
	opened := false
	defer func() {
		if !opened {
			_ = conn.Close()
		}
	}()
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		return nil, &peerError{err: errNoPeerCert}
	}
	cs := tlsConn.ConnectionState()
	if err := checkNegotiated(cs); err != nil {
		return nil, err
	}
	if len(cs.LocalCertificate) == 0 {
		return nil, errNoOwnCert
	}
	own, err := x509.ParseCertificate(cs.LocalCertificate[0])
	if err != nil {
		return nil, fmt.Errorf("l4relay: this node's certificate: %w", err)
	}
	self, err := spiffe.NodeFromCert(own, "")
	if err != nil {
		return nil, fmt.Errorf("l4relay: this node's certificate: %w", err)
	}
	if _, err := verifyNode(cs, dialCfg.RootCAs, self.TrustDomain, x509.ExtKeyUsageServerAuth); err != nil {
		return nil, &peerError{err: err}
	}
	if err := sendHeader(ctx, conn, head); err != nil {
		return nil, err
	}
	opened = true
	return conn, nil
}

// sendHeader writes head on a connection Dial opened and gives up when ctx
// ends.
func sendHeader(ctx context.Context, conn net.Conn, head []byte) error {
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

// Server is the serving node's end of the tunnel. Each of the node's listeners
// takes its tunnels with Relayed. NewServer makes it; one that was not made so
// refuses every peer.
type Server struct {
	// clusterCAs verifies the peer's certificate. The listener's own
	// verification is not enough: a listener that also trusts tenants' client
	// CAs completes the handshake of a certificate one of them signed.
	clusterCAs *x509.CertPool
	// trustDomain is the cluster's SPIFFE trust domain, which the peer's node
	// identity must be in.
	trustDomain string
	// revocation is asked about every peer. Nil in a Server that NewServer
	// did not make, and in no other.
	revocation auth.RevocationChecker

	mu      sync.Mutex
	relayed map[string]*relayedListener // by target
}

// NewServer returns the relay of a node whose cluster has the given CA and
// SPIFFE trust domain. revocation is the checker the node's authenticator has.
// Each of the three is required: a nil pool, an empty trust domain and a nil
// checker, or an interface holding a nil pointer, are refused with an error
// that names the missing one.
func NewServer(clusterCAs *x509.CertPool, trustDomain string, revocation auth.RevocationChecker) (*Server, error) {
	switch {
	case clusterCAs == nil:
		return nil, &missingPartError{part: "cluster CA pool"}
	case trustDomain == "":
		return nil, &missingPartError{part: "trust domain"}
	case isNilPointer(revocation):
		return nil, &missingPartError{part: "revocation checker"}
	}
	return &Server{clusterCAs: clusterCAs, trustDomain: trustDomain, revocation: revocation}, nil
}

// isNilPointer reports whether v is nil or holds a nil pointer.
func isNilPointer(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}

// ServeConn serves one connection that negotiated one of Protocols: it proves
// the peer is a node of the cluster, reads the header and hands the connection
// to the listener the header names. It closes conn when that listener's server
// does or ctx ends, and in every case before it returns. The handshake, the
// peer's checks and the header share one bound of headerTimeout, which does not
// apply to the accepted tunnel. The error says why a connection was refused.
func (s *Server) ServeConn(ctx context.Context, conn *tls.Conn) error {
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if s.revocation == nil {
		return errNotMade
	}
	if !s.takesTunnels() {
		return errNoListener
	}
	admission, admitted := context.WithTimeout(ctx, headerTimeout)
	defer admitted()
	deadline, _ := admission.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("l4relay: bound tunnel header: %w", err)
	}
	if err := conn.HandshakeContext(admission); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			// The same bound as the connection's: report it as the same error,
			// whichever of the two is noticed first.
			err = os.ErrDeadlineExceeded
		}
		return fmt.Errorf("l4relay: tunnel handshake: %w", err)
	}
	cs := conn.ConnectionState()
	if err := checkNegotiated(cs); err != nil {
		return err
	}
	if err := s.checkPeer(admission, cs); err != nil {
		return &peerError{err: err}
	}
	h, err := readHeader(conn)
	if err != nil {
		return err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return fmt.Errorf("l4relay: clear tunnel header bound: %w", err)
	}
	admitted()
	return s.deliver(ctx, h, conn)
}

// checkPeer proves the peer is a node of this cluster: a client certificate the
// cluster CA signed, carrying a node identity of the cluster's trust domain,
// and not revoked. A user's certificate from the same CA names no node, and a
// tenant's CA can sign a node identity but not under the cluster CA.
func (s *Server) checkPeer(ctx context.Context, cs tls.ConnectionState) error {
	leaf, err := verifyNode(cs, s.clusterCAs, s.trustDomain, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return err
	}
	return s.checkRevocation(ctx, leaf)
}

// checkRevocation returns nil only for an answer, given before ctx ended, that
// cert is not revoked. It does not apply auth.EnforceRevocation, which admits
// where there is no answer because the barrier is sealed: that keeps the unseal
// calls in an operator's reach, and nobody reaches those through a tunnel.
func (s *Server) checkRevocation(ctx context.Context, cert *x509.Certificate) error {
	revoked, err := s.revocation.IsCertRevoked(ctx, cert)
	if err == nil && ctx.Err() != nil {
		err = context.Cause(ctx)
	}
	switch {
	case err != nil:
		return &auth.RevocationCheckError{Err: err}
	case revoked:
		return auth.ErrCertificateRevoked
	}
	return nil
}

// verifyNode proves the peer of cs is a node of trustDomain: it presented a
// certificate that chains to roots, directly or through the intermediates sent
// with it, is valid for usage and carries a node identity of that domain. It
// returns that certificate. trustDomain must not be empty, which
// spiffe.NodeFromCert would take for any domain.
func verifyNode(cs tls.ConnectionState, roots *x509.CertPool, trustDomain string, usage x509.ExtKeyUsage) (*x509.Certificate, error) {
	if len(cs.PeerCertificates) == 0 {
		return nil, errNoPeerCert
	}
	// Verify would take the system's roots for a nil pool.
	if roots == nil {
		return nil, errNoClusterCA
	}
	leaf := cs.PeerCertificates[0]
	intermediates := x509.NewCertPool()
	for _, cert := range cs.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{usage},
	}); err != nil {
		return nil, err
	}
	if _, err := spiffe.NodeFromCert(leaf, trustDomain); err != nil {
		return nil, err
	}
	return leaf, nil
}
