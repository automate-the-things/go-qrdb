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

package quic

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

const (
	relayedName = "tenant.example"  // another node serves it
	unknownName = "unknown.example" // no tenant holds it
	downName    = "down.example"    // no serving node answers for it
	ownName     = "localhost"       // the relaying node's own

	relayTestWait = 20 * time.Second
)

// relayCA issues the certificates clients and the listeners show each other.
type relayCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newRelayCA(t *testing.T) *relayCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "relay-test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &relayCA{cert: cert, key: key, pool: pool}
}

func (ca *relayCA) issue(t *testing.T, tmpl *x509.Certificate) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl.SerialNumber, err = rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// relayPeer is a client as a listener's own TLS saw it.
type relayPeer struct {
	leaf []byte
	addr string
}

// relayPair is two native QUIC servers of one cluster. relaying passes the
// connections for relayedName to serving.
type relayPair struct {
	serving, relaying         *Server
	servingLeaf, relayingLeaf []byte
	clientCfg                 *tls.Config    // no server name yet
	served, local             chan relayPeer // the clients of serving, and of relaying's own TLS
	ended                     chan struct{}  // one for each tunnel that ended
	nat                       *relayNAT      // nil without one
}

func startRelayPair(t *testing.T, idle time.Duration) *relayPair {
	t.Helper()
	ca, cluster := newRelayCA(t), replicaforwardtest.NewCA(t)
	p := &relayPair{
		served: make(chan relayPeer, 16), local: make(chan relayPeer, 16), ended: make(chan struct{}, 16),
	}
	// The serving node stops first and the NAT last. A Stop whose client's
	// last packets were lost waits out its grace period.
	t.Cleanup(func() {
		for _, srv := range []*Server{p.serving, p.relaying} {
			if srv != nil {
				srv.Stop()
			}
		}
		if p.nat != nil {
			_, _ = p.nat.front.Close(), p.nat.out.Close()
		}
	})
	start := func(relay l4relay.PacketRelay, peers chan<- relayPeer) (*Server, []byte) {
		// Both nodes hold a certificate for every name, so only the leaf tells
		// which of them the client reached.
		cert := ca.issue(t, &x509.Certificate{
			DNSNames:    []string{relayedName, unknownName, downName, ownName},
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		cfg := &tls.Config{
			Certificates: []tls.Certificate{cert}, ClientCAs: ca.pool,
			ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13,
		}
		observed := cfg.Clone()
		observed.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			c := cfg.Clone()
			c.NextProtos = []string{wire.ProtocolV3}
			addr := hello.Conn.RemoteAddr().String()
			c.VerifyConnection = func(cs tls.ConnectionState) error {
				peers <- relayPeer{leaf: cs.PeerCertificates[0].Raw, addr: addr}
				return nil
			}
			return c, nil
		}
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(observed),
			WithAuthMiddleware(authmw.New(&noopAuthorizer{},
				authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
				authmw.WithAuthenticator(auth.NewMTLSAuthenticator()),
				authmw.WithMTLSBindingPolicy(auth.MTLSBindingEnrolled))),
			func(s *Server) { s.l4Relay = &relay })
		require.NoError(t, srv.Start())
		return srv, cert.Certificate[0]
	}

	p.serving, p.servingLeaf = start(l4relay.PacketRelay{}, p.served)
	conns := p.serving.udpConn.(*l4relay.PacketConn)
	node := startTunnelListener(t, cluster, func(ctx context.Context, h l4relay.Header, conn net.Conn) {
		conns.ServeTunnel(ctx, h, conn)
		p.ended <- struct{}{}
	})
	clusterTLS := cluster.TLS(t, "node-relaying")
	clusterTLS.ServerName = "127.0.0.1"
	p.relaying, p.relayingLeaf = start(l4relay.PacketRelay{
		ClusterTLS:  clusterTLS,
		IdleTimeout: idle,
		Route: func(_ context.Context, name string) (string, []string, error) {
			switch name {
			case relayedName:
				return "acme", []string{node}, nil
			case downName:
				return "acme", []string{replicaforwardtest.ClosedAddr(t)}, nil
			case ownName:
				return "", nil, nil
			}
			return "", nil, fmt.Errorf("no tenant holds %s: %w", name, tls.AlertError(112))
		},
	}, p.local)

	client := &x509.Certificate{
		Subject:     pkix.Name{CommonName: "relay-client"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	authtest.SetClientTenant(t, client, "acme", "relay-client")
	p.clientCfg = &tls.Config{
		Certificates: []tls.Certificate{ca.issue(t, client)}, RootCAs: ca.pool,
		NextProtos: []string{wire.ProtocolV3}, MinVersion: tls.VersionTLS13,
	}
	return p
}

// startTunnelListener accepts relay tunnels as the serving node's REST listener
// does.
func startTunnelListener(t *testing.T, cluster *replicaforwardtest.CA, handle func(context.Context, l4relay.Header, net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	cfg := cluster.TLS(t, "node-serving")
	cfg.NextProtos = l4relay.Protocols
	srv := &l4relay.Server{ClusterCAs: cluster.Pool, TrustDomain: replicaforwardtest.TrustDomain, Handle: handle}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Not t.Context(), which ends before the cleanups: a tunnel lasts
			// until its node stops, so the client's last packets get through.
			go func() { _ = srv.ServeConn(context.Background(), tls.Server(conn, cfg)) }()
		}
	}()
	return ln.Addr().String()
}

// localConns is how many connections the relaying node left to its own TLS.
func (p *relayPair) localConns() uint64 {
	return p.relaying.udpConn.(*l4relay.PacketConn).LocalConns()
}

func (p *relayPair) dial(t *testing.T, addr, name string, protos ...string) (*quicgo.Conn, error) {
	t.Helper()
	cfg := p.clientCfg.Clone()
	cfg.ServerName = name
	cfg.NextProtos = append(protos, cfg.NextProtos...)
	ctx, cancel := context.WithTimeout(t.Context(), relayTestWait)
	defer cancel()
	conn, err := quicgo.DialAddr(ctx, addr, cfg, &quicgo.Config{
		HandshakeIdleTimeout: relayTestWait, MaxIdleTimeout: relayTestWait,
	})
	if err == nil {
		t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	}
	return conn, err
}

// put sends one request, which the server answers only for a client its
// authenticator knows by the certificate.
func (p *relayPair) put(t *testing.T, conn *quicgo.Conn) {
	t.Helper()
	payload, err := proto.Marshal(&pb.PutRequest{Key: "k", Value: []byte("v")})
	require.NoError(t, err)
	_, status, _ := roundTrip(t, conn, "kv.Put", 7, payload)
	require.Equal(t, wire.StatusOK, status)
}

func awaitRelay[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(relayTestWait):
		require.FailNow(t, "waited in vain", what)
		panic("unreachable")
	}
}

// requireRelayed checks that conn, opened through addr, ends at the serving
// node, which sees the client itself, and that the relaying node's TLS saw
// nothing.
func (p *relayPair) requireRelayed(t *testing.T, conn *quicgo.Conn, addr string) {
	t.Helper()
	require.Equal(t, p.servingLeaf, conn.ConnectionState().TLS.PeerCertificates[0].Raw,
		"the client sees the serving node's certificate")
	peer := awaitRelay(t, "the serving node's handshake", p.served)
	require.Equal(t, p.clientCfg.Certificates[0].Certificate[0], peer.leaf,
		"the serving node sees the client's certificate")
	require.Equal(t, addr, peer.addr, "the serving node sees the client's address")
	require.Zero(t, p.localConns())
	require.Empty(t, p.local, "no handshake on the relaying node")
}

// clientAddrOf is the address a relay on loopback sees conn come from.
func clientAddrOf(t *testing.T, conn *quicgo.Conn) string {
	t.Helper()
	_, port, err := net.SplitHostPort(conn.LocalAddr().String())
	require.NoError(t, err)
	return net.JoinHostPort("127.0.0.1", port)
}

func TestL4Relay_QUIC_ServingNodeSeesClientCertificate(t *testing.T) {
	p := startRelayPair(t, 0)
	conn, err := p.dial(t, p.relaying.Addr(), relayedName)
	require.NoError(t, err)
	p.requireRelayed(t, conn, clientAddrOf(t, conn))
	p.put(t, conn)

	// A name of the relaying node's own ends there.
	own, err := p.dial(t, p.relaying.Addr(), ownName)
	require.NoError(t, err)
	require.Equal(t, p.relayingLeaf, own.ConnectionState().TLS.PeerCertificates[0].Raw)
	require.Equal(t, clientAddrOf(t, own), awaitRelay(t, "the relaying node's handshake", p.local).addr)
	p.put(t, own)
	require.EqualValues(t, 1, p.localConns())
	require.Empty(t, p.served)
}

func TestL4Relay_QUIC_HelloAcrossTwoInitials(t *testing.T) {
	p := startRelayPair(t, 0)
	// Protocols of 2000 bytes: more than one Initial's datagram holds.
	var protos []string
	for i := range 10 {
		protos = append(protos, fmt.Sprintf("%d-%s", i, strings.Repeat("x", 200)))
	}
	conn, err := p.dial(t, p.relaying.Addr(), relayedName, protos...)
	require.NoError(t, err)
	p.requireRelayed(t, conn, clientAddrOf(t, conn))
	p.put(t, conn)
}

// relayNAT is a NAT between a client and a relay. It keeps the connection ids
// that crossed it.
type relayNAT struct {
	front *net.UDPConn
	to    *net.UDPAddr

	mu        sync.Mutex
	out       *net.UDPConn
	client    *net.UDPAddr
	shortID   string          // the id of the client's last short header packet
	announced map[string]bool // the source ids of the server's long header packets
}

// startNAT puts a NAT in front of the relaying node.
func (p *relayPair) startNAT(t *testing.T) *relayNAT {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", p.relaying.Addr())
	require.NoError(t, err)
	n := &relayNAT{front: relayUDPSocket(t), to: addr, announced: make(map[string]bool)}
	n.rebind(t)
	p.nat = n
	go func() {
		b := make([]byte, 65535)
		for {
			size, from, err := n.front.ReadFromUDP(b)
			if err != nil {
				return
			}
			n.mu.Lock()
			n.client = from
			if size > l4RelayIDLength && b[0]&0x80 == 0 {
				n.shortID = string(b[1 : 1+l4RelayIDLength])
			}
			_, _ = n.out.WriteToUDP(b[:size], n.to)
			n.mu.Unlock()
		}
	}()
	return n
}

func relayUDPSocket(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	return conn
}

// rebind gives the client a new address in front of the relay and drops the
// old one.
func (n *relayNAT) rebind(t *testing.T) {
	t.Helper()
	out := relayUDPSocket(t)
	n.mu.Lock()
	old := n.out
	n.out = out
	n.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	go func() {
		b := make([]byte, 65535)
		for {
			size, _, err := out.ReadFromUDP(b)
			if err != nil {
				return
			}
			n.mu.Lock()
			if id := longHeaderSource(b[:size]); id != "" {
				n.announced[id] = true
			}
			_, _ = n.front.WriteToUDP(b[:size], n.client)
			n.mu.Unlock()
		}
	}()
}

// longHeaderSource is the source connection id of a long header packet.
func longHeaderSource(b []byte) string {
	if len(b) < 7 || b[0]&0x80 == 0 {
		return ""
	}
	b = b[6+int(b[5]):]
	return string(b[1 : 1+int(b[0])])
}

func (n *relayNAT) addr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.out.LocalAddr().String()
}

// unseenID is the id the client uses when no long header packet carried it, so
// the relay has it from no answer it could read. It is empty until then.
func (n *relayNAT) unseenID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.announced[n.shortID] {
		return ""
	}
	return n.shortID
}

func TestL4Relay_QUIC_NewConnectionIDFromSameAddress(t *testing.T) {
	p := startRelayPair(t, 0)
	nat := p.startNAT(t)
	conn, err := p.dial(t, nat.front.LocalAddr().String(), relayedName)
	require.NoError(t, err)
	p.requireRelayed(t, conn, nat.addr())

	// quic-go's client takes a new id as soon as the handshake is over and it
	// was given one, both under encryption.
	require.Eventually(t, func() bool {
		p.put(t, conn)
		return nat.unseenID() != ""
	}, relayTestWait, 10*time.Millisecond)
	p.put(t, conn)
	require.Zero(t, p.localConns())
}

func TestL4Relay_QUIC_SameConnectionIDFromNewAddress(t *testing.T) {
	p := startRelayPair(t, 0)
	nat := p.startNAT(t)
	conn, err := p.dial(t, nat.front.LocalAddr().String(), relayedName)
	require.NoError(t, err)
	p.requireRelayed(t, conn, nat.addr())
	require.Eventually(t, func() bool {
		p.put(t, conn)
		return nat.unseenID() != ""
	}, relayTestWait, 10*time.Millisecond)

	id, before := nat.unseenID(), nat.addr()
	nat.rebind(t)
	require.NotEqual(t, before, nat.addr())
	p.put(t, conn) // the old address is closed, so the answer came to the new one
	require.Equal(t, id, nat.unseenID(), "the client kept its id")
	require.Zero(t, p.localConns())
	require.Empty(t, p.served, "no second handshake")
}

func TestL4Relay_QUIC_RefusedNameGetsConnectionClose(t *testing.T) {
	p := startRelayPair(t, 0)
	for name, code := range map[string]quicgo.TransportErrorCode{
		unknownName: 0x170, // unrecognized_name
		downName:    0x150, // internal_error
	} {
		t.Run(name, func(t *testing.T) {
			_, err := p.dial(t, p.relaying.Addr(), name)
			var refused *quicgo.TransportError
			require.ErrorAs(t, err, &refused)
			require.True(t, refused.Remote)
			require.Equal(t, code, refused.ErrorCode)
		})
	}
	require.Zero(t, p.localConns())
	require.Empty(t, p.local)
	require.Empty(t, p.served)
}

func TestL4Relay_QUIC_IdleFlowExpires(t *testing.T) {
	p := startRelayPair(t, time.Second)
	conn, err := p.dial(t, p.relaying.Addr(), relayedName)
	require.NoError(t, err)
	p.requireRelayed(t, conn, clientAddrOf(t, conn))
	p.put(t, conn)
	require.Empty(t, p.ended)

	awaitRelay(t, "the idle flow's tunnel to end", p.ended)
	require.NoError(t, conn.Context().Err(), "it ended for idleness, not with the connection")

	next, err := p.dial(t, p.relaying.Addr(), relayedName)
	require.NoError(t, err)
	p.requireRelayed(t, next, clientAddrOf(t, next))
	p.put(t, next)
}

// A socket the relay cannot sit beneath fails Start, which closes it.
func TestL4Relay_QUIC_NoUDPSocketFailsStart(t *testing.T) {
	socket := relayUDPSocket(t)
	t.Cleanup(func() { _ = socket.Close() })
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(generateIntegrationTLS(t).serverCfg), WithPacketConn(struct{ net.PacketConn }{socket}),
		func(s *Server) { s.l4Relay = &l4relay.PacketRelay{} })
	var failed *StartError
	require.ErrorAs(t, srv.Start(), &failed)
	require.ErrorIs(t, socket.Close(), net.ErrClosed)
}
