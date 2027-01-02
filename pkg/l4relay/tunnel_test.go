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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

const (
	testTrustDomain = "cluster.test"
	testNodeURI     = "spiffe://" + testTrustDomain + "/node/node-1"
	testWait        = 20 * time.Second
)

// testCA signs the certificates of these tests.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key}
}

// intermediate returns a CA whose certificate ca signed.
func (ca *testCA) intermediate(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: "test-intermediate"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{cert: cert, key: key}
}

// nodeWithChain returns a node's certificate followed by the certificates of
// the given CAs.
func (ca *testCA) nodeWithChain(t *testing.T, chain ...*testCA) tls.Certificate {
	t.Helper()
	node := ca.node(t)
	for _, c := range chain {
		node.Certificate = append(node.Certificate, c.cert.Raw)
	}
	return node
}

func (ca *testCA) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool
}

// issue returns a leaf for localhost carrying uri, when it is not empty, and
// the given extended key usages.
func (ca *testCA) issue(t *testing.T, uri string, usages ...x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test-leaf"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	if uri != "" {
		u, err := url.Parse(uri)
		require.NoError(t, err)
		tmpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func (ca *testCA) node(t *testing.T) tls.Certificate {
	t.Helper()
	return ca.issue(t, testNodeURI, x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth)
}

func (ca *testCA) dialConfig(certs ...tls.Certificate) *tls.Config {
	return &tls.Config{RootCAs: ca.pool(), Certificates: certs, MinVersion: tls.VersionTLS13}
}

// serverConfig accepts any client certificate, as a listener that also trusts
// tenants' client CAs does: refusing the peer is ServeConn's work.
func (ca *testCA) serverConfig(t *testing.T, protos ...string) *tls.Config {
	t.Helper()
	return &tls.Config{
		Certificates: []tls.Certificate{ca.node(t)},
		ClientAuth:   tls.RequestClientCert,
		NextProtos:   protos,
		MinVersion:   tls.VersionTLS13,
	}
}

func testHeader() Header {
	return Header{
		Tenant:     "acme",
		ClientAddr: netip.MustParseAddrPort("192.0.2.7:40123"),
		Target:     "grpc",
		Preamble:   []byte{0, 0, 0, 8, 4, 210, 22, 47},
	}
}

// serveOne accepts one connection under cfg, serves it with srv and delivers
// what ServeConn returned.
func serveOne(t *testing.T, ctx context.Context, cfg *tls.Config, srv *Server) (addr string, served <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		done <- srv.ServeConn(ctx, tls.Server(conn, cfg))
	}()
	return ln.Addr().String(), done
}

// checkerFunc answers revocation questions by a function.
type checkerFunc func(ctx context.Context, cert *x509.Certificate) (bool, error)

func (f checkerFunc) IsCertRevoked(ctx context.Context, cert *x509.Certificate) (bool, error) {
	return f(ctx, cert)
}

// server returns a server of ca's cluster, in which no certificate is revoked.
// No listener takes tunnels from it.
func (ca *testCA) server(t *testing.T) *Server {
	t.Helper()
	return ca.serverAsking(t, func(context.Context, *x509.Certificate) (bool, error) { return false, nil })
}

// serverAsking is server with checker for its revocation answers.
func (ca *testCA) serverAsking(t *testing.T, checker checkerFunc) *Server {
	t.Helper()
	srv, err := NewServer(ca.pool(), testTrustDomain, checker)
	require.NoError(t, err)
	return srv
}

// takeTunnels runs handle on each connection relayed to the target of
// testHeader, one after the other, and closes it when handle returns. It
// returns srv.
func takeTunnels(t *testing.T, srv *Server, handle func(conn *relayedConn)) *Server {
	t.Helper()
	ln := srv.Relayed(testHeader().Target)
	var serving sync.WaitGroup
	serving.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			handle(conn.(*relayedConn))
			_ = conn.Close()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		serving.Wait()
	})
	return srv
}

// takeNoTunnel fails the test when a connection is relayed to the target of
// testHeader. It returns srv.
func takeNoTunnel(t *testing.T, srv *Server) *Server {
	t.Helper()
	return takeTunnels(t, srv, func(*relayedConn) { t.Error("a refused tunnel reached the listener") })
}

func waitServed(t *testing.T, served <-chan error) error {
	t.Helper()
	select {
	case err := <-served:
		return err
	case <-time.After(testWait):
		t.Fatal("ServeConn did not return")
		return nil
	}
}

// TestTunnel_HeaderRoundTrip pins that the serving node is handed the header
// the relaying node sent, and the connection from the first byte after it.
func TestTunnel_HeaderRoundTrip(t *testing.T) {
	ca := newTestCA(t)
	noPreamble := testHeader()
	noPreamble.Preamble = nil
	noPreamble.ClientAddr = netip.MustParseAddrPort("[2001:db8::1]:443")
	notUTF8 := testHeader()
	notUTF8.Tenant = "a\xffb"

	for name, want := range map[string]Header{
		"with preamble": testHeader(), "no preamble, IPv6": noPreamble, "tenant kept byte for byte": notUTF8,
	} {
		t.Run(name, func(t *testing.T) {
			var got Header
			var payload []byte
			srv := takeTunnels(t, ca.server(t), func(conn *relayedConn) {
				got = conn.header
				payload, _ = io.ReadAll(conn)
			})
			addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)

			cfg := ca.dialConfig(ca.node(t))
			cfg.NextProtos = []string{"h2"}
			conn, err := srv.Dial(t.Context(), addr, cfg, want)
			require.NoError(t, err)
			_, err = conn.Write([]byte("client hello"))
			require.NoError(t, err)
			require.NoError(t, conn.Close())

			require.NoError(t, waitServed(t, served))
			assert.Equal(t, want, got)
			assert.Equal(t, "client hello", string(payload))
			assert.Equal(t, []string{"h2"}, cfg.NextProtos, "the caller's configuration is not changed")
		})
	}
}

// TestTunnel_RefusesPeerThatIsNotANode pins that only a certificate the cluster
// CA signed for a node of the cluster opens a tunnel, although the listener's
// handshake accepts them all.
func TestTunnel_RefusesPeerThatIsNotANode(t *testing.T) {
	ca, tenantCA := newTestCA(t), newTestCA(t)
	both := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}

	tests := map[string]struct {
		certs []tls.Certificate
		check func(*testing.T, error)
	}{
		"no certificate": {
			check: func(t *testing.T, err error) { assert.ErrorIs(t, err, errNoPeerCert) },
		},
		"node identity signed by a tenant's CA": {
			certs: []tls.Certificate{tenantCA.issue(t, testNodeURI, both...)},
			check: func(t *testing.T, err error) {
				var unknown x509.UnknownAuthorityError
				assert.ErrorAs(t, err, &unknown)
			},
		},
		"user certificate of the cluster CA": {
			certs: []tls.Certificate{ca.issue(t, "spiffe://acme/user/alice", x509.ExtKeyUsageClientAuth)},
			check: func(t *testing.T, err error) { assert.ErrorIs(t, err, spiffe.ErrNoNodeSPIFFEID) },
		},
		"no identity": {
			certs: []tls.Certificate{ca.issue(t, "", both...)},
			check: func(t *testing.T, err error) { assert.ErrorIs(t, err, spiffe.ErrNoNodeSPIFFEID) },
		},
		"node of another trust domain": {
			certs: []tls.Certificate{ca.issue(t, "spiffe://other.test/node/node-1", both...)},
			check: func(t *testing.T, err error) { assert.ErrorIs(t, err, spiffe.ErrTrustDomainMismatch) },
		},
		"certificate not for client authentication": {
			certs: []tls.Certificate{ca.issue(t, testNodeURI, x509.ExtKeyUsageServerAuth)},
			check: func(t *testing.T, err error) {
				var invalid x509.CertificateInvalidError
				require.ErrorAs(t, err, &invalid)
				assert.Equal(t, x509.IncompatibleUsage, invalid.Reason)
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			srv := takeNoTunnel(t, ca.server(t))
			addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)

			// A peer that does not check itself as Dial does. It learns of the
			// refusal from the closed connection: at the header's write or,
			// that being buffered, at its first read.
			cfg := ca.dialConfig(tc.certs...)
			cfg.NextProtos = Protocols
			conn, err := tls.Dial("tcp", addr, cfg)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(testWait)))
			head, err := testHeader().encode()
			require.NoError(t, err)
			if _, err = conn.Write(head); err == nil {
				_, err = conn.Read(make([]byte, 1))
			}
			require.Error(t, err)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded)

			err = waitServed(t, served)
			var refused *peerError
			require.ErrorAs(t, err, &refused)
			assert.Contains(t, err.Error(), "peer is not a cluster node")
			tc.check(t, err)
		})
	}
}

// readOne accepts one connection under cfg and delivers every byte its peer
// sent after the handshake.
func readOne(t *testing.T, cfg *tls.Config) (addr string, received <-chan []byte) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	all := make(chan []byte, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			all <- []byte("accept: " + err.Error())
			return
		}
		defer func() { _ = conn.Close() }()
		got, _ := io.ReadAll(tls.Server(conn, cfg))
		all <- got
	}()
	return ln.Addr().String(), all
}

// TestTunnel_DialSendsNothingToAPeerThatIsNotANode pins that a destination the
// TLS handshake accepts is sent not a byte of the header unless it is a node of
// the dialing node's own cluster.
func TestTunnel_DialSendsNothingToAPeerThatIsNotANode(t *testing.T) {
	ca, otherCA := newTestCA(t), newTestCA(t)
	both := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	node := ca.node(t)
	refusedPeer := func(t *testing.T, err error) {
		var refused *peerError
		require.ErrorAs(t, err, &refused)
	}

	tests := map[string]struct {
		serving tls.Certificate
		cfg     *tls.Config
		check   func(*testing.T, error)
	}{
		"certificate for the host name only": {
			serving: ca.issue(t, "", both...),
			cfg:     ca.dialConfig(node),
			check: func(t *testing.T, err error) {
				refusedPeer(t, err)
				assert.ErrorIs(t, err, spiffe.ErrNoNodeSPIFFEID)
			},
		},
		"node of another trust domain": {
			serving: ca.issue(t, "spiffe://other.test/node/node-1", both...),
			cfg:     ca.dialConfig(node),
			check: func(t *testing.T, err error) {
				refusedPeer(t, err)
				assert.ErrorIs(t, err, spiffe.ErrTrustDomainMismatch)
			},
		},
		"node of another trust domain, which the own certificate names too": {
			serving: ca.issue(t, "spiffe://other.test/node/node-1", both...),
			cfg:     ca.dialConfig(ca.issue(t, "spiffe://other.test/node/node-2", both...)),
			check: func(t *testing.T, err error) {
				refusedPeer(t, err)
				assert.ErrorIs(t, err, spiffe.ErrTrustDomainMismatch)
			},
		},
		"node identity of another CA the handshake did not check": {
			serving: otherCA.node(t),
			cfg: &tls.Config{
				RootCAs: ca.pool(), Certificates: []tls.Certificate{node}, MinVersion: tls.VersionTLS13,
				InsecureSkipVerify: true,
			},
			check: func(t *testing.T, err error) {
				refusedPeer(t, err)
				var unknown x509.UnknownAuthorityError
				assert.ErrorAs(t, err, &unknown)
			},
		},
		"node of another CA, which the configuration trusts": {
			serving: otherCA.node(t),
			cfg:     otherCA.dialConfig(node),
			check: func(t *testing.T, err error) {
				var unknown x509.UnknownAuthorityError
				assert.ErrorAs(t, err, &unknown)
			},
		},
		"certificate not for server authentication, which the handshake did not check": {
			serving: ca.issue(t, testNodeURI, x509.ExtKeyUsageClientAuth),
			cfg: &tls.Config{
				Certificates: []tls.Certificate{node}, MinVersion: tls.VersionTLS13,
				InsecureSkipVerify: true,
			},
			check: func(t *testing.T, err error) {
				refusedPeer(t, err)
				var invalid x509.CertificateInvalidError
				require.ErrorAs(t, err, &invalid)
				assert.Equal(t, x509.IncompatibleUsage, invalid.Reason)
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			serverCfg := ca.serverConfig(t, Protocols...)
			serverCfg.Certificates = []tls.Certificate{tc.serving}
			addr, received := readOne(t, serverCfg)
			conn, err := ca.server(t).Dial(t.Context(), addr, tc.cfg, testHeader())
			if err == nil {
				_ = conn.Close()
			}
			require.Error(t, err)
			tc.check(t, err)
			select {
			case got := <-received:
				assert.Empty(t, got, "the refused peer was sent nothing")
			case <-time.After(testWait):
				t.Fatal("the refused connection was not closed")
			}
		})
	}
}

// TestTunnel_DialWithCallbackCertificateAndSessionCache pins that a
// configuration that gives its certificate by callback, keeps TLS sessions and
// names no roots, the cluster CA being the server's to know, opens every
// tunnel, the later ones too.
func TestTunnel_DialWithCallbackCertificateAndSessionCache(t *testing.T) {
	ca := newTestCA(t)
	node := ca.node(t)
	serverCfg := ca.serverConfig(t, Protocols...)
	cfg := &tls.Config{
		MinVersion:           tls.VersionTLS13,
		ClientSessionCache:   tls.NewLRUClientSessionCache(1),
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &node, nil },
	}
	srv := takeTunnels(t, ca.server(t), func(conn *relayedConn) { _, _ = conn.Write([]byte("x")) })
	for range 2 {
		addr, served := serveOne(t, t.Context(), serverCfg, srv)
		conn, err := srv.Dial(t.Context(), addr, cfg, testHeader())
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(testWait)))
		// Reading the answer also takes in the session ticket sent before it.
		_, err = io.ReadFull(conn, make([]byte, 1))
		require.NoError(t, err)
		require.NoError(t, conn.Close())
		require.NoError(t, waitServed(t, served))
	}
}

// TestTunnel_NodeCertificateFromAnIntermediate pins that both ends accept a
// node whose certificate an intermediate of the cluster CA issued, and that
// what a peer sends with its certificate is no trust anchor.
func TestTunnel_NodeCertificateFromAnIntermediate(t *testing.T) {
	root, foreign := newTestCA(t), newTestCA(t)
	issuing, foreignIssuing := root.intermediate(t), foreign.intermediate(t)

	t.Run("accepted by both ends", func(t *testing.T) {
		serverCfg := root.serverConfig(t, Protocols...)
		serverCfg.Certificates = []tls.Certificate{issuing.nodeWithChain(t, issuing)}
		srv := takeTunnels(t, root.server(t), func(conn *relayedConn) { _, _ = conn.Write([]byte("x")) })
		addr, served := serveOne(t, t.Context(), serverCfg, srv)
		conn, err := root.server(t).Dial(t.Context(), addr, root.dialConfig(issuing.nodeWithChain(t, issuing)), testHeader())
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(testWait)))
		_, err = io.ReadFull(conn, make([]byte, 1))
		require.NoError(t, err)
		require.NoError(t, waitServed(t, served))
	})

	t.Run("foreign chain refused", func(t *testing.T) {
		addr, served := serveOne(t, t.Context(), root.serverConfig(t, Protocols...), takeNoTunnel(t, root.server(t)))
		conn, err := root.server(t).Dial(t.Context(), addr,
			root.dialConfig(foreignIssuing.nodeWithChain(t, foreignIssuing, foreign)), testHeader())
		if err == nil {
			defer func() { _ = conn.Close() }()
		}
		var refused *peerError
		err = waitServed(t, served)
		require.ErrorAs(t, err, &refused)
		var unknown x509.UnknownAuthorityError
		assert.ErrorAs(t, err, &unknown)
	})
}

// TestNewServer_EachMissingPartRefused pins that a relay is not made without
// each of the three things it checks a peer against, and that the error names
// the missing one.
func TestNewServer_EachMissingPartRefused(t *testing.T) {
	pool := newTestCA(t).pool()
	checker := checkerFunc(func(context.Context, *x509.Certificate) (bool, error) { return false, nil })
	for name, tc := range map[string]struct {
		pool        *x509.CertPool
		trustDomain string
		revocation  auth.RevocationChecker
		missing     string
	}{
		"no pool":                       {nil, testTrustDomain, checker, "cluster CA pool"},
		"no trust domain":               {pool, "", checker, "trust domain"},
		"no checker":                    {pool, testTrustDomain, nil, "revocation checker"},
		"a nil pointer for the checker": {pool, testTrustDomain, (*checkerFunc)(nil), "revocation checker"},
	} {
		t.Run(name, func(t *testing.T) {
			srv, err := NewServer(tc.pool, tc.trustDomain, tc.revocation)
			require.ErrorContains(t, err, tc.missing)
			assert.Nil(t, srv)
		})
	}
	srv, err := NewServer(pool, testTrustDomain, checker)
	require.NoError(t, err)
	assert.NotNil(t, srv)
}

// TestServer_NotMadeByNewServerRefusesEveryPeer pins that a Server with no
// parts opens no tunnel with a node of the cluster at either end: it reads
// nothing, and does not so much as connect.
func TestServer_NotMadeByNewServerRefusesEveryPeer(t *testing.T) {
	ca := newTestCA(t)
	_, err := (&Server{}).Dial(t.Context(), "127.0.0.1:1", ca.dialConfig(ca.node(t)), testHeader())
	require.ErrorIs(t, err, errNotMade)

	relaying, serving, sent := relayOverPipe(t, ca)
	require.ErrorIs(t, takeNoTunnel(t, &Server{}).ServeConn(t.Context(), serving), errNotMade)
	require.Error(t, waitServed(t, sent), "the peer's bytes were read")
	assert.False(t, relaying.ConnectionState().HandshakeComplete)
}

// refusedServing opens a tunnel to a serving node that asks checker. It fails
// the test unless that node refuses the peer and reads nothing of the header,
// and returns the refusal.
func refusedServing(t *testing.T, checker checkerFunc) error {
	t.Helper()
	ca := newTestCA(t)
	_, serving, sent := relayOverPipe(t, ca)
	err := takeNoTunnel(t, ca.serverAsking(t, checker)).ServeConn(t.Context(), serving)
	var refused *peerError
	require.ErrorAs(t, err, &refused)
	require.Error(t, waitServed(t, sent), "the serving node read the header")
	return err
}

// refusedOpening opens a tunnel to a node of the cluster from one that asks
// checker, over an in-memory connection. It fails the test unless the serving
// node is refused and sent nothing, and returns the refusal.
func refusedOpening(t *testing.T, checker checkerFunc) error {
	t.Helper()
	ca := newTestCA(t)
	near, far := net.Pipe()
	serverCfg := ca.serverConfig(t, Protocols...)
	serverCfg.SessionTicketsDisabled = true
	received := make(chan []byte, 1)
	go func() {
		got, _ := io.ReadAll(tls.Server(far, serverCfg))
		received <- got
	}()
	clientCfg := ca.dialConfig(ca.node(t))
	clientCfg.NextProtos = Protocols
	clientCfg.ServerName = "localhost"
	conn := tls.Client(near, clientCfg)
	require.NoError(t, conn.HandshakeContext(t.Context()))

	err := ca.serverAsking(t, checker).open(t.Context(), conn, []byte("header"))
	require.NoError(t, near.Close())
	assert.Empty(t, <-received, "the refused node was sent something")
	var refused *peerError
	require.ErrorAs(t, err, &refused)
	return err
}

// TestTunnel_RevokedPeerRefusedAtBothEnds pins that no header passes between
// two nodes when the certificate of either is revoked.
func TestTunnel_RevokedPeerRefusedAtBothEnds(t *testing.T) {
	revoked := func(context.Context, *x509.Certificate) (bool, error) { return true, nil }

	t.Run("the serving node reads no header", func(t *testing.T) {
		require.ErrorIs(t, refusedServing(t, revoked), auth.ErrCertificateRevoked)
	})
	t.Run("the relaying node sends none", func(t *testing.T) {
		ca := newTestCA(t)
		addr, received := readOne(t, ca.serverConfig(t, Protocols...))
		_, err := ca.serverAsking(t, revoked).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
		var refused *peerError
		require.ErrorAs(t, err, &refused)
		require.ErrorIs(t, err, auth.ErrCertificateRevoked)
		select {
		case got := <-received:
			assert.Empty(t, got, "the revoked node was sent something")
		case <-time.After(testWait):
			t.Fatal("the refused connection was not closed")
		}
	})
}

// noAnswerError is the error of a checker that has no revocation state to read.
type noAnswerError struct{}

func (noAnswerError) Error() string                    { return "no revocation state" }
func (noAnswerError) RevocationStateUnavailable() bool { return true }

// TestTunnel_RevocationUnknownRefused pins that a peer is refused unless there
// is an answer, in time, that its certificate is not revoked.
func TestTunnel_RevocationUnknownRefused(t *testing.T) {
	errLookup := errors.New("lookup failed")
	for name, tc := range map[string]struct {
		checker checkerFunc
		want    error
	}{
		"the lookup fails": {
			func(context.Context, *x509.Certificate) (bool, error) { return false, errLookup }, errLookup,
		},
		"there is no answer": {
			func(context.Context, *x509.Certificate) (bool, error) { return false, noAnswerError{} }, noAnswerError{},
		},
		"the answer comes after the header's time": {
			func(ctx context.Context, _ *x509.Certificate) (bool, error) {
				<-ctx.Done()
				return false, nil
			}, context.DeadlineExceeded,
		},
	} {
		t.Run(name, func(t *testing.T) {
			for end, refusal := range map[string]func(*testing.T, checkerFunc) error{
				"serving": refusedServing, "relaying": refusedOpening,
			} {
				t.Run(end, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						err := refusal(t, tc.checker)
						require.ErrorIs(t, err, tc.want)
						var unknown *auth.RevocationCheckError
						require.ErrorAs(t, err, &unknown)
					})
				})
			}
		})
	}
}

// TestTunnel_DialEndsWithContextDuringRevocationLookup pins that a caller that
// gives up is not held by the lookup.
func TestTunnel_DialEndsWithContextDuringRevocationLookup(t *testing.T) {
	ca := newTestCA(t)
	addr, received := readOne(t, ca.serverConfig(t, Protocols...))
	ctx, cancel := context.WithCancel(t.Context())
	srv := ca.serverAsking(t, func(ctx context.Context, _ *x509.Certificate) (bool, error) {
		cancel()
		<-ctx.Done()
		return false, nil
	})
	_, err := srv.Dial(ctx, addr, ca.dialConfig(ca.node(t)), testHeader())
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, <-received)
}

// TestTunnel_UnknownWireVersionRefused pins that peers without a common wire
// version open no tunnel, on either side.
func TestTunnel_UnknownWireVersionRefused(t *testing.T) {
	ca := newTestCA(t)
	srv := takeNoTunnel(t, ca.server(t))

	t.Run("the serving node's handshake refuses a later version", func(t *testing.T) {
		addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)
		cfg := ca.dialConfig(ca.node(t))
		cfg.NextProtos = []string{"qrdb-l4relay/2"}
		_, err := tls.Dial("tcp", addr, cfg)
		require.ErrorContains(t, err, "no application protocol")
		require.ErrorContains(t, waitServed(t, served), "tunnel handshake")
	})

	t.Run("the relaying node's handshake fails at a node of a later version", func(t *testing.T) {
		addr, served := serveOne(t, t.Context(), ca.serverConfig(t, "qrdb-l4relay/2"), srv)
		_, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
		require.ErrorContains(t, err, "no application protocol")
		require.Error(t, waitServed(t, served))
	})

	t.Run("no protocol negotiated at all", func(t *testing.T) {
		addr, served := serveOne(t, t.Context(), ca.serverConfig(t), srv)
		_, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
		var version *wireVersionError
		require.ErrorAs(t, err, &version)
		require.ErrorAs(t, waitServed(t, served), &version)
		assert.Contains(t, version.Error(), "not a tunnel protocol")
	})
}

// splice copies each connection into the other until both directions have
// ended, then closes both. The end of one direction is passed on as a
// half-close, so an answer still being sent arrives whole; a direction that
// fails ends both. It is the relay that slice 3 of docs/plans/2728.md moves
// into the package with the listener that calls it.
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

// tcpPair returns the two ends of one TCP connection.
func tcpPair(t *testing.T) (near, far *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer func() { _ = ln.Close() }()
	near, err = net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	far, err = ln.AcceptTCP()
	require.NoError(t, err)
	t.Cleanup(func() { _ = near.Close(); _ = far.Close() })
	return near, far
}

// TestTunnel_SplicesBothWaysAndHalfCloses pins that a client's bytes and the
// serving node's answer pass through the relay and the tunnel unchanged, and
// that the client's half-close reaches the serving node while the answer is
// still to come.
func TestTunnel_SplicesBothWaysAndHalfCloses(t *testing.T) {
	ca := newTestCA(t)
	request, answer := make([]byte, 1<<20), make([]byte, 1<<20)
	_, _ = rand.Read(request)
	_, _ = rand.Read(answer)

	var got []byte
	var readErr, writeErr error
	srv := takeTunnels(t, ca.server(t), func(conn *relayedConn) {
		// Returns only at the client's half-close; the answer follows it.
		got, readErr = io.ReadAll(conn)
		_, writeErr = conn.Write(answer)
	})
	addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)
	tunnel, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
	require.NoError(t, err)

	client, accepted := tcpPair(t)
	spliced := make(chan struct{})
	go func() {
		defer close(spliced)
		splice(accepted, tunnel)
	}()

	require.NoError(t, client.SetDeadline(time.Now().Add(testWait)))
	_, err = client.Write(request)
	require.NoError(t, err)
	require.NoError(t, client.CloseWrite())
	received, err := io.ReadAll(client)
	require.NoError(t, err)

	require.NoError(t, waitServed(t, served))
	require.NoError(t, readErr)
	require.NoError(t, writeErr)
	assert.True(t, bytes.Equal(request, got), "the serving node read what the client sent")
	assert.True(t, bytes.Equal(answer, received), "the client read what the serving node sent")
	select {
	case <-spliced:
	case <-time.After(testWait):
		t.Fatal("splice did not end with both directions closed")
	}
}

// TestTunnel_SpliceEndsBothDirections pins that a direction that fails, or
// whose end cannot be passed on as a half-close, does not leave the other open.
func TestTunnel_SpliceEndsBothDirections(t *testing.T) {
	client, accepted := tcpPair(t)
	inner, outer := net.Pipe() // a pipe has no CloseWrite
	spliced := make(chan struct{})
	go func() {
		defer close(spliced)
		splice(accepted, inner)
	}()
	// Before the half-close: a pipe whose other end is closed takes no deadline.
	require.NoError(t, outer.SetReadDeadline(time.Now().Add(testWait)))
	require.NoError(t, client.CloseWrite())
	_, err := outer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	select {
	case <-spliced:
	case <-time.After(testWait):
		t.Fatal("splice kept one direction open")
	}
}

// TestTunnel_OversizeHeaderRefused pins the header's bound on both sides: the
// serving node refuses the length without reading for it.
func TestTunnel_OversizeHeaderRefused(t *testing.T) {
	fits := testHeader()
	fits.Preamble = nil
	empty, err := fits.encode()
	require.NoError(t, err)
	fits.Preamble = make([]byte, maxHeaderBytes-(len(empty)-4))
	encoded, err := fits.encode()
	require.NoError(t, err, "a header of exactly the bound is sent")
	got, err := readHeader(bytes.NewReader(encoded))
	require.NoError(t, err, "and read")
	assert.Equal(t, fits, got)

	over := fits
	over.Preamble = make([]byte, len(fits.Preamble)+1)
	_, err = over.encode()
	var refused *headerError
	require.ErrorAs(t, err, &refused)
	assert.Contains(t, err.Error(), "over the limit")

	ca := newTestCA(t)
	srv := takeNoTunnel(t, ca.server(t))
	addr, served := serveOne(t, t.Context(), ca.serverConfig(t, Protocols...), srv)
	cfg := ca.dialConfig(ca.node(t))
	cfg.NextProtos = Protocols
	conn, err := tls.Dial("tcp", addr, cfg)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	// Only the length: a server that read for it would wait.
	_, err = conn.Write(binary.BigEndian.AppendUint32(nil, maxHeaderBytes+1))
	require.NoError(t, err)
	require.ErrorAs(t, waitServed(t, served), &refused)
}

func TestTunnel_MalformedHeaderRefused(t *testing.T) {
	body := func(fields ...string) []byte {
		var out []byte
		for _, f := range fields {
			out = binary.BigEndian.AppendUint16(out, uint16(len(f)))
			out = append(out, f...)
		}
		return out
	}
	const addr = "192.0.2.7:40123"
	for name, tc := range map[string]struct {
		body   []byte
		reason string
	}{
		"empty":             {nil, "truncated"},
		"field missing":     {body("acme", addr, "grpc"), "truncated"},
		"field cut short":   {body("acme", addr, "grpc", "pre")[:30], "truncated"},
		"trailing bytes":    {append(body("acme", addr, "grpc", ""), 0), "trailing bytes"},
		"no tenant":         {body("", addr, "grpc", ""), "no tenant"},
		"no target":         {body("acme", addr, "", ""), "no target"},
		"no client address": {body("acme", "", "grpc", ""), "malformed client address"},
		"address by name":   {body("acme", "localhost:1", "grpc", ""), "malformed client address"},
	} {
		t.Run(name, func(t *testing.T) {
			framed := append(binary.BigEndian.AppendUint32(nil, uint32(len(tc.body))), tc.body...)
			_, err := readHeader(bytes.NewReader(framed))
			var refused *headerError
			require.ErrorAs(t, err, &refused)
			assert.Equal(t, tc.reason, refused.reason)
		})
	}

	_, err := readHeader(strings.NewReader("\x00\x00"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = readHeader(strings.NewReader("\x00\x00\x00\x09abc"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestTunnel_DialRefusesWhatItCannotSend(t *testing.T) {
	ca := newTestCA(t)
	for reason, change := range map[string]func(*Header){
		"no tenant":         func(h *Header) { h.Tenant = "" },
		"no target":         func(h *Header) { h.Target = "" },
		"no client address": func(h *Header) { h.ClientAddr = netip.AddrPort{} },
	} {
		h := testHeader()
		change(&h)
		_, err := ca.server(t).Dial(t.Context(), "127.0.0.1:1", ca.dialConfig(), h)
		require.ErrorContains(t, err, reason)
	}
	_, err := ca.server(t).Dial(t.Context(), "127.0.0.1:1", nil, testHeader())
	require.ErrorIs(t, err, errNoTLSConfig)
}

// TestTunnel_SendHeaderEndsWithContext pins that a peer that does not read
// holds a dial no longer than its context, and that a failed write is reported.
func TestTunnel_SendHeaderEndsWithContext(t *testing.T) {
	near, far := net.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	sent := make(chan error, 1)
	go func() { sent <- sendHeader(ctx, near, []byte("header")) }()
	cancel()
	require.ErrorIs(t, waitServed(t, sent), context.Canceled)

	require.NoError(t, far.Close())
	require.ErrorIs(t, sendHeader(t.Context(), near, []byte("header")), io.ErrClosedPipe)
}

// TestTunnel_ServeConnEndsWithContext pins that a live tunnel is closed when
// its server's context ends, so that a stopping node is not held by one.
func TestTunnel_ServeConnEndsWithContext(t *testing.T) {
	ca := newTestCA(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handling := make(chan struct{})
	srv := takeTunnels(t, ca.server(t), func(conn *relayedConn) {
		close(handling)
		_, _ = io.Copy(io.Discard, conn)
	})
	addr, served := serveOne(t, ctx, ca.serverConfig(t, Protocols...), srv)
	conn, err := ca.server(t).Dial(t.Context(), addr, ca.dialConfig(ca.node(t)), testHeader())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	select {
	case <-handling:
	case <-time.After(testWait):
		t.Fatal("the tunnel did not reach the listener")
	}
	cancel()
	require.NoError(t, waitServed(t, served))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(testWait)))
	_, err = conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

// TestTunnel_ServeConnWithoutListenerRefuses pins that a node none of whose
// listeners takes tunnels refuses each, before its handshake.
func TestTunnel_ServeConnWithoutListenerRefuses(t *testing.T) {
	srv := newTestCA(t).server(t)
	require.NoError(t, srv.Relayed("grpc").Close())
	near, far := net.Pipe()
	defer func() { _ = far.Close() }()
	err := srv.ServeConn(t.Context(), tls.Server(near, &tls.Config{MinVersion: tls.VersionTLS13}))
	require.ErrorIs(t, err, errNoListener)
}

// TestTunnel_SilentPeerTimesOut pins that a peer that connects and sends
// nothing does not hold the connection.
func TestTunnel_SilentPeerTimesOut(t *testing.T) {
	ca := newTestCA(t)
	cfg := ca.serverConfig(t, Protocols...)
	synctest.Test(t, func(t *testing.T) {
		near, far := net.Pipe()
		defer func() { _ = near.Close() }()
		srv := takeNoTunnel(t, ca.server(t))
		started := time.Now()
		require.ErrorIs(t, srv.ServeConn(t.Context(), tls.Server(far, cfg)), os.ErrDeadlineExceeded)
		assert.Equal(t, headerTimeout, time.Since(started))
	})
}

// relayOverPipe opens a tunnel over an in-memory connection, for a test under
// synctest's clock: it returns the relaying node's end and the serving node's.
// sent delivers what came of writing the header, nil once the serving node has
// read it.
func relayOverPipe(t *testing.T, ca *testCA) (relaying, serving *tls.Conn, sent <-chan error) {
	t.Helper()
	near, far := net.Pipe()
	t.Cleanup(func() { _ = near.Close() })
	clientCfg := ca.dialConfig(ca.node(t))
	clientCfg.NextProtos = Protocols
	clientCfg.ServerName = "localhost"
	serverCfg := ca.serverConfig(t, Protocols...)
	// A session ticket would wait on the pipe for a client that only writes.
	serverCfg.SessionTicketsDisabled = true
	head, err := testHeader().encode()
	require.NoError(t, err)
	relaying = tls.Client(near, clientCfg)
	written := make(chan error, 1)
	go func() {
		_, err := relaying.Write(head)
		written <- err
	}()
	return relaying, tls.Server(far, serverCfg), written
}

// TestTunnel_StalledRevocationCheckTimesOut pins that a revocation check that
// does not answer holds a connection no longer than a silent peer does.
func TestTunnel_StalledRevocationCheckTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newTestCA(t)
		_, serving, _ := relayOverPipe(t, ca)
		started := time.Now()
		srv := takeNoTunnel(t, ca.serverAsking(t, func(ctx context.Context, _ *x509.Certificate) (bool, error) {
			<-ctx.Done()
			assert.Equal(t, headerTimeout, time.Since(started))
			return false, ctx.Err()
		}))
		err := srv.ServeConn(t.Context(), serving)
		var refused *peerError
		require.ErrorAs(t, err, &refused)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// TestTunnel_AcceptedTunnelOutlivesItsAdmission pins that the bound on the
// header ends with the header: after it the tunnel still carries bytes both
// ways.
func TestTunnel_AcceptedTunnelOutlivesItsAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newTestCA(t)
		relaying, serving, sent := relayOverPipe(t, ca)
		srv := takeTunnels(t, ca.server(t), func(conn *relayedConn) {
			<-time.After(2 * headerTimeout)
			got := make([]byte, 4)
			if _, err := io.ReadFull(conn, got); assert.NoError(t, err) {
				_, err = conn.Write(got)
				assert.NoError(t, err)
			}
		})
		served := make(chan error, 1)
		go func() { served <- srv.ServeConn(t.Context(), serving) }()
		require.NoError(t, <-sent)
		_, err := relaying.Write([]byte("ping"))
		require.NoError(t, err)
		got := make([]byte, 4)
		_, err = io.ReadFull(relaying, got)
		require.NoError(t, err)
		assert.Equal(t, "ping", string(got))
		// The serving node's close notice has to be read off the pipe.
		_, err = relaying.Read(got)
		assert.ErrorIs(t, err, io.EOF)
		require.NoError(t, <-served)
	})
}

// FuzzHeader pins that a header from the wire never panics the serving node,
// is never read past its own length, and survives being sent on.
func FuzzHeader(f *testing.F) {
	seed, err := testHeader().encode()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add(append(bytes.Clone(seed), "client hello"...))
	f.Add(seed[:len(seed)-1])
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		r := bytes.NewReader(data)
		h, err := readHeader(r)
		if err != nil {
			return
		}
		size := 4 + int(binary.BigEndian.Uint32(data))
		if read := len(data) - r.Len(); read != size {
			t.Fatalf("read %d bytes of a header of %d", read, size)
		}
		again, err := h.encode()
		if err != nil {
			// The canonical form of an address can be longer than the one sent.
			var refused *headerError
			if !errors.As(err, &refused) || size+64 < maxHeaderBytes {
				t.Fatalf("encode %+v: %v", h, err)
			}
			return
		}
		back, err := readHeader(bytes.NewReader(again))
		if err != nil {
			t.Fatalf("read back %+v: %v", h, err)
		}
		if back.Tenant != h.Tenant || back.ClientAddr != h.ClientAddr || back.Target != h.Target || !bytes.Equal(back.Preamble, h.Preamble) {
			t.Fatalf("round trip changed %+v to %+v", h, back)
		}
	})
}
