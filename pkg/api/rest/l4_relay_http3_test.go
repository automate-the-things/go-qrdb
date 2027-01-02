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

package rest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
)

// TestL4Relay_HTTP3_ServingNodeSeesClientCertificate pins that an HTTP/3
// connection for a name another node serves ends there: through that node's
// REST listener into its HTTP/3 listener, past the relaying node's TLS.
func TestL4Relay_HTTP3_ServingNodeSeesClientCertificate(t *testing.T) {
	const relayed = "tenant.example"
	f := wtMTLSFixture(t)
	servingTLS, clusterTLS, clusterPool := l4RelayTLS(t)
	clientCert := issueWTClientCert(t, f, "acme", "alice")

	leaf := func(serial int64) tls.Certificate {
		return f.issue(t, &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			DNSNames:     []string{relayed, "localhost"},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
	}
	// The serving node shows its cluster certificate to nodes, and the other
	// one for the client's name.
	servingLeaf, relayingLeaf := leaf(100), leaf(101)
	servingTLS.Certificates = append(servingTLS.Certificates, servingLeaf)
	servingTLS.ClientCAs = clusterPool.Clone()
	servingTLS.ClientCAs.AddCert(f.caCert)
	relayingTLS := f.serverCfg.Clone()
	relayingTLS.Certificates = []tls.Certificate{relayingLeaf}

	type peer struct {
		leaf []byte
		addr string
	}
	// watch reports the clients of cfg's HTTP/3 handshakes.
	watch := func(cfg *tls.Config) (*tls.Config, <-chan peer) {
		peers := make(chan peer, 4)
		watched := cfg.Clone()
		watched.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			if hello.Conn.RemoteAddr().Network() != "udp" {
				return nil, nil
			}
			c := cfg.Clone()
			addr := hello.Conn.RemoteAddr().String()
			c.VerifyConnection = func(cs tls.ConnectionState) error {
				p := peer{addr: addr}
				if len(cs.PeerCertificates) > 0 {
					p.leaf = cs.PeerCertificates[0].Raw
				}
				peers <- p
				return nil
			}
			return c, nil
		}
		return watched, peers
	}
	servingTLS, served := watch(servingTLS)
	relayingTLS, local := watch(relayingTLS)

	start := func(cfg *tls.Config, opts ...ServerOption) *Server {
		srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), dualStackAddrOn(t, "127.0.0.1"),
			append(opts, WithTLS(cfg))...)
		require.NoError(t, srv.Start())
		t.Cleanup(srv.Stop)
		return srv
	}
	var target atomic.Pointer[l4relay.PacketConn]
	serving := start(servingTLS, func(s *Server) {
		s.l4PacketRelay = &l4relay.PacketRelay{}
		s.l4Relay = &l4relay.Server{
			ClusterCAs: clusterPool, TrustDomain: l4RelayTestTrustDomain,
			Handle: func(ctx context.Context, h l4relay.Header, conn net.Conn) {
				target.Load().ServeTunnel(ctx, h, conn)
			},
		}
	})
	target.Store(serving.http3Conn.(*l4relay.PacketConn))
	relaying := start(relayingTLS, func(s *Server) {
		s.l4PacketRelay = &l4relay.PacketRelay{
			ClusterTLS: clusterTLS,
			Route: func(_ context.Context, name string) (string, []string, error) {
				if name == relayed {
					return "acme", []string{serving.Addr()}, nil
				}
				return "", nil, nil
			},
		}
	})
	relay := relaying.http3Conn.(*l4relay.PacketConn)

	// get asks the relaying node's address for name, and returns the
	// certificate it was shown.
	get := func(name string) []byte {
		cfg := wtClientCertTLS(f.pool, &clientCert)
		cfg.ServerName = name
		tr := &http3.Transport{TLSClientConfig: cfg}
		t.Cleanup(func() { _ = tr.Close() })
		resp, err := (&http.Client{Transport: tr, Timeout: 20 * time.Second}).Get("https://" + relaying.Addr() + "/health")
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, 3, resp.ProtoMajor)
		return resp.TLS.PeerCertificates[0].Raw
	}

	require.Equal(t, servingLeaf.Certificate[0], get(relayed), "the client sees the serving node's certificate")
	require.Len(t, served, 1)
	client := <-served
	require.Equal(t, clientCert.Certificate[0], client.leaf, "the serving node sees the client's certificate")
	host, _, err := net.SplitHostPort(client.addr)
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", host)
	require.Zero(t, relay.LocalConns())
	require.Empty(t, local, "no handshake on the relaying node")

	require.Equal(t, relayingLeaf.Certificate[0], get("localhost"))
	require.Len(t, local, 1)
	require.EqualValues(t, 1, relay.LocalConns())
	require.Empty(t, served)
}

// TestL4Relay_HTTP3_NoUDPSocketFailsStart pins that Start refuses a socket the
// relay cannot sit beneath, and closes it and the TCP listener.
func TestL4Relay_HTTP3_NoUDPSocketFailsStart(t *testing.T) {
	ln, socket, err := netport.ListenPair("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = ln.Close(), socket.Close() })
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTLS(wtMTLSFixture(t).serverCfg),
		WithListener(ln), WithPacketConn(struct{ net.PacketConn }{socket}),
		func(s *Server) { s.l4PacketRelay = &l4relay.PacketRelay{} })
	var failed *HTTP3StartError
	require.ErrorAs(t, srv.Start(), &failed)
	require.ErrorIs(t, socket.Close(), net.ErrClosed)
	require.ErrorIs(t, ln.Close(), net.ErrClosed)
}
