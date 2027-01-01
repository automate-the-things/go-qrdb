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

package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"log/slog"
	"math/big"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// linkEndpointTLS returns the TLS pair both ends of the test's link use: one
// self-signed certificate, which each end trusts and presents.
func linkEndpointTLS(t *testing.T) *tlsconfig.QUICEndpoint {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
	pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
		Server: &tlsconfig.ServerOptions{
			Certificates: []tls.Certificate{cert},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    pool,
			NextProtos:   []string{"link-test"},
		},
		Client: &tlsconfig.ClientOptions{
			RootCAs:     pool,
			ServerName:  "localhost",
			Certificate: &cert,
			NextProtos:  []string{"link-test"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

// TestServer_QUICLinkHandler_ServesTheNodeAPI: the handler of a started server
// answers the node's API on a link stream, and a server that serves no QUIC
// API has none to give.
func TestServer_QUICLinkHandler_ServesTheNodeAPI(t *testing.T) {
	t.Run("a started server", func(t *testing.T) {
		srv := New(testConfigFull(t, protocolFlags{quic: true}, ""), newMockKVService(), &mockAdminService{},
			WithTLS(selfSignedTLSConfig(t)))
		if err := srv.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(srv.stopQUIC)
		handler, ok := srv.QUICLinkHandler()
		if !ok {
			t.Fatal("a server with a QUIC API reports none")
		}

		pair := linkEndpointTLS(t)
		peers := make(chan *quiclink.Peer, 1)
		endpoint := func(accept bool) *quiclink.Endpoint {
			socket, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = socket.Close() })
			e, err := quiclink.New(quiclink.Config{
				PacketConn: socket,
				TLS:        pair,
				Accept:     accept,
				Logger:     slog.New(slog.DiscardHandler),
				Authorize: func(_ context.Context, peer *quiclink.Peer, _ []*x509.Certificate) error {
					if accept {
						peers <- peer
					}
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			return e
		}
		node, far := endpoint(false), endpoint(true)
		if err := node.Handle(wire.ProtocolV3, handler); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if _, err := node.Dial(ctx, far.Addr().String()); err != nil {
			t.Fatal(err)
		}

		var peer *quiclink.Peer
		select {
		case peer = <-peers:
		case <-ctx.Done():
			t.Fatal("the far side saw no connection")
		}
		stream, err := peer.OpenStream(ctx, wire.ProtocolV3)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := wire.WriteRequest(stream, "admin.Health", "", 5, nil); err != nil {
			t.Fatal(err)
		}
		id, status, payload, err := wire.ReadResponse(stream)
		if err != nil {
			t.Fatal(err)
		}
		var health pb.HealthResponse
		if err := proto.Unmarshal(payload, &health); err != nil {
			t.Fatal(err)
		}
		if id != 5 || status != wire.StatusOK || health.GetStatus() != "ok" {
			t.Fatalf("answer = (id %d, %s, %q), want (id 5, OK, \"ok\")", id, wire.StatusName(status), health.GetStatus())
		}
	})

	t.Run("a server with no QUIC API", func(t *testing.T) {
		srv := New(testConfigFull(t, protocolFlags{}, ""), newMockKVService(), &mockAdminService{})
		if handler, ok := srv.QUICLinkHandler(); ok || handler != nil {
			t.Fatal("a server with no QUIC API gave a handler")
		}
	})
}
