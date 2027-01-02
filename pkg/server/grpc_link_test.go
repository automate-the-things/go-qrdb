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
	"errors"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// grpcLink is a node whose gRPC API a party reaches through a link peer.
type grpcLink struct {
	srv *Server
	kv  *mockKVService
	// peerCert is the link peer's certificate, party the party's.
	peerCert, party *x509.Certificate
	client          pb.QRDBServiceClient
}

func linkTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// startGRPCLink registers the server's handler before Start, and dials it as
// a party whose TLS session the link peer copies.
func startGRPCLink(t *testing.T, authorize LinkSessionAuthorizer) *grpcLink {
	t.Helper()
	l := &grpcLink{kv: newMockKVService()}
	l.srv = New(testConfigFull(t, protocolFlags{grpc: true}, ""), l.kv, &mockAdminService{}, WithCeremonyCA(testServerCA))
	handler, ok := l.srv.GRPCLinkHandler(authorize)
	if !ok {
		t.Fatal("a server with a gRPC API reports none")
	}

	// The link has its own trust domain: one certificate for both ends.
	linkTLS, _ := selfSignedMTLS(t)
	cert := linkTLS.Certificates[0]
	var err error
	if l.peerCert, err = x509.ParseCertificate(cert.Certificate[0]); err != nil {
		t.Fatal(err)
	}
	endpoint := func(accept bool) *quiclink.Endpoint {
		pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
			Server: &tlsconfig.ServerOptions{
				Certificates: []tls.Certificate{cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    linkTLS.ClientCAs,
				NextProtos:   []string{"test"},
			},
			Client: &tlsconfig.ClientOptions{RootCAs: linkTLS.ClientCAs, Certificate: &cert, NextProtos: []string{"test"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		e, err := quiclink.New(quiclink.Config{
			PacketConn: pc,
			TLS:        pair,
			Accept:     accept,
			Authorize:  func(context.Context, *quiclink.Peer, []*x509.Certificate) error { return nil },
			Logger:     slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = e.Close() })
		return e
	}
	node := endpoint(true)
	if err := node.Handle(grpcapi.LinkProtocol, handler); err != nil {
		t.Fatal(err)
	}
	peer, err := endpoint(false).Dial(linkTestContext(t), node.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issued, err := testServerCA.IssueCertificate(t.Context(), &ceremony.IssueCertRequest{
		PublicKey:    key.Public(),
		CommonName:   "party",
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		ValidityDays: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	l.party = issued.Certificate
	partyTLS, err := tlsconfig.Client(tlsconfig.ClientOptions{
		RootCAs:     testServerCAPool(t),
		ServerName:  "localhost",
		Certificate: &tls.Certificate{Certificate: [][]byte{issued.Certificate.Raw}, PrivateKey: key},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient("passthrough:///localhost",
		grpc.WithTransportCredentials(credentials.NewTLS(partyTLS)),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			stream, err := peer.OpenStream(ctx, grpcapi.LinkProtocol)
			if err != nil {
				return nil, err
			}
			party, end := net.Pipe()
			// Either copy ends when the other end of the session does.
			go func() {
				_, _ = io.Copy(stream, end)
				_ = stream.Close()
			}()
			go func() {
				_, _ = io.Copy(end, stream)
				_ = end.Close()
			}()
			return party, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	l.client = pb.NewQRDBServiceClient(conn)
	return l
}

func (l *grpcLink) start(t *testing.T) {
	t.Helper()
	if err := l.srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.srv.Stop)
}

func (l *grpcLink) put(t *testing.T, key string) error {
	t.Helper()
	_, err := l.client.Put(linkTestContext(t), &pb.PutRequest{Key: key, Value: []byte("v")})
	return err
}

func TestServer_GRPCLinkHandler_AsksOnceWithPeerAndParty(t *testing.T) {
	type asked struct {
		peer  *quiclink.Peer
		party []*x509.Certificate
	}
	calls := make(chan asked, 8)
	l := startGRPCLink(t, func(_ context.Context, peer *quiclink.Peer, party []*x509.Certificate) error {
		calls <- asked{peer: peer, party: party}
		return nil
	})
	l.start(t)
	for _, key := range []string{"first", "second"} {
		if err := l.put(t, key); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("the authorizer was asked %d times for one session of two calls", len(calls))
	}
	got := <-calls
	if chain := got.peer.TLS().PeerCertificates; !chain[0].Equal(l.peerCert) {
		t.Errorf("asked about the link peer %q", chain[0].Subject)
	}
	if len(got.party) < 2 || !got.party[0].Equal(l.party) {
		t.Errorf("asked about a chain of %d, want the party's", len(got.party))
	}
}

func TestServer_GRPCLinkHandler_RefusalServesNoCall(t *testing.T) {
	var refused atomic.Int32
	l := startGRPCLink(t, func(context.Context, *quiclink.Peer, []*x509.Certificate) error {
		refused.Add(1)
		return errors.New("not this party")
	})
	if err := l.put(t, "before start"); err == nil {
		t.Error("a call before Start was answered")
	}
	if got := refused.Load(); got != 0 {
		t.Errorf("the authorizer was asked %d times before Start", got)
	}
	l.start(t)
	// The client's back-off may still give the answer from before Start.
	for deadline := time.Now().Add(20 * time.Second); refused.Load() == 0 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err := l.put(t, "refused"); err == nil {
			t.Fatal("a refused party's call was answered")
		}
	}
	if refused.Load() == 0 {
		t.Error("the authorizer was not asked")
	}
	l.srv.Stop()
	if len(l.kv.store) != 0 {
		t.Errorf("%d calls of a refused party were served", len(l.kv.store))
	}
}

func TestServer_GRPCLinkHandler_NoGRPCAPI(t *testing.T) {
	srv := New(testConfigFull(t, protocolFlags{rest: true}, ""), newMockKVService(), &mockAdminService{})
	if handler, ok := srv.GRPCLinkHandler(nil); ok || handler != nil {
		t.Error("a server with no gRPC API gave a handler")
	}
}
