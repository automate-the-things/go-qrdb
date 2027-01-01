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

package conformance

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	resttransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

const (
	// servedTLSName is the only name the node's certificate carries. The
	// certificate has no address, so a client that dials 127.0.0.1 and checks
	// the address it dialled is refused.
	servedTLSName = "acme.qrdb.test"
	// otherTLSName is a name the certificate does not carry.
	otherTLSName = "other.qrdb.test"
)

// sniRecorder keeps the server name of every ClientHello a node receives.
type sniRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *sniRecorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, name)
}

// take returns the names received since the last call.
func (r *sniRecorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := r.names
	r.names = nil
	return names
}

// namedServerCert returns a self-signed certificate for servedTLSName alone
// and the CA file that trusts it.
func namedServerCert(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "node"},
		DNSNames:              []string{servedTLSName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, caFile
}

// bootNamedNode boots a node that serves tk with cert and records the server
// name of every ClientHello in sni.
func bootNamedNode(t *testing.T, tk transportKind, cert tls.Certificate, sni *sniRecorder) *node.Node {
	t.Helper()
	c := cell{backend: database.BackendMemory, mode: standalone, transport: tk, want: fullPassage}
	n, err := node.NewStandaloneNode(context.Background(), c.config(t), []server.ServerOption{
		server.WithTLS(tlstest.Listener(t, nil, tlsconfig.ServerOptions{
			Certificates: []tls.Certificate{cert},
			GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				sni.record(hello.ServerName)
				return nil, nil
			},
		})),
	})
	if err != nil {
		t.Fatalf("boot %s: %v", tk, err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// newNamedTransport returns a transport that dials n's tk listener by its
// address with opts.
func newNamedTransport(t *testing.T, tk transportKind, n *node.Node, opts ...transport.Option) transport.Transport {
	t.Helper()
	var (
		tr  transport.Transport
		err error
	)
	switch tk {
	case grpcTransport:
		tr, err = grpctransport.New(append(opts, transport.WithAddress(n.Server().GRPCAddr()))...)
	case quicTransport:
		tr, err = quictransport.New(append(opts, transport.WithAddress(n.Server().QUICAddr()))...)
	case restTransport:
		tr, err = resttransport.New(append(opts, transport.WithAddress("https://"+n.Server().RESTAddr()))...)
	case mcpTransport:
		tr, err = mcptransport.New(append(opts, transport.WithAddress("https://"+n.Server().MCPAddr()+"/mcp"))...)
	default:
		t.Fatalf("transport %q does not dial over TLS on the network", tk)
	}
	if err != nil {
		t.Fatalf("new %s transport: %v", tk, err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// assertReached connects tr and has the node answer a health check over it.
func assertReached(t *testing.T, tr transport.Transport) {
	t.Helper()
	ctx := boundedCtx(t)
	if err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if !tr.Healthy(ctx) {
		t.Fatal("connected, but the node does not answer")
	}
}

// assertRefused fails unless tr refuses the node's certificate with an error
// that says want. It redeems an invitation because that call dials by itself
// and reports why the dial failed; Connect reports only that it did on REST and
// gRPC.
func assertRefused(t *testing.T, tr transport.Transport, want string) {
	t.Helper()
	invitations, ok := tr.(transport.InvitationClient)
	if !ok {
		t.Fatalf("%T is no InvitationClient", tr)
	}
	_, err := invitations.RedeemInvitation(boundedCtx(t), &transport.RedeemInvitationRequest{
		TenantID: "acme", Token: "token", CSRPEM: "csr",
	})
	if err == nil || !strings.Contains(err.Error(), "x509: ") || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v; want a certificate refusal that says %q", err, want)
	}
}

// TestConformance_TLSServerNameOnEveryTLSTransport: on REST, gRPC, QUIC and
// MCP the name of transport.WithTLSServerName is the SNI the node receives and
// the name its certificate is checked against, whatever address is dialled.
func TestConformance_TLSServerNameOnEveryTLSTransport(t *testing.T) {
	for _, tk := range []transportKind{restTransport, grpcTransport, quicTransport, mcpTransport} {
		t.Run(string(tk), func(t *testing.T) {
			cert, caFile := namedServerCert(t)
			sni := &sniRecorder{}
			n := bootNamedNode(t, tk, cert, sni)
			pool := x509.NewCertPool()
			leaf, err := x509.ParseCertificate(cert.Certificate[0])
			if err != nil {
				t.Fatalf("parse certificate: %v", err)
			}
			pool.AddCert(leaf)
			custom, err := tlsconfig.Client(tlsconfig.ClientOptions{RootCAs: pool, ServerName: otherTLSName})
			if err != nil {
				t.Fatalf("build the client's TLS configuration: %v", err)
			}

			tests := []struct {
				name string
				opts []transport.Option
				// sni is the server name every ClientHello must carry.
				sni string
				// refused is what the error must say; empty means the node answers.
				refused string
			}{
				{
					name: "the name the certificate carries",
					opts: []transport.Option{transport.WithTLS("", "", caFile), transport.WithTLSServerName(servedTLSName)},
					sni:  servedTLSName,
				},
				{
					name: "the name replaces the one of a custom config",
					opts: []transport.Option{
						transport.WithTLSConfig(custom),
						transport.WithTLSServerName(servedTLSName),
					},
					sni: servedTLSName,
				},
				{
					name:    "a name the certificate does not carry",
					opts:    []transport.Option{transport.WithTLS("", "", caFile), transport.WithTLSServerName(otherTLSName)},
					sni:     otherTLSName,
					refused: "not " + otherTLSName,
				},
				{
					// crypto/tls sends no SNI for an address.
					name:    "no name: the dialled address is checked",
					opts:    []transport.Option{transport.WithTLS("", "", caFile)},
					refused: "127.0.0.1",
				},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					sni.take()
					tr := newNamedTransport(t, tk, n, tt.opts...)
					if tt.refused == "" {
						assertReached(t, tr)
					} else {
						assertRefused(t, tr, tt.refused)
					}
					names := sni.take()
					if len(names) == 0 {
						t.Fatal("the node received no ClientHello")
					}
					for _, got := range names {
						if got != tt.sni {
							t.Fatalf("the node received the server names %q; want only %q", names, tt.sni)
						}
					}
				})
			}
		})
	}
}
