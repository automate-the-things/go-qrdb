// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fanOutTrustDomain is the trust domain of the node certificates nodePKI
// issues.
const fanOutTrustDomain = "cluster.test"

// nodePKI is a cluster CA issuing node certificates valid for 127.0.0.1.
type nodePKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caFile string
}

// newNodePKI creates a CA and writes it to a CA file.
func newNodePKI(t *testing.T) *nodePKI {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "fan-out test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA: %v", err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA: %v", err)
	}
	return &nodePKI{caCert: ca, caKey: key, caFile: writeCAFile(t, der)}
}

// leaf issues a server certificate for 127.0.0.1 carrying the SPIFFE node ID
// of nodeID, or no node ID when nodeID is empty.
func (p *nodePKI) leaf(t *testing.T, nodeID string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	if nodeID != "" {
		u, err := url.Parse(spiffe.NodeURI(fanOutTrustDomain, nodeID))
		if err != nil {
			t.Fatalf("parse node URI: %v", err)
		}
		tmpl.URIs = []*url.URL{u}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatalf("create leaf: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// fanOutCAFile is a CA file for a fan-out whose nodes are never reached.
func fanOutCAFile(t *testing.T) string {
	t.Helper()
	return newNodePKI(t).caFile
}

// startRESTNode serves REST over TLS with cert and counts every request that
// is not a GET: the barrier requests are all POSTs. It returns the endpoint
// the node publishes.
func startRESTNode(t *testing.T, cert tls.Certificate) (string, func() int64) {
	t.Helper()
	var reached atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			reached.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "https://"), reached.Load
}

// startGRPCNode serves gRPC with cert, or in plaintext when cert is nil, and
// counts every call but Health. It returns the endpoint the node publishes.
func startGRPCNode(t *testing.T, cert *tls.Certificate) (string, func() int64) {
	t.Helper()
	var reached atomic.Int64
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	opts := []googlegrpc.ServerOption{
		googlegrpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *googlegrpc.UnaryServerInfo, handler googlegrpc.UnaryHandler) (any, error) {
			if info.FullMethod != pb.QRDBService_Health_FullMethodName {
				reached.Add(1)
			}
			return handler(ctx, req)
		}),
	}
	if cert != nil {
		opts = append(opts, googlegrpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{*cert}, MinVersion: tls.VersionTLS13})))
	}
	srv := googlegrpc.NewServer(opts...)
	pb.RegisterQRDBServiceServer(srv, grpcPlaintextTargetProbe{})
	pb.RegisterTenantBarrierServiceServer(srv, pb.UnimplementedTenantBarrierServiceServer{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), reached.Load
}

// TestTenantBarrierFanOut_RequiresCAFile: a barrier served by several nodes
// is not sent its secret without --ca-file, on any network transport: no
// node is dialled, so none is reported, and --server's node is sent nothing.
func TestTenantBarrierFanOut_RequiresCAFile(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	commands := map[string][]string{
		"unseal": {"tenant", "barrier-unseal", "--id", "acme", "--key", key},
		"init":   {"tenant", "barrier-init", "--id", "acme", "--passphrase", "pass"},
	}
	for _, transportType := range []string{transportREST, transportGRPC, transportQUIC, transportMCP} {
		for name, args := range commands {
			t.Run(transportType+"/"+name, func(t *testing.T) {
				r := newUnsealRecorder([]tenant.BarrierNode{unreachableOnEvery("n1:7000"), unreachableOnEvery("n2:7000")}, nil)
				out, err := runCLI(tenantRootOver(r.svc)(), context.Background(),
					append([]string{"--transport", transportType, "--timeout", "2s"}, args...)...)
				var missing *FanOutCAFileRequiredError
				if !errors.As(err, &missing) {
					t.Fatalf("err = %v, output %q; want *FanOutCAFileRequiredError", err, out)
				}
				if strings.Contains(out, "n1:7000") || strings.Contains(out, "n2:7000") {
					t.Fatalf("output = %q; want no node dialled", out)
				}
				if len(r.unseals) != 0 || len(r.inits) != 0 {
					t.Fatalf("unseals %q, inits %q at --server's node; want none", r.unseals, r.inits)
				}
			})
		}
	}
}

// TestTenantBarrierUnseal_FanOutPinsNodeIdentity: the unseal credential is
// sent to a serving node only over TLS whose certificate chains to --ca-file
// and carries the SPIFFE node ID of the node the status lists. n1's endpoint
// presents n1's identity and is sent the unseal; n2's presents n9's, n3's
// presents none and, on gRPC, n4's speaks plaintext: none of those is sent
// anything, and each is reported refused.
func TestTenantBarrierUnseal_FanOutPinsNodeIdentity(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	for _, transportType := range []string{transportREST, transportGRPC} {
		t.Run(transportType, func(t *testing.T) {
			pki := newNodePKI(t)
			start := func(nodeID string) (string, func() int64) {
				cert := pki.leaf(t, nodeID)
				if transportType == transportGRPC {
					return startGRPCNode(t, &cert)
				}
				return startRESTNode(t, cert)
			}
			ep1, reached1 := start("n1:7000")
			ep2, reached2 := start("n9:7000")
			ep3, reached3 := start("")
			nodes := []tenant.BarrierNode{
				{Node: "n1:7000", Endpoints: map[string]string{transportType: ep1}},
				{Node: "n2:7000", Endpoints: map[string]string{transportType: ep2}},
				{Node: "n3:7000", Endpoints: map[string]string{transportType: ep3}},
			}
			reached4 := func() int64 { return 0 }
			if transportType == transportGRPC {
				var ep4 string
				ep4, reached4 = startGRPCNode(t, nil)
				nodes = append(nodes, tenant.BarrierNode{Node: "n4:7000", Endpoints: map[string]string{transportType: ep4}})
			}
			r := newUnsealRecorder(nodes, nil)
			out, err := runCLI(tenantRootOver(r.svc)(), context.Background(),
				"--transport", transportType, "--timeout", "3s", "--ca-file", pki.caFile,
				"tenant", "barrier-unseal", "--id", "acme", "--key", key)
			var fanOut *BarrierFanOutError
			if !errors.As(err, &fanOut) {
				t.Fatalf("err = %v, output %q; want *BarrierFanOutError", err, out)
			}
			for _, n := range []string{"n2:7000", "n3:7000"} {
				if !strings.Contains(strings.Join(fanOut.Failed, ","), n) {
					t.Fatalf("Failed = %v; want %s refused", fanOut.Failed, n)
				}
			}
			if !strings.Contains(out, "node n2:7000 presents the node identity spiffe://cluster.test/node/n9:7000") {
				t.Fatalf("output = %q; want n2 refused for presenting n9's identity", out)
			}
			if !strings.Contains(out, "node n3:7000 presents no node identity") {
				t.Fatalf("output = %q; want n3 refused for presenting no node identity", out)
			}
			if reached1() != 1 {
				t.Fatalf("n1 saw %d barrier requests; want the unseal once", reached1())
			}
			if reached2() != 0 || reached3() != 0 || reached4() != 0 {
				t.Fatalf("n2 saw %d, n3 %d, n4 %d barrier requests; want none", reached2(), reached3(), reached4())
			}
			if len(r.unseals) != 0 {
				t.Fatalf("%d unseals at --server's node; want none", len(r.unseals))
			}
		})
	}
}

// TestVerifyNodeIdentity checks the handshake check alone: a leaf naming the
// node passes; one naming another node, one with no node ID and no leaf at
// all are refused with *NodeIdentityMismatchError.
func TestVerifyNodeIdentity(t *testing.T) {
	pki := newNodePKI(t)
	parse := func(c tls.Certificate) []*x509.Certificate {
		leaf, err := x509.ParseCertificate(c.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		return []*x509.Certificate{leaf}
	}
	verify := verifyNodeIdentity("n1:7000")
	if err := verify(tls.ConnectionState{PeerCertificates: parse(pki.leaf(t, "n1:7000"))}); err != nil {
		t.Fatalf("n1's own certificate refused: %v", err)
	}
	for name, peers := range map[string][]*x509.Certificate{
		"another node": parse(pki.leaf(t, "n2:7000")),
		"no node ID":   parse(pki.leaf(t, "")),
		"no leaf":      nil,
	} {
		var mismatch *NodeIdentityMismatchError
		if err := verify(tls.ConnectionState{PeerCertificates: peers}); !errors.As(err, &mismatch) || mismatch.Node != "n1:7000" {
			t.Fatalf("%s: err = %v; want *NodeIdentityMismatchError for n1", name, err)
		}
	}
}
