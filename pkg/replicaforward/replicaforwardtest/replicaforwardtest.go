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

// Package replicaforwardtest is the fixture every transport's replica-forwarding
// tests share: a cluster CA issuing node and caller certificates, and a
// fixed member-record source. It is for tests only.
package replicaforwardtest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// TrustDomain is the SPIFFE trust domain of the certificates CA issues.
const TrustDomain = "qrdb.cluster"

// CallerTenant is the tenant a caller's certificate names, in its first
// subject OU and in the agreeing SPIFFE ID SAN auth.TenantFromClientCert
// requires.
const CallerTenant = "acme"

// CA is a test cluster CA.
type CA struct {
	cert   *x509.Certificate
	key    *ecdsa.PrivateKey
	serial atomic.Int64

	// Pool holds the CA certificate.
	Pool *x509.CertPool
}

// NewCA returns a fresh CA.
func NewCA(t testing.TB) *CA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "forwardtest-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	ca := &CA{cert: cert, key: key, Pool: pool}
	ca.serial.Store(1)
	return ca
}

// TLS returns a listener TLS configuration valid for 127.0.0.1 -- a node's,
// with the SPIFFE node SAN for nodeID, or, with nodeID empty, a caller's --
// that requires client certificates from the CA and trusts it as a client.
func (ca *CA) TLS(t testing.TB, nodeID string) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(ca.serial.Add(1)), Subject: pkix.Name{CommonName: "forwardtest-peer"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	if nodeID != "" {
		tmpl.URIs = []*url.URL{{Scheme: "spiffe", Host: TrustDomain, Path: "/node/" + nodeID}}
	} else {
		uris, err := auth.TenantPrincipalURIs(TrustDomain, CallerTenant, spiffe.KindUser, tmpl.Subject.CommonName)
		if err != nil {
			t.Fatal(err)
		}
		tmpl.Subject.OrganizationalUnit = []string{CallerTenant}
		tmpl.URIs = uris
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientCAs:    ca.Pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.RootCAs = ca.Pool
	return cfg
}

// Members is a fixed set of member records.
type Members []cluster.Member

// ListMembers returns the records.
func (m Members) ListMembers(context.Context) ([]cluster.Member, error) { return m, nil }

// StalledMembers is a member-record source whose read never completes: it
// answers only when the caller's context ends, with the context's error --
// a system-shard read that cannot reach a quorum.
type StalledMembers struct{}

// ListMembers blocks until ctx is done.
func (StalledMembers) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// ClosedAddr returns a 127.0.0.1 address nothing listens on.
func ClosedAddr(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// HandshakeRefusedError is the refusal RefuseHandshakes answers a refused
// handshake with.
type HandshakeRefusedError struct{}

func (*HandshakeRefusedError) Error() string {
	return "replicaforwardtest: handshake refused"
}

// RefuseHandshakes returns a copy of cfg that refuses its first n
// handshakes, as a target that is up but restarting or overloaded fails its
// first connections, and a count of the handshakes it was offered.
func RefuseHandshakes(cfg *tls.Config, n int32) (*tls.Config, *atomic.Int32) {
	offered := new(atomic.Int32)
	refusing := cfg.Clone()
	refusing.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		if offered.Add(1) <= n {
			return nil, &HandshakeRefusedError{}
		}
		return nil, nil
	}
	return refusing, offered
}
