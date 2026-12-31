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

package clienttrust

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// signCert issues tmpl over pub with ca.
func signCert(t *testing.T, ca signingCA, tmpl *x509.Certificate, pub *ecdsa.PublicKey) *x509.Certificate {
	t.Helper()
	tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return c
}

// A bound certificate logs in on a listener the pool is wired to when one of
// its verified chains ends at the tenant's registered anchor, although the
// first one ends at a CA the listener trusts for every tenant. The issuing CA
// is cross-signed by both, and the client presents both certificates of it.
func TestServiceCertificate_EveryVerifiedChainCountsOnAWiredListener(t *testing.T) {
	_, listenerCert, listenerKey := genCAWithKey(t, "listener-ca")
	anchorPEM, anchorCert, anchorKey := genCAWithKey(t, "acme-root")
	listenerCA, anchorCA := signingCA{listenerCert, listenerKey}, signingCA{anchorCert, anchorKey}

	issuerKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issuerTmpl := func(serial int64) *x509.Certificate {
		return &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: "acme-issuing-ca"},
			KeyUsage:              x509.KeyUsageCertSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
	}
	underListener := signCert(t, listenerCA, issuerTmpl(10), &issuerKey.PublicKey)
	underAnchor := signCert(t, anchorCA, issuerTmpl(11), &issuerKey.PublicKey)

	san, err := spiffe.ID{TrustDomain: "acme", Kind: spiffe.KindService, Name: "worker"}.URI()
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := signCert(t, signingCA{underAnchor, issuerKey}, &x509.Certificate{
		SerialNumber: big.NewInt(12),
		Subject:      pkix.Name{CommonName: "worker", OrganizationalUnit: []string{"acme"}},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{san},
	}, &leafKey.PublicKey)

	listenerRoots := x509.NewCertPool()
	listenerRoots.AddCert(listenerCert)
	cfg := baseConfig(t, listenerRoots)
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	server := signCert(t, listenerCA, &x509.Certificate{
		SerialNumber: big.NewInt(13),
		Subject:      pkix.Name{CommonName: "listener"},
		DNSNames:     []string{"listener"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, &serverKey.PublicKey)
	cfg.Certificates = []tls.Certificate{{Certificate: [][]byte{server.Raw}, PrivateKey: serverKey}}
	reg := newRegistry(t)
	registerAnchor(t, reg, "acme", anchorPEM)
	loginPEM, loginCert, _ := genCAWithKey(t, "acme-login-ca")
	pool := New()
	pool.SetKeyBProvider(&fakeCertProvider{
		pems:     [][]byte{loginPEM},
		registry: map[string]*x509.Certificate{"acme": loginCert},
	})
	pool.SetTrustAnchors(reg, listerOf("acme"))
	pool.Wire(cfg)
	rebuild(t, pool)

	state := acceptedState(t, cfg, listenerRoots, tls.Certificate{
		Certificate: [][]byte{leaf.Raw, underListener.Raw, underAnchor.Raw},
		PrivateKey:  leafKey,
	})
	if len(state.VerifiedChains) != 0 {
		t.Fatal("crypto/tls built the chains: the listener is not wired to the pool")
	}
	first, err := pool.VerifyPeerChain(t.Context(), state.PeerCertificates[0], state.PeerCertificates[1:])
	if err != nil {
		t.Fatal(err)
	}
	if !first[len(first)-1].Equal(listenerCert) {
		t.Fatal("the first verified chain does not end at the listener's CA: the test proves nothing")
	}

	store, err := serviceprincipal.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatal(err)
	}
	acme := tenant.WithTenantID(t.Context(), "acme")
	p, err := store.Create(acme, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindCertificate(acme, &serviceprincipal.BindCertificateRequest{ID: p.ID, Name: "worker", Issuer: auth.ServiceIssuer(underAnchor)}); err != nil {
		t.Fatal(err)
	}
	id, err := auth.NewMTLSAuthenticator(
		auth.WithIssuerVerifier(pool),
		auth.WithServiceCredentials(serviceprincipal.LoginLookup(store)),
	).Authenticate(auth.WithTLSState(t.Context(), &state))
	if err != nil {
		t.Fatalf("bound certificate refused: %v", err)
	}
	if got, ok := auth.ServiceLoginOf(id); !ok || got.PrincipalID != p.ID {
		t.Fatalf("logged in as %+v, want principal %s", id, p.ID)
	}
}

// acceptedState is the connection state a TLS listener serving cfg, whose own
// certificate is under serverCAs, reports for a client that presents cert.
func acceptedState(t *testing.T, cfg *tls.Config, serverCAs *x509.CertPool, cert tls.Certificate) tls.ConnectionState {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)

	type result struct {
		state tls.ConnectionState
		err   error
	}
	accepted := make(chan result, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			accepted <- result{err: err}
			return
		}
		defer func() { _ = conn.Close() }()
		tc := conn.(*tls.Conn)
		err = tc.HandshakeContext(ctx)
		accepted <- result{state: tc.ConnectionState(), err: err}
	}()

	dialer := &tls.Dialer{Config: &tls.Config{
		RootCAs:              serverCAs,
		ServerName:           "listener",
		MinVersion:           tls.VersionTLS13,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil },
	}}
	conn, err := dialer.DialContext(ctx, "tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	select {
	case got := <-accepted:
		if got.err != nil {
			t.Fatalf("server handshake: %v", got.err)
		}
		return got.state
	case <-ctx.Done():
		t.Fatal("the listener did not finish the handshake")
		return tls.ConnectionState{}
	}
}
