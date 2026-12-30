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

package auth

import (
	"context"
	"crypto/x509"
	"errors"
	"testing"
)

// chainingIssuerVerifier is a fakeIssuerVerifier that also builds the chain of
// a presented leaf, from the CAs of its registry.
type chainingIssuerVerifier struct {
	fakeIssuerVerifier
}

func (v *chainingIssuerVerifier) VerifyPeerChain(_ context.Context, leaf *x509.Certificate, _ []*x509.Certificate) ([]*x509.Certificate, error) {
	for _, ca := range v.registry {
		if leaf.CheckSignatureFrom(ca) == nil {
			return []*x509.Certificate{leaf, ca}, nil
		}
	}
	return nil, &fakeIssuerNotTrustedError{}
}

func TestMTLSAuthenticator_VerifyClientCertificate(t *testing.T) {
	ca, caKey := testCA(t, "tenant-a-key-b")
	strangerCA, strangerKey := testCA(t, "stranger")
	leaf := testLeafSignedBy(t, ca, caKey, "alice", []string{"a"})
	stranger := testLeafSignedBy(t, strangerCA, strangerKey, "alice", []string{"a"})
	authn := NewMTLSAuthenticator(WithIssuerVerifier(&chainingIssuerVerifier{
		fakeIssuerVerifier{registry: map[string]*x509.Certificate{"a": ca}},
	}))
	ctx := context.Background()

	if err := authn.VerifyClientCertificate(ctx, "a", []*x509.Certificate{leaf}); err != nil {
		t.Fatalf("a certificate of the tenant: %v", err)
	}
	if err := authn.VerifyClientCertificate(ctx, "a", []*x509.Certificate{stranger}); err == nil {
		t.Fatal("a certificate of a CA the node does not trust was admitted")
	}

	for name, tc := range map[string]struct {
		tenant string
		chain  []*x509.Certificate
		want   error
	}{
		"empty chain":             {"a", nil, ErrNoPeerCertificate},
		"no tenant":               {"", []*x509.Certificate{leaf}, ErrNoExpectedTenant},
		"nil certificate":         {"a", []*x509.Certificate{leaf, nil}, ErrInvalidCertificate},
		"unparseable certificate": {"a", []*x509.Certificate{leaf, {Raw: []byte("no DER")}}, ErrInvalidCertificate},
	} {
		t.Run(name, func(t *testing.T) {
			if err := authn.VerifyClientCertificate(ctx, tc.tenant, tc.chain); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestMTLSAuthenticator_VerifyClientCertificate_OtherTenant(t *testing.T) {
	ca, caKey := testCA(t, "tenant-a-key-b")
	leaf := testLeafSignedBy(t, ca, caKey, "alice", []string{"a"})
	authn := NewMTLSAuthenticator(WithIssuerVerifier(&chainingIssuerVerifier{
		fakeIssuerVerifier{registry: map[string]*x509.Certificate{"a": ca}},
	}))

	err := authn.VerifyClientCertificate(context.Background(), "b", []*x509.Certificate{leaf})
	var tenantErr *CertificateTenantError
	if !errors.As(err, &tenantErr) {
		t.Fatalf("got %T (%v), want *CertificateTenantError", err, err)
	}
	other, ok := tenantErr.Err.(*OtherTenantError)
	if !ok || other.TenantID != "a" || other.Expected != "b" {
		t.Fatalf("cause = %#v, want tenant a, expected b", tenantErr.Err)
	}
	if got, want := other.Error(), `certificate belongs to tenant "a", not "b"`; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}
