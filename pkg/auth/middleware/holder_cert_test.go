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

package middleware

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// mintHolderCert issues a self-signed leaf CN=cn with the given OUs, each in
// its own RDN so their order survives encoding, and the SPIFFE ID SAN agreeing
// with the first, the tenant OU (authtest.ClientSPIFFEURI).
func mintHolderCert(t *testing.T, cn string, ous ...string) certKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	name := pkix.Name{CommonName: cn}
	for _, ou := range ous {
		name.ExtraNames = append(name.ExtraNames, pkix.AttributeTypeAndValue{Type: []int{2, 5, 4, 11}, Value: ou})
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      name,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	if len(ous) > 0 {
		tmpl.URIs = []*url.URL{authtest.ClientSPIFFEURI(t, ous[0], cn)}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	return certKey{cert: cert, key: key}
}

// TestAuthenticate_HolderCertificateIsNeverAUserLogin is the defence in depth
// behind the ceremony CA: the system tenant's "admin" exists, holds roles and
// has no enrolled certificate binding -- the default posture admits any
// certificate naming it. An officer certificate the ceremony CA issued under
// that name (CN=admin, OU=[system, custodian]) must still not become that
// user: it authenticates with no roles, and so reaches only the
// identity-gated ceremony surface.
func TestAuthenticate_HolderCertificateIsNeverAUserLogin(t *testing.T) {
	svc := newRealUserStore(t)
	u := createUser(t, svc, tenantid.System, "admin", []string{"admin-role"})
	// go-qrdb#548: a holder is never an account, so auth.mtls_binding_policy
	// -- which names an ACCOUNT's certificate enrolment -- does not reach it;
	// this runs under the default "required" to prove that directly, with no
	// explicit override.
	m := mtlsMiddleware(svc)

	for _, profile := range []string{holderprofile.Custodian, holderprofile.SecurityOfficer} {
		holder := mintHolderCert(t, "admin", tenantid.System, profile)
		_, identity, err := m.authenticate(mtlsContext(holder))
		if err != nil {
			t.Fatalf("%s: holder certificate refused outright: %v", profile, err)
		}
		if len(identity.Roles) != 0 {
			t.Fatalf("%s: a holder certificate named admin authenticated with admin's roles %v", profile, identity.Roles)
		}
		if !auth.IsHolderIdentity(identity) {
			t.Fatalf("%s: identity not marked as a holder: %+v", profile, identity.Metadata)
		}
	}

	// The control: the same name without a holder profile is the user --
	// enrolled here (unlike the holder certs above) because this certificate
	// names a real account, and "required" means exactly that account's
	// certificate enrolment: without a binding this leg would be refused for
	// the ordinary reason TestCheckCertBinding_* already covers, which is not
	// what this test is about.
	control := mintHolderCert(t, "admin", tenantid.System)
	enroll(t, svc, u.ID, control)
	_, identity, err := m.authenticate(mtlsContext(control))
	if err != nil {
		t.Fatalf("user certificate refused: %v", err)
	}
	if len(identity.Roles) != 1 || auth.IsHolderIdentity(identity) {
		t.Fatalf("user certificate identity = %+v, want admin's roles and no holder mark", identity)
	}
}

// TestAuthenticate_LegacyHolderLayoutIsAHolderToo: a certificate issued before
// the ceremony CA set the tenant carries the profile as its FIRST OU. It is a
// holder certificate in any position.
func TestAuthenticate_LegacyHolderLayoutIsAHolderToo(t *testing.T) {
	svc := newRealUserStore(t)
	createUser(t, svc, holderprofile.Custodian, "admin", []string{"admin-role"})
	// Same reasoning as TestAuthenticate_HolderCertificateIsNeverAUserLogin:
	// a holder is never an account, so this runs under the default "required"
	// too, with no explicit override.
	m := mtlsMiddleware(svc)

	_, identity, err := m.authenticate(mtlsContext(mintHolderCert(t, "admin", holderprofile.Custodian)))
	if err != nil {
		t.Fatalf("legacy holder certificate refused outright: %v", err)
	}
	if len(identity.Roles) != 0 || !auth.IsHolderIdentity(identity) {
		t.Fatalf("legacy holder identity = %+v; want no roles and the holder mark", identity)
	}
}
