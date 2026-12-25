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

package service

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/certenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ---------------------------------------------------------------------------
// test infrastructure
// ---------------------------------------------------------------------------

// certEnrollmentFakeBarrier is a faithful AES-GCM seal.EncryptionBarrier, the
// same shape pkg/cert's own test file uses, reproduced here because that
// package's double is unexported to its _test.go file.
type certEnrollmentFakeBarrier struct {
	mu  sync.RWMutex
	key []byte
}

func newCertEnrollmentFakeBarrier(t *testing.T) *certEnrollmentFakeBarrier {
	t.Helper()
	key := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		t.Fatalf("generating a test barrier key: %v", err)
	}
	return &certEnrollmentFakeBarrier{key: key}
}

func (b *certEnrollmentFakeBarrier) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func (b *certEnrollmentFakeBarrier) Encrypt(plaintext []byte) ([]byte, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	gcm, err := b.gcm()
	if err != nil {
		return nil, err
	}
	// #nosec G407 -- cipher.NewGCMWithRandomNonce samples its own nonce and
	// prepends it; passing anything but nil here makes Seal panic.
	return gcm.Seal(nil, nil, plaintext, nil), nil
}

func (b *certEnrollmentFakeBarrier) Decrypt(ciphertext []byte) ([]byte, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	gcm, err := b.gcm()
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, nil, ciphertext, nil)
}

func (b *certEnrollmentFakeBarrier) IsSealed() bool { return false }

// newCertEnrollmentProvider returns a real, initialized DefaultCertProvider
// over a fresh in-memory store, issuing under the SPIFFE trust domain a node
// always gives its CA.
func newCertEnrollmentProvider(t *testing.T) cert.CertProvider {
	t.Helper()
	return newCertEnrollmentProviderOver(t, kvstoretest.NewGuardedMemoryStore())
}

// newCertEnrollmentProviderOver is newCertEnrollmentProvider over store.
func newCertEnrollmentProviderOver(t *testing.T, store kvstore.MultiGuardedBatchKVStore) cert.CertProvider {
	t.Helper()
	p := cert.NewDefaultProvider(store, newCertEnrollmentFakeBarrier(t),
		cert.WithTrustDomain(enrollmentTrustDomain))
	if err := p.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return p
}

// newCertEnrollmentUserStore returns a real user.UserServicer over a fresh
// in-memory store.
func newCertEnrollmentUserStore(t *testing.T) user.UserServicer {
	t.Helper()
	svc, err := user.NewStore(kvstore.NewMemoryKVStore(), dao.NewAtomicIncrementGenerator(1))
	if err != nil {
		t.Fatalf("user.NewStore: %v", err)
	}
	return svc
}

// createTestAccount creates an account with no email login key (certificate-
// only identities are a legitimate use, per CreateUserRequest.WithoutEmailLoginKey).
func createTestAccount(t *testing.T, users user.UserServicer, tenantID, username string) *user.User {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	u, err := users.CreateUser(ctx, &user.CreateUserRequest{
		Username:             username,
		TenantID:             tenantID,
		WithoutEmailLoginKey: true,
	})
	if err != nil {
		t.Fatalf("CreateUser(%s): %v", username, err)
	}
	return u
}

// failingAddBindingUsers wraps a real UserServicer, delegating every method
// except AddCertBinding -- which it faithfully fails, including against the
// real store's error contract for every OTHER call, so GetUserByUsername
// still resolves real accounts.
type failingAddBindingUsers struct {
	user.UserServicer
	err error
}

func (f *failingAddBindingUsers) AddCertBinding(ctx context.Context, userID uint64, thumbprint string, notAfterUnix int64) (*user.User, error) {
	return nil, f.err
}

// failingRevokeCertProvider wraps a real cert.CertProvider, delegating every
// method except RevokeCert, which it faithfully fails.
type failingRevokeCertProvider struct {
	cert.CertProvider
	err error
}

func (f *failingRevokeCertProvider) RevokeCert(ctx context.Context, serial string) (*cert.RevokeResult, error) {
	return nil, f.err
}

// ---------------------------------------------------------------------------
// test CA/certificate helpers for BYOC enrollment
// ---------------------------------------------------------------------------

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

var certEnrollmentSerial int64 = 5000

func nextCertEnrollmentSerial() *big.Int {
	certEnrollmentSerial++
	return big.NewInt(certEnrollmentSerial)
}

func newTestCAKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func newTestRoot(t *testing.T, cn string) *testCA {
	t.Helper()
	key := newTestCAKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          nextCertEnrollmentSerial(),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{cert: c, key: key}
}

// enrollmentTrustDomain is the SPIFFE trust domain these tests' CAs issue
// under; the provider refuses to issue a tenant credential without one.
const enrollmentTrustDomain = "qrdb.example.com"

// enrollmentLeafURIs is the SPIFFE ID SAN that agrees with a leaf naming cn in
// ou, which auth.TenantFromClientCert requires beside the OU.
func enrollmentLeafURIs(t *testing.T, cn, ou string) []*url.URL {
	t.Helper()
	uris, err := auth.TenantPrincipalURIs(enrollmentTrustDomain, ou, spiffe.KindUser, cn)
	if err != nil {
		t.Fatal(err)
	}
	return uris
}

func (ca *testCA) clientLeaf(t *testing.T, cn, ou string) *x509.Certificate {
	t.Helper()
	key := newTestCAKey(t)
	tmpl := &x509.Certificate{
		SerialNumber: nextCertEnrollmentSerial(),
		Subject:      pkix.Name{CommonName: cn, OrganizationalUnit: []string{ou}},
		URIs:         enrollmentLeafURIs(t, cn, ou),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func pemOf(c *x509.Certificate) []byte { return trustanchor.EncodePEM(c) }

// ---------------------------------------------------------------------------
// SignCertificate
// ---------------------------------------------------------------------------

func TestSignCertificate_BindsAnExistingAccount(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	acct := createTestAccount(t, users, "acme", "alice")
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	_, csrPEM, err := certtest.NewCSR("irrelevant-csr-subject")
	if err != nil {
		t.Fatal(err)
	}

	result, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: time.Hour})
	if err != nil {
		t.Fatalf("SignCertificate: %v", err)
	}
	if result.UserID != acct.ID || result.Username != "alice" || result.Thumbprint == "" {
		t.Fatalf("result = %+v, want it bound to %d/alice with a thumbprint", result, acct.ID)
	}

	got, err := users.GetUser(ctx, acct.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.CertBindings) != 1 {
		t.Fatalf("CertBindings = %v, want exactly one", got.CertBindings)
	}
	if got.CertBindings[0].NotAfter.Unix() != result.NotAfter.Unix() {
		t.Fatalf("binding NotAfter = %v, want %v", got.CertBindings[0].NotAfter, result.NotAfter)
	}
	certs, err := trustanchor.ParseCertificates(result.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	if !got.MatchesCert(certs[0]) {
		t.Fatal("the account does not match the certificate SignCertificate issued")
	}
}

func TestSignCertificate_RefusesANonexistentAccountSigningNothing(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	_, csrPEM, err := certtest.NewCSR("bob")
	if err != nil {
		t.Fatal(err)
	}

	var notFound *user.UserNotFoundError
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "bob", CSRPEM: csrPEM}); !errors.As(err, &notFound) {
		t.Fatalf("SignCertificate for a nonexistent account = %v, want *user.UserNotFoundError", err)
	}
	records, err := provider.ListCerts(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("a refused SignCertificate signed %d certificates, want 0", len(records))
	}
}

func TestSignCertificate_RefusesABadCSRBeforeAnyAccountLookup(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	// "nobody" has no account either, so a wrong error here would be
	// *user.UserNotFoundError -- distinguishing that from the CSR error
	// confirms the CSR is judged first.
	var invalidCSR *cert.InvalidCSRError
	_, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "nobody", CSRPEM: []byte("not a csr")})
	if !errors.As(err, &invalidCSR) {
		t.Fatalf("SignCertificate with a bad CSR = %v, want *cert.InvalidCSRError", err)
	}
}

func TestSignCertificate_RefusesAMissingCSR(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), newCertEnrollmentUserStore(t), nil)

	var field *CertEnrollmentFieldError
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice"}); !errors.As(err, &field) || field.Field != "csr_pem" {
		t.Fatalf("SignCertificate with no CSR = %v, want *CertEnrollmentFieldError{csr_pem}", err)
	}
	if _, err := svc.SignCertificate(ctx, nil); !errors.As(err, &field) || field.Field != "csr_pem" {
		t.Fatalf("SignCertificate(nil) = %v, want *CertEnrollmentFieldError{csr_pem}", err)
	}
}

func TestSignCertificate_RefusesANegativeTTL(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), newCertEnrollmentUserStore(t), nil)
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}

	var field *CertEnrollmentFieldError
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: -time.Hour}); !errors.As(err, &field) || field.Field != "ttl" {
		t.Fatalf("SignCertificate with a negative TTL = %v, want *CertEnrollmentFieldError{ttl}", err)
	}
}

func TestSignCertificate_NotConfiguredWithoutACertProvider(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(nil, newCertEnrollmentUserStore(t), nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: []byte("x")}); !errors.As(err, &notConfigured) || notConfigured.Capability != "certificate issuance" {
		t.Fatalf("SignCertificate without a cert provider = %v, want *CertEnrollmentNotConfiguredError{certificate issuance}", err)
	}
}

func TestSignCertificate_NotConfiguredWithoutUsers(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), nil, nil)
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM}); !errors.As(err, &notConfigured) || notConfigured.Capability != "user accounts" {
		t.Fatalf("SignCertificate without users configured = %v, want *CertEnrollmentNotConfiguredError{user accounts}", err)
	}
}

func TestSignCertificate_RevokesTheIssuedCertificateWhenBindingFails(t *testing.T) {
	ctx := context.Background()
	realUsers := newCertEnrollmentUserStore(t)
	createTestAccount(t, realUsers, "acme", "alice")
	users := &failingAddBindingUsers{UserServicer: realUsers, err: errors.New("binding boom")}
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}

	var bindingFailed *CertBindingFailedError
	_, err = svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM})
	if !errors.As(err, &bindingFailed) || bindingFailed.Serial == "" || bindingFailed.RevokeErr != nil {
		t.Fatalf("SignCertificate over a failing binding = %v, want *CertBindingFailedError naming a serial with no RevokeErr", err)
	}
	revoked, err := provider.IsRevoked(ctx, bindingFailed.Serial)
	if err != nil {
		t.Fatal(err)
	}
	if !revoked {
		t.Fatalf("serial %s was not revoked after its binding failed", bindingFailed.Serial)
	}
	if bindingFailed.Error() == "" || !errors.Is(bindingFailed, bindingFailed.Err) {
		t.Fatal("CertBindingFailedError does not describe or unwrap its cause")
	}
}

func TestSignCertificate_ReportsWhenRevocationAlsoFails(t *testing.T) {
	ctx := context.Background()
	realUsers := newCertEnrollmentUserStore(t)
	createTestAccount(t, realUsers, "acme", "alice")
	users := &failingAddBindingUsers{UserServicer: realUsers, err: errors.New("binding boom")}
	realProvider := newCertEnrollmentProvider(t)
	revokeErr := errors.New("revoke boom")
	provider := &failingRevokeCertProvider{CertProvider: realProvider, err: revokeErr}
	svc := NewCertEnrollmentService(provider, users, nil)

	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}

	var bindingFailed *CertBindingFailedError
	_, err = svc.SignCertificate(ctx, &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM})
	if !errors.As(err, &bindingFailed) || bindingFailed.Serial == "" || !errors.Is(bindingFailed.RevokeErr, revokeErr) {
		t.Fatalf("SignCertificate when revocation also fails = %v, want *CertBindingFailedError carrying RevokeErr", err)
	}
	if bindingFailed.Error() == "" {
		t.Fatal("CertBindingFailedError has empty text")
	}
}

// ---------------------------------------------------------------------------
// EnrollCertificate
// ---------------------------------------------------------------------------

func TestEnrollCertificate_VerifiesAgainstTenantAnchorsAndBinds(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	acct := createTestAccount(t, users, "acme", "alice")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	leaf := root.clientLeaf(t, "alice", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	result, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)})
	if err != nil {
		t.Fatalf("EnrollCertificate: %v", err)
	}
	if result.UserID != acct.ID || result.Thumbprint == "" || result.Serial != "" {
		t.Fatalf("result = %+v, want it bound to %d/alice with no serial (not issued by this cluster)", result, acct.ID)
	}
	got, err := users.GetUser(ctx, acct.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !got.MatchesCert(leaf) {
		t.Fatal("the account does not match the enrolled certificate")
	}
}

func TestEnrollCertificate_RefusesAnotherTenantsAnchor(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	acmeRoot, globexRoot := newTestRoot(t, "acme-root"), newTestRoot(t, "globex-root")
	if _, err := registry.Add(ctx, "acme", pemOf(acmeRoot.cert)); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Add(ctx, "globex", pemOf(globexRoot.cert)); err != nil {
		t.Fatal(err)
	}
	// Chains to globex's anchor, not acme's.
	leaf := globexRoot.clientLeaf(t, "alice", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	var untrusted *trustanchor.CertificateNotTrustedError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)}); !errors.As(err, &untrusted) {
		t.Fatalf("EnrollCertificate under another tenant's anchor = %v, want *trustanchor.CertificateNotTrustedError", err)
	}
}

func TestEnrollCertificate_RefusesAnIdentityMismatch(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	// Names mallory, not alice.
	leaf := root.clientLeaf(t, "mallory", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	var mismatch *certenroll.IdentityMismatchError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)}); !errors.As(err, &mismatch) {
		t.Fatalf("EnrollCertificate naming mallory for alice = %v, want *certenroll.IdentityMismatchError", err)
	}
}

func TestEnrollCertificate_RefusesANonexistentAccount(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	leaf := root.clientLeaf(t, "bob", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	var notFound *user.UserNotFoundError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "bob", CertPEM: pemOf(leaf)}); !errors.As(err, &notFound) {
		t.Fatalf("EnrollCertificate for a nonexistent account = %v, want *user.UserNotFoundError", err)
	}
}

func TestEnrollCertificate_RefusesAMissingCertPEM(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(nil, newCertEnrollmentUserStore(t), trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore()))
	var field *CertEnrollmentFieldError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice"}); !errors.As(err, &field) || field.Field != "cert_pem" {
		t.Fatalf("EnrollCertificate with no cert = %v, want *CertEnrollmentFieldError{cert_pem}", err)
	}
	if _, err := svc.EnrollCertificate(ctx, nil); !errors.As(err, &field) || field.Field != "cert_pem" {
		t.Fatalf("EnrollCertificate(nil) = %v, want *CertEnrollmentFieldError{cert_pem}", err)
	}
}

func TestEnrollCertificate_NotConfiguredWithoutAnchors(t *testing.T) {
	ctx := context.Background()
	svc := NewCertEnrollmentService(nil, newCertEnrollmentUserStore(t), nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: []byte("x")}); !errors.As(err, &notConfigured) || notConfigured.Capability != "trust anchors" {
		t.Fatalf("EnrollCertificate without anchors = %v, want *CertEnrollmentNotConfiguredError{trust anchors}", err)
	}
}

func TestEnrollCertificate_ReportsABindingFailureWithoutRevocation(t *testing.T) {
	ctx := context.Background()
	realUsers := newCertEnrollmentUserStore(t)
	createTestAccount(t, realUsers, "acme", "alice")
	users := &failingAddBindingUsers{UserServicer: realUsers, err: errors.New("binding boom")}
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	leaf := root.clientLeaf(t, "alice", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	var bindingFailed *CertBindingFailedError
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)}); !errors.As(err, &bindingFailed) || bindingFailed.Serial != "" {
		t.Fatalf("EnrollCertificate over a failing binding = %v, want *CertBindingFailedError with no serial (never revocable)", err)
	}
}

// ---------------------------------------------------------------------------
// Trust anchor verbs
// ---------------------------------------------------------------------------

func TestAddTrustAnchors_DelegatesAndRefusesWithoutAnchors(t *testing.T) {
	ctx := anchorCaller("acme", "acme-admin")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	svc := NewCertEnrollmentService(nil, nil, registry)
	root := newTestRoot(t, "root")

	added, err := svc.AddTrustAnchors(ctx, "acme", pemOf(root.cert))
	if err != nil || len(added) != 1 {
		t.Fatalf("AddTrustAnchors = %v, %v; want one anchor added", added, err)
	}

	unconfigured := NewCertEnrollmentService(nil, nil, nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := unconfigured.AddTrustAnchors(ctx, "acme", pemOf(root.cert)); !errors.As(err, &notConfigured) {
		t.Fatalf("AddTrustAnchors without anchors = %v, want *CertEnrollmentNotConfiguredError", err)
	}
}

func TestListTrustAnchors_DelegatesAndRefusesWithoutAnchors(t *testing.T) {
	ctx := anchorCaller("acme", "acme-admin")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	svc := NewCertEnrollmentService(nil, nil, registry)

	list, err := svc.ListTrustAnchors(ctx, "acme")
	if err != nil || len(list) != 1 {
		t.Fatalf("ListTrustAnchors = %v, %v; want one anchor", list, err)
	}

	unconfigured := NewCertEnrollmentService(nil, nil, nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := unconfigured.ListTrustAnchors(ctx, "acme"); !errors.As(err, &notConfigured) {
		t.Fatalf("ListTrustAnchors without anchors = %v, want *CertEnrollmentNotConfiguredError", err)
	}
}

func TestRemoveTrustAnchor_DelegatesAndRefusesWithoutAnchors(t *testing.T) {
	ctx := anchorCaller("acme", "acme-admin")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	svc := NewCertEnrollmentService(nil, nil, registry)

	if err := svc.RemoveTrustAnchor(ctx, "acme", trustanchor.Fingerprint(root.cert)); err != nil {
		t.Fatalf("RemoveTrustAnchor: %v", err)
	}
	var notFound *trustanchor.AnchorNotFoundError
	if err := svc.RemoveTrustAnchor(ctx, "acme", trustanchor.Fingerprint(root.cert)); !errors.As(err, &notFound) {
		t.Fatalf("removing it again = %v, want *trustanchor.AnchorNotFoundError (delegated, not swallowed)", err)
	}

	unconfigured := NewCertEnrollmentService(nil, nil, nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if err := unconfigured.RemoveTrustAnchor(ctx, "acme", "fp"); !errors.As(err, &notConfigured) {
		t.Fatalf("RemoveTrustAnchor without anchors = %v, want *CertEnrollmentNotConfiguredError", err)
	}
}

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

func TestWithEnrollmentClock_SetsTheClock(t *testing.T) {
	fixed := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	svc := NewCertEnrollmentService(nil, nil, nil, WithEnrollmentClock(func() time.Time { return fixed }))
	if got := svc.now(); !got.Equal(fixed) {
		t.Fatalf("now() = %v, want %v", got, fixed)
	}
}

func TestWithEnrollmentClock_NilLeavesTheDefault(t *testing.T) {
	svc := NewCertEnrollmentService(nil, nil, nil, WithEnrollmentClock(nil))
	if svc.now == nil || svc.now().IsZero() {
		t.Fatal("WithEnrollmentClock(nil) cleared the default clock")
	}
}

func TestWithEnrollmentTrustDomain_SetsTheTrustDomain(t *testing.T) {
	svc := NewCertEnrollmentService(nil, nil, nil, WithEnrollmentTrustDomain("qrdb.example.com"))
	if svc.trustDomain != "qrdb.example.com" {
		t.Fatalf("trustDomain = %q, want qrdb.example.com", svc.trustDomain)
	}
}

func TestWithEnrollmentTrustDomain_DefaultsToEmpty(t *testing.T) {
	svc := NewCertEnrollmentService(nil, nil, nil)
	if svc.trustDomain != "" {
		t.Fatalf("trustDomain = %q, want empty by default", svc.trustDomain)
	}
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

func TestCertEnrollmentErrors_DescribeAndUnwrap(t *testing.T) {
	if (&CertEnrollmentNotConfiguredError{Capability: "trust anchors"}).Error() == "" {
		t.Fatal("CertEnrollmentNotConfiguredError has empty text")
	}
	if (&CertEnrollmentFieldError{Field: "csr_pem"}).Error() == "" {
		t.Fatal("CertEnrollmentFieldError has empty text")
	}

	cause := errors.New("cause")
	revokeCause := errors.New("revoke cause")

	plain := &CertBindingFailedError{Err: cause}
	if plain.Error() == "" || !errors.Is(plain, cause) {
		t.Fatal("CertBindingFailedError without a serial misbehaves")
	}
	revoked := &CertBindingFailedError{Serial: "42", Err: cause}
	if revoked.Error() == "" {
		t.Fatal("CertBindingFailedError with a revoked serial has empty text")
	}
	revokeFailed := &CertBindingFailedError{Serial: "42", Err: cause, RevokeErr: revokeCause}
	if revokeFailed.Error() == "" {
		t.Fatal("CertBindingFailedError with a failed revocation has empty text")
	}
}

// Copyright (c) 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

var policyScope = []string{"certs:delegate", "kv:get", "kv:put"}

// newPolicyService is a delegation service whose CA also keeps the
// tenants' standing delegation policies, as the node wires it.
func newPolicyService(t *testing.T, opts ...CertEnrollmentOption) *CertEnrollmentService {
	t.Helper()
	return newPolicyServiceOver(t, newCertEnrollmentProvider(t), liveTenants{"acme": true}, opts...)
}

// newPolicyServiceOver is newPolicyService over the provider p, with
// tenants as its tenant registry.
func newPolicyServiceOver(t *testing.T, p cert.CertProvider, tenants TenantGetter, opts ...CertEnrollmentOption) *CertEnrollmentService {
	t.Helper()
	store, ok := any(p).(cert.DelegationPolicyStore)
	if !ok {
		t.Fatalf("%T keeps no delegation policies", p)
	}
	base := []CertEnrollmentOption{WithDelegationPolicyStore(store), WithEnrollmentTenants(tenants)}
	return NewCertEnrollmentService(p, nil, nil, append(base, opts...)...)
}

// liveTenants is a tenant registry holding exactly the tenants it maps to
// true; deleting one from it is a tenant deletion.
type liveTenants map[string]bool

func (l liveTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if !l[id] {
		return nil, &TenantNotFoundError{TenantID: id}
	}
	return &tenant.TenantInfo{ID: id}, nil
}

func billingPolicy() *DelegationPolicyRequest {
	return &DelegationPolicyRequest{Principal: "billing", Scope: slices.Clone(policyScope), TTL: 30 * time.Minute}
}

// servicePrincipalCtx is the node's in-process service principal, which
// holds the system tenant (Node.ServiceContext).
func servicePrincipalCtx(name string) context.Context {
	id := auth.NewServicePrincipal(name, tenantid.System, nil)
	return tenant.WithTenantID(auth.WithIdentity(context.Background(), id), tenantid.System)
}

func TestDelegationPolicy_CRUD(t *testing.T) {
	ring := audit.NewRingBuffer(16)
	svc := newPolicyService(t, WithEnrollmentAuditLogger(ring))
	admin := anchorCaller("acme", "alice")

	got, err := svc.PutDelegationPolicy(admin, billingPolicy())
	if err != nil || got.Tenant != "acme" || got.Principal != "billing" || !slices.Equal(got.Scope, policyScope) {
		t.Fatalf("PutDelegationPolicy = %+v, %v", got, err)
	}
	if ev := findEvent(ring.Snapshot(), ActionCertDelegationPolicyPut); ev == nil || ev.TenantID != "acme" || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("%s event = %+v", ActionCertDelegationPolicyPut, ev)
	}
	list, err := svc.ListDelegationPolicies(admin, "")
	if err != nil || len(list) != 1 || list[0].Principal != "billing" {
		t.Fatalf("ListDelegationPolicies = %+v, %v", list, err)
	}
	if err := svc.DeleteDelegationPolicy(admin, "", "billing"); err != nil {
		t.Fatalf("DeleteDelegationPolicy: %v", err)
	}
	if ev := findEvent(ring.Snapshot(), ActionCertDelegationPolicyDelete); ev == nil || ev.TenantID != "acme" {
		t.Fatalf("%s event = %+v", ActionCertDelegationPolicyDelete, ev)
	}
	var notFound *DelegationPolicyNotFoundError
	if err := svc.DeleteDelegationPolicy(admin, "", "billing"); !errors.As(err, &notFound) || notFound.Error() == "" {
		t.Fatalf("deleting it again: err = %v, want *DelegationPolicyNotFoundError", err)
	}
	var field *CertEnrollmentFieldError
	if err := svc.DeleteDelegationPolicy(admin, "", ""); !errors.As(err, &field) {
		t.Fatalf("delete with no principal: err = %v, want *CertEnrollmentFieldError", err)
	}
	if _, err := svc.PutDelegationPolicy(admin, nil); !errors.As(err, &field) {
		t.Fatalf("nil put: err = %v, want *CertEnrollmentFieldError", err)
	}
}

func TestDelegationPolicy_RefusesBadWriters(t *testing.T) {
	svc := newPolicyService(t)
	var cross *tenant.CrossTenantDeniedError
	req := billingPolicy()
	req.TenantID = "globex"
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), req); !errors.As(err, &cross) {
		t.Fatalf("another tenant's policy: err = %v, want *tenant.CrossTenantDeniedError", err)
	}
	var denied *DelegationDeniedError
	if _, err := svc.ListDelegationPolicies(servicePrincipalCtx("billing"), ""); !errors.As(err, &denied) {
		t.Fatalf("the system tenant listing: err = %v, want *DelegationDeniedError", err)
	}
	var reqErr *DelegationRequestError
	for name, mutate := range map[string]func(*DelegationPolicyRequest){
		"past the maximum lifetime": func(r *DelegationPolicyRequest) { r.TTL = delegation.MaxLifetime + time.Second },
		"a built-in role":           func(r *DelegationPolicyRequest) { r.Principal = "admin" },
		"an unknown permission":     func(r *DelegationPolicyRequest) { r.Scope = []string{"kv:levitate"} },
	} {
		r := billingPolicy()
		mutate(r)
		if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), r); !errors.As(err, &reqErr) {
			t.Fatalf("%s: err = %v, want *DelegationRequestError", name, err)
		}
	}
	var notConfigured *CertEnrollmentNotConfiguredError
	bare := newDelegationService(t)
	if _, err := bare.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); !errors.As(err, &notConfigured) {
		t.Fatalf("no policy store: err = %v, want *CertEnrollmentNotConfiguredError", err)
	}
	if _, err := bare.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)}); !errors.As(err, &notConfigured) {
		t.Fatalf("mint with no policy store: err = %v, want *CertEnrollmentNotConfiguredError", err)
	}
}

func TestMintDelegation_OnlyThePrincipal(t *testing.T) {
	svc := newPolicyService(t)
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	var denied *DelegationDeniedError
	var notFound *DelegationPolicyNotFoundError
	var field *CertEnrollmentFieldError
	csr := delegationCSR(t)
	if _, err := svc.MintDelegation(anchorCaller("acme", "alice"), &MintDelegationRequest{CSRPEM: csr}); !errors.As(err, &denied) {
		t.Fatalf("a tenant user minting: err = %v, want *DelegationDeniedError", err)
	}
	if _, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{CSRPEM: csr}); !errors.As(err, &denied) {
		t.Fatalf("the service principal naming no tenant: err = %v, want *DelegationDeniedError", err)
	}
	if _, err := svc.MintDelegation(servicePrincipalCtx("reports"), &MintDelegationRequest{TenantID: "acme", CSRPEM: csr}); !errors.As(err, &notFound) {
		t.Fatalf("a principal the policy does not name: err = %v, want *DelegationPolicyNotFoundError", err)
	}
	if _, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme"}); !errors.As(err, &field) {
		t.Fatalf("no CSR: err = %v, want *CertEnrollmentFieldError", err)
	}
	if _, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: []byte("not a csr")}); err == nil {
		t.Fatal("a malformed CSR was minted")
	}
	if _, err := NewCertEnrollmentService(nil, nil, nil).MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: csr}); err == nil {
		t.Fatal("minted with no CA")
	}
}

func TestMintDelegation_FailClosedOnAuditRefusal(t *testing.T) {
	svc := newPolicyService(t)
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	WithEnrollmentAuditLogger(&refusingLogger{})(svc)
	var gate *audit.GateError
	if got, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)}); got != nil || !errors.As(err, &gate) {
		t.Fatalf("mint with a refusing trail = %+v, %v; want *audit.GateError", got, err)
	}
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); !errors.As(err, &gate) {
		t.Fatalf("put with a refusing trail: err = %v, want *audit.GateError", err)
	}
	if err := svc.DeleteDelegationPolicy(anchorCaller("acme", "alice"), "", "billing"); !errors.As(err, &gate) {
		t.Fatalf("delete with a refusing trail: err = %v, want *audit.GateError", err)
	}
}

// TestDelegationPolicy_RecordsSitUnderTheConfinedPrefix is the drift test
// between pkg/cert's unexported prefixDelegationPolicy and the literal
// hardConfinedWholePrefixes reproduces: a policy pkg/cert writes must land
// under the prefix the embedded transport confines.
func TestDelegationPolicy_RecordsSitUnderTheConfinedPrefix(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	svc := newPolicyServiceOver(t, newCertEnrollmentProviderOver(t, store), liveTenants{"acme": true})
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	var keys []string
	if err := store.Scan(context.Background(), delegationPolicyConfinedPrefix, func(key string, _ []byte) error {
		keys = append(keys, key)
		return nil
	}); err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(keys) != 1 || !isHardConfinedKey(keys[0]) {
		t.Fatalf("policy records under %q = %v, want one confined record", delegationPolicyConfinedPrefix, keys)
	}
	if !slices.Contains(TenantKeyPrefixes("acme"), tenantDelegationPolicyPrefix("acme")) || !strings.HasPrefix(keys[0], tenantDelegationPolicyPrefix("acme")) {
		t.Fatalf("TenantKeyPrefixes(acme) does not reclaim %q", keys[0])
	}
}

// TestMintDelegation_RefusesADeletedTenant: a shared tenant's policy record
// that outlived the tenant's deletion never mints.
func TestMintDelegation_RefusesADeletedTenant(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	tenants := liveTenants{"acme": true}
	ring := audit.NewRingBuffer(16)
	svc := newPolicyServiceOver(t, newCertEnrollmentProviderOver(t, store), tenants, WithEnrollmentAuditLogger(ring))
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	delete(tenants, "acme")

	var gone *TenantNotFoundError
	issued, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)})
	if !errors.As(err, &gone) || gone.TenantID != "acme" || issued != nil {
		t.Fatalf("mint for a deleted tenant: issued %v, err = %v, want *TenantNotFoundError", issued, err)
	}
	for _, ev := range ring.Snapshot() {
		if ev.Action == ActionCertDelegationMint {
			t.Fatalf("a mint for a deleted tenant was audited: %+v", ev)
		}
	}
	if _, found, err := svc.policies.DelegationPolicy(context.Background(), "acme", "billing"); err != nil || !found {
		t.Fatalf("the surviving record: found %v, err %v; the refusal must not depend on its absence", found, err)
	}

	unwired := newPolicyServiceOver(t, newCertEnrollmentProviderOver(t, store), nil)
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := unwired.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)}); !errors.As(err, &notConfigured) {
		t.Fatalf("mint with no tenant registry: err = %v, want *CertEnrollmentNotConfiguredError", err)
	}
}

// failingTenants is a tenant registry whose every read fails with err.
type failingTenants struct{ err error }

func (f failingTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, f.err
}

// A registry read that fails is an outage, not a deletion: the mint is
// still refused, and the caller gets the cause, not a missing tenant.
func TestMintDelegation_ReportsATenantLookupFailure(t *testing.T) {
	store := kvstoretest.NewGuardedMemoryStore()
	if _, err := newPolicyServiceOver(t, newCertEnrollmentProviderOver(t, store), liveTenants{"acme": true}).
		PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	cause := errors.New("registry storage unavailable")
	ring := audit.NewRingBuffer(16)
	svc := newPolicyServiceOver(t, newCertEnrollmentProviderOver(t, store), failingTenants{err: cause}, WithEnrollmentAuditLogger(ring))

	var gone *TenantNotFoundError
	issued, err := svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)})
	if issued != nil || err == nil {
		t.Fatalf("mint over a failing registry: issued %v, err = %v, want a refusal", issued, err)
	}
	if errors.As(err, &gone) || errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("mint over a failing registry: err = %v, a lookup failure must not read as a missing tenant", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("mint over a failing registry: err = %v, want it to wrap %v", err, cause)
	}
	for _, ev := range ring.Snapshot() {
		if ev.Action == ActionCertDelegationMint {
			t.Fatalf("a mint over a failing registry was audited: %+v", ev)
		}
	}
}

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

// delegationScope is the scope these tests delegate.
var delegationScope = []string{string(permission.KVGet), string(permission.KVPut)}

// delegationCSR is a principal's CSR; its subject is ignored by issuance.
func delegationCSR(t *testing.T) []byte {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("ignored")
	if err != nil {
		t.Fatal(err)
	}
	return csrPEM
}

// billingRequest asks acme's CA to delegate delegationScope to billing.
func billingRequest(t *testing.T) *IssueDelegationRequest {
	t.Helper()
	return &IssueDelegationRequest{Principal: "billing", Scope: slices.Clone(delegationScope), CSRPEM: delegationCSR(t)}
}

func newDelegationService(t *testing.T, opts ...CertEnrollmentOption) *CertEnrollmentService {
	t.Helper()
	return NewCertEnrollmentService(newCertEnrollmentProvider(t), nil, nil, opts...)
}

func parseIssued(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("issued certificate is not PEM")
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestIssueDelegation_IssuesTheGrant: an acme admin's request yields a
// certificate from acme's CA carrying exactly the grant, named for the
// principal, for the delegation's default lifetime.
func TestIssueDelegation_IssuesTheGrant(t *testing.T) {
	for name, tenantID := range map[string]string{"implicit tenant": "", "explicit own tenant": "acme"} {
		t.Run(name, func(t *testing.T) {
			svc := newDelegationService(t)
			req := billingRequest(t)
			req.TenantID = tenantID

			got, err := svc.IssueDelegation(anchorCaller("acme", "alice"), req)
			if err != nil {
				t.Fatalf("IssueDelegation: %v", err)
			}
			if got.TenantID != "acme" || got.Principal != "billing" || !slices.Equal(got.Scope, delegationScope) || got.Serial == "" {
				t.Fatalf("issued = %+v", got)
			}
			leaf := parseIssued(t, got.CertPEM)
			g, ok, err := delegation.FromCertificate(leaf)
			if err != nil || !ok || g.Tenant != "acme" || g.Principal != "billing" || !slices.Equal(g.Scope, delegationScope) {
				t.Fatalf("certificate grant = %+v, %v, %v", g, ok, err)
			}
			if leaf.Subject.CommonName != auth.ServicePrincipalSubjectPrefix+"billing" {
				t.Fatalf("CN = %q", leaf.Subject.CommonName)
			}
			if life := leaf.NotAfter.Sub(leaf.NotBefore); life != delegation.DefaultLifetime {
				t.Fatalf("lifetime = %v, want %v", life, delegation.DefaultLifetime)
			}
			if !got.NotAfter.Equal(leaf.NotAfter) {
				t.Fatalf("NotAfter = %v, certificate says %v", got.NotAfter, leaf.NotAfter)
			}
		})
	}
}

// TestIssueDelegation_TTL: a lifetime up to delegation.MaxLifetime is the
// certificate's.
func TestIssueDelegation_TTL(t *testing.T) {
	for _, ttl := range []time.Duration{10 * time.Minute, delegation.MaxLifetime} {
		svc := newDelegationService(t)
		req := billingRequest(t)
		req.TTL = ttl
		got, err := svc.IssueDelegation(anchorCaller("acme", "alice"), req)
		if err != nil {
			t.Fatalf("IssueDelegation(%v): %v", ttl, err)
		}
		if leaf := parseIssued(t, got.CertPEM); leaf.NotAfter.Sub(leaf.NotBefore) != ttl {
			t.Fatalf("lifetime = %v, want %v", leaf.NotAfter.Sub(leaf.NotBefore), ttl)
		}
	}
}

// TestIssueDelegation_RefusesBadRequests: a request the tenant may not make
// is refused with a typed error before anything is audited or signed.
func TestIssueDelegation_RefusesBadRequests(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(r *IssueDelegationRequest)
		field  string
	}{
		"ttl above the limit":    {func(r *IssueDelegationRequest) { r.TTL = delegation.MaxLifetime + time.Second }, "ttl"},
		"negative ttl":           {func(r *IssueDelegationRequest) { r.TTL = -time.Minute }, "ttl"},
		"built-in role":          {func(r *IssueDelegationRequest) { r.Principal = permission.RoleAdmin }, "principal"},
		"invalid principal":      {func(r *IssueDelegationRequest) { r.Principal = "bill/ing" }, "grant"},
		"empty principal":        {func(r *IssueDelegationRequest) { r.Principal = "" }, "grant"},
		"empty scope":            {func(r *IssueDelegationRequest) { r.Scope = nil }, "grant"},
		"unregistered scope":     {func(r *IssueDelegationRequest) { r.Scope = []string{"kv:teleport"} }, "scope"},
		"one unregistered scope": {func(r *IssueDelegationRequest) { r.Scope = append(r.Scope, "kv:teleport") }, "scope"},
	} {
		t.Run(name, func(t *testing.T) {
			ring := audit.NewRingBuffer(16)
			svc := newDelegationService(t, WithEnrollmentAuditLogger(ring))
			req := billingRequest(t)
			tc.mutate(req)

			got, err := svc.IssueDelegation(anchorCaller("acme", "alice"), req)
			var reqErr *DelegationRequestError
			if got != nil || !errors.As(err, &reqErr) || reqErr.Field != tc.field {
				t.Fatalf("IssueDelegation = %+v, %v; want *DelegationRequestError on %q", got, err, tc.field)
			}
			if evs := ring.Snapshot(); len(evs) != 0 {
				t.Fatalf("a refused request was audited as an issuance: %+v", evs)
			}
		})
	}
}

// TestIssueDelegation_RefusesOtherTenantsAndTheSystem: a tenant delegates
// only its own authority, and the platform can never mint a delegation.
func TestIssueDelegation_RefusesOtherTenantsAndTheSystem(t *testing.T) {
	t.Run("another tenant", func(t *testing.T) {
		req := billingRequest(t)
		req.TenantID = "globex"
		_, err := newDelegationService(t).IssueDelegation(anchorCaller("acme", "alice"), req)
		var cross *tenant.CrossTenantDeniedError
		if !errors.As(err, &cross) {
			t.Fatalf("err = %v, want *tenant.CrossTenantDeniedError", err)
		}
	})
	for name, ctx := range map[string]context.Context{
		"system caller":     anchorCaller(tenantid.System, "root"),
		"no caller":         context.Background(),
		"system on request": anchorCaller(tenantid.System, "root"),
	} {
		t.Run(name, func(t *testing.T) {
			req := billingRequest(t)
			if name == "system on request" {
				req.TenantID = tenantid.System
			}
			_, err := newDelegationService(t).IssueDelegation(ctx, req)
			var denied *DelegationDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("err = %v, want *DelegationDeniedError", err)
			}
		})
	}
}

// TestIssueDelegation_RefusesMissingInputs: no CA, no request and no CSR are
// each refused by name; a CSR that does not parse is the CA's refusal.
func TestIssueDelegation_RefusesMissingInputs(t *testing.T) {
	ctx := anchorCaller("acme", "alice")
	var notConfigured *CertEnrollmentNotConfiguredError
	if _, err := NewCertEnrollmentService(nil, nil, nil).IssueDelegation(ctx, billingRequest(t)); !errors.As(err, &notConfigured) {
		t.Fatalf("no CA: err = %v, want *CertEnrollmentNotConfiguredError", err)
	}
	var field *CertEnrollmentFieldError
	for name, req := range map[string]*IssueDelegationRequest{
		"nil request": nil,
		"no csr":      {Principal: "billing", Scope: delegationScope},
	} {
		if _, err := newDelegationService(t).IssueDelegation(ctx, req); !errors.As(err, &field) || field.Field != "csr_pem" {
			t.Fatalf("%s: err = %v, want *CertEnrollmentFieldError on csr_pem", name, err)
		}
	}
	req := billingRequest(t)
	req.CSRPEM = []byte("not a csr")
	var badCSR *cert.InvalidCSRError
	if _, err := newDelegationService(t).IssueDelegation(ctx, req); !errors.As(err, &badCSR) {
		t.Fatalf("bad csr: err = %v, want *cert.InvalidCSRError", err)
	}
}

// TestIssueDelegation_Audited: issuance is recorded on the tenant's trail
// with the principal and scope it delegated, as the issuing caller.
func TestIssueDelegation_Audited(t *testing.T) {
	ring := audit.NewRingBuffer(16)
	svc := newDelegationService(t, WithEnrollmentAuditLogger(ring))
	if _, err := svc.IssueDelegation(anchorCaller("acme", "alice"), billingRequest(t)); err != nil {
		t.Fatalf("IssueDelegation: %v", err)
	}
	ev := findEvent(ring.Snapshot(), ActionCertDelegate)
	if ev == nil {
		t.Fatalf("no %s event; events = %+v", ActionCertDelegate, ring.Snapshot())
	}
	scope, _ := ev.Attributes["scope"].([]string)
	if ev.TenantID != "acme" || ev.Actor != "alice" || ev.Outcome != audit.OutcomeSuccess ||
		ev.Attributes["principal"] != "billing" || !slices.Equal(scope, delegationScope) {
		t.Fatalf("%s event = %+v", ActionCertDelegate, ev)
	}
}

// TestIssueDelegation_FailClosedOnAuditRefusal: a delegation whose gating
// record cannot be written is never signed.
func TestIssueDelegation_FailClosedOnAuditRefusal(t *testing.T) {
	svc := newDelegationService(t, WithEnrollmentAuditLogger(&refusingLogger{}))
	got, err := svc.IssueDelegation(anchorCaller("acme", "alice"), billingRequest(t))
	var gateErr *audit.GateError
	if got != nil || !errors.As(err, &gateErr) {
		t.Fatalf("IssueDelegation = %+v, %v; want *audit.GateError", got, err)
	}
}

// TestDelegationErrors_DescribeAndUnwrap: each error names what was refused,
// and a request error wraps the grant's own.
func TestDelegationErrors_DescribeAndUnwrap(t *testing.T) {
	inner := &delegation.GrantError{Field: "principal", Reason: "empty"}
	reqErr := &DelegationRequestError{Field: "grant", Reason: "invalid", Err: inner}
	if !errors.Is(reqErr, inner) || !strings.Contains(reqErr.Error(), "grant") || !strings.Contains(reqErr.Error(), inner.Error()) {
		t.Fatalf("DelegationRequestError = %q, does not describe or wrap %q", reqErr.Error(), inner.Error())
	}
	bare := &DelegationRequestError{Field: "ttl", Reason: "too long"}
	if bare.Unwrap() != nil || !strings.Contains(bare.Error(), "ttl") || !strings.Contains(bare.Error(), "too long") {
		t.Fatalf("DelegationRequestError = %q", bare.Error())
	}
	denied := &DelegationDeniedError{Reason: "the system tenant cannot delegate"}
	if !strings.Contains(denied.Error(), denied.Reason) {
		t.Fatalf("DelegationDeniedError = %q", denied.Error())
	}
}

// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// countingClientTrust records every Refresh, answering err.
type countingClientTrust struct {
	calls int
	err   error
}

func (c *countingClientTrust) Refresh(context.Context) error {
	c.calls++
	return c.err
}

var _ ClientTrustRefresher = (*countingClientTrust)(nil)

// TestSignCertificate_SettlesClientTrustBeforeAnswering proves an issued
// certificate is answered only after this node's client trust is brought up
// to date: the issuance may have brought the tenant's login CA into use, and
// the caller's next handshake presents the certificate.
func TestSignCertificate_SettlesClientTrustBeforeAnswering(t *testing.T) {
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	trust := &countingClientTrust{}
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), users, nil, WithEnrollmentClientTrust(trust))

	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SignCertificate(context.Background(), &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: time.Hour}); err != nil {
		t.Fatalf("SignCertificate: %v", err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
}

// TestSignCertificate_RefusalSettlesNoClientTrust proves a refused issuance
// costs no trust rebuild: no certificate is answered.
func TestSignCertificate_RefusalSettlesNoClientTrust(t *testing.T) {
	trust := &countingClientTrust{}
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), newCertEnrollmentUserStore(t), nil, WithEnrollmentClientTrust(trust))

	_, csrPEM, err := certtest.NewCSR("bob")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SignCertificate(context.Background(), &SignCertificateRequest{TenantID: "acme", Username: "bob", CSRPEM: csrPEM}); err == nil {
		t.Fatal("SignCertificate for a nonexistent account succeeded")
	}
	if trust.calls != 0 {
		t.Fatalf("a refused issuance settled client trust %d times, want 0", trust.calls)
	}
}

// TestSignCertificate_ClientTrustFailureStillAnswers proves a failed trust
// rebuild does not fail an issuance already committed: the pool's periodic
// rebuild admits the certificate.
func TestSignCertificate_ClientTrustFailureStillAnswers(t *testing.T) {
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	trust := &countingClientTrust{err: errors.New("rebuild failed")}
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), users, nil, WithEnrollmentClientTrust(trust))

	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.SignCertificate(context.Background(), &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM})
	if err != nil || result == nil || len(result.CertPEM) == 0 {
		t.Fatalf("SignCertificate with a failing trust rebuild = %v, %v; want the certificate", result, err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
}

// TestEnrollCertificate_SettlesClientTrustBeforeAnswering proves an enrolled
// certificate is answered after client trust is brought up to date: the
// anchor it chains to was announced to the handshake asynchronously.
func TestEnrollCertificate_SettlesClientTrustBeforeAnswering(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	trust := &countingClientTrust{}
	svc := NewCertEnrollmentService(nil, users, registry, WithEnrollmentClientTrust(trust))

	leaf := root.clientLeaf(t, "alice", "acme")
	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)}); err != nil {
		t.Fatalf("EnrollCertificate: %v", err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
}

// TestWithEnrollmentClientTrust_NilLeavesTheHandshakeToThePool proves the
// default service settles nothing and still answers.
func TestWithEnrollmentClientTrust_NilLeavesTheHandshakeToThePool(t *testing.T) {
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	svc := NewCertEnrollmentService(newCertEnrollmentProvider(t), users, nil, WithEnrollmentClientTrust(nil))
	if svc.clientTrust != nil {
		t.Fatal("WithEnrollmentClientTrust(nil) set a refresher")
	}

	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SignCertificate(context.Background(), &SignCertificateRequest{TenantID: "acme", Username: "alice", CSRPEM: csrPEM}); err != nil {
		t.Fatalf("SignCertificate: %v", err)
	}
}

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

// findEvent returns the last event in evs with the given action, or nil.
func findEvent(evs []audit.AuditEvent, action string) *audit.AuditEvent {
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Action == action {
			return &evs[i]
		}
	}
	return nil
}

// TestCertEnrollmentService_SignCertificate_EmitsCertIssue pins the owner
// ruling: SignCertificate emits cert.issue on the compliance trail, keyed
// by the AFFECTED tenant (the request's own, never the caller's unless they
// are the same).
func TestCertEnrollmentService_SignCertificate_EmitsCertIssue(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	ring := audit.NewRingBuffer(16)
	svc := NewCertEnrollmentService(provider, users, nil, WithEnrollmentAuditLogger(ring))

	createTestAccount(t, users, "acme", "alice")
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.SignCertificate(ctx, &SignCertificateRequest{
		TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: time.Hour,
	}); err != nil {
		t.Fatalf("SignCertificate: %v", err)
	}

	evs := ring.Snapshot()
	ev := findEvent(evs, ActionCertIssue)
	if ev == nil {
		t.Fatalf("no %s event recorded; events = %+v", ActionCertIssue, evs)
	}
	if ev.TenantID != "acme" {
		t.Fatalf("cert.issue TenantID = %q, want acme", ev.TenantID)
	}
	if ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("cert.issue Outcome = %q, want success", ev.Outcome)
	}
}

// TestCertEnrollmentService_EnrollCertificate_EmitsCertEnroll mirrors the
// issue test for the bring-your-own path.
func TestCertEnrollmentService_EnrollCertificate_EmitsCertEnroll(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	createTestAccount(t, users, "acme", "alice")
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	leaf := root.clientLeaf(t, "alice", "acme")
	ring := audit.NewRingBuffer(16)
	svc := NewCertEnrollmentService(nil, users, registry, WithEnrollmentAuditLogger(ring))

	if _, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "alice", CertPEM: pemOf(leaf)}); err != nil {
		t.Fatalf("EnrollCertificate: %v", err)
	}

	evs := ring.Snapshot()
	ev := findEvent(evs, ActionCertEnroll)
	if ev == nil {
		t.Fatalf("no %s event recorded; events = %+v", ActionCertEnroll, evs)
	}
	if ev.TenantID != "acme" || ev.Outcome != audit.OutcomeSuccess {
		t.Fatalf("cert.enroll event = %+v, want tenant acme, outcome success", ev)
	}
}

// TestCertEnrollmentService_SignCertificate_FailClosedOnAuditRefusal pins
// the audit failure policy: under the default (fail-closed), an issuance
// whose GATING record cannot be written is refused and nothing is signed.
func TestCertEnrollmentService_SignCertificate_FailClosedOnAuditRefusal(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil, WithEnrollmentAuditLogger(&refusingLogger{}))

	createTestAccount(t, users, "acme", "alice")
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.SignCertificate(ctx, &SignCertificateRequest{
		TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: time.Hour,
	})
	var gateErr *audit.GateError
	if !errors.As(err, &gateErr) {
		t.Fatalf("SignCertificate over a refusing trail = %v, want *audit.GateError", err)
	}
}

// refusingLogger is an audit.AuditLogger whose Emit always fails, as a
// full disk would.
type refusingLogger struct{}

func (r *refusingLogger) Emit(context.Context, audit.AuditEvent) error {
	return errors.New("audit sink unavailable")
}
func (r *refusingLogger) Query(context.Context, audit.Filter) (*audit.Page, error) {
	return nil, errors.New("audit sink unavailable")
}
func (r *refusingLogger) Close() error { return nil }

var _ audit.AuditLogger = (*refusingLogger)(nil)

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

// anchorCaller is the context the auth middleware builds for subject of
// tenantID: the identity, and the tenant bound from it.
func anchorCaller(tenantID, subject string) context.Context {
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: subject, TenantID: tenantID})
	return tenant.WithTenantID(ctx, tenantID)
}

func caPEM(t *testing.T, cn string) []byte {
	t.Helper()
	p, err := certtest.NewCAPEM(cn)
	if err != nil {
		t.Fatalf("NewCAPEM: %v", err)
	}
	return p
}

// TestCertEnrollmentService_TrustAnchorsAreConfinedToTheCallersTenant: an
// anchor decides which certificates log in to its tenant, so the service --
// the one place every transport reaches -- refuses a caller acting on another
// tenant's anchors, whatever gate the transport did or did not apply first.
func TestCertEnrollmentService_TrustAnchorsAreConfinedToTheCallersTenant(t *testing.T) {
	anchors := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	svc := NewCertEnrollmentService(nil, nil, anchors)
	seeded, err := anchors.Add(context.Background(), "globex", caPEM(t, "globex-root"))
	if err != nil {
		t.Fatalf("seed globex: %v", err)
	}

	for _, caller := range []context.Context{anchorCaller("acme", "acme-admin"), anchorCaller(tenantid.System, "platform-op")} {
		var denied *tenant.CrossTenantDeniedError
		if _, err := svc.AddTrustAnchors(caller, "globex", caPEM(t, "rogue")); !errors.As(err, &denied) {
			t.Fatalf("add to another tenant: err = %v, want *tenant.CrossTenantDeniedError", err)
		}
		if _, err := svc.ListTrustAnchors(caller, "globex"); !errors.As(err, &denied) {
			t.Fatalf("list another tenant: err = %v, want *tenant.CrossTenantDeniedError", err)
		}
		if err := svc.RemoveTrustAnchor(caller, "globex", seeded[0].Fingerprint); !errors.As(err, &denied) {
			t.Fatalf("remove from another tenant: err = %v, want *tenant.CrossTenantDeniedError", err)
		}
	}
	left, err := anchors.List(context.Background(), "globex")
	if err != nil || len(left) != 1 || left[0].Fingerprint != seeded[0].Fingerprint {
		t.Fatalf("globex's anchors after the refusals = %v, %v; want only the seeded one", left, err)
	}
}

func TestCertEnrollmentService_TrustAnchorsActOnTheCallersOwnTenant(t *testing.T) {
	anchors := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	svc := NewCertEnrollmentService(nil, nil, anchors)
	acme := anchorCaller("acme", "acme-admin")

	// Naming the own tenant and naming none are the same request.
	added, err := svc.AddTrustAnchors(acme, "acme", caPEM(t, "acme-root"))
	if err != nil || len(added) != 1 {
		t.Fatalf("add own: %v, %v", added, err)
	}
	if _, err := svc.AddTrustAnchors(acme, "", caPEM(t, "acme-second")); err != nil {
		t.Fatalf("add with no tenant named: %v", err)
	}
	listed, err := svc.ListTrustAnchors(acme, "")
	if err != nil || len(listed) != 2 {
		t.Fatalf("list own = %v, %v; want 2", listed, err)
	}
	if err := svc.RemoveTrustAnchor(acme, "acme", added[0].Fingerprint); err != nil {
		t.Fatalf("remove own: %v", err)
	}
	if listed, _ := svc.ListTrustAnchors(acme, "acme"); len(listed) != 1 {
		t.Fatalf("after remove: %v", listed)
	}
}

// TestCertTargetGuard_RefusesSOAndOwnerTargets is the security review's
// probe (TestSecReviewProbe_IssueForPrivilegedTargets), turned into a
// permanent regression: an acme Admin with certs:issue cannot obtain a
// certificate for an account holding acme's SO role, and a system Admin
// cannot obtain one for the system tenant's Owner account either. Neither
// case grants an exception -- that is reserved for an Owner CALLER acting on
// an Owner target, exercised separately below.
func TestCertTargetGuard_RefusesSOAndOwnerTargets(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	cases := []struct {
		name, tenant, username, roleName string
	}{
		{"acme Admin targeting acme's SO", "acme", "acme-so", role.RoleNameSO},
		{"system Admin targeting system's Owner", "system", "owner-account", role.RoleNameOwner},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := users.CreateUser(ctx, &user.CreateUserRequest{
				Username: c.username, TenantID: c.tenant, WithoutEmailLoginKey: true,
				RoleIDs: []string{role.SystemRoleID(c.tenant, c.roleName)},
			}); err != nil {
				t.Fatalf("create %s: %v", c.username, err)
			}
			_, csrPEM, err := certtest.NewCSR("attacker")
			if err != nil {
				t.Fatal(err)
			}
			// No identity on ctx: a caller with no recognized Owner grant,
			// exactly like an Admin whose certs:issue permission carries no
			// role information the guard would honor.
			res, err := svc.SignCertificate(ctx, &SignCertificateRequest{
				TenantID: c.tenant, Username: c.username, CSRPEM: csrPEM, TTL: time.Hour,
			})
			var refused *CertTargetRefusedError
			if !errors.As(err, &refused) {
				t.Fatalf("SignCertificate for %s/%s (role %s) = %v, %v; want *CertTargetRefusedError", c.tenant, c.username, c.roleName, res, err)
			}
			if refused.Error() == "" {
				t.Fatal("empty error text")
			}
		})
	}
}

// TestCertTargetGuard_OwnerCallerMayTargetOwner is the one exception the
// owner ruling carves out: an Owner caller may obtain a certificate for an
// Owner account of its own tenant.
func TestCertTargetGuard_OwnerCallerMayTargetOwner(t *testing.T) {
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	ctx := context.Background()
	if _, err := users.CreateUser(ctx, &user.CreateUserRequest{
		Username: "owner-account", TenantID: "system", WithoutEmailLoginKey: true,
		RoleIDs: []string{role.SystemRoleID("system", role.RoleNameOwner)},
	}); err != nil {
		t.Fatalf("create owner-account: %v", err)
	}
	_, csrPEM, err := certtest.NewCSR("owner-account")
	if err != nil {
		t.Fatal(err)
	}

	ownerCtx := auth.WithIdentity(ctx, &auth.Identity{
		Subject:  "owner-account",
		TenantID: "system",
		Roles:    []string{role.SystemRoleID("system", role.RoleNameOwner)},
	})
	res, err := svc.SignCertificate(ownerCtx, &SignCertificateRequest{
		TenantID: "system", Username: "owner-account", CSRPEM: csrPEM, TTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("Owner caller targeting the Owner account = %v, want success", err)
	}
	if res.Username != "owner-account" {
		t.Fatalf("issued for %q, want owner-account", res.Username)
	}
}

// TestCertTargetGuard_AdminMayStillTargetOrdinaryAccounts confirms the guard
// is scoped to SO/Owner only: an Admin -- no identity recognized as Owner --
// still obtains certificates for an ordinary account of its tenant, exactly
// as before this guard existed.
func TestCertTargetGuard_AdminMayStillTargetOrdinaryAccounts(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	provider := newCertEnrollmentProvider(t)
	svc := NewCertEnrollmentService(provider, users, nil)

	createTestAccount(t, users, "acme", "alice")
	_, csrPEM, err := certtest.NewCSR("alice")
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.SignCertificate(ctx, &SignCertificateRequest{
		TenantID: "acme", Username: "alice", CSRPEM: csrPEM, TTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("SignCertificate for an ordinary account = %v, want success", err)
	}
	if res.Username != "alice" {
		t.Fatalf("issued for %q, want alice", res.Username)
	}
}

// TestCertTargetGuard_RefusesEnrollForSOTarget confirms the guard applies to
// EnrollCertificate as well as SignCertificate: a bring-your-own certificate
// that would otherwise verify and bind is still refused when the account it
// names holds the tenant's SO role.
func TestCertTargetGuard_RefusesEnrollForSOTarget(t *testing.T) {
	ctx := context.Background()
	users := newCertEnrollmentUserStore(t)
	if _, err := users.CreateUser(ctx, &user.CreateUserRequest{
		Username: "acme-so", TenantID: "acme", WithoutEmailLoginKey: true,
		RoleIDs: []string{role.SystemRoleID("acme", role.RoleNameSO)},
	}); err != nil {
		t.Fatalf("create acme-so: %v", err)
	}
	registry := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	root := newTestRoot(t, "acme-root")
	if _, err := registry.Add(ctx, "acme", pemOf(root.cert)); err != nil {
		t.Fatal(err)
	}
	leaf := root.clientLeaf(t, "acme-so", "acme")
	svc := NewCertEnrollmentService(nil, users, registry)

	_, err := svc.EnrollCertificate(ctx, &EnrollCertificateRequest{TenantID: "acme", Username: "acme-so", CertPEM: pemOf(leaf)})
	var refused *CertTargetRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("EnrollCertificate for acme's SO = %v, want *CertTargetRefusedError", err)
	}
}
