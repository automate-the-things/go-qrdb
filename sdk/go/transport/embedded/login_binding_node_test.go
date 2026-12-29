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

//go:build !integration

package embedded_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// clientCertificate is a throwaway self-signed client certificate. No key
// material leaves the test.
func clientCertificate(t *testing.T, cn string) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return parsed
}

// certificateLogin runs a whole mtls ceremony over a connection whose verified
// peer certificate is peer.
func (h *loginHost) certificateLogin(t *testing.T, peer *x509.Certificate) (*transport.FinishLoginResponse, error) {
	t.Helper()
	ctx := auth.WithTLSState(context.Background(), &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{peer},
		VerifiedChains:   [][]*x509.Certificate{{peer}},
	})
	client := h.node.Client().Login()
	begun, err := client.BeginLogin(ctx, transport.BeginLoginRequest{TenantID: loginTenant, Type: transport.FactorTypeMTLS})
	require.NoError(t, err)
	key := sha256.Sum256(peer.RawSubjectPublicKeyInfo)
	return client.FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begun.SessionID, Type: transport.FactorTypeMTLS, LookupKey: key[:],
	})
}

// requireSignsIn runs an mtls ceremony with peer and requires a session of the
// account.
func (h *loginHost) requireSignsIn(t *testing.T, userID uint64, peer *x509.Certificate) {
	t.Helper()
	issued := h.issuer.issuedCount()
	finished, err := h.certificateLogin(t, peer)
	require.NoError(t, err)
	require.NotEmpty(t, finished.Bearer)
	require.Equal(t, loginTenant, finished.Identity.TenantID)
	require.Equal(t, auth.UserSubject(userID), finished.Identity.Subject)
	require.Equal(t, issued+1, h.issuer.issuedCount())
}

// requireNoSignIn runs an mtls ceremony with peer and requires the refusal of a
// key no account holds, with no session issued.
func (h *loginHost) requireNoSignIn(t *testing.T, peer *x509.Certificate) {
	t.Helper()
	issued := h.issuer.issuedCount()
	_, err := h.certificateLogin(t, peer)
	var notFound *transport.FactorNotFoundError
	require.ErrorAs(t, err, &notFound)
	require.Equal(t, issued, h.issuer.issuedCount(), "a refused ceremony reached the session issuer")
}

// certificateFactors returns the account's active mtls factors by id.
func (h *loginHost) certificateFactors(t *testing.T, userID uint64) map[string]*auth.AuthFactor {
	t.Helper()
	listed, err := h.node.UserAuthFactorService().List(loginTenantContext(), userID)
	require.NoError(t, err)
	return onlyCertificateFactors(listed)
}

func onlyCertificateFactors(listed []*auth.AuthFactor) map[string]*auth.AuthFactor {
	found := map[string]*auth.AuthFactor{}
	for _, f := range listed {
		if f.Type == auth.AuthFactorMTLS && f.IsActive() {
			found[f.ID] = f
		}
	}
	return found
}

// requireCertificateFactor requires that the account's one active mtls factor
// is the factor of peer's key and expires at notAfter; 0 is no expiry.
func (h *loginHost) requireCertificateFactor(t *testing.T, userID uint64, peer *x509.Certificate, notAfter int64) {
	t.Helper()
	factors := h.certificateFactors(t, userID)
	require.Len(t, factors, 1)
	factor := factors[certificateFactorID(peer)]
	require.NotNil(t, factor, "the account's mtls factor is not the one of the bound key")
	require.Equal(t, userID, factor.UserID)
	key := sha256.Sum256(peer.RawSubjectPublicKeyInfo)
	require.Equal(t, key[:], factor.SPKICredential)
	if notAfter == 0 {
		require.Nil(t, factor.ExpiresAt)
		return
	}
	require.NotNil(t, factor.ExpiresAt)
	require.Equal(t, notAfter, factor.ExpiresAt.Unix())
}

func certificateFactorID(peer *x509.Certificate) string {
	return "mtls-" + user.ComputeSPKIThumbprint(peer)
}

func loginTenantContext() context.Context {
	return tenant.WithTenantID(context.Background(), loginTenant)
}

// bind binds peer's key to the account until notAfter; 0 is no expiry.
func (h *loginHost) bind(t *testing.T, userID uint64, peer *x509.Certificate, notAfter int64) {
	t.Helper()
	_, err := h.node.Services().User.AddCertBinding(loginTenantContext(), userID, user.ComputeSPKIThumbprint(peer), notAfter)
	require.NoError(t, err)
}

// soon is an expiry at least two seconds ahead, on a whole second.
func soon() int64 { return time.Now().Add(3 * time.Second).Unix() }

// waitUntilPast returns once the wall clock has reached notAfter.
func waitUntilPast(notAfter int64) { time.Sleep(time.Until(time.Unix(notAfter, 0))) }

// issuedCertificate parses the leaf of an enrolment's certificate.
func issuedCertificate(t *testing.T, enrolled *transport.EnrolledCert) *x509.Certificate {
	t.Helper()
	require.NotNil(t, enrolled)
	block, _ := pem.Decode([]byte(enrolled.CertPEM))
	require.NotNil(t, block, "the enrolment returned no certificate")
	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	return leaf
}

// TestLogin_CertificateAccountHasFactor: whichever verb binds a certificate to
// an account, the account holds the mtls factor of that key and signs in with
// it; a binding the factor store refuses is not written either.
func TestLogin_CertificateAccountHasFactor(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		ctx := context.Background()
		services := h.node.Services()
		_, err := services.Tenant.CreateTenant(ctx, loginTenant, loginTenant, tenant.IsolationPrefix, tenanttest.FirstAdmin())
		require.NoError(t, err)
		_, err = services.Tenant.UpdateTenant(ctx, loginTenant, tenant.TenantPatch{RegistrationMode: tenant.RegistrationModeOpen})
		require.NoError(t, err)
		// The host drives the certificate verbs of the node's own transport, so
		// what they bind is what a caller's enrolment binds.
		client := h.node.Client().Invitations()

		// requireBoundSignIn checks the account's one binding, its factor and
		// a sign-in with the bound key.
		requireBoundSignIn := func(t *testing.T, userID uint64, peer *x509.Certificate) int64 {
			t.Helper()
			account, err := services.User.GetUser(loginTenantContext(), userID)
			require.NoError(t, err)
			require.Len(t, account.CertBindings, 1)
			require.Equal(t, user.ComputeSPKIThumbprint(peer), account.CertBindings[0].Thumbprint)
			var notAfter int64
			if end := account.CertBindings[0].NotAfter; !end.IsZero() {
				notAfter = end.Unix()
			}
			h.requireCertificateFactor(t, userID, peer, notAfter)
			h.requireSignsIn(t, userID, peer)
			return notAfter
		}

		t.Run("RedeemInvitation", func(t *testing.T) {
			invited, err := services.Invitations.InviteUser(loginTenantContext(), &service.InviteUserRequest{
				TenantID: loginTenant, Username: "invited", Email: "invited@example.com",
			})
			require.NoError(t, err)
			_, csr, err := certtest.NewCSR("invited")
			require.NoError(t, err)
			enrolled, err := client.RedeemInvitation(ctx, &transport.RedeemInvitationRequest{
				TenantID: loginTenant, Token: invited.Token, CSRPEM: string(csr),
			})
			require.NoError(t, err)
			require.NotZero(t, requireBoundSignIn(t, invited.UserID, issuedCertificate(t, enrolled)),
				"an issued certificate has an end")
		})

		t.Run("Register", func(t *testing.T) {
			_, csr, err := certtest.NewCSR("registered")
			require.NoError(t, err)
			registered, err := client.Register(ctx, &transport.RegisterRequest{
				TenantID: loginTenant, Username: "registered", Email: "registered@example.com", CSRPEM: string(csr),
			})
			require.NoError(t, err)
			require.NotZero(t, requireBoundSignIn(t, registered.UserID, issuedCertificate(t, registered.Certificate)),
				"an issued certificate has an end")
		})

		t.Run("AddCertBinding", func(t *testing.T) {
			for username, notAfter := range map[string]int64{"bound": time.Now().Add(time.Hour).Unix(), "bound-for-good": 0} {
				id := h.account(t, loginTenant, username)
				peer := clientCertificate(t, username)
				h.bind(t, id, peer, notAfter)
				require.Equal(t, notAfter, requireBoundSignIn(t, id, peer))
			}
		})

		t.Run("refused factor", func(t *testing.T) {
			holder := h.account(t, loginTenant, "holder")
			peer := clientCertificate(t, "contested")
			key := sha256.Sum256(peer.RawSubjectPublicKeyInfo)
			require.NoError(t, h.node.UserAuthFactorService().Add(loginTenantContext(), holder, &auth.AuthFactor{
				ID: "holder-card", UserID: holder, Type: auth.AuthFactorMTLS, Credential: key[:], SPKICredential: key[:],
			}))

			late := h.account(t, loginTenant, "late")
			_, err := services.User.AddCertBinding(loginTenantContext(), late, user.ComputeSPKIThumbprint(peer), 0)
			require.ErrorIs(t, err, auth.ErrFactorAlreadyExists)
			account, err := services.User.GetUser(loginTenantContext(), late)
			require.NoError(t, err)
			require.Empty(t, account.CertBindings, "the binding was written without its factor")
			require.Empty(t, h.certificateFactors(t, late))
			h.requireSignsIn(t, holder, peer)
		})
	})
}

// TestLogin_RemovedBindingCannotSignIn: removing a certificate binding ends the
// sign-in with its key.
func TestLogin_RemovedBindingCannotSignIn(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		peer := clientCertificate(t, "alice")
		h.bind(t, alice, peer, 0)
		h.requireSignsIn(t, alice, peer)

		_, err := h.node.Services().User.RemoveCertBinding(loginTenantContext(), alice, user.ComputeSPKIThumbprint(peer))
		require.NoError(t, err)
		require.Empty(t, h.certificateFactors(t, alice))
		h.requireNoSignIn(t, peer)
	})
}

// TestLogin_ExpiredBindingCannotSignIn: a binding past its NotAfter signs
// nobody in, and the very first read after that instant already omits its
// factor: no write and no earlier sign-in has to notice the expiry.
func TestLogin_ExpiredBindingCannotSignIn(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		ctx := loginTenantContext()
		factors := h.node.UserAuthFactorService()
		strict, ok := factors.(service.StrictUserAuthFactorLister)
		require.True(t, ok, "%T has no strict list", factors)
		checker, ok := factors.(service.ActiveFactorChecker)
		require.True(t, ok, "%T cannot tell whether an account has a factor", factors)
		alice := h.account(t, loginTenant, "alice")
		peer := clientCertificate(t, "alice")
		notAfter := soon()
		h.bind(t, alice, peer, notAfter)

		listed, err := strict.ListStrict(ctx, alice)
		require.NoError(t, err)
		require.Contains(t, onlyCertificateFactors(listed), certificateFactorID(peer))
		h.requireSignsIn(t, alice, peer)

		waitUntilPast(notAfter)
		listed, err = strict.ListStrict(ctx, alice)
		require.NoError(t, err)
		require.Empty(t, onlyCertificateFactors(listed))
		listed, err = factors.List(ctx, alice)
		require.NoError(t, err)
		require.Empty(t, onlyCertificateFactors(listed))

		active, err := checker.HasActiveFactor(ctx, alice)
		require.NoError(t, err)
		require.False(t, active)
		h.requireNoSignIn(t, peer)
		account, err := h.node.Services().User.GetUser(ctx, alice)
		require.NoError(t, err)
		require.Len(t, account.CertBindings, 1, "the binding stays listed, expired")
		require.Equal(t, user.ComputeSPKIThumbprint(peer), account.CertBindings[0].Thumbprint)
		require.Equal(t, notAfter, account.CertBindings[0].NotAfter.Unix())
	})
}

// TestLogin_BindingsReplacedInOneUpdate: one update that replaces an account's
// bindings leaves exactly the new keys able to sign in.
func TestLogin_BindingsReplacedInOneUpdate(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		peers := map[string]*x509.Certificate{}
		for _, name := range []string{"a", "b", "c", "d", "e"} {
			peers[name] = clientCertificate(t, name)
		}
		for _, name := range []string{"a", "b", "c"} {
			h.bind(t, alice, peers[name], 0)
		}

		var bindings []user.CertBinding
		for _, name := range []string{"b", "d", "e"} {
			bindings = append(bindings, user.CertBinding{Thumbprint: user.ComputeSPKIThumbprint(peers[name])})
		}
		_, err := h.node.Services().User.UpdateUser(loginTenantContext(), &user.UpdateUserRequest{ID: alice, CertBindings: bindings})
		require.NoError(t, err)

		factors := h.certificateFactors(t, alice)
		require.Len(t, factors, 3)
		for _, name := range []string{"b", "d", "e"} {
			require.Contains(t, factors, certificateFactorID(peers[name]), name)
			h.requireSignsIn(t, alice, peers[name])
		}
		for _, name := range []string{"a", "c"} {
			h.requireNoSignIn(t, peers[name])
		}
	})
}

// TestLogin_RenewedBindingSignsInAgain: binding an expired key again with a
// later NotAfter gives the account its factor back.
func TestLogin_RenewedBindingSignsInAgain(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		peer := clientCertificate(t, "alice")
		first := soon()
		h.bind(t, alice, peer, first)
		waitUntilPast(first)
		require.Empty(t, h.certificateFactors(t, alice))
		h.requireNoSignIn(t, peer)

		renewed := time.Now().Add(time.Hour).Unix()
		h.bind(t, alice, peer, renewed)
		h.requireCertificateFactor(t, alice, peer, renewed)
		account, err := h.node.Services().User.GetUser(loginTenantContext(), alice)
		require.NoError(t, err)
		require.Len(t, account.CertBindings, 1)
		require.Equal(t, renewed, account.CertBindings[0].NotAfter.Unix())
		h.requireSignsIn(t, alice, peer)
	})
}
