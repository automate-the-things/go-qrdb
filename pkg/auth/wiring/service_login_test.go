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

package wiring

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// tenantAuthority is oneLoginCA as the tenant's own authority.
type tenantAuthority struct{ *oneLoginCA }

func (a tenantAuthority) VerifyTenantAuthority(ctx context.Context, tenantID string, chain []*x509.Certificate) error {
	return a.VerifyIssuer(ctx, tenantID, chain)
}

// serviceCertificate returns acme's svc workload certificate for billing. It
// is its own issuer, which the test trusts as acme's.
func serviceCertificate(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(7),
		Subject:      pkix.Name{CommonName: "billing", OrganizationalUnit: []string{"acme"}},
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "acme", Path: "/svc/billing"}},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return leaf
}

// TestBuildAuthMiddleware_ServiceCredentials: the configured lookup decides a
// svc certificate and a client credential, and the principal it finds is
// authorized by the policy naming it and by nothing else. Without a lookup
// both are refused.
func TestBuildAuthMiddleware_ServiceCredentials(t *testing.T) {
	leaf := serviceCertificate(t)
	login := auth.ServiceLogin{TenantID: "acme", PrincipalID: "id-1", CredentialID: "acme/id-1/c1", Name: "billing"}
	byCertificate := login
	byCertificate.CredentialID = "billing"
	cfg := AuthMiddlewareConfig{
		Enabled:         true,
		RoleService:     adminRoleService(),
		UserService:     &fakeUserService{},
		Tenants:         &fakeTenantGetter{tenants: map[string]bool{"acme": true}},
		IssuerVerifier:  tenantAuthority{&oneLoginCA{tenantID: "acme", ca: leaf}},
		ServiceResolver: activeServices{},
		ABACPolicies: []*abac.Policy{{
			APIVersion: "abac.qrdb.io/v1",
			Kind:       abac.PolicyKind,
			Metadata:   abac.PolicyMetadata{Name: "svc", Tenant: "acme"},
			Spec: abac.PolicySpec{
				Subjects: abac.SubjectSelector{Services: []string{"billing"}},
				Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectAllow, Actions: []string{"get"}, Resources: []string{"kv"}}},
			},
		}},
	}
	without, err := BuildAuthMiddleware(cfg)
	require.NoError(t, err)
	cfg.ServiceCredentials = &authtest.Services{Logins: map[string]auth.ServiceLogin{
		login.CredentialID:         login,
		byCertificate.CredentialID: byCertificate,
	}}
	with, err := BuildAuthMiddleware(cfg)
	require.NoError(t, err)

	basic := base64.StdEncoding.EncodeToString([]byte(login.CredentialID + ":" + authtest.ServiceSecret))
	for name, ctx := range map[string]context.Context{
		"certificate": auth.WithTLSState(t.Context(), &tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{leaf},
			VerifiedChains:   [][]*x509.Certificate{{leaf, leaf}},
		}),
		"client credential": auth.WithHTTPAuthorization(t.Context(), "Basic "+basic),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := without.Authenticate(ctx)
			require.Error(t, err, "admitted with no lookup")

			got, id, err := with.Authenticate(ctx)
			require.NoError(t, err)
			found, ok := auth.ServiceLoginOf(id)
			require.True(t, ok)
			assert.Equal(t, "id-1", found.PrincipalID)
			require.NoError(t, with.AuthorizeTenant(got, "acme", permission.KVGet))
			require.ErrorIs(t, with.AuthorizeTenant(got, "acme", permission.KVPut), auth.ErrUnauthorized)
			require.ErrorIs(t, with.AuthorizeTenant(got, "globex", permission.KVGet), auth.ErrUnauthorized)
		})
	}
}
