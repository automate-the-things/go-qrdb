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
	"crypto/x509"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var _ auth.TenantAuthorityVerifier = (*Pool)(nil)

func TestPool_VerifyTenantAuthority(t *testing.T) {
	ctx := context.Background()
	f := newDelegationFixture(t)
	reg := newRegistry(t)
	anchorPEM, anchor := genCAPEM(t)
	registerAnchor(t, reg, "acme", anchorPEM)
	f.pool.SetTrustAnchors(reg, listerOf("acme"))
	_, static := genCAPEM(t)
	roots := x509.NewCertPool()
	roots.AddCert(static)
	f.pool.Wire(baseConfig(t, roots))

	for name, issuer := range map[string]*x509.Certificate{"login CA": f.acme.cert, "anchor": anchor} {
		if err := f.pool.VerifyTenantAuthority(ctx, "acme", chainOf(issuer)); err != nil {
			t.Errorf("own %s: %v", name, err)
		}
	}
	for name, c := range map[string]struct {
		tenant string
		chain  []*x509.Certificate
	}{
		"another tenant's CA":     {"acme", chainOf(f.globex.cert)},
		"another tenant's anchor": {"globex", chainOf(anchor)},
		"the cluster CA":          {"acme", chainOf(f.cluster.cert)},
		"a CA of the listener":    {"acme", chainOf(static)},
		"no issuer":               {"acme", chainOf(f.acme.cert)[:1]},
		"no chain":                {"acme", nil},
	} {
		var notTrusted *IssuerNotTrustedError
		if err := f.pool.VerifyTenantAuthority(ctx, c.tenant, c.chain); !errors.As(err, &notTrusted) {
			t.Errorf("%s: err = %v, want *IssuerNotTrustedError", name, err)
		}
	}
	// The two the platform vouches for are admitted by VerifyIssuer: what is
	// refused above is the difference between the checks.
	for _, issuer := range []*x509.Certificate{f.cluster.cert, static} {
		if err := f.pool.VerifyIssuer(ctx, "acme", chainOf(issuer)); err != nil {
			t.Errorf("VerifyIssuer: %v", err)
		}
	}
}

// A svc certificate logs in as the principal its name and issuer are bound
// to, through the trust pool and the records a node uses.
func TestServiceCertificateProvesItsPrincipal(t *testing.T) {
	f := newDelegationFixture(t)
	store, err := serviceprincipal.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatal(err)
	}
	bind := func(tenantID, principal string, ca signingCA, name string) *serviceprincipal.ServicePrincipal {
		t.Helper()
		ctx := tenant.WithTenantID(context.Background(), tenantID)
		p, err := store.Create(ctx, &serviceprincipal.CreateRequest{Name: principal})
		if err != nil {
			t.Fatal(err)
		}
		p, err = store.BindCertificate(ctx, &serviceprincipal.BindCertificateRequest{ID: p.ID, Name: name, Issuer: auth.ServiceIssuer(ca.cert)})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	billing := bind("acme", "billing", f.acme, "worker")
	bind("acme", "clustered", f.cluster, "clustered")
	bind("globex", "mail", f.globex, "mailer")

	login := func(ca signingCA, tenantID, name string) (*auth.Identity, error) {
		leaf := issueDelegation(t, ca, delegation.Grant{Tenant: tenantID, Principal: name, Scope: []string{"kv:read"}},
			func(c *x509.Certificate) { c.ExtraExtensions = nil })
		return f.authenticator(auth.WithServiceCredentials(serviceprincipal.LoginLookup(store))).Authenticate(presented(leaf))
	}
	id, err := login(f.acme, "acme", "worker")
	if err != nil {
		t.Fatalf("bound certificate: %v", err)
	}
	if got, ok := auth.ServiceLoginOf(id); !ok || got.PrincipalID != billing.ID || got.Name != "billing" || id.TenantID != "acme" {
		t.Fatalf("logged in as %+v", id)
	}
	for name, c := range map[string]struct {
		ca           signingCA
		tenant, name string
	}{
		"unbound":                             {f.acme, "acme", "other"},
		"another issuer":                      {f.globex, "acme", "worker"},
		"bound, but issued by the cluster CA": {f.cluster, "acme", "clustered"},
		"bound in another tenant":             {f.acme, "acme", "mailer"},
		"another tenant's own":                {f.globex, "globex", "worker"},
	} {
		id, err := login(c.ca, c.tenant, c.name)
		var refused *auth.ServiceLoginRefusedError
		if id != nil || !errors.As(err, &refused) {
			t.Errorf("%s: %+v, %v; want *auth.ServiceLoginRefusedError", name, id, err)
		}
	}
	if _, err := store.Disable(tenant.WithTenantID(context.Background(), "acme"), billing.ID); err != nil {
		t.Fatal(err)
	}
	if id, err := login(f.acme, "acme", "worker"); err == nil {
		t.Errorf("a disabled principal logged in as %+v", id)
	}
}
