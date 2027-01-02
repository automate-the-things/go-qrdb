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

package authtest

import (
	"crypto/x509"
	"net/url"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

// ClientTrustDomain is the cluster trust domain every client-certificate
// fixture's authenticator is pinned to. No tenant may be named by it: a
// tenant's SPIFFE IDs are under the tenant's own trust domain.
const ClientTrustDomain = "example.com"

// ClientSPIFFEURI returns the SPIFFE ID URI SAN spiffe://<tenant>/user/<name>:
// the SAN auth.TenantFromClientCert requires to agree with a tenant
// certificate's first subject OU.
func ClientSPIFFEURI(t testing.TB, tenant, name string) *url.URL {
	t.Helper()
	uris, err := auth.TenantPrincipalURIs(ClientTrustDomain, tenant, spiffe.KindUser, name)
	if err != nil {
		t.Fatalf("authtest: spiffe id for %q in tenant %q: %v", name, tenant, err)
	}
	return uris[0]
}

// SetClientTenant makes tmpl name tenant the way auth.TenantFromClientCert
// requires: the first subject OU is tenant, and a SPIFFE ID URI SAN
// (ClientSPIFFEURI) names the same tenant and name. It replaces any OU and
// URI SANs tmpl already carried. A test of a refusal (no OU, no SAN, the two
// disagreeing) edits the template after this call, so the certificate
// differs from an accepted one in exactly the field under test.
func SetClientTenant(t testing.TB, tmpl *x509.Certificate, tenant, name string) {
	t.Helper()
	tmpl.Subject.OrganizationalUnit = []string{tenant}
	tmpl.URIs = []*url.URL{ClientSPIFFEURI(t, tenant, name)}
}
