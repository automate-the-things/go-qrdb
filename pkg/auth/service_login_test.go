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
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

var errServiceRead = errors.New("store down")

// scriptedServices answers with what was scripted and keeps what it was asked.
type scriptedServices struct {
	login ServiceLogin
	err   error
	asked []string
	// only, when set, is the one issuer ServiceByCertificate knows.
	only string
	// records are what ServiceRecordByName and ServiceRecordByID know, keyed
	// by tenant and name or identifier.
	records map[string]ServiceRecord
}

func (s *scriptedServices) ServiceRecordByName(_ context.Context, tenantID, name string) (ServiceRecord, bool, error) {
	r, ok := s.records[tenantID+"/"+name]
	return r, ok, s.err
}

func (s *scriptedServices) ServiceRecordByID(_ context.Context, tenantID, principalID string) (ServiceRecord, bool, error) {
	r, ok := s.records[tenantID+"/"+principalID]
	return r, ok, s.err
}

func (s *scriptedServices) ServiceByCertificate(_ context.Context, tenantID, issuer, name string) (ServiceLogin, error) {
	s.asked = append(s.asked, tenantID+"|"+issuer+"|"+name)
	if s.only != "" && issuer != s.only {
		return ServiceLogin{}, &ServiceLoginRefusedError{Reason: "unbound"}
	}
	return s.login, s.err
}

func (s *scriptedServices) ServiceByClientCredential(_ context.Context, clientID string, secret []byte) (ServiceLogin, error) {
	s.asked = append(s.asked, clientID+"|"+string(secret))
	return s.login, s.err
}

func (s *scriptedServices) ServiceByCredential(_ context.Context, tenantID, principalID, credentialID string) (ServiceLogin, error) {
	s.asked = append(s.asked, tenantID+"|"+principalID+"|"+credentialID)
	return s.login, s.err
}

// authorityVerifier is a trust pool whose one CA is tenant's own authority.
type authorityVerifier struct {
	delegChainVerifier
	tenant string
}

func (v *authorityVerifier) VerifyTenantAuthority(_ context.Context, tenantID string, chain []*x509.Certificate) error {
	if tenantID != v.tenant || !chain[1].Equal(v.ca) {
		return errDelegIssuerRefused
	}
	return nil
}

var billingLogin = ServiceLogin{TenantID: "acme", PrincipalID: "p1", CredentialID: "c1", Name: "billing"}

func requireServiceRefused(t *testing.T, what string, id *Identity, err error, reason string) {
	t.Helper()
	var refused *ServiceLoginRefusedError
	if id != nil || !errors.As(err, &refused) || !strings.Contains(refused.Reason, reason) {
		t.Fatalf("%s: %+v, %v; want a refusal containing %q", what, id, err, reason)
	}
	// A chain decline would let another authenticator answer for it.
	if errors.Is(err, ErrUnauthenticated) || !errors.Is(err, ErrServiceLoginRefused) {
		t.Fatalf("%s: %v is not a verdict on the credential", what, err)
	}
}

func requireBilling(t *testing.T, id *Identity, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("login refused: %v", err)
	}
	if got, ok := ServiceLoginOf(id); !ok || got != billingLogin {
		t.Fatalf("ServiceLoginOf = %+v, %v", got, ok)
	}
	if id.Subject != ServicePrincipalSubjectPrefix+"billing" || id.TenantID != "acme" || id.UserID != 0 {
		t.Fatalf("identity = %+v", id)
	}
	if _, set := id.Metadata[ServicePrincipalMetadataKey]; set {
		t.Fatal("a record's login is marked as the node's in-process principal")
	}
}

// presentLeaf is the context of a connection that presented leaf.
func presentLeaf(leaf *x509.Certificate, chains ...[]*x509.Certificate) context.Context {
	return WithTLSState(context.Background(), &tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{leaf}, VerifiedChains: chains,
	})
}

func TestServiceCertificateLogin(t *testing.T) {
	ca, key := testCA(t, "acme-ca")
	other, otherKey := testCA(t, "other-ca")
	leafOf := func(ca *x509.Certificate, tenant string) *x509.Certificate {
		k := key
		if ca == other {
			k = otherKey
		}
		return delegLeaf(t, ca, k, delegLeafSpec{noExt: true, grant: delegation.Grant{Tenant: tenant, Principal: "worker"}})
	}
	leaf := leafOf(ca, "acme")
	own := &authorityVerifier{delegChainVerifier{ca: ca}, "acme"}
	login := func(svc *scriptedServices, v IssuerVerifier, ctx context.Context, more ...MTLSOption) (*Identity, error) {
		opts := append([]MTLSOption{WithRevocationChecker(delegRevocation{})}, more...)
		if svc != nil {
			opts = append(opts, WithServiceCredentials(svc))
		}
		if v != nil {
			opts = append(opts, WithIssuerVerifier(v))
		}
		return NewMTLSAuthenticatorWithTrustDomain(delegTrustDomain, opts...).Authenticate(ctx)
	}

	t.Run("bound", func(t *testing.T) {
		svc := &scriptedServices{login: billingLogin}
		id, err := login(svc, own, presentLeaf(leaf))
		requireBilling(t, id, err)
		if want := "acme|" + ServiceIssuer(ca) + "|worker"; len(svc.asked) != 1 || svc.asked[0] != want {
			t.Fatalf("asked %v, want %s", svc.asked, want)
		}
	})
	t.Run("bound under the issuer of a later chain", func(t *testing.T) {
		svc := &scriptedServices{login: billingLogin, only: ServiceIssuer(ca)}
		any := &anyAuthority{*own}
		id, err := login(svc, any, presentLeaf(leaf, []*x509.Certificate{leaf}, []*x509.Certificate{leaf, other}, []*x509.Certificate{leaf, ca}))
		requireBilling(t, id, err)
	})
	refusals := map[string]struct {
		svc    *scriptedServices
		v      IssuerVerifier
		ctx    context.Context
		reason string
	}{
		"unbound":                 {&scriptedServices{err: &ServiceLoginRefusedError{Reason: "unbound"}}, own, presentLeaf(leaf), "unbound"},
		"another issuer":          {&scriptedServices{login: billingLogin}, own, presentLeaf(leaf, []*x509.Certificate{leaf, other}), "not an authority"},
		"another tenant":          {&scriptedServices{login: billingLogin}, own, presentLeaf(leafOf(ca, "globex")), "not an authority"},
		"no issuer in the chain":  {&scriptedServices{login: billingLogin}, own, presentLeaf(leaf, []*x509.Certificate{leaf}), "not an authority"},
		"no lookup":               {nil, own, presentLeaf(leaf), "no service certificates"},
		"no authority check":      {&scriptedServices{login: billingLogin}, &own.delegChainVerifier, presentLeaf(leaf), "cannot be bound"},
		"no issuer check":         {&scriptedServices{login: billingLogin}, nil, presentLeaf(leaf, []*x509.Certificate{leaf, ca}), "cannot be bound"},
		"record of another place": {&scriptedServices{login: ServiceLogin{TenantID: "globex", PrincipalID: "p", CredentialID: "c", Name: "n"}}, own, presentLeaf(leaf), "not one of the credential's tenant"},
		"empty answer":            {&scriptedServices{}, own, presentLeaf(leaf), "not one of the credential's tenant"},
	}
	for name, tc := range refusals {
		t.Run(name, func(t *testing.T) {
			id, err := login(tc.svc, tc.v, tc.ctx)
			requireServiceRefused(t, name, id, err, tc.reason)
			if strings.Contains(tc.reason, "authority") && len(tc.svc.asked) != 0 {
				t.Fatalf("a binding was looked up before the issuer was verified: %v", tc.svc.asked)
			}
		})
	}
	t.Run("failed read", func(t *testing.T) {
		id, err := login(&scriptedServices{err: errServiceRead}, own, presentLeaf(leaf))
		requireUnavailable(t, id, err)
	})
	t.Run("revoked", func(t *testing.T) {
		svc := &scriptedServices{login: billingLogin}
		if _, err := login(svc, own, presentLeaf(leaf), WithRevocationChecker(delegRevocation{revoked: true})); !errors.Is(err, ErrCertificateRevoked) {
			t.Fatalf("err = %v, want ErrCertificateRevoked", err)
		}
	})
	t.Run("a user certificate asks no binding", func(t *testing.T) {
		svc := &scriptedServices{login: billingLogin}
		user := delegLeaf(t, ca, key, delegLeafSpec{noExt: true, uris: []*url.URL{delegSPIFFE(t, "acme", spiffe.KindUser, "worker")}})
		id, err := login(svc, own, presentLeaf(user))
		if err != nil || len(svc.asked) != 0 {
			t.Fatalf("user certificate: %v, asked %v", err, svc.asked)
		}
		if _, ok := ServiceLoginOf(id); ok {
			t.Fatal("a user certificate logged in as a service principal")
		}
	})
}

// anyAuthority accepts every issuer.
type anyAuthority struct{ authorityVerifier }

func (*anyAuthority) VerifyTenantAuthority(context.Context, string, []*x509.Certificate) error {
	return nil
}

func requireUnavailable(t *testing.T, id *Identity, err error) {
	t.Helper()
	var unavailable *ServiceLoginUnavailableError
	if id != nil || !errors.As(err, &unavailable) || !errors.Is(err, errServiceRead) || errors.Is(err, ErrServiceLoginRefused) {
		t.Fatalf("%+v, %v; want *ServiceLoginUnavailableError", id, err)
	}
}

func basicHeader(credentials string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(credentials))
}

func TestServiceCredentialAuthenticator(t *testing.T) {
	const client = "acme/p1/c1"
	dir := &fakeTenantDirectory{tenants: map[string]bool{"acme": true}}
	login := func(svc ServiceCredentials, dir TenantDirectory, header string) (*Identity, error) {
		a := NewServiceCredentialAuthenticator(svc, dir)
		if a.Name() != MethodServiceCredential {
			t.Fatalf("Name = %q", a.Name())
		}
		return a.Authenticate(WithHTTPAuthorization(context.Background(), header))
	}
	svc := &scriptedServices{login: billingLogin}
	id, err := login(svc, dir, basicHeader(client+":s3cret:x"))
	requireBilling(t, id, err)
	if len(svc.asked) != 1 || svc.asked[0] != client+"|s3cret:x" {
		t.Fatalf("asked %v", svc.asked)
	}
	id, err = login(svc, nil, "bAsIc "+basicHeader(client + ":s")[6:])
	requireBilling(t, id, err)

	svc = &scriptedServices{login: billingLogin}
	for what, header := range map[string]string{
		"nothing":     "",
		"a token":     "Bearer abc",
		"not base64":  "Basic !!!",
		"no secret":   basicHeader(client),
		"a user name": basicHeader("alice:secret"),
		"no tenant":   basicHeader("/p1/c1:secret"),
		"oversized":   basicHeader(client + ":" + strings.Repeat("s", maxServiceCredentialHeader)),
	} {
		if id, err := login(svc, dir, header); id != nil || !errors.Is(err, ErrUnauthenticated) {
			t.Errorf("%s: %+v, %v; want a decline", what, id, err)
		}
	}
	if _, err := login(nil, dir, basicHeader(client+":s")); !errors.Is(err, ErrUnauthenticated) {
		t.Errorf("no lookup: %v, want a decline", err)
	}

	id, err = login(svc, dir, basicHeader("ghost/p1/c1:secret"))
	requireServiceRefused(t, "unknown tenant", id, err, "client credential")
	if len(svc.asked) != 0 {
		t.Fatalf("a refused shape reached the store: %v", svc.asked)
	}
	var lookup *TenantLookupError
	if _, err := login(svc, &fakeTenantDirectory{err: errServiceRead}, basicHeader(client+":s")); !errors.As(err, &lookup) {
		t.Errorf("tenant lookup failure: %v", err)
	}
	id, err = login(&scriptedServices{err: &ServiceLoginRefusedError{Reason: "client credential"}}, dir, basicHeader(client+":s"))
	requireServiceRefused(t, "refused", id, err, "client credential")
	id, err = login(&scriptedServices{err: errServiceRead}, dir, basicHeader(client+":s"))
	requireUnavailable(t, id, err)
}

func TestForwardedServiceLogin(t *testing.T) {
	ctx := context.Background()
	svc := &scriptedServices{login: billingLogin}
	id, err := ForwardedServiceLogin(ctx, svc, "acme", "p1", "c1")
	requireBilling(t, id, err)
	if svc.asked[0] != "acme|p1|c1" {
		t.Fatalf("asked %v", svc.asked)
	}
	id, err = ForwardedServiceLogin(ctx, svc, "globex", "p1", "c1")
	requireServiceRefused(t, "another tenant", id, err, "not one of the credential's tenant")
	id, err = ForwardedServiceLogin(ctx, nil, "acme", "p1", "c1")
	requireServiceRefused(t, "no lookup", id, err, "no service credentials")
}

func TestServiceLoginErrorsAndMarker(t *testing.T) {
	refused := &ServiceLoginRefusedError{Reason: "why", Err: errServiceRead}
	if !errors.Is(refused, errServiceRead) || !strings.Contains(refused.Error(), "why: store down") {
		t.Errorf("refusal = %v", refused)
	}
	if got := (&ServiceLoginUnavailableError{}).Error(); !strings.Contains(got, "cannot be decided") {
		t.Errorf("text = %q", got)
	}
	if got := (&ServiceLoginUnavailableError{Err: errServiceRead}).Error(); !strings.Contains(got, "store down") {
		t.Errorf("text = %q", got)
	}
	for _, id := range []*Identity{nil, {Subject: ServicePrincipalSubjectPrefix + "billing"}} {
		if _, ok := ServiceLoginOf(id); ok {
			t.Errorf("%+v reports a service login", id)
		}
	}
}
