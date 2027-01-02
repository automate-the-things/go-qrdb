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

package lifecycle_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// injectedCertProvider is an embedder's certificate provider. It answers
// ListCerts with its own marker so a test can tell it from the built-in one.
type injectedCertProvider struct{}

var _ cert.CertProvider = injectedCertProvider{}

func (injectedCertProvider) IssueClientCert(context.Context, *cert.IssueRequest) (*cert.IssuedCert, error) {
	return nil, errors.New("injectedCertProvider: not used")
}

func (injectedCertProvider) RevokeCert(context.Context, string) (*cert.RevokeResult, error) {
	return nil, errors.New("injectedCertProvider: not used")
}

func (injectedCertProvider) IsRevoked(context.Context, string) (bool, error) { return false, nil }

func (injectedCertProvider) TenantForSerial(context.Context, string) (string, bool, error) {
	return "", false, nil
}

func (injectedCertProvider) ListCerts(_ context.Context, tenantID string) ([]*cert.CertRecord, error) {
	return []*cert.CertRecord{{Username: "injected:" + tenantID}}, nil
}

// emptyKeyFactory is a cakey.ProviderFactory that backs no tenant.
type emptyKeyFactory struct{}

func (emptyKeyFactory) ProviderForTenant(string) (cakey.Provider, error) {
	return nil, &cakey.NotInitializedError{}
}

func (emptyKeyFactory) TenantIDs(context.Context) ([]string, error) { return nil, nil }

// buildWithCertSeams builds the service graph with the given certificate seams.
func buildWithCertSeams(t *testing.T, prov cert.CertProvider, factory cakey.ProviderFactory) (*lifecycle.Node, error) {
	t.Helper()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)

	barrier, registry, credSvc := newTestBarrier(t)
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:                   host,
		WatchHub:               hub,
		DataDir:                t.TempDir(),
		SealBarrier:            barrier,
		BarrierRegistry:        registry,
		CredentialCoreSvc:      credSvc,
		CertProvider:           prov,
		CertKeyProviderFactory: factory,
	})
	if err == nil {
		t.Cleanup(func() { _ = node.Stop(context.Background()) })
	}
	return node, err
}

func TestBuildServices_InjectedCertProviderReplacesTheBuiltIn(t *testing.T) {
	node, err := buildWithCertSeams(t, injectedCertProvider{}, nil)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	if _, ok := node.CertProv.(injectedCertProvider); !ok {
		t.Fatalf("CertProv = %T, want the injected provider", node.CertProv)
	}
	if node.CertEnrollment == nil {
		t.Fatal("certificate enrollment was not built over the injected provider")
	}
	recs, err := node.CertProv.ListCerts(context.Background(), "acme")
	if err != nil || len(recs) != 1 || recs[0].Username != "injected:acme" {
		t.Fatalf("ListCerts = %+v, %v; want the injected provider's answer", recs, err)
	}
}

// recordingCertProvider keeps the delegation it was last asked to sign.
type recordingCertProvider struct {
	injectedCertProvider
	delegation *delegation.Grant
}

func (p *recordingCertProvider) IssueClientCert(_ context.Context, req *cert.IssueRequest) (*cert.IssuedCert, error) {
	p.delegation = req.Delegation
	return &cert.IssuedCert{}, nil
}

// TestBuildServices_DelegationNamesTheServicePrincipalRecord: the enrolment
// service a node builds reads the node's own service principal records, so a
// delegation it issues is void once its holder is disabled.
func TestBuildServices_DelegationNamesTheServicePrincipalRecord(t *testing.T) {
	prov := &recordingCertProvider{}
	node, err := buildWithCertSeams(t, prov, nil)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	holder, err := node.ServicePrincipals.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatalf("create the holder: %v", err)
	}
	_, csr, err := certtest.NewCSR("billing")
	if err != nil {
		t.Fatal(err)
	}
	req := &service.IssueDelegationRequest{TenantID: "acme", Principal: "billing",
		Scope: []string{string(permission.KVGet)}, CSRPEM: csr}
	if _, err := node.CertEnrollment.IssueDelegation(ctx, req); err != nil {
		t.Fatalf("IssueDelegation: %v", err)
	}
	want := delegation.Record{Tenant: "acme", ID: holder.ID}
	if prov.delegation == nil || !slices.Contains(prov.delegation.Holders, want) {
		t.Fatalf("the delegation = %+v, want it to name %+v", prov.delegation, want)
	}
	if _, err := node.ServicePrincipals.Store.Disable(ctx, holder.ID); err != nil {
		t.Fatalf("disable the holder: %v", err)
	}
	var denied *service.DelegationDeniedError
	if _, err := node.CertEnrollment.IssueDelegation(ctx, req); !errors.As(err, &denied) {
		t.Fatalf("IssueDelegation to a disabled holder = %v, want DelegationDeniedError", err)
	}
}

func TestBuildServices_NoInjectedCertProviderBuildsTheDefault(t *testing.T) {
	node, err := buildWithCertSeams(t, nil, nil)
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	if _, ok := node.CertProv.(*cert.DefaultCertProvider); !ok {
		t.Fatalf("CertProv = %T, want *cert.DefaultCertProvider", node.CertProv)
	}
}

func TestBuildServices_CertProviderAndKeyFactoryConflict(t *testing.T) {
	_, err := buildWithCertSeams(t, injectedCertProvider{}, emptyKeyFactory{})
	var conflict *lifecycle.CertProviderConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("BuildServices error = %v, want *CertProviderConflictError", err)
	}
	if conflict.Error() == "" {
		t.Fatal("the conflict error has no message")
	}
}
