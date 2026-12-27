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

package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestBuildServicePrincipals_WaitsForTheFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	req := &serviceprincipal.CreateRequest{Name: "billing"}
	before, err := BuildServicePrincipals(nil, kvstore.NewMemoryKVStore(), gatedHost{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var notActive *feature.NotActiveError
	if _, err := before.Store.Create(ctx, req); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalRecords {
		t.Fatalf("Create before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalRecords)
	}
	enabled := gatedHost{enabled: map[feature.Feature]bool{featuregate.ServicePrincipalRecords: true}}
	after, err := BuildServicePrincipals(nil, kvstore.NewMemoryKVStore(), enabled, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := after.Store.Create(ctx, req)
	if err != nil {
		t.Fatalf("Create after activation: %v", err)
	}
	if got, err := after.Resolver.ResolveService(ctx, "acme", "billing"); err != nil || got.ID != p.ID || !got.Active {
		t.Fatalf("Resolver = %+v, %v, want the created record", got, err)
	}
}

// TestBuildServicePrincipals_CredentialsWaitForTheirFeature: a member that
// has the record but not its credentials would drop them, so none is added
// until every member reads them.
func TestBuildServicePrincipals_CredentialsWaitForTheirFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.ServicePrincipalRecords: true}}
	built, err := BuildServicePrincipals(nil, kvstore.NewMemoryKVStore(), host, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := built.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	req := &serviceprincipal.BindCertificateRequest{ID: p.ID, Name: "billing", Issuer: strings.Repeat("ab", 32)}
	var notActive *feature.NotActiveError
	if _, err := built.Store.BindCertificate(ctx, req); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalCredentials {
		t.Fatalf("BindCertificate before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalCredentials)
	}
	host.enabled[featuregate.ServicePrincipalCredentials] = true
	if _, err := built.Store.BindCertificate(ctx, req); err != nil {
		t.Fatalf("BindCertificate after activation: %v", err)
	}
	if login, err := built.Logins.ServiceByCertificate(ctx, "acme", req.Issuer, "billing"); err != nil || login.PrincipalID != p.ID {
		t.Fatalf("login = %+v, %v, want %s", login, err, p.ID)
	}
	if _, err := built.Store.CreateClientCredential(ctx, p.ID); !errors.Is(err, serviceprincipal.ErrNoSecretStore) {
		t.Fatalf("CreateClientCredential without a credential service = %v, want ErrNoSecretStore", err)
	}
}

// TestBuildServicePrincipals_ManagedWaitsForItsFeature: a member that does
// not know a managed principal would accept it anywhere and drop its roles.
func TestBuildServicePrincipals_ManagedWaitsForItsFeature(t *testing.T) {
	ctx := auth.WithIdentity(tenant.WithTenantID(t.Context(), "acme"), &auth.Identity{Subject: "ann", TenantID: "acme", UserID: 7})
	host := gatedHost{enabled: map[feature.Feature]bool{featuregate.ServicePrincipalRecords: true}}
	built, err := BuildServicePrincipals(nil, kvstore.NewMemoryKVStore(), host, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := built.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "plain"})
	if err != nil {
		t.Fatal(err)
	}
	roleID := role.SystemRoleID("acme", role.RoleNameAdmin)
	allow := func(context.Context, string, string, []string, []string) error { return nil }
	managed := &serviceprincipal.CreateRequest{Name: "billing", Managed: true}
	var notActive *feature.NotActiveError
	if _, err := built.Store.Create(ctx, managed); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalManaged {
		t.Fatalf("Create managed before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalManaged)
	}
	if _, err := built.Store.BindRole(ctx, plain.ID, roleID, allow); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalManaged {
		t.Fatalf("BindRole before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalManaged)
	}
	host.enabled[featuregate.ServicePrincipalManaged] = true
	if _, err := built.Store.Create(ctx, managed); err != nil {
		t.Fatalf("Create managed after activation: %v", err)
	}
	if _, err := built.Store.BindRole(ctx, plain.ID, roleID, allow); err != nil {
		t.Fatalf("BindRole after activation: %v", err)
	}
}

func TestBuildServicePrincipals_NoStore(t *testing.T) {
	_, err := BuildServicePrincipals(nil, nil, nil, nil, nil)
	var want *ServicePrincipalError
	var cause *serviceprincipal.StoreError
	if !errors.As(err, &want) || !errors.As(err, &cause) || want.Error() == "" {
		t.Fatalf("err = %v, want ServicePrincipalError wrapping StoreError", err)
	}
}
