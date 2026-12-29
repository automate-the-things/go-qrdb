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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestBuildServicePrincipals_WaitsForTheFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	req := &serviceprincipal.CreateRequest{Name: "billing"}
	before, err := BuildServicePrincipals(nil, kvstoretest.NewGuardedMemoryStore(), gatedHost{}, audit.NewRingBuffer(4))
	if err != nil {
		t.Fatal(err)
	}
	var notActive *feature.NotActiveError
	if _, err := before.Store.Create(ctx, req); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalRecords {
		t.Fatalf("Create before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalRecords)
	}
	notActive = nil
	if _, err := before.Resolver.ResolveService(ctx, "acme", "billing"); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalRecords {
		t.Fatalf("ResolveService before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalRecords)
	}
	enabled := gatedHost{enabled: map[feature.Feature]bool{featuregate.ServicePrincipalRecords: true}}
	after, err := BuildServicePrincipals(nil, kvstoretest.NewGuardedMemoryStore(), enabled, audit.NewRingBuffer(4))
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

// A node composed without an audit logger serves no verb and still matches
// policies.
func TestBuildServicePrincipals_NoAuditLogger(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	got, err := BuildServicePrincipals(nil, kvstoretest.NewGuardedMemoryStore(), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var want *serviceprincipal.AuditRequiredError
	if _, err := got.Store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"}); !errors.As(err, &want) {
		t.Fatalf("Create = %v, want AuditRequiredError", err)
	}
	if rec, err := got.Resolver.ResolveService(ctx, "acme", "billing"); err != nil || rec.ID != "" {
		t.Fatalf("ResolveService = %+v, %v, want no record", rec, err)
	}
}

func TestBuildServicePrincipals_NoStore(t *testing.T) {
	_, err := BuildServicePrincipals(nil, nil, nil, nil)
	var want *ServicePrincipalError
	var cause *serviceprincipal.StoreError
	if !errors.As(err, &want) || !errors.As(err, &cause) || want.Error() == "" {
		t.Fatalf("err = %v, want ServicePrincipalError wrapping StoreError", err)
	}
}
