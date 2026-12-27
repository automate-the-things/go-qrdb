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

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestBuildServicePrincipals_WaitsForTheFeature(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	req := &serviceprincipal.CreateRequest{Name: "billing"}
	before, err := BuildServicePrincipals(nil, kvstoretest.NewGuardedMemoryStore(), gatedHost{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var notActive *feature.NotActiveError
	if _, err := before.Store.Create(ctx, req); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalRecords {
		t.Fatalf("Create before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalRecords)
	}
	enabled := gatedHost{enabled: map[feature.Feature]bool{featuregate.ServicePrincipalRecords: true}}
	after, err := BuildServicePrincipals(nil, kvstoretest.NewGuardedMemoryStore(), enabled, nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := after.Store.Create(ctx, req)
	if err != nil {
		t.Fatalf("Create after activation: %v", err)
	}
	// A member without the markers does not match by records, so none does.
	if _, err := after.Resolver.ResolveService(ctx, "acme", "billing"); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalMarkers {
		t.Fatalf("Resolver before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalMarkers)
	}
	// Records are active and markers are not: the delete changes nothing.
	if _, err := after.Store.Delete(ctx, p.ID); !errors.As(err, &notActive) || notActive.Feature != featuregate.ServicePrincipalMarkers {
		t.Fatalf("Delete before activation = %v, want NotActiveError(%s)", err, featuregate.ServicePrincipalMarkers)
	}
	if got, err := after.Store.Get(ctx, p.ID); err != nil || !got.Active() {
		t.Fatalf("after a refused delete = %+v, %v, want it untouched", got, err)
	}
	enabled.enabled[featuregate.ServicePrincipalMarkers] = true
	if got, err := after.Resolver.ResolveService(ctx, "acme", "billing"); err != nil || got.ID != p.ID || !got.Active {
		t.Fatalf("Resolver = %+v, %v, want the created record", got, err)
	}
	if _, err := after.Store.Delete(ctx, p.ID); err != nil {
		t.Fatalf("Delete after activation: %v", err)
	}
	if got, err := after.Store.Get(ctx, p.ID); err != nil || !got.Deleted() {
		t.Fatalf("Get after delete = %+v, %v, want the marker", got, err)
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
