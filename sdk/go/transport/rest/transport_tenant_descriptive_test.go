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

package rest

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// descriptiveRoundTrip connects to a real REST server over the REAL
// seal-disabled tenant service holding one tenant, "acme".
func descriptiveRoundTrip(t *testing.T) *Transport {
	t.Helper()
	svc := realKVTenants(t)
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	return newTenantRoundTrip(t, svc)
}

func TestREST_UpdateTenant_DescriptionAndMetadataRoundTrip(t *testing.T) {
	tr := descriptiveRoundTrip(t)
	ctx := context.Background()
	desc := "Acme production"
	want := map[string]string{"env": "prod", "team": "storage"}

	if _, err := tr.UpdateTenant(ctx, &transport.UpdateTenantRequest{TenantID: "acme", Description: &desc, Metadata: want}); err != nil {
		t.Fatal(err)
	}
	got, err := tr.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if got.Tenant.Description != desc || !maps.Equal(got.Tenant.Metadata, want) {
		t.Fatalf("get = %q, %v; want %q, %v", got.Tenant.Description, got.Tenant.Metadata, desc, want)
	}

	// Nil fields are omitted from the body, so the stored values stay.
	if _, err := tr.UpdateTenant(ctx, &transport.UpdateTenantRequest{TenantID: "acme", Name: "Acme Inc"}); err != nil {
		t.Fatal(err)
	}
	got, err = tr.GetTenant(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	if got.Tenant.Description != desc || !maps.Equal(got.Tenant.Metadata, want) {
		t.Fatalf("rename changed descriptive fields: %q, %v", got.Tenant.Description, got.Tenant.Metadata)
	}
}

func TestREST_UpdateTenant_EmptyMetadataClears(t *testing.T) {
	tr := descriptiveRoundTrip(t)
	ctx := context.Background()
	desc := "to clear"
	if _, err := tr.UpdateTenant(ctx, &transport.UpdateTenantRequest{
		TenantID: "acme", Description: &desc, Metadata: map[string]string{"env": "prod"},
	}); err != nil {
		t.Fatal(err)
	}

	// The empty map survives encoding (omitzero), so it is a clear.
	empty := ""
	resp, err := tr.UpdateTenant(ctx, &transport.UpdateTenantRequest{TenantID: "acme", Description: &empty, Metadata: map[string]string{}})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Tenant.Description != "" || len(resp.Tenant.Metadata) != 0 {
		t.Fatalf("cleared tenant = %q, %v; want both empty", resp.Tenant.Description, resp.Tenant.Metadata)
	}
}

func TestREST_UpdateTenant_OverLimitIsBadRequest(t *testing.T) {
	tr := descriptiveRoundTrip(t)
	_, err := tr.UpdateTenant(context.Background(), &transport.UpdateTenantRequest{
		TenantID: "acme",
		Metadata: map[string]string{"k": strings.Repeat("v", tenant.MaxMetadataValueBytes+1)},
	})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.StatusCode != http.StatusBadRequest {
		t.Fatalf("over-limit metadata = %v; want a RequestError carrying 400", err)
	}
}
