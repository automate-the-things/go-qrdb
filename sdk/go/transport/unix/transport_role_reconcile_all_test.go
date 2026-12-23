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

package unix

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	unixserver "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// unixTenants is a tenant service holding tenants t1 and broken.
func unixTenants(t *testing.T) tenant.TenantServicer {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"t1", "broken"} {
		if _, err := svc.CreateTenant(context.Background(), id, "Tenant "+id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatal(err)
		}
	}
	return svc
}

// TestUnixRT_ReconcileBuiltInRolesAllTenants proves each tenant's report, and
// a failing tenant, survive the unix-socket gRPC wire intact.
func TestUnixRT_ReconcileBuiltInRolesAllTenants(t *testing.T) {
	rsvc := &mockRoleSvc{
		reconcileFn: func(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
			if tenantID == "broken" {
				return nil, errors.New("backend unavailable")
			}
			return reconcileFixture(tenantID), nil
		},
	}
	tr, cleanup := startAuthServer(t, unixserver.WithRoleService(rsvc), unixserver.WithTenantService(unixTenants(t)))
	defer cleanup()

	resp, err := tr.ReconcileBuiltInRolesAllTenants(context.Background())
	if err != nil {
		t.Fatalf("ReconcileBuiltInRolesAllTenants: %v", err)
	}
	var t1 *transport.ReconcileRolesResponse
	for i := range resp.Tenants {
		if resp.Tenants[i].TenantID == "t1" {
			t1 = &resp.Tenants[i]
		}
	}
	if t1 == nil || len(t1.Roles) != 2 || t1.Roles[0].Removed[0] != "sdlc:register" || !t1.Roles[1].Created {
		t.Fatalf("tenants = %+v; want t1 with the fixture's changes", resp.Tenants)
	}
	if len(resp.Failed) != 1 || resp.Failed[0].TenantID != "broken" || resp.Failed[0].Error == "" {
		t.Fatalf("failed = %+v; want broken with its error", resp.Failed)
	}
}

// TestUnixRT_ReconcileBuiltInRolesAllTenants_Unconfigured: a server without a
// tenant service answers with an error, not an empty report.
func TestUnixRT_ReconcileBuiltInRolesAllTenants_Unconfigured(t *testing.T) {
	tr, cleanup := startAuthServer(t, unixserver.WithRoleService(&mockRoleSvc{}))
	defer cleanup()

	if resp, err := tr.ReconcileBuiltInRolesAllTenants(context.Background()); err == nil {
		t.Fatalf("succeeded without a tenant service: %+v", resp)
	}
}

func TestUnixRT_ReconcileBuiltInRolesAllTenants_ClosedTransport(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.ReconcileBuiltInRolesAllTenants(context.Background())
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}
