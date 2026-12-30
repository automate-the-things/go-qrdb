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

package idpmap

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// mapResolver resolves the stores it holds; any other tenant is sealed.
type mapResolver map[string]kvstore.KVStore

func (r mapResolver) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if kv, ok := r[tenantID]; ok {
		return kv, nil
	}
	return nil, tenant.ErrTenantSealed
}

// liveInEveryTenant answers each lookup with a live role of the tenant asked
// for, so that only the store separates the tenants.
func liveInEveryTenant() RoleLookup {
	return lookupFunc(func(ctx context.Context, id string) (*role.Role, error) {
		return &role.Role{ID: id, Name: "dev", TenantID: tenant.FromContext(ctx)}, nil
	})
}

func in(tenantID string) context.Context {
	return tenant.WithTenantID(context.Background(), tenantID)
}

func TestRouting_TenantsAreIsolated(t *testing.T) {
	acme, globex := newMemKV(), newMemKV()
	svc, err := NewRoutingService(mapResolver{"acme": acme, "globex": globex}, WithRoleLookup(liveInEveryTenant()))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	req := request("shared-role-id")
	req.TenantID = ""
	m, err := svc.CreateMapping(in("acme"), req)
	if err != nil || m.TenantID != "acme" {
		t.Fatalf("CreateMapping = %+v, %v", m, err)
	}
	if req.TenantID != "" {
		t.Errorf("the create changed the caller's request")
	}
	if len(acme.mappingKeys()) != 3 || len(globex.mappingKeys()) != 0 {
		t.Fatalf("keys: acme %v, globex %v", acme.mappingKeys(), globex.mappingKeys())
	}

	// The other tenant neither sees nor deletes it, by ID or by list.
	var notFound *MappingNotFoundError
	if _, err := svc.GetMapping(in("globex"), m.ID); !errors.As(err, &notFound) {
		t.Errorf("GetMapping from globex = %v, want *MappingNotFoundError", err)
	}
	if err := svc.DeleteMapping(in("globex"), m.ID); !errors.As(err, &notFound) {
		t.Errorf("DeleteMapping from globex = %v, want *MappingNotFoundError", err)
	}
	if list, err := svc.ListMappings(in("globex"), &ListMappingsRequest{}); err != nil || list.Total != 0 {
		t.Errorf("ListMappings from globex = %+v, %v", list, err)
	}

	// Naming the other tenant is refused.
	var denied *tenant.CrossTenantDeniedError
	if _, err := svc.ListMappings(in("globex"), &ListMappingsRequest{TenantID: "acme"}); !errors.As(err, &denied) {
		t.Errorf("list of acme from globex = %v, want *tenant.CrossTenantDeniedError", err)
	}
	if _, err := svc.CreateMapping(in("globex"), request("r")); !errors.As(err, &denied) {
		t.Errorf("create in acme from globex = %v, want *tenant.CrossTenantDeniedError", err)
	}

	// The same mapping is no duplicate in the other tenant.
	if _, err := svc.CreateMapping(in("globex"), req); err != nil {
		t.Errorf("the same mapping in globex: %v", err)
	}
	if got, err := svc.GetMapping(in("acme"), m.ID); err != nil || got.ID != m.ID {
		t.Errorf("GetMapping from acme = %+v, %v", got, err)
	}
	if err := svc.DeleteMapping(in("acme"), m.ID); err != nil {
		t.Errorf("DeleteMapping from acme: %v", err)
	}
	if len(acme.mappingKeys()) != 0 || len(globex.mappingKeys()) != 3 {
		t.Errorf("keys after the delete: acme %v, globex %v", acme.mappingKeys(), globex.mappingKeys())
	}
}

func TestRouting_SealedTenantIsErrTenantSealed(t *testing.T) {
	svc, err := NewRoutingService(mapResolver{}, WithRoleLookup(liveInEveryTenant()))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	revoker, err := NewRoutingRoleRevoker(mapResolver{})
	if err != nil {
		t.Fatalf("NewRoutingRoleRevoker: %v", err)
	}
	ctx := in("acme")
	for name, call := range map[string]func() error{
		"create": func() error { _, err := svc.CreateMapping(ctx, request("r")); return err },
		"get":    func() error { _, err := svc.GetMapping(ctx, "m"); return err },
		"delete": func() error { return svc.DeleteMapping(ctx, "m") },
		"list":   func() error { _, err := svc.ListMappings(ctx, &ListMappingsRequest{}); return err },
		"revoke": func() error { _, err := revoker.RevokeRole(ctx, "acme", "r"); return err },
	} {
		if err := call(); !errors.Is(err, tenant.ErrTenantSealed) {
			t.Errorf("%s in a sealed tenant = %v, want tenant.ErrTenantSealed", name, err)
		}
	}
}

func TestRouting_InvalidUseRefused(t *testing.T) {
	var se *StoreError
	if _, err := NewRoutingService(nil); !errors.As(err, &se) {
		t.Errorf("NewRoutingService(nil) = %v, want *StoreError", err)
	}
	if _, err := NewRoutingRoleRevoker(nil); !errors.As(err, &se) {
		t.Errorf("NewRoutingRoleRevoker(nil) = %v, want *StoreError", err)
	}
	svc, err := NewRoutingService(mapResolver{"acme": plainKV{newMemKV()}})
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	if _, err := svc.GetMapping(in("acme"), "m"); !errors.Is(err, ErrStoreNotAtomic) {
		t.Errorf("a tenant store without an atomic batch = %v, want ErrStoreNotAtomic", err)
	}
	var ve *ValidationError
	if _, err := svc.CreateMapping(in("acme"), nil); !errors.As(err, &ve) {
		t.Errorf("nil create = %v, want *ValidationError", err)
	}
	if _, err := svc.ListMappings(in("acme"), nil); !errors.As(err, &ve) {
		t.Errorf("nil list = %v, want *ValidationError", err)
	}
}
