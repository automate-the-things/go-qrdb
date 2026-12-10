// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// newNoSealTenantService is the tenant service a seal.enabled=false node
// wires (lifecycle: tenant.NewKVTenantService), holding lockTenantA and
// lockTenantB at the given isolation.
func newNoSealTenantService(t *testing.T, isolation tenant.IsolationType) tenant.TenantServicer {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	ctx := tenant.WithInternalCall(t.Context())
	for _, id := range []string{lockTenantA, lockTenantB} {
		if _, err := svc.CreateTenant(ctx, id, id, isolation, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}
	return svc
}

// TestSQLiteVFSAdmission_NoSealTenantServiceGatesCreate proves the creation
// gate is built over the seal-disabled tenant service, which has no Quotas
// method: a tenant without the sqlite-vfs entitlement is refused, and the
// max_sqlite_databases on its record holds a second database.
func TestSQLiteVFSAdmission_NoSealTenantServiceGatesCreate(t *testing.T) {
	for name, scene := range lockScenesWith {
		if scene.isolation == tenant.IsolationRaft || scene.isolation == tenant.IsolationBarrier {
			// A seal-disabled node refuses a raft- or barrier-isolated
			// tenant at CreateTenant (both need the seal subsystem); it
			// hosts volume tenants only (owner question Q2 of plan 1729).
			continue
		}
		t.Run(name, func(t *testing.T) {
			ts := newNoSealTenantService(t, scene.isolation)
			reg := scene.build(t, ts).registry

			var denied *quota.EntitlementError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, wiringDB), 0x11); !errors.As(err, &denied) {
				t.Fatalf("create with allow_sqlite_vfs off = %v, want *quota.EntitlementError", err)
			}

			ctx := tenant.WithInternalCall(t.Context())
			if _, err := ts.UpdateEntitlements(ctx, lockTenantA, &quota.Entitlements{AllowSQLiteVFS: true}); err != nil {
				t.Fatalf("UpdateEntitlements: %v", err)
			}
			if _, err := ts.UpdateQuotas(ctx, lockTenantA, &quota.Quotas{MaxSQLiteDatabases: 1}); err != nil {
				t.Fatalf("UpdateQuotas: %v", err)
			}
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, wiringDB), 0x21); err != nil {
				t.Fatalf("first database: %v", err)
			}
			var exceeded *quota.ExceededError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, "second.db"), 0x31); !errors.As(err, &exceeded) {
				t.Fatalf("second database at max_sqlite_databases 1 = %v, want *quota.ExceededError", err)
			}
		})
	}
}
