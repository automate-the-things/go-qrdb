// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// barrierTenants returns the seal-backed tenant service holding ids, each a
// barrier tenant (every tenant is isolated, ruling 1897) whose barrier is
// initialized, and the standalone store resolver over shared that routes each
// of them to its own barrier store.
func barrierTenants(t *testing.T, shared kvstore.KVStore, ids ...string) (*tenant.TenantService, tenant.StoreResolver) {
	t.Helper()
	tenants, _, res := barrierTenantsWithRegistry(t, shared, ids...)
	return tenants, res
}

// barrierTenantsWithRegistry is barrierTenants that also returns the barrier
// registry, for a test that initializes a further tenant's barrier itself.
func barrierTenantsWithRegistry(t *testing.T, shared kvstore.KVStore, ids ...string) (*tenant.TenantService, *seal.BarrierRegistry, tenant.StoreResolver) {
	t.Helper()
	tenants, reg := tenanttest.Service(t)
	ctx := context.Background()
	for _, id := range ids {
		if _, err := tenants.CreateTenant(ctx, id, id, "", tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
		if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant(%s): %v", id, err)
		}
	}
	return tenants, reg, tenanttest.Resolver(t, shared, reg, tenants)
}

// entitledTenantService returns a seal-backed tenant service, built as
// tenanttest.Service builds it, whose operator default entitlements permit
// every isolated type, the "default" volume pool of the pooled registry and a
// system-managed barrier, so tests can create volume tenants beside barrier
// ones.
func entitledTenantService(t *testing.T) (*tenant.TenantService, *seal.BarrierRegistry) {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("service-entitled-system-barrier"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath: "system/root-key",
	}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize system barrier: %v", err)
	}
	reg, _, allocator := sealtest.PooledRegistry(t, system)
	ents := &quota.Entitlements{
		AllowedIsolationModes: []string{
			quota.IsolationModeBarrier, quota.IsolationModeVolume, quota.IsolationModeRaft,
		},
		AllowVolumeStorage:        true,
		AllowDedicatedRaft:        true,
		AllowSystemManagedBarrier: true,
		AllowedVolumePools:        []string{"default"},
	}
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, logger,
		tenant.WithVolumeAllocator(allocator), tenant.WithDefaultEntitlements(ents))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc, reg
}
