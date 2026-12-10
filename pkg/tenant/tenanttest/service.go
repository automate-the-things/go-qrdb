// Copyright (c) 2026 Jeremy Hahn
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

package tenanttest

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Service returns the production TenantService over an in-memory metadata
// store, an initialized system barrier and a barrier registry with one real
// volume pool ("default", a dir volume in a temp directory). Every tenant
// is isolated (ruling 1897), so a tenant created through it -- barrier by
// default, or volume -- gets its own barrier and store, exactly as on a
// node, instead of a record a seal-less service can only refuse.
func Service(tb testing.TB) (*tenant.TenantService, *seal.BarrierRegistry) {
	tb.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("tenanttest-system-barrier"))
	if err != nil {
		tb.Fatalf("tenanttest: NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath: "system/root-key",
	}, strategy)
	if err != nil {
		tb.Fatalf("tenanttest: NewStorageBarrier: %v", err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		tb.Fatalf("tenanttest: Initialize system barrier: %v", err)
	}
	reg, _, allocator := sealtest.PooledRegistry(tb, system)
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), reg, logger, tenant.WithVolumeAllocator(allocator))
	if err != nil {
		tb.Fatalf("tenanttest: NewTenantService: %v", err)
	}
	return svc, reg
}

// Resolver returns the StoreResolver a standalone node builds over shared:
// tenants resolve through reg, with the local home-store source attached.
func Resolver(tb testing.TB, shared kvstore.KVStore, reg *seal.BarrierRegistry, tenants tenant.TenantServicer) tenant.StoreResolver {
	tb.Helper()
	resolver, err := tenant.NewStoreResolver(shared, reg, tenants)
	if err != nil {
		tb.Fatalf("tenanttest: NewStoreResolver: %v", err)
	}
	homes, err := tenant.NewLocalHomes(reg)
	if err != nil {
		tb.Fatalf("tenanttest: NewLocalHomes: %v", err)
	}
	router, ok := resolver.(tenant.HomeRouter)
	if !ok {
		tb.Fatalf("tenanttest: resolver %T routes no homes", resolver)
	}
	router.SetHomeStoreSource(homes)
	return resolver
}
