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
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Hooks for the external server_test package. Its tests import packages
// that import this one (pkg/server/lifecycle builds the Raft-mode tenant
// home store), which an internal test cannot.

// NewServerForTest builds a Server over kv with the package tests' config
// and admin service.
func NewServerForTest(t *testing.T, kv service.KVServicer, opts ...ServerOption) *Server {
	t.Helper()
	return New(testConfig(t, false, false), kv, &mockAdminService{}, opts...)
}

// SweepCollectionsOnceForTest runs one pass of s's collection sweeper and
// returns the number of collections it finished.
func SweepCollectionsOnceForTest(ctx context.Context, s *Server) int {
	sweeper := &collectionSweeper{
		registry:   s.buildServiceRegistry(),
		targets:    s.collectionSweepTargets,
		staleAfter: time.Minute,
		logger:     slog.Default(),
	}
	return sweeper.sweepOnce(ctx)
}

// BarrierTenantsForTest is a tenant service that knows the one barrier
// tenant id and lists it.
func BarrierTenantsForTest(id string) tenant.TenantServicer {
	return &listingBarrierTenants{isolationTenantServicer: isolationTenantServicer{isolation: tenant.IsolationBarrier}, id: id}
}

// BarrierTenantHomeForTest registers barrier tenant id on a real pooled
// barrier registry and returns the resolver of its standalone home and
// the home store itself.
func BarrierTenantHomeForTest(t *testing.T, id string) (tenant.StoreResolver, kvstore.KVStore) {
	t.Helper()
	return barrierTenantHome(t, id)
}

// TenantHomesForTest builds a standalone node's homes for barrier tenants ids
// and returns the server option serving their databases from them and the
// services of a tenant's home store.
func TenantHomesForTest(t *testing.T, ids ...string) ([]ServerOption, func(t *testing.T, id string) *DatabaseServices) {
	t.Helper()
	homes, vectors := newTestHomes(t, homeTestRegistry(t, ids...), t.TempDir(), 8)
	return []ServerOption{WithTenantHomes(homes, vectors)}, func(t *testing.T, id string) *DatabaseServices {
		t.Helper()
		return mustServices(t, homes, id)
	}
}

// RaftTenantHomesForTest builds a Raft node's homes for barrier tenants ids,
// one home group each, and returns the server options serving their
// databases from them and the services of a tenant's home group.
func RaftTenantHomesForTest(t *testing.T, ids ...string) ([]ServerOption, func(t *testing.T, id string) *DatabaseServices) {
	t.Helper()
	f, vectors, _, _ := raftTestHomes(t, ids...)
	return []ServerOption{WithRaftBackendFactory(f), WithTenantHomes(nil, vectors)}, func(t *testing.T, id string) *DatabaseServices {
		t.Helper()
		svcs, err := f.Services(context.Background(), id, database.TenantHomeName)
		if err != nil {
			t.Fatalf("home group of %s: %v", id, err)
		}
		return svcs
	}
}
