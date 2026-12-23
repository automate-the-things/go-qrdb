// Copyright 2025 Jeremy Hahn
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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The home-scope test is in package server_test, because the standalone home
// comes from pkg/server/lifecycle, which imports this package. These hand it
// the package-internal fixtures it needs.

// HomeScope is a registry serving one barrier tenant whose locks and
// sequences are in its home.
type HomeScope struct {
	reg *restServiceRegistry
}

// NewHomeScope builds the registry over the shared set svcs, with the given
// home sources.
func NewHomeScope(svcs *DatabaseServices, barriers *seal.BarrierRegistry, hosts *TenantHostRegistry, raft *RaftBackendFactory) *HomeScope {
	dbs := NewDatabaseServiceRegistry("default")
	dbs.Register("default", svcs)
	return &HomeScope{reg: newRESTRegistry(dbs, barriers, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}),
		withTenantHostRegistry(hosts), withRaftBackendFactory(raft))}
}

// Lock returns the lock service of (tenantID, db).
func (h *HomeScope) Lock(tenantID, db string) (service.LockServicer, error) {
	return h.reg.LockService(tenantID, db)
}

// Sequence returns the sequence service of (tenantID, db).
func (h *HomeScope) Sequence(tenantID, db string) (service.SequenceServicer, error) {
	return h.reg.SequenceService(tenantID, db)
}

// Incarnation returns the lock and sequence services of incarnation of
// (tenantID, db), as a handle resolved while it was live holds them.
func (h *HomeScope) Incarnation(t *testing.T, tenantID, db, incarnation string) (service.LockServicer, service.SequenceServicer) {
	t.Helper()
	fence, err := newDatabaseFence(tenantID, db, incarnation, nil)
	if err != nil {
		t.Fatalf("newDatabaseFence: %v", err)
	}
	home := h.reg.homeOf(tenantID, db, &tenant.TenantInfo{ID: tenantID, IsolationType: tenant.IsolationBarrier}, fence)
	if home == nil {
		t.Fatal("homeOf = nil, want the tenant's home")
	}
	return homeLocks{home: home}, homeSequences{home: home}
}

// HasData reports what the isolation-change probe answers for tenantID.
func (h *HomeScope) HasData(ctx context.Context, tenantID string) (bool, error) {
	return newHomeDataProbe(h.reg).TenantHasData(ctx, tenantID)
}

// Reclaimer returns the DROP DATABASE reclaim service over the shared store.
func (h *HomeScope) Reclaimer(svcs *DatabaseServices) *service.KeyspaceReclaimService {
	resolver := &storeResolver{
		tenantSvc:    h.reg.tenantSvc,
		systemTenant: h.reg.systemTenant,
		localHomes:   h.reg.tenantHosts,
	}
	if h.reg.raftBackend != nil {
		resolver.barrier = h.reg.raftBackend
	}
	s := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: svcs.KV, Index: svcs.Index})
	s.SetStoreResolver(resolver)
	return s
}

// NewHomeScopeBarriers returns a pooled barrier registry holding the
// registered, unsealed tenant tenantID, and the tenant's data root.
func NewHomeScopeBarriers(t *testing.T, tenantID string) (*seal.BarrierRegistry, string) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	root, _ := registerVolumeTenant(t, reg, tenantID)
	return reg, root
}

// NewHomeScopeHosts returns a tenant-host registry with no hosts, the gate a
// standalone node's homes attach to.
func NewHomeScopeHosts(barriers *seal.BarrierRegistry) *TenantHostRegistry {
	return NewTenantHostRegistry(barriers, nil, volTestLogger())
}

// NewHomeScopeRaft returns a Raft backend serving tenantID's home group.
func NewHomeScopeRaft(t *testing.T, barriers *seal.BarrierRegistry, tenantID, root string) *RaftBackendFactory {
	t.Helper()
	host, mux := newSharedTestHostAt(t, t.TempDir(), newTestSystemBarrier(t))
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, barriers, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	src.add(tenantID, database.TenantHomeName, 2510, root)
	src.setDedicated(tenantID, database.TenantHomeName)
	return f
}
