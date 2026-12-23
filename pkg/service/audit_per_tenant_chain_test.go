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

//go:build qrdb_vlog

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// auditSystemShard is the system shard of the audit-home tests.
const auditSystemShard = 1

// auditStore is one store: an MVCC state machine over its own storage.
func auditStore(t *testing.T) *backend.LocalBackend {
	t.Helper()
	mvcc, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCLogs(vlog.NewChain()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(mvcc)
	t.Cleanup(func() { _ = host.Close() })
	return host
}

// auditRaftHost is a cluster node's host: one state machine per Raft group,
// addressed by shard, each gating the audit features as a Raft group does.
type auditRaftHost struct {
	*backend.LocalBackend // the system shard's
	shards                map[uint64]*backend.LocalBackend
}

var _ service.FeatureGatedHost = (*auditRaftHost)(nil)

func (*auditRaftHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f == featuregate.AuditAppend || f == featuregate.VerifiableLogAudit
}

func (h *auditRaftHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	return h.shards[shardID].SyncPropose(ctx, shardID, cmd)
}

func (h *auditRaftHost) SyncRead(ctx context.Context, shardID uint64, q interface{}) (interface{}, error) {
	return h.shards[shardID].SyncRead(ctx, shardID, q)
}

// auditHomes is a node's barrier tenants: each one's home and seal state.
type auditHomes struct {
	home   func(tenantID string) (service.Host, uint64)
	sealed map[string]bool
}

func (h *auditHomes) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationBarrier}, nil
}

func (h *auditHomes) TenantHomeGroup(_ context.Context, id string) (service.Host, uint64, error) {
	if h.sealed[id] {
		return nil, 0, tenant.ErrTenantSealed
	}
	host, shardID := h.home(id)
	return host, shardID, nil
}

// auditNode is one node's replicated audit logger with the stores under it.
type auditNode struct {
	logger *service.ReplicatedLogger
	homes  *auditHomes
	stores map[string]*backend.LocalBackend // by tenant, the system tenant's included
}

// auditNodes returns a standalone node, whose tenants each have an engine of
// their own, and a cluster node, whose tenants each have a Raft group.
func auditNodes(t *testing.T) map[string]*auditNode {
	t.Helper()
	newStores := func() map[string]*backend.LocalBackend {
		return map[string]*backend.LocalBackend{
			tenantid.System: auditStore(t), "acme": auditStore(t), "globex": auditStore(t),
		}
	}
	node := func(system service.Host, stores map[string]*backend.LocalBackend, home func(string) (service.Host, uint64)) *auditNode {
		homes := &auditHomes{home: home, sealed: map[string]bool{}}
		return &auditNode{
			logger: service.NewReplicatedLogger(service.NewSystemShardAuditResolver(system, auditSystemShard, homes, homes)),
			homes:  homes,
			stores: stores,
		}
	}
	local := newStores()
	groups := newStores()
	shards := map[string]uint64{"acme": 7, "globex": 8}
	host := &auditRaftHost{LocalBackend: groups[tenantid.System], shards: map[uint64]*backend.LocalBackend{
		auditSystemShard: groups[tenantid.System], shards["acme"]: groups["acme"], shards["globex"]: groups["globex"],
	}}
	return map[string]*auditNode{
		"standalone": node(local[tenantid.System], local, func(id string) (service.Host, uint64) { return local[id], 0 }),
		"raft":       node(host, groups, func(id string) (service.Host, uint64) { return host, shards[id] }),
	}
}

// stored returns the events of tenantID's chain in the store of owner, read
// from the store itself rather than through the logger's routing.
func (n *auditNode) stored(t *testing.T, owner, tenantID string) []audit.AuditEvent {
	t.Helper()
	got, err := n.stores[owner].SyncRead(context.Background(), 0, audit.QueryRequest{TenantID: tenantID, Filter: audit.Filter{TenantID: tenantID, Limit: 100}})
	if err != nil {
		t.Fatalf("read %s's chain in %s's store: %v", tenantID, owner, err)
	}
	page, ok := got.(*audit.Page)
	if !ok {
		t.Fatalf("read %s's chain in %s's store: got %T", tenantID, owner, got)
	}
	return page.Events
}

// verify requires tenantID's chain to verify from genesis with records events.
func (n *auditNode) verify(t *testing.T, tenantID string, records int64) {
	t.Helper()
	report, err := n.logger.VerifyTenantChain(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("VerifyTenantChain(%s): %v", tenantID, err)
	}
	if !report.Verified || !report.Genesis || report.Records != records {
		t.Fatalf("VerifyTenantChain(%s) = %+v, want %d records verified from genesis", tenantID, report, records)
	}
}

func (n *auditNode) emit(t *testing.T, tenantID, action string) {
	t.Helper()
	ev := audit.AuditEvent{TenantID: tenantID, Actor: "operator", Resource: "barrier", Action: action, Outcome: audit.OutcomeSuccess}
	if err := n.logger.Emit(context.Background(), ev); err != nil {
		t.Fatalf("Emit(%s, %s): %v", tenantID, action, err)
	}
}

// TestAuditChain_PerTenantVerifies_StandaloneAndRaft: on either kind of node
// each barrier tenant's chain is in its own home and verifies from there, and
// no other store -- the system tenant's above all -- holds any of it.
func TestAuditChain_PerTenantVerifies_StandaloneAndRaft(t *testing.T) {
	want := map[string]int64{tenantid.System: 1, "acme": 3, "globex": 2}
	for name, node := range auditNodes(t) {
		t.Run(name, func(t *testing.T) {
			for _, tenantID := range []string{"acme", "globex", tenantid.System, "acme", "globex", "acme"} {
				node.emit(t, tenantID, "read")
			}
			for tenantID, records := range want {
				node.verify(t, tenantID, records)
				for owner := range node.stores {
					held := int64(len(node.stored(t, owner, tenantID)))
					if owner == tenantID && held != records {
						t.Errorf("%s's own store holds %d of its events, want %d", tenantID, held, records)
					}
					if owner != tenantID && held != 0 {
						t.Errorf("%s's store holds %d events of %s, want none", owner, held, tenantID)
					}
				}
			}
		})
	}
}

// TestReplicatedLogger_Emit_SealedTenantIsRecordedOnTheSystemChain: an event
// about a tenant whose barrier is sealed is a platform event. It is on the
// system tenant's chain, naming the tenant, a fail-closed gate lets the
// operation through, and the tenant's own chain goes on after the unseal.
func TestReplicatedLogger_Emit_SealedTenantIsRecordedOnTheSystemChain(t *testing.T) {
	for name, node := range auditNodes(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			node.emit(t, "acme", "read")
			node.homes.sealed["acme"] = true

			attrs := map[string]any{"holder": "alice"}
			ev := audit.AuditEvent{TenantID: "acme", Actor: "alice", Resource: "barrier", Action: "holder-quorum-submit", Outcome: audit.OutcomeSuccess, Attributes: attrs}
			if err := audit.EmitGated(ctx, node.logger, "ceremony", audit.FailClosed, ev); err != nil {
				t.Fatalf("EmitGated while sealed = %v, want the operation let through", err)
			}
			if len(attrs) != 1 {
				t.Fatalf("the caller's attributes were changed: %v", attrs)
			}
			if _, err := node.logger.Query(ctx, audit.Filter{TenantID: "acme"}); !errors.Is(err, tenant.ErrTenantSealed) {
				t.Fatalf("Query while sealed = %v, want tenant.ErrTenantSealed", err)
			}
			if _, err := node.logger.EmitOnce(ctx, ev, "holder"); !errors.Is(err, tenant.ErrTenantSealed) {
				t.Fatalf("EmitOnce while sealed = %v, want tenant.ErrTenantSealed", err)
			}
			platform := node.stored(t, tenantid.System, tenantid.System)
			if len(platform) != 1 {
				t.Fatalf("the system chain holds %+v, want the one event", platform)
			}
			got := platform[0]
			if got.Action != ev.Action || got.Actor != "alice" || got.TenantID != tenantid.System ||
				got.Attributes["sealed_tenant"] != "acme" || got.Attributes["holder"] != "alice" {
				t.Fatalf("recorded %+v, want alice's submission naming acme", got)
			}

			node.homes.sealed["acme"] = false
			node.emit(t, "acme", "write")
			node.verify(t, "acme", 2)
			node.verify(t, tenantid.System, 1)
		})
	}
}
