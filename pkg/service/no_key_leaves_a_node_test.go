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

package service

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// ownKeyStrategy is a provider strategy whose key needs no caller
// credential: the default provider reports a registered strategy it does not
// know as platform custody (a device-held key on the node), so a node
// initializes it from the owner's init statement on its own.
const ownKeyStrategy seal.StrategyID = "test-device-held"

// nodeKeyProvider is one node's BarrierKeyProvider: the default provider over
// a registry holding ownKeyStrategy, which records the node every request
// names.
type nodeKeyProvider struct {
	inner seal.BarrierKeyProvider

	mu    sync.Mutex
	nodes []string
}

var _ seal.BarrierKeyProvider = (*nodeKeyProvider)(nil)

func newNodeKeyProvider(t *testing.T) *nodeKeyProvider {
	t.Helper()
	reg := seal.NewDefaultStrategyRegistry()
	if err := reg.Register(ownKeyStrategy, func() (seal.SealingStrategy, error) {
		return seal.NewSoftwareStrategy(context.Background(), []byte("node-device-secret"))
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	return &nodeKeyProvider{inner: seal.NewBarrierKeyProvider(reg)}
}

func (p *nodeKeyProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.mu.Lock()
	p.nodes = append(p.nodes, req.NodeID)
	p.mu.Unlock()
	return p.inner.BarrierStrategy(ctx, req)
}

func (p *nodeKeyProvider) requestedNodes() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.nodes...)
}

// ownKeyNode is one node serving the tenant's barrier: its tenant service,
// over its own barrier registry, names the node to its provider.
type ownKeyNode struct {
	id       string
	provider *nodeKeyProvider
	tenants  *tenant.TenantService
}

// ownKeyCluster is the tenant services of the nodes a tenant's placement has
// named so far. They share the replicated tenant records (meta) and nothing
// else: each node has its own system barrier and tenant barrier registry.
type ownKeyCluster struct {
	t     *testing.T
	meta  *seal.MemoryBackend
	nodes map[string]*ownKeyNode
}

func newOwnKeyCluster(t *testing.T) *ownKeyCluster {
	return &ownKeyCluster{t: t, meta: seal.NewMemoryBackend(), nodes: map[string]*ownKeyNode{}}
}

// node returns id's node, composing it on first use.
func (c *ownKeyCluster) node(id string) *ownKeyNode {
	c.t.Helper()
	if n, ok := c.nodes[id]; ok {
		return n
	}
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("system-passphrase-"+id))
	if err != nil {
		c.t.Fatalf("%s: NewSoftwareStrategy: %v", id, err)
	}
	system, err := seal.NewStorageBarrier(log, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		c.t.Fatalf("%s: NewStorageBarrier: %v", id, err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		c.t.Fatalf("%s: Initialize (system): %v", id, err)
	}
	reg, _, allocator := sealtest.PooledRegistry(c.t, system)
	provider := newNodeKeyProvider(c.t)
	tenants, err := tenant.NewTenantService(c.meta, reg, log,
		tenant.WithBarrierKeyProvider(provider), tenant.WithNodeID(id), tenant.WithVolumeAllocator(allocator),
		tenant.WithDefaultEntitlements(&quota.Entitlements{
			AllowedIsolationModes: []string{quota.IsolationModeRaft},
			AllowDedicatedRaft:    true,
			AllowedVolumePools:    []string{"default"},
		}))
	if err != nil {
		c.t.Fatalf("%s: NewTenantService: %v", id, err)
	}
	n := &ownKeyNode{id: id, provider: provider, tenants: tenants}
	c.nodes[id] = n
	return n
}

// keyPlacedReplicas does what each node's barrier init watcher does for the
// owner's init statement once the placement names the node: it initializes
// the node's own key through the node's provider. Nothing is sent between
// nodes.
func (c *ownKeyCluster) keyPlacedReplicas(p *placement.Placement) {
	c.t.Helper()
	for _, r := range p.Replicas {
		n := c.node(r.NodeID)
		if err := n.tenants.TenantBarrierSelfInit(context.Background(), p.TenantID, ownKeyStrategy, "", 1); err != nil {
			c.t.Fatalf("%s: TenantBarrierSelfInit: %v", r.NodeID, err)
		}
	}
}

// fingerprints returns every composed node's key fingerprint of tenantID's
// barrier, failing on a node with no key or two nodes with the same one.
func (c *ownKeyCluster) fingerprints(tenantID string) map[string]string {
	c.t.Helper()
	byNode := map[string]string{}
	owner := map[string]string{}
	for id, n := range c.nodes {
		st, err := n.tenants.TenantBarrierStatus(context.Background(), tenantID)
		if err != nil {
			c.t.Fatalf("%s: TenantBarrierStatus: %v", id, err)
		}
		if !st.Initialized || st.Sealed || st.KeyFingerprint == "" {
			c.t.Fatalf("%s: barrier initialized=%v sealed=%v fingerprint=%q, want an unsealed key of its own",
				id, st.Initialized, st.Sealed, st.KeyFingerprint)
		}
		if other, dup := owner[st.KeyFingerprint]; dup {
			c.t.Fatalf("%s and %s hold the same barrier key (fingerprint %s)", other, id, st.KeyFingerprint)
		}
		owner[st.KeyFingerprint] = id
		byNode[id] = st.KeyFingerprint
	}
	return byNode
}

// TestCreateScaleRebalance_EachNewReplicaMakesItsOwnKey: no barrier key
// leaves a node (SPEC row barrier-key-provider). A dedicated-raft database is
// created on two nodes, scaled to a third and moved to a fourth; each node
// the placement names keys itself through its own provider, under its own
// node ID, and every node's key fingerprint differs. A key made earlier is
// never replaced by a later step.
func TestCreateScaleRebalance_EachNewReplicaMakesItsOwnKey(t *testing.T) {
	ctx := scaleCtx()
	host := &fakeRaftHost{leaderID: 1, leaderOK: true}
	svc, store, _ := newScaleDatabaseService(t, healthyNodes("n1", "n2", "n3"),
		&quota.Quotas{MaxReplicasPerGroup: 10, MaxTotalReplicas: 100}, host)

	cluster := newOwnKeyCluster(t)
	if _, err := cluster.node("n1").tenants.CreateTenant(context.Background(), scaleTenantID, scaleTenantID,
		tenant.IsolationRaft, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	placed := func(step string, want int) *placement.Placement {
		t.Helper()
		p, err := store.Get(ctx, scaleTenantID, "db1")
		if err != nil {
			t.Fatalf("%s: placement: %v", step, err)
		}
		if len(p.Replicas) != want {
			t.Fatalf("%s: %d replicas placed, want %d", step, len(p.Replicas), want)
		}
		cluster.keyPlacedReplicas(p)
		return p
	}
	kept := func(step string, before, after map[string]string) {
		t.Helper()
		for id, fp := range before {
			if after[id] != fp {
				t.Fatalf("%s: %s's key changed from %s to %s", step, id, fp, after[id])
			}
		}
	}

	// Create: two replicas, two keys.
	createScaleDB(t, svc, "db1", 2)
	p := placed("create", 2)
	created := cluster.fingerprints(scaleTenantID)
	if len(created) != 2 {
		t.Fatalf("create: %d nodes keyed, want 2", len(created))
	}

	// Scale: the third replica makes its own key.
	if _, err := svc.ScaleForTenant(ctx, "db1", 3); err != nil {
		t.Fatalf("ScaleForTenant: %v", err)
	}
	p = placed("scale", 3)
	scaled := cluster.fingerprints(scaleTenantID)
	if len(scaled) != 3 {
		t.Fatalf("scale: %d nodes keyed, want 3", len(scaled))
	}
	kept("scale", created, scaled)

	// Rebalance: move a follower to a fourth node, which makes its own key.
	var leader placement.Replica
	var from string
	for _, r := range p.Replicas {
		switch {
		case r.ReplicaID == host.leaderID:
			leader = r
		case from == "":
			from = r.NodeID
		}
	}
	if leader.NodeID == "" || from == "" {
		t.Fatalf("rebalance: no leader (replica %d) and follower in %+v", host.leaderID, p.Replicas)
	}
	rebalance := &RebalanceService{
		host:           hostForMove(t),
		placementStore: store,
		selfNodeID:     leader.NodeID,
		raftHost:       host,
		logger:         testLogger(),
	}
	if err := rebalance.moveTenantGroupShard(context.Background(),
		RebalanceMovePlan{ShardID: p.ShardID, FromNode: from, ToNode: "n4"}, p); err != nil {
		t.Fatalf("moveTenantGroupShard: %v", err)
	}
	p = placed("rebalance", 3)
	if _, ok := p.ReplicaForNode("n4"); !ok {
		t.Fatal("rebalance: n4 is not placed")
	}
	moved := cluster.fingerprints(scaleTenantID)
	if len(moved) != 4 {
		t.Fatalf("rebalance: %d nodes keyed, want 4", len(moved))
	}
	kept("rebalance", scaled, moved)

	// Every node asked its own provider, naming itself and no other node.
	for id, n := range cluster.nodes {
		asked := n.provider.requestedNodes()
		if len(asked) == 0 {
			t.Fatalf("%s: its provider was never asked for a key", id)
		}
		for _, named := range asked {
			if named != id {
				t.Fatalf("%s: its provider was asked for node %q", id, named)
			}
		}
	}
}
