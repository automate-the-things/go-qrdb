// Copyright (c) 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// noCatalogRecords is a catalog without records: the databases the probe
// asks about are implicit ones, reached only through the shared shard.
type noCatalogRecords struct{}

func (noCatalogRecords) TenantRecords(context.Context, string) ([]database.DatabaseMeta, error) {
	return nil, nil
}

// TestNodeKeyLogProbe_IndexOnlyDatabaseRefusesStrict: a tenant whose
// database on the shared system shard holds only an index (a definition and
// its entries live in the shard's index manager, not under KV keys) still
// has data on the node-keyed log, so the probe reports the database and a
// strict tightening is refused. Another tenant's index does not count. It
// runs over the real engine, standalone and through raft.
func TestNodeKeyLogProbe_IndexOnlyDatabaseRefusesStrict(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		eng, err := engine.NewMVCCEngine(memory.NewStorage())
		if err != nil {
			t.Fatalf("NewMVCCEngine: %v", err)
		}
		host := backend.NewLocalBackend(eng)
		t.Cleanup(func() { _ = host.Close() })
		assertIndexOnlyDatabaseReported(t, host, shard.ShardKV)
	})
	t.Run("raft", func(t *testing.T) {
		// The harness's system shard runs the bare memory state machine,
		// which has no index subsystem; the node's data shard runs the
		// MVCC state machine (the MVCC engine with its index manager), so
		// the probe is read against a shard of that kind.
		c := raftharness.NewCluster(t, 1)
		const mvccShard = 7
		if err := c.Hosts[0].StartShard(map[uint64]string{1: c.Addrs[0]}, false, store.NewMVCCCreateFunc(), quicraftconfig.Config{
			ShardID: mvccShard, ReplicaID: 1, MemberIdentities: c.Identities,
		}); err != nil {
			t.Fatalf("StartShard(mvcc): %v", err)
		}
		c.WaitReadable(t, mvccShard, c.Hosts[0])
		assertIndexOnlyDatabaseReported(t, raftbackend.New(c.Hosts[0]), mvccShard)
	})
}

func assertIndexOnlyDatabaseReported(t *testing.T, host service.Host, shardID uint64) {
	t.Helper()
	ctx := context.Background()
	idx := service.NewIndexService(host, shardID)
	for _, name := range []string{
		tenant.ComposeNamespace("bt", "appdb") + "by_email",
		tenant.ComposeNamespace("other", tenant.DefaultDatabase) + "by_name",
	} {
		if err := idx.CreateIndex(ctx, name, "email", service.IndexConfig{}); err != nil {
			t.Fatalf("CreateIndex(%s): %v", name, err)
		}
	}
	kv := service.NewKVService(host, shardID)
	if keys, err := kv.ListAll(ctx, tenant.ComposeNamespace("bt", "appdb")); err != nil || len(keys) != 0 {
		t.Fatalf("index-only database: keys %v, err %v; want none", keys, err)
	}

	probe := service.NewNodeKeyLogProbe(noCatalogRecords{},
		service.WithSharedNamespaces(service.NewKVSharedNamespaceReader(kv), tenant.DefaultDatabase, "appdb"))
	got, err := probe.NodeKeyLogDatabases(ctx, "bt")
	if err != nil {
		t.Fatalf("NodeKeyLogDatabases: %v", err)
	}
	if want := []string{"appdb"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeKeyLogDatabases(bt) = %v, want %v", got, want)
	}
	clean, err := probe.NodeKeyLogDatabases(ctx, "clean")
	if err != nil {
		t.Fatalf("NodeKeyLogDatabases(clean): %v", err)
	}
	if len(clean) != 0 {
		t.Fatalf("NodeKeyLogDatabases(clean) = %v, want none", clean)
	}
}

// TestVectorInventory_ProbeSeesEveryMembersVectors pins that the strict
// tightening's shared-vector probe is cluster-authoritative (#1576 round 22
// P1): a tenant's vector namespace created on one member only is reported
// by the probe of another member, whose own node-local store is empty, and
// is no longer reported once deleted.
func TestVectorInventory_ProbeSeesEveryMembersVectors(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		eng, err := engine.NewMVCCEngine(memory.NewStorage())
		if err != nil {
			t.Fatalf("NewMVCCEngine: %v", err)
		}
		host := backend.NewLocalBackend(eng)
		t.Cleanup(func() { _ = host.Close() })
		kv := service.NewKVService(host, shard.ShardKV)
		assertVectorInventoryProbe(t, kv, 2, kv)
	})
	t.Run("raft", func(t *testing.T) {
		// The harness's system shard runs the bare memory state machine;
		// the node's system shard runs the MVCC state machine, so the
		// inventory is replicated through a three-member shard of that kind.
		const hostCount = 3
		const mvccShard = 7
		c := raftharness.NewCluster(t, hostCount)
		members := make(map[uint64]string, hostCount)
		for i := range c.Hosts {
			members[uint64(i+1)] = c.Addrs[i]
		}
		for i, h := range c.Hosts {
			if err := h.StartShard(members, false, store.NewMVCCCreateFunc(), quicraftconfig.Config{
				ShardID: mvccShard, ReplicaID: uint64(i + 1), MemberIdentities: c.Identities,
			}); err != nil {
				t.Fatalf("StartShard(mvcc, replica %d): %v", i+1, err)
			}
		}
		c.WaitReadable(t, mvccShard, c.Hosts...)

		var leader uint64
		deadline := time.Now().Add(raftharness.Bound)
		for leader == 0 && time.Now().Before(deadline) {
			for _, h := range c.Hosts {
				if id, known, err := h.LeaderID(mvccShard); err == nil && known && id != 0 {
					leader = id
					break
				}
			}
			if leader == 0 {
				time.Sleep(20 * time.Millisecond)
			}
		}
		if leader == 0 {
			t.Fatalf("no leader for shard %d within %s", mvccShard, raftharness.Bound)
		}
		follower := leader%hostCount + 1
		leaderKV := service.NewKVService(raftbackend.New(c.Hosts[leader-1]), mvccShard)
		followerKV := service.NewKVService(raftbackend.New(c.Hosts[follower-1]), mvccShard)
		assertVectorInventoryProbe(t, followerKV, follower, leaderKV)
	})
}

// assertVectorInventoryProbe creates a tenant's vector namespace on the
// member whose inventory is creatorKV only, and reads the probe of a member
// whose system KV is probeKV and whose own node-local store stays empty.
func assertVectorInventoryProbe(t *testing.T, creatorKV service.VectorInventoryKV, creatorNode uint64, probeKV service.KVServicer) {
	t.Helper()
	ctx := context.Background()
	creatorLocal := vector.NewMemoryVectorStorage()
	creator := service.NewInventoriedVectorStorage(creatorLocal, creatorKV, creatorNode)
	t.Cleanup(func() { _ = creator.Close() })
	probeLocal := vector.NewMemoryVectorStorage()
	t.Cleanup(func() { _ = probeLocal.Close() })

	reader := service.NewKVSharedNamespaceReader(probeKV, service.WithSharedVectorNamespaces(service.NewVectorInventory(probeKV, probeLocal)))
	nodeLocalOnly := service.NewKVSharedNamespaceReader(probeKV, service.WithSharedVectorNamespaces(probeLocal))

	ns := tenant.ComposeNamespace("bt", tenant.DefaultDatabase) + "docs"
	if err := creator.CreateNamespace(ctx, &vector.NamespaceInfo{Name: ns, Dimension: 2}); err != nil {
		t.Fatalf("CreateNamespace on the creating member: %v", err)
	}

	has, err := reader.HasTenantData(ctx, "bt", tenant.DefaultDatabase)
	if err != nil {
		t.Fatalf("HasTenantData: %v", err)
	}
	if !has {
		t.Fatal("the probe must report the tenant's vectors another member holds")
	}
	// The node-local store, the probe's source before the fix, sees nothing.
	if local, err := nodeLocalOnly.HasTenantData(ctx, "bt", tenant.DefaultDatabase); err != nil || local {
		t.Fatalf("probing member's own store: has=%v err=%v, want false <nil>", local, err)
	}
	if other, err := reader.HasTenantData(ctx, "other", tenant.DefaultDatabase); err != nil || other {
		t.Fatalf("tenant without vectors: has=%v err=%v, want false <nil>", other, err)
	}

	// The strict tightening refuses a tenant its node-key log probe lists a
	// database for (tenant.NodeKeyLogProbe). Wired with the inventory, the
	// probing member refuses for vectors only another member holds; wired
	// with its own store, as before the fix, it would accept the tightening.
	probe := service.NewNodeKeyLogProbe(noCatalogRecords{}, service.WithSharedNamespaces(reader, tenant.DefaultDatabase))
	if dbs, err := probe.NodeKeyLogDatabases(ctx, "bt"); err != nil || len(dbs) != 1 || dbs[0] != tenant.DefaultDatabase {
		t.Fatalf("tightening probe: dbs=%v err=%v, want [%s] <nil> (tightening refused)", dbs, err, tenant.DefaultDatabase)
	}
	localProbe := service.NewNodeKeyLogProbe(noCatalogRecords{}, service.WithSharedNamespaces(nodeLocalOnly, tenant.DefaultDatabase))
	if dbs, err := localProbe.NodeKeyLogDatabases(ctx, "bt"); err != nil || len(dbs) != 0 {
		t.Fatalf("node-local tightening probe: dbs=%v err=%v, want none <nil>", dbs, err)
	}
	if dbs, err := probe.NodeKeyLogDatabases(ctx, "other"); err != nil || len(dbs) != 0 {
		t.Fatalf("tightening probe for a tenant without vectors: dbs=%v err=%v, want none <nil>", dbs, err)
	}

	if err := creator.DeleteNamespace(ctx, ns); err != nil {
		t.Fatalf("DeleteNamespace: %v", err)
	}
	if has, err := reader.HasTenantData(ctx, "bt", tenant.DefaultDatabase); err != nil || has {
		t.Fatalf("after delete: has=%v err=%v, want false <nil>", has, err)
	}
}

// TestVectorInventory_FailsClosed pins the inventory's failure handling: a
// marker that cannot be written refuses the create, a delete of a namespace
// the store no longer holds still removes its marker, and a marker read
// error fails the probe.
func TestVectorInventory_FailsClosed(t *testing.T) {
	ctx := context.Background()
	ns := tenant.ComposeNamespace("bt", tenant.DefaultDatabase) + "docs"

	t.Run("unwritable marker refuses the create", func(t *testing.T) {
		local := vector.NewMemoryVectorStorage()
		t.Cleanup(func() { _ = local.Close() })
		s := service.NewInventoriedVectorStorage(local, &inventoryKV{putErr: errors.New("no quorum")}, 1)
		err := s.CreateNamespace(ctx, &vector.NamespaceInfo{Name: ns, Dimension: 2})
		var ie *service.VectorInventoryError
		if !errors.As(err, &ie) {
			t.Fatalf("CreateNamespace: err=%v, want *VectorInventoryError", err)
		}
		if infos, _ := local.ListNamespaces(ctx); len(infos) != 0 {
			t.Fatalf("a refused create left namespaces %v", infos)
		}
	})

	t.Run("delete of a missing namespace removes its marker", func(t *testing.T) {
		kv := &inventoryKV{keys: map[string]bool{}}
		local := vector.NewMemoryVectorStorage()
		t.Cleanup(func() { _ = local.Close() })
		s := service.NewInventoriedVectorStorage(local, kv, 1)
		if err := s.CreateNamespace(ctx, &vector.NamespaceInfo{Name: ns, Dimension: 2}); err != nil {
			t.Fatalf("CreateNamespace: %v", err)
		}
		// The store loses the namespace behind the inventory's back.
		if err := local.DeleteNamespace(ctx, ns); err != nil {
			t.Fatalf("inner DeleteNamespace: %v", err)
		}
		if err := s.DeleteNamespace(ctx, ns); !errors.Is(err, vector.ErrNamespaceNotFound) {
			t.Fatalf("DeleteNamespace: err=%v, want ErrNamespaceNotFound", err)
		}
		if len(kv.keys) != 0 {
			t.Fatalf("stale markers left: %v", kv.keys)
		}
	})

	t.Run("read error fails the probe", func(t *testing.T) {
		inv := service.NewVectorInventory(&inventoryKV{listErr: errors.New("no quorum")}, nil)
		if _, err := inv.ListNamespaces(ctx); err == nil {
			t.Fatal("an inventory read error must fail the list")
		}
	})
}

// inventoryKV is an in-memory VectorInventoryKV with injectable failures.
type inventoryKV struct {
	keys    map[string]bool
	putErr  error
	listErr error
}

func (k *inventoryKV) Put(_ context.Context, key string, _ []byte) error {
	if k.putErr != nil {
		return k.putErr
	}
	k.keys[key] = true
	return nil
}

func (k *inventoryKV) Delete(_ context.Context, key string) error {
	delete(k.keys, key)
	return nil
}

func (k *inventoryKV) ListAll(_ context.Context, _ string) ([]string, error) {
	if k.listErr != nil {
		return nil, k.listErr
	}
	out := make([]string, 0, len(k.keys))
	for key := range k.keys {
		out = append(out, key)
	}
	return out, nil
}
