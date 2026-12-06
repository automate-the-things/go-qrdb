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
	"reflect"
	"testing"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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
