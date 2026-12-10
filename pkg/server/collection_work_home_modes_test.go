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

package server_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// homeGroupShard is the Raft group the test tenant's home store lives in.
const homeGroupShard = uint64(4301)

const workTenant = "tenant-a"

// fixedHome resolves the test tenant to one home store.
type fixedHome struct{ store kvstore.KVStore }

func (h fixedHome) Resolve(_ context.Context, _ string) (kvstore.KVStore, error) {
	return h.store, nil
}

// workNode is one node's view: the system shard's KV, the tenant's home
// store, and a server over them that leads the collection sweep.
type workNode struct {
	system service.KVServicer
	home   kvstore.KVStore
	// data is the KV of the barrier tenant's home its databases are
	// served from (the collection records and the document keys).
	data func(t *testing.T) *server.DatabaseServices
	srv  *server.Server
}

func newWorkNode(t *testing.T, system service.KVServicer, homes tenant.StoreResolver, home kvstore.KVStore,
	homeOpts []server.ServerOption, data func(t *testing.T, id string) *server.DatabaseServices) *workNode {
	t.Helper()
	dbReg := server.NewDatabaseServiceRegistry("system")
	svcs := &server.DatabaseServices{
		Name:       "appdb",
		KV:         system,
		Collection: service.NewCollectionService(system),
	}
	dbReg.Register("system", svcs)
	dbReg.Register("appdb", svcs)
	srv := server.NewServerForTest(t, system, append(homeOpts,
		server.WithDatabaseServiceRegistry(dbReg),
		server.WithTenantService(server.BarrierTenantsForTest(workTenant)),
		server.WithCollectionWorkHomes(homes),
		server.WithCollectionSweepLeader(func() bool { return true }))...)
	return &workNode{system: system, home: home, srv: srv,
		data: func(t *testing.T) *server.DatabaseServices { t.Helper(); return data(t, workTenant) }}
}

// systemKeys returns every key of the system shard, internal keys included.
func systemKeys(t *testing.T, kv service.KVServicer) []string {
	t.Helper()
	keys, err := kv.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("list the system shard: %v", err)
	}
	return keys
}

func homeWork(t *testing.T, home kvstore.KVStore) []string {
	t.Helper()
	var keys []string
	err := home.Scan(context.Background(), service.CollectionWorkPrefix, func(key string, _ []byte) error {
		keys = append(keys, key)
		return nil
	})
	if err != nil {
		t.Fatalf("scan the home's collection work: %v", err)
	}
	return keys
}

// dataWork lists the collection work entries in a tenant's home store, at
// any database namespace.
func dataWork(t *testing.T, home *server.DatabaseServices) []string {
	t.Helper()
	// MVCC ListAll: the KV listing leaves out root-level "__" keys, and
	// the journal entries are exactly that.
	keys, err := home.MVCC.ListAll(context.Background(), service.CollectionWorkPrefix)
	if err != nil {
		t.Fatalf("list the home's collection work: %v", err)
	}
	return keys
}

// markDropping rewrites the tenant's collection records DROPPING an hour
// ago: a drop that crashed after marking them.
func markDropping(t *testing.T, kv service.KVServicer) {
	t.Helper()
	ctx := context.Background()
	marked := 0
	for _, key := range systemKeys(t, kv) {
		if !strings.Contains(key, "__sys:collections/") {
			continue
		}
		raw, err := kv.Get(ctx, key)
		if err != nil {
			t.Fatalf("get %s: %v", key, err)
		}
		var info service.CollectionInfo
		if err := json.Unmarshal(raw, &info); err != nil {
			t.Fatalf("decode %s: %v", key, err)
		}
		info.State = service.CollectionStateDropping
		info.StateSince = time.Now().Add(-time.Hour)
		data, err := json.Marshal(&info)
		if err != nil {
			t.Fatal(err)
		}
		if err := kv.Put(ctx, key, data); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
		marked++
	}
	if marked == 0 {
		t.Fatal("no collection record to mark")
	}
}

// requireJournaledInHome creates a collection for the barrier tenant on
// writer, checks that its work entry is in the tenant's home and not in
// the system shard, then crashes a drop of it and checks that sweeper
// finishes the drop and settles the entry in the home.
func requireJournaledInHome(t *testing.T, writer, sweeper *workNode) {
	t.Helper()
	ctx := context.Background()
	coll, err := writer.srv.ServiceRegistry().CollectionService(workTenant, "appdb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "appdb", Name: "events"}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "appdb", Collection: "events", Document: map[string]interface{}{"k": "v"}}); err != nil {
		t.Fatal(err)
	}

	// Residue scan of the system shard: nothing of the tenant's collection,
	// neither its journal entry nor its record nor its documents.
	for _, key := range systemKeys(t, writer.system) {
		if strings.Contains(key, service.CollectionWorkPrefix) || strings.Contains(key, "__sys:collections/") || strings.Contains(key, "__col:") {
			t.Fatalf("the barrier tenant's collection is in the system shard: %s", key)
		}
	}
	if got := dataWork(t, sweeper.data(t)); len(got) != 1 || !strings.Contains(got[0], workTenant+"/appdb/events") {
		t.Fatalf("home collection work = %v, want the one entry of %s/appdb/events", got, workTenant)
	}

	markDropping(t, writer.data(t).KV)
	if got := server.SweepCollectionsOnceForTest(ctx, sweeper.srv); got != 1 {
		t.Fatalf("sweepOnce finished %d collections, want 1", got)
	}
	for _, key := range systemKeys(t, sweeper.data(t).KV) {
		if strings.Contains(key, "__sys:collections/") || strings.Contains(key, "__col:") {
			t.Fatalf("the interrupted drop was not finished: %s survives in the tenant's home", key)
		}
	}
	if got := dataWork(t, sweeper.data(t)); len(got) != 0 {
		t.Fatalf("the finished collection's work entry survives in the home: %v", got)
	}
}

// TestCollectionWorkJournal_BarrierTenantJournalsInItsHome_StandaloneAndRaft
// pins row 1729 slice 3: a barrier tenant's collection work journal is
// written to the tenant's home store and never to the system shard, and
// the sweeper reclaims the tenant's collections from that home.
//
// Standalone: the home is tenant.LocalHomes's store under the tenant's own
// barrier on a real pooled barrier registry; the system shard is a
// standalone storage backend.
//
// Raft: a three-node cluster. The system shard and the tenant's home group
// are Raft groups on every node; each node reaches the home the way
// lifecycle.TenantHomes serves it (lifecycle.NewGuardedKVStoreAdapter over
// the group's KV, index and transaction services). Node 1 creates the
// collection and node 2 sweeps it, so the entry is read back through the
// home group's replication.
func TestCollectionWorkJournal_BarrierTenantJournalsInItsHome_StandaloneAndRaft(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		homes, home := server.BarrierTenantHomeForTest(t, workTenant)
		storage := memorystorage.NewStorage()
		t.Cleanup(func() { _ = storage.Close() })
		system := service.NewBackendKVService(database.NewStandaloneBackend(storage))
		homeOpts, data := server.TenantHomesForTest(t, workTenant)
		node := newWorkNode(t, system, homes, home, homeOpts, data)
		requireJournaledInHome(t, node, node)
	})

	t.Run("raft", func(t *testing.T) {
		cluster := raftharness.NewCluster(t, 3)
		members := map[uint64]string{}
		for i, addr := range cluster.Addrs {
			members[uint64(i+1)] = addr
		}
		createFn, err := statemachine.ResolveTyped("memory", "")
		if err != nil {
			t.Fatal(err)
		}
		for i, host := range cluster.Hosts {
			if err := host.StartShard(members, false, createFn, quicraftconfig.Config{
				ShardID: homeGroupShard, ReplicaID: uint64(i + 1), MemberIdentities: cluster.Identities,
			}); err != nil {
				t.Fatalf("StartShard(home group) on node %d: %v", i+1, err)
			}
		}
		cluster.WaitReadable(t, homeGroupShard, cluster.Hosts...)

		// The journal is in the three-replica home group above; the
		// databases are served from the tenant's Raft home group.
		homeOpts, data := server.RaftTenantHomesForTest(t, workTenant)
		nodes := make([]*workNode, 2)
		for i := range nodes {
			adapter := raftbackend.New(cluster.Hosts[i])
			home, err := lifecycle.NewGuardedKVStoreAdapter(
				service.NewKVService(adapter, homeGroupShard),
				service.NewIndexService(adapter, homeGroupShard),
				service.NewTransactionService(adapter, homeGroupShard),
			)
			if err != nil {
				t.Fatal(err)
			}
			system := service.NewKVService(adapter, shard.ShardKV)
			nodes[i] = newWorkNode(t, system, fixedHome{store: home}, home, homeOpts, data)
		}
		requireJournaledInHome(t, nodes[0], nodes[1])
	})
}
