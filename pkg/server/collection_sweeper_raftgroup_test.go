package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Work journaled in a dedicated Raft group's own store is settled against
// that group's collection service. Resolving the service again by the
// tenant's isolation sends a prefix tenant's entry to the shared store,
// whose not-found settles (deletes) work the shard still holds.
func TestCollectionSweeper_SettlesRaftGroupWorkAgainstTheGroup(t *testing.T) {
	ctx := context.Background()
	const db = "dedicated"

	// The group's own store: collection "c" is mid-drop, recently, so its
	// work entry is not yet settled.
	groupKV := newMockKVService()
	group := &DatabaseServices{Name: db, KV: groupKV, Collection: service.NewCollectionService(groupKV)}
	if _, err := group.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Database: db, Name: "c"}); err != nil {
		t.Fatal(err)
	}
	for key, raw := range groupKV.store {
		if !strings.HasSuffix(key, "__sys:collections/"+db+"/c") {
			continue
		}
		var info service.CollectionInfo
		if err := json.Unmarshal(raw, &info); err != nil {
			t.Fatal(err)
		}
		info.State, info.StateSince = service.CollectionStateDropping, time.Now()
		data, _ := json.Marshal(&info)
		groupKV.store[key] = data
	}
	j := &collectionWorkJournal{kv: groupKV, tenant: tenantid.System}
	if err := j.Record(ctx, db, "c"); err != nil {
		t.Fatal(err)
	}
	workKey := collectionWorkKey(tenantid.System, db, "c")
	if _, ok := groupKV.store[workKey]; !ok {
		t.Fatal("the journal entry was not recorded in the group's store")
	}

	// The shared store holds no collection "c" at all.
	sharedKV, shared := sharedCollectionStore()
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", shared)
	raft := &RaftBackendFactory{
		shards: map[raftShardKey]*raftShard{
			{tenantID: tenantid.System, database: db}: {shardID: 9, replicaID: 1, services: group},
		},
		leaderOf: func(uint64) (uint64, bool, error) { return 1, true, nil },
	}
	reg := NewRESTServiceRegistry(dbReg, nil, tenantid.System).(*restServiceRegistry)
	reg.raftBackend = raft

	srv := New(testConfig(t, false, false), sharedKV, &mockAdminService{},
		WithDatabaseServiceRegistry(dbReg), WithRaftBackendFactory(raft),
		WithCollectionSweepLeader(func() bool { return false }))
	sweeper := &collectionSweeper{registry: reg, targets: srv.collectionSweepTargets, staleAfter: time.Minute, logger: slog.Default()}
	sweeper.sweepOnce(ctx)

	if _, ok := groupKV.store[workKey]; !ok {
		t.Fatal("the group's unfinished work entry was settled against the shared store")
	}
}
