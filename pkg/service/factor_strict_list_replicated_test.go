// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package service_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// sameBinaryHost reports every feature enabled: each replica of a raftharness
// cluster runs this test binary, so there is no older one to gate against.
type sameBinaryHost struct {
	*raftbackend.HostAdapter
}

func (sameBinaryHost) FeatureEnabled(uint64, feature.Feature) bool { return true }

// errEnrollmentCommit is the failure commitFailingKV injects.
var errEnrollmentCommit = errors.New("enrollment commit failed")

// nodeStore is what the store of a node offers the factor service: guarded
// batches and single-key guards.
type nodeStore interface {
	kvstore.MultiGuardedBatchKVStore
	kvstore.AtomicKVStore
}

// commitFailingKV fails, once armed, the batch that writes a factor set
// record: an enrollment gets its primary record and no commit.
type commitFailingKV struct {
	nodeStore
	armed bool
}

func (k *commitFailingKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if k.armed && slices.ContainsFunc(writes, func(w kvstore.KV) bool {
		return strings.HasPrefix(w.Key, "__sys:auth/factorsets/")
	}) {
		return false, errEnrollmentCommit
	}
	return k.nodeStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// replicatedFactorServices starts a 3-replica group on shardID and returns one
// user auth-factor service per host, each over the store a node builds from
// its own host, with those stores.
func replicatedFactorServices(t *testing.T, shardID uint64) ([]service.UserAuthFactorServicer, []*commitFailingKV) {
	t.Helper()
	const hostCount = 3
	c := raftharness.NewCluster(t, hostCount)
	members := make(map[uint64]string, hostCount)
	for i := range c.Hosts {
		members[uint64(i+1)] = c.Addrs[i]
	}
	for i, host := range c.Hosts {
		if err := host.StartShard(members, false, c.CreateFn(), quicraftconfig.Config{
			ShardID: shardID, ReplicaID: uint64(i + 1), MemberIdentities: c.Identities,
		}); err != nil {
			t.Fatalf("StartShard(host %d): %v", i, err)
		}
	}
	c.WaitReadable(t, shardID, c.Hosts...)

	svcs := make([]service.UserAuthFactorServicer, hostCount)
	stores := make([]*commitFailingKV, hostCount)
	for i, host := range c.Hosts {
		h := sameBinaryHost{raftbackend.New(host)}
		kv, err := lifecycle.NewGuardedKVStoreAdapter(
			service.NewKVService(h, shardID), service.NewIndexService(h, shardID), service.NewTransactionService(h, shardID))
		if err != nil {
			t.Fatalf("NewGuardedKVStoreAdapter(host %d): %v", i, err)
		}
		store, ok := kv.(nodeStore)
		if !ok {
			t.Fatalf("%T of host %d has no single-key guards", kv, i)
		}
		stores[i] = &commitFailingKV{nodeStore: store}
		svcs[i], err = service.NewUserAuthFactorService(service.UserAuthFactorServiceConfig{KV: stores[i]})
		if err != nil {
			t.Fatalf("NewUserAuthFactorService(host %d): %v", i, err)
		}
	}
	return svcs, stores
}

// replicatedFactor returns a certificate factor of user 7 registered minute
// minutes into 2026.
func replicatedFactor(id string, minute int) *auth.AuthFactor {
	return &auth.AuthFactor{
		ID: id, UserID: 7, Type: auth.AuthFactorMTLS, Credential: []byte("key-" + id),
		RegisteredAt: time.Date(2026, 1, 1, 0, minute, 0, 0, time.UTC),
	}
}

// strictList calls ListStrict on svc and returns the ids it lists.
func strictList(t *testing.T, svc service.UserAuthFactorServicer) ([]string, error) {
	t.Helper()
	lister, ok := svc.(service.StrictUserAuthFactorLister)
	if !ok {
		t.Fatalf("%T does not implement StrictUserAuthFactorLister", svc)
	}
	factors, err := lister.ListStrict(context.Background(), 7)
	var ids []string
	for _, f := range factors {
		ids = append(ids, f.ID)
	}
	return ids, err
}

// TestListStrict_Replicated: in a 3-replica group every host lists the factors
// another host enrolled and revoked, and every host refuses to answer once an
// enrollment on one of them has reserved its record and not committed, or once
// a record is empty.
func TestListStrict_Replicated(t *testing.T) {
	t.Parallel()
	svcs, stores := replicatedFactorServices(t, 9345)
	ctx := context.Background()
	for i, id := range []string{"f-c", "f-b", "f-a"} {
		if err := svcs[i].Add(ctx, 7, replicatedFactor(id, i)); err != nil {
			t.Fatalf("Add(%s) on host %d: %v", id, i, err)
		}
	}
	if err := svcs[1].Remove(ctx, "f-b", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	for i, svc := range svcs {
		ids, err := strictList(t, svc)
		if err != nil || !slices.Equal(ids, []string{"f-c", "f-b", "f-a"}) {
			t.Fatalf("ListStrict on host %d = %v, %v; want f-c, f-b, f-a", i, ids, err)
		}
	}

	stores[0].armed = true
	if err := svcs[0].Add(ctx, 7, replicatedFactor("reserved", 3)); !errors.Is(err, errEnrollmentCommit) {
		t.Fatalf("Add = %v, want the failed commit", err)
	}
	for i, svc := range svcs {
		ids, err := strictList(t, svc)
		undecided, ok := errors.AsType[*service.FactorMembershipUndecidedError](err)
		if !ok || ids != nil {
			t.Fatalf("ListStrict on host %d = %v, %v; want *FactorMembershipUndecidedError alone", i, ids, err)
		}
		if undecided.UserID != 7 || undecided.FactorID != "reserved" {
			t.Fatalf("undecided error on host %d = %+v, want user 7, factor reserved", i, undecided)
		}
	}

	// A present record that is empty reads back as empty, not as absent.
	const emptyKey = "__sys:auth/factors/empty"
	if err := stores[1].Put(ctx, emptyKey, []byte{}); err != nil {
		t.Fatalf("Put(%s): %v", emptyKey, err)
	}
	for i, svc := range svcs {
		ids, err := strictList(t, svc)
		empty, ok := errors.AsType[*service.FactorSetDecodeError](err)
		if !ok || ids != nil || empty.Key != emptyKey {
			t.Fatalf("ListStrict on host %d = %v, %v; want *FactorSetDecodeError naming %s alone", i, ids, err, emptyKey)
		}
	}
}
