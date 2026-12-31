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

package featuregate

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// readCountKV counts memKV's linearizable reads. On a node each of them is a
// round to the system shard's leader, and an admission makes them one after
// another while the member add that asked for it waits.
type readCountKV struct {
	*memKV
	mu    sync.Mutex
	lists int
	gets  map[string]int
}

func newReadCountKV() *readCountKV {
	return &readCountKV{memKV: newMemKV(), gets: map[string]int{}}
}

func (k *readCountKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	k.lists++
	k.mu.Unlock()
	return k.memKV.ListAll(ctx, prefix)
}

func (k *readCountKV) Get(ctx context.Context, key string) ([]byte, error) {
	k.mu.Lock()
	k.gets[key]++
	k.mu.Unlock()
	return k.memKV.Get(ctx, key)
}

// reset forgets the reads counted so far.
func (k *readCountKV) reset() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.lists, k.gets = 0, map[string]int{}
}

// counts returns the lists and the reads of each key since the last reset.
func (k *readCountKV) counts() (lists int, gets map[string]int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.lists, k.gets
}

// countedCluster is a three-node 0.59 cluster whose admission reads are
// counted, with candidate n5 told of every one of features, and each of them
// decided activated.
func countedCluster(t *testing.T, features []feature.Feature) (*Gate, *readCountKV) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newReadCountKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	for _, f := range features {
		writeDecision(t, kv.memKV, DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 1})
		markTold(t, kv, 5, f)
	}
	return g, kv
}

// admissionReads admits n5 to the shard and returns the reads it took.
func admissionReads(t *testing.T, g *Gate, kv *readCountKV, shard uint64) (lists int, gets map[string]int) {
	t.Helper()
	kv.reset()
	_, err := g.AdmitReplicaAt(shard, "n5:7000")
	require.NoError(t, err)
	return kv.counts()
}

// TestAdmitReplicaAt_ReadsDoNotGrowWithTheActivatedFeatures is issue #3841: an
// admission read every activated feature's decision twice and listed the
// ledger twice for each, about 160 reads one after another with every feature
// activated. On a busy cluster they outlasted the five seconds a member add
// has, and the add failed at its next read.
func TestAdmitReplicaAt_ReadsDoNotGrowWithTheActivatedFeatures(t *testing.T) {
	reads := func(shard uint64, features []feature.Feature) int {
		g, kv := countedCluster(t, features)
		for _, f := range features {
			_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(f), []byte(`{}`))
			require.NoError(t, err)
		}
		lists, gets := admissionReads(t, g, kv, shard)
		for _, n := range gets {
			lists += n
		}
		return lists
	}
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		one := reads(shard, supported[:1])
		assert.Equal(t, one, reads(shard, supported), "shard %d: the reads grow with the features", shard)
		assert.LessOrEqual(t, one, 6, "shard %d", shard)
	}
}

// TestAdmitReplicaAt_ReadsAnOpenDecisionOnce: a feature whose committed round
// is still open has no activation record, so its decision must be read, but
// one admission reads it once.
func TestAdmitReplicaAt_ReadsAnOpenDecisionOnce(t *testing.T) {
	g, kv := countedCluster(t, supported)
	_, gets := admissionReads(t, g, kv, dedicatedShard)
	once := map[string]int{}
	for _, f := range supported {
		once[decisionKey(f)] = 1
	}
	assert.Equal(t, once, gets)
}
