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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// readCountKV counts memKV's linearizable reads. On a node each of them is a
// round to the system shard's leader, or a part of one when it runs beside
// others, and the member add that asked for the admission waits for it.
type readCountKV struct {
	*memKV
	mu    sync.Mutex
	lists map[string]int
	gets  map[string]int
}

func newReadCountKV() *readCountKV {
	return &readCountKV{memKV: newMemKV(), lists: map[string]int{}, gets: map[string]int{}}
}

func (k *readCountKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	k.lists[prefix]++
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
	k.lists, k.gets = map[string]int{}, map[string]int{}
}

// counts returns the lists of each prefix and the reads of each key since the
// last reset.
func (k *readCountKV) counts() (lists, gets map[string]int) {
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
func admissionReads(t *testing.T, g *Gate, kv *readCountKV, shard uint64) (lists, gets map[string]int) {
	t.Helper()
	kv.reset()
	_, err := g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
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
		assert.Empty(t, gets, "shard %d: a settled feature's decision is not read", shard)
		assert.Equal(t, 2, lists[DecisionPrefix], "shard %d: once before the ledger check, once after it", shard)
		total := 0
		for _, n := range lists {
			total += n
		}
		return total
	}
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		one := reads(shard, supported[:1])
		assert.Equal(t, one, reads(shard, supported), "shard %d: the reads grow with the features", shard)
		assert.Equal(t, 5, one, "shard %d", shard)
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

// midAdmissionKV runs commit once, just after the first list of the prefix
// after that follows arm: a decision another node commits while an admission
// is between two of its reads.
type midAdmissionKV struct {
	*memKV
	mu     sync.Mutex
	after  string
	commit func()
}

func (k *midAdmissionKV) arm(after string, commit func()) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.after, k.commit = after, commit
}

// armed reports whether the commit has yet to run.
func (k *midAdmissionKV) armed() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.commit != nil
}

func (k *midAdmissionKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	keys, err := k.memKV.ListAll(ctx, prefix)
	k.mu.Lock()
	var commit func()
	if prefix == k.after {
		commit, k.commit = k.commit, nil
	}
	k.mu.Unlock()
	if commit != nil {
		commit()
	}
	return keys, err
}

// TestAdmitReplicaAt_DecisionCommittedDuringAdmissionBinds: a feature decided
// activated after admission first read the decisions, and before it compares
// the candidate's features, binds that admission. A dedicated-shard add has no
// later check, so the candidate without the feature is refused here and the
// one with it is admitted.
func TestAdmitReplicaAt_DecisionCommittedDuringAdmissionBinds(t *testing.T) {
	const settled = ClusterShardIDs
	for name, tc := range map[string]struct {
		settled bool          // another feature is already activated
		before  DecisionState // TenantUndo's decision before the admission
		after   string        // the list the decision commits after
	}{
		"first decision, nothing activated":      {after: DecisionPrefix},
		"first decision, during the first read":  {settled: true, after: DecisionPrefix},
		"first decision, during the ledger read": {settled: true, after: ToldPrefix},
		"withdrawn before":                       {settled: true, before: DecisionWithdrawn, after: ToldPrefix},
		"open before":                            {settled: true, before: DecisionOpen, after: ToldPrefix},
	} {
		for _, has := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/candidate has it=%t", name, has), func(t *testing.T) {
				t.Cleanup(releasetest.Set("0.59.0-alpha"))
				kv, store := &midAdmissionKV{memKV: newMemKV()}, newLeaseStore()
				allOnRelease(t, kv, "0.59.0-alpha")
				g := newGate(t, threeNodes())
				require.NoError(t, g.StartAdmission(context.Background(), kv, store))
				features := []string{string(settled)}
				if has {
					features = append(features, string(TenantUndo))
				}
				store.advertise(t, 9, "n9:7000", features...)
				if tc.settled {
					writeDecision(t, kv, DecisionRecord{Feature: settled, State: DecisionActivated, ReplicaID: 1})
					_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(settled), []byte(`{}`))
					require.NoError(t, err)
					markTold(t, kv, 9, settled)
				}
				markTold(t, kv, 9, TenantUndo)
				if tc.before != "" {
					decideTenantUndo(t, kv.memKV, tc.before)
				}
				_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n9:7000")
				require.NoError(t, err, "TenantUndo is not decided activated yet")

				kv.arm(tc.after, func() { decideTenantUndo(t, kv.memKV, DecisionActivated) })
				_, err = g.AdmitReplicaAt(context.Background(), dedicatedShard, "n9:7000")
				require.False(t, kv.armed(), "the decision committed during the admission")
				if has {
					assert.NoError(t, err)
					return
				}
				var refused *UnsupportedReplicaError
				require.ErrorAs(t, err, &refused)
				assert.Equal(t, UnsupportedReplicaError{ShardID: dedicatedShard, Address: "n9:7000", Feature: TenantUndo}, *refused)
			})
		}
	}
}

// midAdmissionCluster is a three-node 0.59 cluster with VectorEngine
// activated and candidate n5, which advertises every feature, told of
// VectorEngine alone.
func midAdmissionCluster(t *testing.T, kv *midAdmissionKV) *Gate {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	store := newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	writeDecision(t, kv, DecisionRecord{Feature: VectorEngine, State: DecisionActivated, ReplicaID: 1})
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(VectorEngine), []byte(`{}`))
	require.NoError(t, err)
	markTold(t, kv, 5, VectorEngine)
	return g
}

// TestAdmitReplicaAt_DecisionCommittedDuringAdmissionMustBeTold: a feature
// decided activated during the ledger check binds the admission like one
// decided before it, so a candidate that advertises the feature is refused
// until it was told of it.
func TestAdmitReplicaAt_DecisionCommittedDuringAdmissionMustBeTold(t *testing.T) {
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		for _, told := range []bool{false, true} {
			t.Run(fmt.Sprintf("shard %d/told=%t", shard, told), func(t *testing.T) {
				kv := &midAdmissionKV{memKV: newMemKV()}
				g := midAdmissionCluster(t, kv)
				if told {
					markTold(t, kv, 5, TenantUndo)
				}
				kv.arm(ToldPrefix, func() { decideTenantUndo(t, kv.memKV, DecisionActivated) })
				_, err := g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
				require.False(t, kv.armed(), "the decision committed during the admission")
				if told {
					assert.NoError(t, err)
					return
				}
				var untold *UntoldCandidateError
				require.ErrorAs(t, err, &untold)
				assert.Equal(t, UntoldCandidateError{ShardID: shard, Address: "n5:7000", Feature: TenantUndo}, *untold)
			})
		}
	}
}

// TestAdmitReplicaAt_DecisionCommittedDuringTheRepeatedLedgerCheckBinds: a
// second feature decided while the ledger is checked for the first late one
// binds the admission too.
func TestAdmitReplicaAt_DecisionCommittedDuringTheRepeatedLedgerCheckBinds(t *testing.T) {
	for _, told := range []bool{false, true} {
		t.Run(fmt.Sprintf("told=%t", told), func(t *testing.T) {
			kv := &midAdmissionKV{memKV: newMemKV()}
			g := midAdmissionCluster(t, kv)
			markTold(t, kv, 5, TenantUndo)
			if told {
				markTold(t, kv, 5, RangeDelete)
			}
			kv.arm(ToldPrefix, func() {
				decideTenantUndo(t, kv.memKV, DecisionActivated)
				kv.arm(ToldPrefix, func() {
					writeDecision(t, kv, DecisionRecord{Feature: RangeDelete, State: DecisionActivated, ReplicaID: 1})
				})
			})
			_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
			require.False(t, kv.armed(), "both decisions committed during the admission")
			if told {
				assert.NoError(t, err)
				return
			}
			var untold *UntoldCandidateError
			require.ErrorAs(t, err, &untold)
			assert.Equal(t, UntoldCandidateError{ShardID: dedicatedShard, Address: "n5:7000", Feature: RangeDelete}, *untold)
		})
	}
}

// slowDecisionsKV takes delay for each list of the decisions, and adds the
// next feature of late to them each time, from the second list on.
type slowDecisionsKV struct {
	*memKV
	t     *testing.T
	delay time.Duration
	lists int
	late  []feature.Feature
}

func (k *slowDecisionsKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if prefix == DecisionPrefix {
		k.lists++
		if n := k.lists - 2; n >= 0 && n < len(k.late) {
			writeDecision(k.t, k.memKV, DecisionRecord{Feature: k.late[n], State: DecisionActivated, ReplicaID: 1})
		}
		select {
		case <-time.After(k.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return k.memKV.ListAll(ctx, prefix)
}

// TestAdmitReplicaAt_RepeatedDecisionListsShareOneDeadline: decisions that
// keep landing do not hold an admission past admitReadTimeout; it refuses.
func TestAdmitReplicaAt_RepeatedDecisionListsShareOneDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(releasetest.Set("0.59.0-alpha"))
		kv := &slowDecisionsKV{memKV: newMemKV(), t: t, late: []feature.Feature{TenantUndo, RangeDelete}}
		store := newLeaseStore()
		allOnRelease(t, kv, "0.59.0-alpha")
		g := newGate(t, threeNodes())
		require.NoError(t, g.StartAdmission(context.Background(), kv, store))
		store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
		markTold(t, kv, 5)
		kv.lists, kv.delay = 0, admitReadTimeout*3/5
		_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
		var storeErr *StoreError
		require.ErrorAs(t, err, &storeErr)
		assert.Equal(t, "list decisions", storeErr.Op)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 3, kv.lists)
	})
}

// secondDecisionListFaultKV fails the second list of the decisions.
type secondDecisionListFaultKV struct{ *readCountKV }

func (k secondDecisionListFaultKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	keys, err := k.readCountKV.ListAll(ctx, prefix)
	if lists, _ := k.counts(); prefix == DecisionPrefix && lists[DecisionPrefix] == 2 {
		return nil, errPrefixFault
	}
	return keys, err
}

// TestAdmitReplicaAt_UnreadableSecondDecisionListRefuses: admission refuses
// when it cannot read the decisions again after the ledger check.
func TestAdmitReplicaAt_UnreadableSecondDecisionListRefuses(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := secondDecisionListFaultKV{newReadCountKV()}, newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	kv.reset()
	_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.Equal(t, "list decisions", storeErr.Op)
	assert.ErrorIs(t, err, errPrefixFault)
}
