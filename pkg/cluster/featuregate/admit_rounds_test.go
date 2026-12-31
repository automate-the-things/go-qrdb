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
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

const (
	// readRound is what one linearizable read of the system shard costs a
	// node that does not lead it, on a busy cluster.
	readRound = 700 * time.Millisecond
	// addDeadline is the time a member add has.
	addDeadline = 5 * time.Second
)

// waitRound ends after cost, or with ctx's error when ctx ends first.
func waitRound(ctx context.Context, cost time.Duration) error {
	timer := time.NewTimer(cost)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// roundKV is a memKV whose linearizable reads each cost one readRound. A list
// of the prefix fault fails at once.
type roundKV struct {
	*memKV
	mu    sync.Mutex
	fault string
}

func (k *roundKV) failList(prefix string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.fault = prefix
}

func (k *roundKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	fail := k.fault == prefix
	k.mu.Unlock()
	if fail {
		return nil, errPrefixFault
	}
	if err := waitRound(ctx, readRound); err != nil {
		return nil, err
	}
	return k.memKV.ListAll(ctx, prefix)
}

func (k *roundKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err := waitRound(ctx, readRound); err != nil {
		return nil, err
	}
	return k.memKV.Get(ctx, key)
}

// roundStore is a leaseStore whose list costs cost, runs listed once when it
// ends, and fails at once with fault when that is set.
type roundStore struct {
	*leaseStore
	mu     sync.Mutex
	cost   time.Duration
	listed func()
	fault  error
}

func newRoundStore() *roundStore { return &roundStore{leaseStore: newLeaseStore(), cost: readRound} }

func (s *roundStore) set(cost time.Duration, listed func(), fault error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cost, s.listed, s.fault = cost, listed, fault
}

func (s *roundStore) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	s.mu.Lock()
	cost, listed, fault := s.cost, s.listed, s.fault
	s.listed = nil
	s.mu.Unlock()
	if fault != nil {
		return nil, fault
	}
	if err := waitRound(ctx, cost); err != nil {
		return nil, err
	}
	members, err := s.leaseStore.ListMembers(ctx)
	if listed != nil {
		listed()
	}
	return members, err
}

// roundCluster is a three-node 0.59 cluster whose admission reads cost a
// round each, with two advertisement stores, every feature activated, and
// candidate n5 told of them all.
func roundCluster(t *testing.T) (*Gate, *roundKV, []*roundStore) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv := &roundKV{memKV: newMemKV()}
	stores := []*roundStore{newRoundStore(), newRoundStore()}
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, stores[0], stores[1]))
	stores[1].advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	for _, f := range supported {
		activate(t, kv.memKV, f)
		markTold(t, kv, 5, f)
	}
	return g, kv, stores
}

// activate stores f's decision and its activation record.
func activate(t *testing.T, kv *memKV, f feature.Feature) {
	t.Helper()
	writeDecision(t, kv, DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 1})
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(f), []byte(`{}`))
	require.NoError(t, err)
}

// roundMembers is a cluster.MembershipReader whose reads cost a round each.
type roundMembers struct{}

func (roundMembers) SyncGetShardMembership(ctx context.Context, shardID uint64) (*quicraft.Membership, error) {
	if err := waitRound(ctx, readRound); err != nil {
		return nil, err
	}
	if shardID != systemShard {
		return &quicraft.Membership{Nodes: map[uint64]string{101: "n1:7000"}}, nil
	}
	return &quicraft.Membership{
		Nodes:      map[uint64]string{5: "n5:7000"},
		Identities: map[uint64]string{5: "node-5"},
	}, nil
}

// TestAdmitReplicaAt_FinishesWithinFourRounds is issue #3841: admission made
// its reads of the system shard one after another, and on a node that does
// not lead that shard each read is a round to its leader.
func TestAdmitReplicaAt_FinishesWithinFourRounds(t *testing.T) {
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		synctest.Test(t, func(t *testing.T) {
			g, _, _ := roundCluster(t)
			start := time.Now()
			_, err := g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
			require.NoError(t, err)
			assert.LessOrEqual(t, time.Since(start), 4*readRound, "shard %d", shard)
		})
	}
}

// TestAdmitReplicaAt_OpenDecisionsCostOneMoreRound: the decisions of features
// whose committed round is still open are read together.
func TestAdmitReplicaAt_OpenDecisionsCostOneMoreRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, kv, _ := roundCluster(t)
		for _, f := range supported {
			require.NoError(t, kv.Delete(context.Background(), ActivationPrefix+string(f)))
		}
		start := time.Now()
		_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
		require.NoError(t, err)
		assert.LessOrEqual(t, time.Since(start), 5*readRound)
	})
}

// TestAdmitReplicaAt_LeavesTheAddTimeToReadTheIdentity: a member add reads the
// new member's identity after admission, under the request's own deadline
// that has run since before admission. Admission used it up, and the add
// failed at the read of the system shard's membership.
func TestAdmitReplicaAt_LeavesTheAddTimeToReadTheIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, _, _ := roundCluster(t)
		ctx, cancel := context.WithTimeout(context.Background(), addDeadline)
		defer cancel()
		_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
		require.NoError(t, err)
		identity, err := cluster.NewIdentityResolver(roundMembers{}, systemShard, true).
			Resolve(ctx, dedicatedShard, 105, "n5:7000", "")
		require.NoError(t, err)
		assert.Equal(t, "node-5", identity)
	})
}

// TestAdmitReplicaAt_AnyUnreadableListRefusesAtOnce: an error of any read
// refuses the add, also when the read runs beside others, and the refusal
// does not wait for those others.
func TestAdmitReplicaAt_AnyUnreadableListRefusesAtOnce(t *testing.T) {
	stall := func(stores []*roundStore) {
		for _, store := range stores {
			store.set(time.Hour, nil, nil)
		}
	}
	for name, tc := range map[string]struct {
		op   string
		fail func(kv *roundKV, stores []*roundStore)
		// within bounds the refusal: the rounds before the failing read.
		within time.Duration
	}{
		"activations": {op: "list activations", within: readRound, fail: func(kv *roundKV, _ []*roundStore) {
			kv.failList(ActivationPrefix)
		}},
		"decisions": {op: "list decisions", within: readRound, fail: func(kv *roundKV, _ []*roundStore) {
			kv.failList(DecisionPrefix)
		}},
		"recorded": {op: "list recorded activations", within: 2 * readRound, fail: func(kv *roundKV, stores []*roundStore) {
			kv.failList(RecordedPrefix)
			stores[0].set(readRound, func() { stall(stores) }, nil)
		}},
		"told": {op: "list told activations", within: 2 * readRound, fail: func(kv *roundKV, stores []*roundStore) {
			kv.failList(ToldPrefix)
			stores[0].set(readRound, func() { stall(stores) }, nil)
		}},
		"first advertisement store": {op: "list advertisements", fail: func(_ *roundKV, stores []*roundStore) {
			stall(stores)
			stores[0].set(0, nil, errPrefixFault)
		}},
		"second advertisement store": {op: "list advertisements", fail: func(_ *roundKV, stores []*roundStore) {
			stall(stores)
			stores[1].set(0, nil, errPrefixFault)
		}},
		"advertisements of the ledger check": {op: "list advertisements", within: 2 * readRound, fail: func(_ *roundKV, stores []*roundStore) {
			stores[0].set(readRound, func() { stores[0].set(0, nil, errPrefixFault) }, nil)
		}},
	} {
		for _, shard := range []uint64{systemShard, dedicatedShard} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					g, kv, stores := roundCluster(t)
					tc.fail(kv, stores)
					start := time.Now()
					_, err := g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
					var storeErr *StoreError
					require.ErrorAs(t, err, &storeErr)
					assert.Equal(t, tc.op, storeErr.Op)
					assert.ErrorIs(t, err, errPrefixFault)
					assert.LessOrEqual(t, time.Since(start), tc.within)
				})
			})
		}
	}
}

// TestAdmitReplicaAt_UnreadableOpenDecisionRefuses: one undecodable decision
// among those read together refuses the add.
func TestAdmitReplicaAt_UnreadableOpenDecisionRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, kv, _ := roundCluster(t)
		for _, f := range supported {
			require.NoError(t, kv.Delete(context.Background(), ActivationPrefix+string(f)))
		}
		require.NoError(t, kv.Delete(context.Background(), decisionKey(TenantUndo)))
		require.NoError(t, memTellKV{kv.memKV}.Put(context.Background(), decisionKey(TenantUndo), []byte("not json")))
		_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
		var unreadable *DecisionUnreadableError
		require.ErrorAs(t, err, &unreadable)
	})
}

// TestAdmitReplicaAt_ReleaseGapRefusesBeforeAnUnreadableActivation: the
// activations are listed beside the release check, and the refusal the
// operator sees is still the release check's, without the wait for the list.
func TestAdmitReplicaAt_ReleaseGapRefusesBeforeAnUnreadableActivation(t *testing.T) {
	for name, failing := range map[string]bool{"list fails": true, "list still running": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, kv, stores := roundCluster(t)
				stores[1].advertiseRelease(t, 5, "n5:7000", "0.61.0-alpha")
				for _, store := range stores {
					store.set(readRound/2, nil, nil)
				}
				if failing {
					kv.failList(ActivationPrefix)
				}
				start := time.Now()
				_, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
				var gap *release.GapError
				require.ErrorAs(t, err, &gap)
				assert.LessOrEqual(t, time.Since(start), readRound/2)
			})
		})
	}
}

// TestAdmitReplicaAt_ActivationDuringTheReleaseCheckIsChecked: a feature
// activated after the activations were listed and before the release check
// ended binds the ledger check too, so a candidate not told of it is refused.
func TestAdmitReplicaAt_ActivationDuringTheReleaseCheckIsChecked(t *testing.T) {
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		synctest.Test(t, func(t *testing.T) {
			g, kv, stores := roundCluster(t)
			for _, key := range []string{ActivationPrefix + string(TenantUndo), decisionKey(TenantUndo), toldKey(TenantUndo, 5)} {
				require.NoError(t, kv.Delete(context.Background(), key))
			}
			// The view takes longer than the list of the activations.
			stores[0].set(2*readRound, func() { activate(t, kv.memKV, TenantUndo) }, nil)
			_, err := g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
			var untold *UntoldCandidateError
			require.ErrorAs(t, err, &untold, "shard %d", shard)
			assert.Equal(t, TenantUndo, untold.Feature)
		})
	}
}
