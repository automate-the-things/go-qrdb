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

package featuregate

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// toldCluster starts an admission gate on a three-node 0.59 cluster with
// candidate n5 advertised, and nothing activated yet.
func toldCluster(t *testing.T) (*Gate, *memKV) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	return g, kv
}

func activateTenantUndo(t *testing.T, kv *memKV) {
	t.Helper()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(TenantUndo), []byte(`{}`))
	require.NoError(t, err)
}

// TestAdmitReplicaAt_RefusesACandidateNotToldOfAnActivation is Codex round
// 30 P0 (cmd/qrdbd/start.go:3651): an activation that commits after the
// joiner's enrolment reply never reached its ledger, so member add refuses
// it until an enrolment tells it.
func TestAdmitReplicaAt_RefusesACandidateNotToldOfAnActivation(t *testing.T) {
	g, kv := toldCluster(t)
	_, err := g.AdmitReplicaAt(systemShard, "n5:7000")
	require.NoError(t, err, "nothing activated: nothing to be told")

	activateTenantUndo(t, kv)
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		_, err = g.AdmitReplicaAt(shard, "n5:7000")
		var untold *UntoldCandidateError
		require.ErrorAs(t, err, &untold, "shard %d", shard)
		assert.Equal(t, UntoldCandidateError{ShardID: shard, Address: "n5:7000", Feature: TenantUndo}, *untold)
		assert.Contains(t, untold.Error(), "n5:7000")
		assert.Contains(t, untold.Error(), string(TenantUndo))
	}

	// A second enrolment tells it.
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 5, []feature.Feature{TenantUndo}))
	_, err = g.AdmitReplicaAt(systemShard, "n5:7000")
	assert.NoError(t, err)
}

// TestAdmitReplicaAt_LedgerRecordStandsForTold: a node whose own gate
// recorded the feature (a member re-added, or one whose gate ran) needs no
// told key.
func TestAdmitReplicaAt_LedgerRecordStandsForTold(t *testing.T) {
	g, kv := toldCluster(t)
	activateTenantUndo(t, kv)
	markRecorded(t, kv, TenantUndo, 5)
	_, err := g.AdmitReplicaAt(systemShard, "n5:7000")
	assert.NoError(t, err)
}

// TestCheckConfigBinding_RefusesAnActivationSinceAdmission: the told check
// runs again just before the add proposes, so an activation committed
// between admission and the add is not missed.
func TestCheckConfigBinding_RefusesAnActivationSinceAdmission(t *testing.T) {
	g, kv := toldCluster(t)
	b, err := g.AdmitReplicaAt(systemShard, "n5:7000")
	require.NoError(t, err)
	require.NoError(t, g.CheckConfigBinding(systemShard, b))

	activateTenantUndo(t, kv)
	var untold *UntoldCandidateError
	require.ErrorAs(t, g.CheckConfigBinding(systemShard, b), &untold)
	assert.Equal(t, "n5:7000", untold.Address)

	markTold(t, kv, 5, TenantUndo)
	assert.NoError(t, g.CheckConfigBinding(systemShard, b))
}

// TestAdmitReplicaAt_UntoldStoreUnreadableRefuses: admission refuses when
// it cannot read the records that prove the candidate was told.
func TestAdmitReplicaAt_UntoldStoreUnreadableRefuses(t *testing.T) {
	g, kv := toldCluster(t)
	activateTenantUndo(t, kv)
	kv.mu.Lock()
	kv.listErr = errors.New("store unavailable")
	kv.mu.Unlock()
	_, err := g.AdmitReplicaAt(systemShard, "n5:7000")
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
}

type failingTellKV struct{ err error }

func (k failingTellKV) Put(context.Context, string, []byte) error { return k.err }

// TestRecordTold_WritesOneKeyPerFeatureAndReportsAFailedWrite.
func TestRecordTold_WritesOneKeyPerFeatureAndReportsAFailedWrite(t *testing.T) {
	kv := newMemKV()
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 7, []feature.Feature{TenantUndo, GuardedWrites}))
	keys, err := kv.ListAll(context.Background(), ToldPrefix)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{toldKey(TenantUndo, 7), toldKey(GuardedWrites, 7)}, keys)

	writeErr := errors.New("disk full")
	err = RecordTold(context.Background(), failingTellKV{writeErr}, 7, []feature.Feature{TenantUndo})
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, writeErr)
}

// memTellKV writes through memKV's PutIfAbsent.
type memTellKV struct{ kv *memKV }

func (m memTellKV) Put(ctx context.Context, key string, value []byte) error {
	_, err := m.kv.PutIfAbsent(ctx, key, value)
	return err
}
