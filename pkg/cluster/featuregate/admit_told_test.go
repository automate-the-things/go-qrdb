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
	_, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err, "nothing activated: nothing to be told")

	activateTenantUndo(t, kv)
	for _, shard := range []uint64{systemShard, dedicatedShard} {
		_, err = g.AdmitReplicaAt(context.Background(), shard, "n5:7000")
		var untold *UntoldCandidateError
		require.ErrorAs(t, err, &untold, "shard %d", shard)
		assert.Equal(t, UntoldCandidateError{ShardID: shard, Address: "n5:7000", Feature: TenantUndo}, *untold)
		assert.Contains(t, untold.Error(), "n5:7000")
		assert.Contains(t, untold.Error(), string(TenantUndo))
	}

	// A second enrolment tells it.
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 5, []feature.Feature{TenantUndo}))
	_, err = g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	assert.NoError(t, err)
}

func decideTenantUndo(t *testing.T, kv *memKV, state DecisionState) {
	t.Helper()
	rec := DecisionRecord{Feature: TenantUndo, State: state, ReplicaID: 1}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data[decisionKey(TenantUndo)] = encodeDecision(rec)
}

// TestAdmitReplicaAt_DecidedActivationBindsBeforeItsRecord is PR #2320
// review P2: through the committed round a feature is decided activated
// but its activation record is not written yet. Admission and the told
// check treat the decision as binding, so neither an untold candidate nor
// one without the feature joins while the round is open.
func TestAdmitReplicaAt_DecidedActivationBindsBeforeItsRecord(t *testing.T) {
	g, kv := toldCluster(t)
	store := g.stores.Load()
	require.NotNil(t, store)

	decideTenantUndo(t, kv, DecisionWithdrawn)
	_, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	require.NoError(t, err, "a withdrawn decision binds nothing")

	decideTenantUndo(t, kv, DecisionActivated)
	require.False(t, g.Activated(TenantUndo), "the round is open: no activation yet")
	_, err = g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	var untold *UntoldCandidateError
	require.ErrorAs(t, err, &untold, "a candidate not told of a decided feature is refused")
	assert.Equal(t, TenantUndo, untold.Feature)

	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 5, []feature.Feature{TenantUndo}))
	_, err = g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	assert.NoError(t, err, "told, and its release supports the feature")
}

// TestAdmitReplicaAt_DecidedActivationRefusesACandidateWithoutTheFeature:
// a candidate that advertises no feature is admitted while nothing is
// decided, and refused once the feature is decided activated, before its
// activation record lands.
func TestAdmitReplicaAt_DecidedActivationRefusesACandidateWithoutTheFeature(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	store.advertise(t, 9, "n9:7000") // the previous release: no features
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 9, []feature.Feature{TenantUndo}))
	_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n9:7000")
	require.NoError(t, err, "nothing decided: the candidate is not bound to the feature")

	decideTenantUndo(t, kv, DecisionActivated)
	_, err = g.AdmitReplicaAt(context.Background(), dedicatedShard, "n9:7000")
	var refused *UnsupportedReplicaError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, UnsupportedReplicaError{ShardID: dedicatedShard, Address: "n9:7000", Feature: TenantUndo}, *refused)
}

// TestAdmitReplicaAt_UnreadableDecisionRefuses: a decision record that
// cannot be decoded refuses admission rather than letting it through.
func TestAdmitReplicaAt_UnreadableDecisionRefuses(t *testing.T) {
	g, kv := toldCluster(t)
	require.NoError(t, memTellKV{kv}.Put(context.Background(), decisionKey(TenantUndo), []byte("not json")))
	_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n5:7000")
	require.Error(t, err)
}

// TestAdmitReplicaAt_LedgerRecordStandsForTold: a node whose own gate
// recorded the feature (a member re-added, or one whose gate ran) needs no
// told key.
func TestAdmitReplicaAt_LedgerRecordStandsForTold(t *testing.T) {
	g, kv := toldCluster(t)
	activateTenantUndo(t, kv)
	markRecorded(t, kv, TenantUndo, 5)
	_, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
	assert.NoError(t, err)
}

// TestCheckConfigBinding_RefusesAnActivationSinceAdmission: the told check
// runs again just before the add proposes, so an activation committed
// between admission and the add is not missed.
func TestCheckConfigBinding_RefusesAnActivationSinceAdmission(t *testing.T) {
	g, kv := toldCluster(t)
	b, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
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
	_, err := g.AdmitReplicaAt(context.Background(), systemShard, "n5:7000")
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
