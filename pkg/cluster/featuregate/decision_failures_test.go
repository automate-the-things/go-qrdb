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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

var errDecisionFault = errors.New("decision store fault")

// decisionGate is an unstarted gate of node 1 with a ledger of its own.
func decisionGate(t *testing.T) *Gate {
	t.Helper()
	g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n:7000"},
		SystemShardID: systemShard, Members: threeNodes(), LedgerDir: t.TempDir()})
	require.NoError(t, err)
	return g
}

// breakLedger points g's ledger under a regular file, so every write fails.
func breakLedger(t *testing.T, g *Gate) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	g.ledgerDir = filepath.Join(file, "ledger")
}

func TestDecisionUnreadableError_MessageAndCause(t *testing.T) {
	bare := &DecisionUnreadableError{Feature: GuardedWrites}
	assert.Equal(t, "featuregate: decision record of feature "+string(GuardedWrites)+" is unreadable", bare.Error())
	assert.NoError(t, bare.Unwrap())

	wrapped := &DecisionUnreadableError{Feature: GuardedWrites, Err: errDecisionFault}
	assert.Contains(t, wrapped.Error(), ": "+errDecisionFault.Error())
	assert.ErrorIs(t, wrapped, errDecisionFault)
}

func TestDecodeDecision_RefusesWhatIsNotADecision(t *testing.T) {
	f := GuardedWrites
	for name, value := range map[string]string{
		"not json":      `{`,
		"other feature": `{"feature":"` + string(TenantUndo) + `","state":"` + string(DecisionActivated) + `"}`,
		"unknown state": `{"feature":"` + string(f) + `","state":"maybe"}`,
	} {
		_, err := decodeDecision(f, []byte(value))
		var unreadable *DecisionUnreadableError
		require.ErrorAs(t, err, &unreadable, name)
		assert.Equal(t, f, unreadable.Feature, name)
	}
}

func TestDecisionReads_StoreFailures(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites

	kv := newMemKV()
	kv.fail(errDecisionFault, nil, nil)
	_, _, err := readDecision(ctx, kv, f)
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, errDecisionFault)

	faulty := newPrefixFaultKV()
	faulty.set(decisionKey(f), "", "")
	decided, err := decidedFeature(ctx, faulty, f)
	assert.False(t, decided)
	assert.ErrorIs(t, err, errPrefixFault)
}

func TestDecideActivated_PutFailureAndLostRace(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	g := decisionGate(t)

	kv := newMemKV()
	kv.fail(nil, nil, errDecisionFault)
	_, won, err := g.decideActivated(ctx, kv, f)
	assert.False(t, won)
	assert.ErrorIs(t, err, errDecisionFault)

	kv = newMemKV()
	putDecision(t, kv, f, DecisionActivated, 3)
	rec, won, err := g.decideActivated(ctx, kv, f)
	require.NoError(t, err)
	assert.False(t, won)
	assert.Equal(t, uint64(3), rec.ReplicaID)
}

func TestPrepareAndDecide_DecidedAndFailurePaths(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites

	t.Run("an earlier decision is read, not remade", func(t *testing.T) {
		kv := newMemKV()
		putDecision(t, kv, f, DecisionWithdrawn, 2)
		rec, won, err := decisionGate(t).prepareAndDecide(ctx, kv, f)
		require.NoError(t, err)
		assert.False(t, won)
		assert.Equal(t, DecisionWithdrawn, rec.State)
	})
	t.Run("an unreadable decision is an error", func(t *testing.T) {
		kv := newMemKV()
		_, err := kv.PutIfAbsent(ctx, decisionKey(f), []byte(`{`))
		require.NoError(t, err)
		rec, _, err := decisionGate(t).prepareAndDecide(ctx, kv, f)
		assert.Nil(t, rec)
		var unreadable *DecisionUnreadableError
		assert.ErrorAs(t, err, &unreadable)
	})
	t.Run("an unlistable decision is an error", func(t *testing.T) {
		kv := newPrefixFaultKV()
		kv.set(decisionKey(f), "", "")
		rec, _, err := decisionGate(t).prepareAndDecide(ctx, kv, f)
		assert.Nil(t, rec)
		assert.ErrorIs(t, err, errPrefixFault)
	})
	t.Run("an unwritable ledger prepares nothing", func(t *testing.T) {
		kv := newMemKV()
		g := decisionGate(t)
		breakLedger(t, g)
		rec, won, err := g.prepareAndDecide(ctx, kv, f)
		require.NoError(t, err)
		assert.Nil(t, rec)
		assert.False(t, won)
		assert.False(t, kv.has(recordedKey(f, 1)))
	})
	t.Run("an unannounced prepare is a store error", func(t *testing.T) {
		kv := newPrefixFaultKV()
		kv.set("", RecordedPrefix, "")
		rec, _, err := decisionGate(t).prepareAndDecide(ctx, kv, f)
		assert.Nil(t, rec)
		var storeErr *StoreError
		require.ErrorAs(t, err, &storeErr)
		assert.ErrorIs(t, err, errPrefixFault)
	})
}

func TestCommit_EnablesOnlyAfterLedgerAndActivationRecord(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	rec := &DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 1}

	t.Run("an unwritable ledger leaves the feature off", func(t *testing.T) {
		kv := newMemKV()
		g := decisionGate(t)
		breakLedger(t, g)
		g.commit(ctx, kv, f, rec)
		assert.False(t, g.Activated(f))
		assert.False(t, kv.has(ActivationPrefix+string(f)))
	})
	t.Run("an unrecorded activation leaves the feature off", func(t *testing.T) {
		kv := newMemKV()
		kv.fail(nil, nil, errDecisionFault)
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec)
		assert.False(t, g.Activated(f))
	})
	t.Run("an unacknowledged round leaves the feature off", func(t *testing.T) {
		kv := newMemKV()
		markCommitted(t, kv, f, 2) // member 3 has not read the decision
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec)
		assert.True(t, kv.has(committedKey(f, 1)))
		assert.False(t, g.Activated(f))
		assert.False(t, kv.has(ActivationPrefix+string(f)))
		markCommitted(t, kv, f, 3)
		g.commit(ctx, kv, f, rec)
		assert.True(t, g.Activated(f))
		assert.True(t, kv.has(ActivationPrefix+string(f)))
	})
	t.Run("a second commit is a no-op", func(t *testing.T) {
		kv := newMemKV()
		markCommitted(t, kv, f, 2) // the peers' gates read the decision
		markCommitted(t, kv, f, 3)
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec)
		require.True(t, g.Activated(f))
		g.commit(ctx, kv, f, rec)
		assert.True(t, g.Activated(f))
		assert.True(t, kv.has(ActivationPrefix+string(f)))
	})
}

// futureFeature is a feature this binary does not gate.
const futureFeature = feature.Feature("future_feature")

// listExtraKV lists extra keys under DecisionPrefix beside memKV's, as a
// store whose listing is not exact would.
type listExtraKV struct {
	*memKV
	extra []string
}

func (k *listExtraKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	keys, err := k.memKV.ListAll(ctx, prefix)
	if err != nil || prefix != DecisionPrefix {
		return keys, err
	}
	return append(keys, k.extra...), nil
}

// A binary that lacks a feature whose decision reads activated is refused
// at startup before the committed-acknowledgement round completes: the gate
// stores the refusal and wakes its waiters. A withdrawn or open decision of
// that feature refuses nothing, and a decision that cannot be read is an
// error but no refusal.
func TestGateCheckActivated_RefusesAnActivatedDecisionThisBinaryLacks(t *testing.T) {
	ctx := context.Background()

	t.Run("activated decision refuses and signals", func(t *testing.T) {
		kv := newMemKV()
		writeDecision(t, kv, DecisionRecord{Feature: futureFeature, State: DecisionActivated, ReplicaID: 2})
		g := decisionGate(t)
		changed := g.changeSignal()
		err := g.CheckActivated(ctx, kv)
		var unsupported *UnsupportedFeatureError
		require.ErrorAs(t, err, &unsupported)
		assert.Equal(t, futureFeature, unsupported.Feature)
		assert.Equal(t, err, g.Refusal(), "the refusal is stored for health")
		select {
		case <-changed:
		default:
			t.Fatal("a stored refusal must wake WaitActivated")
		}
		assert.ErrorAs(t, CheckActivated(ctx, kv), &unsupported, "the gateless check refuses too")
	})
	for _, state := range []DecisionState{DecisionWithdrawn, DecisionOpen} {
		t.Run(string(state)+" decision refuses nothing", func(t *testing.T) {
			kv := newMemKV()
			writeDecision(t, kv, DecisionRecord{Feature: futureFeature, State: state, ReplicaID: 2, WithdrawnBy: []uint64{2}})
			g := decisionGate(t)
			require.NoError(t, g.CheckActivated(ctx, kv))
			assert.NoError(t, g.Refusal())
			assert.NoError(t, CheckActivated(ctx, kv))
		})
	}
	t.Run("unlistable decisions are a store error, no refusal", func(t *testing.T) {
		kv := newPrefixFaultKV()
		kv.set(DecisionPrefix, "", "")
		g := decisionGate(t)
		changed := g.changeSignal()
		var storeErr *StoreError
		require.ErrorAs(t, g.CheckActivated(ctx, kv), &storeErr)
		assert.ErrorIs(t, storeErr, errPrefixFault)
		assert.NoError(t, g.Refusal())
		select {
		case <-changed:
			t.Fatal("a read error is no refusal and wakes nobody")
		default:
		}
	})
	t.Run("an unreadable decision is an error, no refusal", func(t *testing.T) {
		kv := newMemKV()
		_, err := kv.PutIfAbsent(ctx, decisionKey(futureFeature), []byte(`{`))
		require.NoError(t, err)
		g := decisionGate(t)
		var unreadable *DecisionUnreadableError
		require.ErrorAs(t, g.CheckActivated(ctx, kv), &unreadable)
		assert.NoError(t, g.Refusal())
	})
}

// decidedUnsupported reads decision records only: a listed key outside
// DecisionPrefix, the bare prefix and a feature this binary gates are never
// read (their values here would not decode), so only an activated decision
// of a feature this binary lacks refuses.
func TestDecidedUnsupported_ReadsOnlyDecisionKeys(t *testing.T) {
	ctx := context.Background()
	kv := &listExtraKV{memKV: newMemKV(), extra: []string{RecordedPrefix + "elsewhere/1"}}
	for _, key := range []string{DecisionPrefix, decisionKey(GuardedWrites), RecordedPrefix + "elsewhere/1"} {
		_, err := kv.PutIfAbsent(ctx, key, []byte(`not a decision`))
		require.NoError(t, err)
	}
	require.NoError(t, decidedUnsupported(ctx, kv))

	writeDecision(t, kv.memKV, DecisionRecord{Feature: futureFeature, State: DecisionActivated, ReplicaID: 3})
	var unsupported *UnsupportedFeatureError
	require.ErrorAs(t, decidedUnsupported(ctx, kv), &unsupported)
	assert.Equal(t, futureFeature, unsupported.Feature)
}

// allCommitted holds a feature off until every committed system-shard
// member, witnesses included, has acknowledged it, and on any read that
// fails.
func TestAllCommitted_EveryMemberWitnessesIncluded(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	gateOn := func(m *fakeMembers) *Gate {
		g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n1:7000"}, SystemShardID: systemShard, Members: m, LedgerDir: t.TempDir()})
		require.NoError(t, err)
		return g
	}

	members := threeNodes()
	g := gateOn(members)
	kv := newMemKV()
	markCommitted(t, kv, f, 1)
	markCommitted(t, kv, f, 2)
	assert.False(t, g.allCommitted(ctx, kv, f), "member 3 has not acknowledged")
	markCommitted(t, kv, f, 3)
	markCommitted(t, kv, GuardedWrites+"_other", 4) // another feature's round counts for nothing
	assert.True(t, g.allCommitted(ctx, kv, f))
	assert.Equal(t, "__sys:cluster/features/committed/"+string(f)+"/3", committedKey(f, 3))

	members.setWitnesses(systemShard, map[uint64]string{4: "n4:7000"})
	assert.False(t, g.allCommitted(ctx, kv, f), "a witness acknowledges too")
	markCommitted(t, kv, f, 4)
	assert.True(t, g.allCommitted(ctx, kv, f))

	failing := newPrefixFaultKV()
	for id := uint64(1); id <= 4; id++ {
		markCommitted(t, failing, f, id)
	}
	failing.set(CommittedPrefix+string(f)+"/", "", "")
	assert.False(t, g.allCommitted(ctx, failing, f), "unreadable acknowledgements")

	members.err = errDecisionFault
	assert.False(t, g.allCommitted(ctx, kv, f), "unreadable membership")

	empty := &fakeMembers{groups: map[uint64]GroupMembership{}}
	empty.set(systemShard, 1, map[uint64]string{})
	assert.False(t, gateOn(empty).allCommitted(ctx, kv, f), "no committed member")
}

// commit enables a feature only once its activation key is written: a
// failed write leaves it off after this member's acknowledgement, and the
// next pass completes it.
func TestCommit_UnwrittenActivationKeyRetries(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	rec := &DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 2}
	kv := newPrefixFaultKV()
	markCommitted(t, kv, f, 2)
	markCommitted(t, kv, f, 3)
	kv.set("", ActivationPrefix, "")
	g := decisionGate(t)
	g.commit(ctx, kv, f, rec)
	assert.True(t, kv.has(committedKey(f, 1)), "this member acknowledged")
	assert.False(t, kv.has(ActivationPrefix+string(f)))
	assert.False(t, g.Activated(f))

	kv.set("", "", "")
	g.commit(ctx, kv, f, rec)
	assert.True(t, kv.has(ActivationPrefix+string(f)))
	assert.True(t, g.Activated(f))
}

// A decision that cannot be written once every member has recorded the
// feature is a store error: nothing is decided, and this member's record
// stands for the next pass.
func TestPrepareAndDecide_UnwritableDecision(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	kv := newPrefixFaultKV()
	markRecorded(t, kv.memKV, f, 2)
	markRecorded(t, kv.memKV, f, 3)
	kv.set("", DecisionPrefix, "")
	rec, won, err := decisionGate(t).prepareAndDecide(ctx, kv, f)
	assert.Nil(t, rec)
	assert.False(t, won)
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.ErrorIs(t, err, errPrefixFault)
	assert.True(t, kv.has(recordedKey(f, 1)))
	assert.False(t, kv.has(decisionKey(f)))
}

// WithdrawDecision returns the record that stands after the withdrawal,
// and Withdraw's refusals with an empty record.
func TestWithdrawDecision_ReturnsTheStandingRecord(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	kv, members := newMemKV(), threeNodes()
	g1 := withdrawGate(t, 1, t.TempDir(), kv, members)
	g2 := withdrawGate(t, 2, t.TempDir(), kv, members)

	rec, err := g2.WithdrawDecision(ctx, f)
	require.NoError(t, err)
	assert.Equal(t, DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2}}, rec)
	rec, err = g1.WithdrawDecision(ctx, f)
	require.NoError(t, err)
	assert.Equal(t, DecisionRecord{Feature: f, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2, 1}}, rec)
	assert.Equal(t, decisionOf(t, kv, f), rec)

	var unknown *UnknownFeatureError
	rec, err = g1.WithdrawDecision(ctx, futureFeature)
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, futureFeature, unknown.Feature)
	assert.Equal(t, DecisionRecord{}, rec)

	activatedKV := newMemKV()
	g3 := withdrawGate(t, 3, t.TempDir(), activatedKV, threeNodes())
	putDecision(t, activatedKV, f, DecisionActivated, 2)
	var activated *WithdrawActivatedError
	rec, err = g3.WithdrawDecision(ctx, f)
	require.ErrorAs(t, err, &activated)
	assert.Equal(t, f, activated.Feature)
	assert.Equal(t, DecisionRecord{}, rec)
}

// The withdrawal refusals round-trip through structured-refusal metadata,
// so a remote client rebuilds the typed error; empty metadata rebuilds an
// error naming no feature.
func TestWithdrawRefusals_MetadataRoundTrip(t *testing.T) {
	assert.NotEqual(t, ReasonWithdrawActivated, ReasonUnknownFeature)

	activated := &WithdrawActivatedError{Feature: GuardedWrites}
	assert.Equal(t, map[string]string{"feature": string(GuardedWrites)}, activated.Metadata())
	assert.Equal(t, activated, WithdrawActivatedFromMetadata(activated.Metadata()))
	assert.Equal(t, &WithdrawActivatedError{}, WithdrawActivatedFromMetadata(map[string]string{}))
	assert.Equal(t, &WithdrawActivatedError{}, WithdrawActivatedFromMetadata(nil))

	unknown := &UnknownFeatureError{Feature: futureFeature}
	assert.Equal(t, map[string]string{"feature": string(futureFeature)}, unknown.Metadata())
	assert.Equal(t, unknown, UnknownFeatureFromMetadata(unknown.Metadata()))
	assert.Equal(t, &UnknownFeatureError{}, UnknownFeatureFromMetadata(map[string]string{}))
	assert.Contains(t, UnknownFeatureFromMetadata(unknown.Metadata()).Error(), string(futureFeature))

	var ungated error = &UngatedError{}
	assert.Contains(t, ungated.Error(), "no feature gate")
}
