package featuregate

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		g.commit(ctx, kv, f, rec, true)
		assert.False(t, g.Activated(f))
		assert.False(t, kv.has(ActivationPrefix+string(f)))
	})
	t.Run("an unrecorded activation leaves the feature off", func(t *testing.T) {
		kv := newMemKV()
		kv.fail(nil, nil, errDecisionFault)
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec, true)
		assert.False(t, g.Activated(f))
	})
	t.Run("an unacknowledged round leaves the feature off", func(t *testing.T) {
		kv := newMemKV()
		markCommitted(t, kv, f, 2) // member 3 has not read the decision
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec, true)
		assert.True(t, kv.has(committedKey(f, 1)))
		assert.False(t, g.Activated(f))
		assert.False(t, kv.has(ActivationPrefix+string(f)))
		markCommitted(t, kv, f, 3)
		g.commit(ctx, kv, f, rec, true)
		assert.True(t, g.Activated(f))
		assert.True(t, kv.has(ActivationPrefix+string(f)))
	})
	t.Run("a second commit is a no-op", func(t *testing.T) {
		kv := newMemKV()
		markCommitted(t, kv, f, 2) // the peers' gates read the decision
		markCommitted(t, kv, f, 3)
		g := decisionGate(t)
		g.commit(ctx, kv, f, rec, false)
		require.True(t, g.Activated(f))
		g.commit(ctx, kv, f, rec, true)
		assert.True(t, g.Activated(f))
		assert.True(t, kv.has(ActivationPrefix+string(f)))
	})
}
