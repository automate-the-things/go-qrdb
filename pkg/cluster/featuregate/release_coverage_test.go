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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// prefixFaultKV fails ListAll and ListStale for one exact prefix, PutIfAbsent and Delete for
// keys under a prefix, and otherwise behaves as memKV.
type prefixFaultKV struct {
	*memKV
	mu       sync.Mutex
	listFail string
	putFail  string
	delFail  string
}

var errPrefixFault = errors.New("store unavailable")

func (k *prefixFaultKV) set(list, put, del string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.listFail, k.putFail, k.delFail = list, put, del
}

func (k *prefixFaultKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	fail := k.listFail != "" && prefix == k.listFail
	k.mu.Unlock()
	if fail {
		return nil, errPrefixFault
	}
	return k.memKV.ListAll(ctx, prefix)
}

func (k *prefixFaultKV) ListStale(ctx context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	fail := k.listFail != "" && prefix == k.listFail
	k.mu.Unlock()
	if fail {
		return nil, errPrefixFault
	}
	return k.memKV.ListStale(ctx, prefix)
}

func (k *prefixFaultKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	k.mu.Lock()
	fail := k.putFail != "" && strings.HasPrefix(key, k.putFail)
	k.mu.Unlock()
	if fail {
		return false, errPrefixFault
	}
	return k.memKV.PutIfAbsent(ctx, key, value)
}

func (k *prefixFaultKV) Delete(ctx context.Context, key string) error {
	k.mu.Lock()
	fail := k.delFail != "" && strings.HasPrefix(key, k.delFail)
	k.mu.Unlock()
	if fail {
		return errPrefixFault
	}
	return k.memKV.Delete(ctx, key)
}

func newPrefixFaultKV() *prefixFaultKV { return &prefixFaultKV{memKV: newMemKV()} }

// gateAsReplica builds a gate whose own replica ID is id.
func gateAsReplica(t *testing.T, members MembershipSource, id uint64) *Gate {
	t.Helper()
	g, err := New(Config{
		Self:            Self{ReplicaID: id, Address: "n9:7000"},
		SystemShardID:   systemShard,
		Members:         members,
		RefreshInterval: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	return g
}

func TestReleaseErrors_Messages(t *testing.T) {
	var unannounced *UnannouncedCandidateError
	err := error(&UnannouncedCandidateError{ShardID: systemShard, Address: "n7:7000"})
	require.ErrorAs(t, err, &unannounced)
	assert.Contains(t, err.Error(), "n7:7000")
	assert.Contains(t, err.Error(), "enroll the node first")

	changed := &StaleConfigurationError{ShardID: 4, Admitted: 3, Current: 3, ReleasesChanged: true}
	assert.Contains(t, changed.Error(), "shard 4 member releases changed")
	assert.Contains(t, changed.Error(), "change 3")

	moved := &StaleConfigurationError{ShardID: 4, Admitted: 3, Current: 5}
	assert.Contains(t, moved.Error(), "admitted at change 3, now 5")
}

// TestRecordedFeatures_ListsEachRecordedFeatureOnceSorted: the ledger keeps
// one record per member and feature; RecordedFeatures names each feature
// once, sorted, skips keys that do not name a feature and a member, ignores
// activation keys, and wraps a listing failure in a *StoreError.
func TestRecordedFeatures_ListsEachRecordedFeatureOnceSorted(t *testing.T) {
	ctx := context.Background()
	kv := newPrefixFaultKV()
	for _, k := range []string{
		RecordedPrefix + "tenant-undo/2",
		RecordedPrefix + "tenant-undo/1",
		RecordedPrefix + "command-caps/3",
		RecordedPrefix + "no-member",
		RecordedPrefix + "/4",
		ActivationPrefix + "guarded-writes",
	} {
		_, err := kv.PutIfAbsent(ctx, k, []byte(`{}`))
		require.NoError(t, err)
	}

	got, err := RecordedFeatures(ctx, kv)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.EqualValues(t, "command-caps", got[0])
	assert.EqualValues(t, "tenant-undo", got[1])

	empty, err := RecordedFeatures(ctx, newMemKV())
	require.NoError(t, err)
	assert.Empty(t, empty)

	kv.set(RecordedPrefix, "", "")
	_, err = RecordedFeatures(ctx, kv)
	var storeErr *StoreError
	require.ErrorAs(t, err, &storeErr)
	assert.Equal(t, "list ledger records", storeErr.Op)
	assert.ErrorIs(t, err, errPrefixFault)
}

// TestHasLedgerRecord_RecordedToldAndUnreadable: a candidate counts as told
// of an activation when any of its replica IDs has a ledger record or a told
// record; an unreadable ledger or told prefix is a *StoreError naming the
// list that failed, never a silent "not told".
func TestHasLedgerRecord_RecordedToldAndUnreadable(t *testing.T) {
	ctx := context.Background()
	kv := newPrefixFaultKV()
	_, err := kv.PutIfAbsent(ctx, recordedKey(TenantUndo, 4), []byte(`{}`))
	require.NoError(t, err)
	_, err = kv.PutIfAbsent(ctx, toldKey(TenantUndo, 5), []byte(`{}`))
	require.NoError(t, err)

	for _, tc := range []struct {
		ids  []uint64
		want bool
	}{
		{ids: []uint64{9, 4}, want: true},
		{ids: []uint64{5}, want: true},
		{ids: []uint64{6, 7}, want: false},
		{ids: nil, want: false},
	} {
		ok, err := hasLedgerRecord(ctx, kv, TenantUndo, tc.ids)
		require.NoError(t, err)
		assert.Equal(t, tc.want, ok, "ids %v", tc.ids)
	}

	for prefix, op := range map[string]string{
		RecordedPrefix + string(TenantUndo) + "/": "list recorded activations",
		ToldPrefix + string(TenantUndo) + "/":     "list told activations",
	} {
		kv.set(prefix, "", "")
		ok, err := hasLedgerRecord(ctx, kv, TenantUndo, []uint64{4, 5})
		assert.False(t, ok)
		var storeErr *StoreError
		require.ErrorAs(t, err, &storeErr)
		assert.Equal(t, op, storeErr.Op)
		assert.ErrorIs(t, err, errPrefixFault)
	}
}

// TestAllRecorded_UnreadableOrEmptyMembershipWaits: activation waits (the
// gate reports "not all recorded") while the system shard's membership is
// unreadable or has no committed member, and while the ledger records cannot
// be listed; a later refresh retries.
func TestAllRecorded_UnreadableOrEmptyMembershipWaits(t *testing.T) {
	ctx := context.Background()
	kv := newPrefixFaultKV()
	for _, id := range []uint64{1, 2, 3} {
		_, err := kv.PutIfAbsent(ctx, recordedKey(TenantUndo, id), []byte(`{}`))
		require.NoError(t, err)
	}

	t.Run("membership unreadable", func(t *testing.T) {
		members := threeNodes()
		g := newGate(t, members)
		setMembersErr(members, errors.New("membership unavailable"))
		assert.False(t, g.allRecorded(ctx, kv, TenantUndo))
	})
	t.Run("no committed member", func(t *testing.T) {
		members := &fakeMembers{groups: map[uint64]GroupMembership{}}
		members.set(systemShard, 1, map[uint64]string{})
		g := newGate(t, members)
		assert.False(t, g.allRecorded(ctx, kv, TenantUndo))
	})
	t.Run("ledger unreadable", func(t *testing.T) {
		g := newGate(t, threeNodes())
		faulty := newPrefixFaultKV()
		faulty.set(RecordedPrefix+string(TenantUndo)+"/", "", "")
		assert.False(t, g.allRecorded(ctx, faulty, TenantUndo))
	})
}

func TestReleaseParseIntents_SkipsMalformedKeys(t *testing.T) {
	valid := ReleaseIntentPrefix + "n1:7000/0.60.0-alpha/2/5"
	got := parseIntents([]string{
		valid,
		"other/n1:7000/0.60.0-alpha/2/5",
		ReleaseIntentPrefix + "%zz/0.60.0-alpha/2/5",
		ReleaseIntentPrefix + "n1:7000",
		ReleaseIntentPrefix + "/0.60.0-alpha/2/5",
		ReleaseIntentPrefix + "n1:7000/x",
		ReleaseIntentPrefix + "n1:7000/0.60.0-alpha/2/bad",
		ReleaseIntentPrefix + "n1:7000/0.60.0-alpha/5",
		ReleaseIntentPrefix + "n1:7000/0.60.0-alpha/x/5",
		ReleaseIntentPrefix + "n1:7000/0.60.0-alpha/0/5",
	})
	require.Len(t, got, 1)
	assert.Equal(t, releaseIntent{key: valid, addr: "n1:7000", rel: "0.60.0-alpha", claimant: 2, bound: 5}, got[0])
}

func TestReleaseCheckRestartRelease_Failures(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	ctx := context.Background()

	t.Run("not a member", func(t *testing.T) {
		g := gateAsReplica(t, threeNodes(), 9)
		assert.NoError(t, g.checkRestartRelease(ctx, newMemKV()))
	})
	t.Run("membership unreadable", func(t *testing.T) {
		members := threeNodes()
		g := newGate(t, members)
		boom := errors.New("membership unavailable")
		setMembersErr(members, boom)
		assert.ErrorIs(t, g.checkRestartRelease(ctx, newMemKV()), boom)
	})
	t.Run("releases unreadable", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		kv.set(ReleasePrefix, "", "")
		var storeErr *StoreError
		require.ErrorAs(t, g.checkRestartRelease(ctx, kv), &storeErr)
		assert.ErrorIs(t, storeErr, errPrefixFault)
	})
	t.Run("intents unreadable", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		kv.set(ReleaseIntentPrefix, "", "")
		var storeErr *StoreError
		require.ErrorAs(t, g.checkRestartRelease(ctx, kv), &storeErr)
		assert.Equal(t, "list release intents", storeErr.Op)
	})
}

func TestReleaseRecordRelease_Failures(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	ctx := context.Background()

	t.Run("membership unreadable", func(t *testing.T) {
		members := threeNodes()
		g := newGate(t, members)
		boom := errors.New("membership unavailable")
		setMembersErr(members, boom)
		assert.ErrorIs(t, g.recordRelease(ctx, newMemKV()), boom)
	})
	t.Run("releases unreadable", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		kv.set(ReleasePrefix, "", "")
		assert.ErrorIs(t, g.recordRelease(ctx, kv), errPrefixFault)
	})
	t.Run("record write fails", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		kv.set("", ReleasePrefix, "")
		var storeErr *StoreError
		require.ErrorAs(t, g.recordRelease(ctx, kv), &storeErr)
		assert.Equal(t, "record release", storeErr.Op)
	})
	t.Run("joiner delete failure is not fatal", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		joiner := AdvertisementPrefix + "1"
		_, err := kv.PutIfAbsent(ctx, joiner, []byte(`{"node_id":1}`))
		require.NoError(t, err)
		kv.set("", "", AdvertisementPrefix)
		g.unleased.Store(true)
		require.NoError(t, g.recordRelease(ctx, kv))
		assert.True(t, kv.has(joiner))
		assert.True(t, kv.has(ReleasePrefix+"1/0.60.0-alpha"))
	})
}

func TestReleaseStartAdmission_Failures(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	ctx := context.Background()

	t.Run("nil store", func(t *testing.T) {
		g := newGate(t, threeNodes())
		var cfg *ConfigError
		require.ErrorAs(t, g.StartAdmission(ctx, nil, newLeaseStore()), &cfg)
		require.ErrorAs(t, g.StartAdmission(ctx, newMemKV()), &cfg)
		require.ErrorAs(t, g.StartAdmission(ctx, newMemKV(), nil), &cfg)
		assert.Equal(t, "store", cfg.Field)
	})
	t.Run("activations unreadable", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newMemKV()
		kv.fail(errPrefixFault, errPrefixFault, nil)
		assert.ErrorIs(t, g.StartAdmission(ctx, kv, newLeaseStore()), errPrefixFault)
		assert.False(t, g.unleased.Load())
	})
	t.Run("release not recorded", func(t *testing.T) {
		g := newGate(t, threeNodes())
		kv := newPrefixFaultKV()
		kv.set(ReleasePrefix, "", "")
		assert.ErrorIs(t, g.StartAdmission(ctx, kv, newLeaseStore()), errPrefixFault)
		assert.False(t, g.unleased.Load(), "a failed admission start leaves the gate leased")
		kv.set("", "", "")
		require.NoError(t, g.StartAdmission(ctx, kv, newLeaseStore()))
	})
}

func TestReleaseCheckConfigBinding_UnreadableStores(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	members := threeNodes()
	sys, err := members.GroupMembership(systemShard)
	require.NoError(t, err)
	b := ConfigBinding{Required: true, ConfigChangeID: sys.ConfigChangeID, ReleaseDigest: "digest", Candidate: "n4:7000"}

	t.Run("advertisements unreadable", func(t *testing.T) {
		g := newGate(t, members)
		g.stores.Store(&admissionStores{kv: newMemKV(), adverts: []cluster.MembershipStore{failingListStore{newLeaseStore()}}})
		var storeErr *StoreError
		require.ErrorAs(t, g.CheckConfigBinding(systemShard, b), &storeErr)
		assert.Equal(t, "list advertisements", storeErr.Op)
	})
	t.Run("releases unreadable", func(t *testing.T) {
		g := newGate(t, members)
		kv := newPrefixFaultKV()
		kv.set(ReleasePrefix, "", "")
		g.stores.Store(&admissionStores{kv: kv, adverts: []cluster.MembershipStore{newLeaseStore()}})
		assert.ErrorIs(t, g.CheckConfigBinding(systemShard, b), errPrefixFault)
	})
}

func TestReleaseAdmitReplicaAt_UnleasedChecksCandidateFeatures(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	ctx := context.Background()
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	_, err := kv.PutIfAbsent(ctx, ActivationPrefix+string(TenantUndo), []byte(`{}`))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(ctx, kv, store))
	require.True(t, g.Activated(TenantUndo))

	store.advertiseRelease(t, 5, "n5:7000", "0.59.0-alpha")
	markTold(t, kv, 5, TenantUndo)
	markTold(t, kv, 6, TenantUndo)
	_, err = g.AdmitReplicaAt(systemShard, "n5:7000")
	require.NoError(t, err)

	a, err := cluster.NewAdvertiser(store, cluster.Member{
		NodeID: 6, Address: "n6:7000", ReleaseVersion: "0.59.0-alpha",
	}, cluster.AdvertiseConfig{})
	require.NoError(t, err)
	require.NoError(t, a.Register(ctx))
	_, err = g.AdmitReplicaAt(systemShard, "n6:7000")
	var unsupported *UnsupportedReplicaError
	require.ErrorAs(t, err, &unsupported)
	assert.Equal(t, "n6:7000", unsupported.Address)
}
