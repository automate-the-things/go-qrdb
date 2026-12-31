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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

// listFaultStore is an advertisement store without a watch whose listing
// fails once failing is set.
type listFaultStore struct {
	noWatchStore
	failing atomic.Bool
}

func (s *listFaultStore) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	if s.failing.Load() {
		return nil, errors.New("advertisements unreadable")
	}
	return s.noWatchStore.ListMembers(ctx)
}

// TestAdmitReplica_ReadsAdvertisementsAuthoritatively: node 2 restarts from
// 0.59 onto 0.58 while this node's cached view still holds its 0.59
// advertisement (no watch, an hour's refresh). Admission must read the
// advertisements afresh and refuse the 0.60 candidate across the gap to
// node 2, which the restart did not signal through ConfigChangeID.
func TestAdmitReplica_ReadsAdvertisementsAuthoritatively(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	ls, kv := newLeaseStore(), newMemKV()
	ls.advertiseRelease(t, 2, "n2:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 3, "n3:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 4, "n4:7000", "0.60.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, noWatchStore{ls}))
	require.NoError(t, g.AdmitReplica(systemShard, "n4:7000"), "0.60 is adjacent to every 0.59 member")

	// Node 2 restarts on 0.58: it records that release and re-advertises.
	_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+"2/0.58.0-alpha", []byte("n2:7000"))
	require.NoError(t, err)
	ls.advertiseRelease(t, 2, "n2:7000", "0.58.0-alpha")

	var gap *release.GapError
	require.ErrorAs(t, g.AdmitReplica(systemShard, "n4:7000"), &gap)
	assert.Equal(t, "0.58.0-alpha", gap.Local)
	assert.Equal(t, "0.60.0-alpha", gap.Peer)
}

// TestAdmitReplica_AbsentCandidateAdvertisementRefuses: a candidate whose
// advertisement expired from the store while the watch-fed cache still
// holds it is refused on the system shard, not judged on the stale
// features, and a binding admitted before the expiry no longer holds.
func TestAdmitReplica_AbsentCandidateAdvertisementRefuses(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	ls, kv := newLeaseStore(), newMemKV()
	ls.advertiseRelease(t, 2, "n2:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 3, "n3:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 4, "n4:7000", "0.60.0-alpha")
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, noWatchStore{ls}))
	require.NoError(t, g.AdmitReplica(systemShard, "n4:7000"), "0.60 is adjacent to every 0.59 member")
	binding, err := g.AdmitReplicaAt(context.Background(), systemShard, "n4:7000")
	require.NoError(t, err)

	// n4's lease expires from the store; the cache, fed by no watch, keeps it.
	ls.expire(4)
	var stale *StaleConfigurationError
	require.ErrorAs(t, g.CheckConfigBinding(systemShard, binding), &stale,
		"the lost advertisement changes the release digest")
	assert.True(t, stale.ReleasesChanged)

	_, err = kv.PutIfAbsent(context.Background(), ReleasePrefix+"2/0.58.0-alpha", []byte("n2:7000"))
	require.NoError(t, err)
	ls.advertiseRelease(t, 2, "n2:7000", "0.58.0-alpha")

	var unannounced *UnannouncedCandidateError
	require.ErrorAs(t, g.AdmitReplica(systemShard, "n4:7000"), &unannounced)
	assert.Equal(t, uint64(systemShard), unannounced.ShardID)
	assert.Equal(t, "n4:7000", unannounced.Address)
}

// TestAdmitReplica_ReadsReleaseRecordsAuthoritatively: node 2's
// advertisement has lapsed and the release it recorded on its 0.58 restart
// is not in this node's cached records. Admission must read the records
// afresh and refuse the 0.60 candidate.
func TestAdmitReplica_ReadsReleaseRecordsAuthoritatively(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	ls, kv := newLeaseStore(), newMemKV()
	ls.advertiseRelease(t, 2, "n2:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 3, "n3:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 4, "n4:7000", "0.60.0-alpha")
	_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+"2/0.59.0-alpha", []byte("n2:7000"))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, noWatchStore{ls}))

	_, err = kv.PutIfAbsent(context.Background(), ReleasePrefix+"2/0.58.0-alpha", []byte("n2:7000"))
	require.NoError(t, err)
	require.NoError(t, kv.Delete(context.Background(), ReleasePrefix+"2/0.59.0-alpha"))
	ls.expire(2)

	var gap *release.GapError
	require.ErrorAs(t, g.AdmitReplica(systemShard, "n4:7000"), &gap)
	assert.Equal(t, "0.58.0-alpha", gap.Local)
}

// TestAdmitReplica_UnreadableStoresRefuse: admission that cannot read the
// advertisements or the release records refuses rather than falling back
// to the cached view.
func TestAdmitReplica_UnreadableStoresRefuse(t *testing.T) {
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	ls := newLeaseStore()
	ls.advertiseRelease(t, 2, "n2:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 3, "n3:7000", "0.59.0-alpha")
	ls.advertiseRelease(t, 4, "n4:7000", "0.60.0-alpha")
	store := &listFaultStore{noWatchStore: noWatchStore{ls}}
	kv := &releaseUnreadableKV{memKV: newMemKV()}
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.NoError(t, g.AdmitReplica(systemShard, "n4:7000"))

	var storeErr *StoreError
	store.failing.Store(true)
	require.ErrorAs(t, g.AdmitReplica(systemShard, "n4:7000"), &storeErr)
	assert.Equal(t, "list advertisements", storeErr.Op)

	store.failing.Store(false)
	kv.failing.Store(true)
	require.ErrorAs(t, g.AdmitReplica(systemShard, "n4:7000"), &storeErr)
	assert.Equal(t, "list releases", storeErr.Op)
}
