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
)

// foundedOnOneNode is the gate of a group's founder, n1, on a release whose
// features n3 does not have. The group's only member is n1, n3 is a committed
// member of the system shard, and nothing is activated or decided.
func foundedOnOneNode(t *testing.T) (*Gate, *memKV, *leaseStore) {
	t.Helper()
	kv, store := peersRecordedKV(t), newLeaseStore()
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000") // the previous release
	members := threeNodes()
	members.set(dedicatedShard, 1, map[uint64]string{1: "n1:7000"})
	g := newGate(t, members)
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.False(t, g.Activated(TenantUndo), "n3 holds every activation back")
	return g, kv, store
}

// featureUnused reports whether err is a refusal that names itself as one for
// features no entry of the group can use.
func featureUnused(err error) bool {
	var unused interface {
		error
		FeatureUnused() bool
	}
	return errors.As(err, &unused) && unused.FeatureUnused()
}

// A group founded on one node of the newer release has every feature of that
// release, so a member on the older one is refused. The refusal says that the
// group uses none of those features, and is an UnsupportedReplicaError to every
// caller that does not ask.
func TestAdmitReplica_RefusalNamesAFeatureTheGroupDoesNotUse(t *testing.T) {
	g, _, _ := foundedOnOneNode(t)
	err := g.AdmitReplica(dedicatedShard, "n3:7000")
	var refused *UnsupportedReplicaError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, uint64(dedicatedShard), refused.ShardID)
	assert.Equal(t, "n3:7000", refused.Address)
	assert.Equal(t, refused.Error(), err.Error())
	assert.True(t, featureUnused(err), "nothing is activated, so no entry uses %s", refused.Feature)
}

// A feature decided activated binds the group from the decision on, also when
// the refusal names an earlier feature that is not.
func TestAdmitReplica_DecidedFeatureIsNeverUnused(t *testing.T) {
	g, kv, _ := foundedOnOneNode(t)
	require.True(t, featureUnused(g.AdmitReplica(dedicatedShard, "n3:7000")))
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 3, []feature.Feature{TenantUndo}))
	decideTenantUndo(t, kv, DecisionActivated)

	err := g.AdmitReplica(dedicatedShard, "n3:7000")
	var refused *UnsupportedReplicaError
	require.ErrorAs(t, err, &refused)
	assert.False(t, featureUnused(err), "the decided feature binds the group")
}

// An activated feature is one the group uses.
func TestAdmitReplica_ActivatedFeatureIsNeverUnused(t *testing.T) {
	g, kv, _ := foundedOnOneNode(t)
	require.NoError(t, RecordTold(context.Background(), memTellKV{kv}, 3, []feature.Feature{TenantUndo}))
	g.activated[TenantUndo].Store(true)

	err := g.AdmitReplica(dedicatedShard, "n3:7000")
	var refused *UnsupportedReplicaError
	require.ErrorAs(t, err, &refused)
	assert.False(t, featureUnused(err), "the activated feature binds the group")
}

// An activation waits for the committed members of the system shard only, so a
// node that is not one of them is refused outright. So is every replica of the
// system shard, whose own members decide the activation.
func TestAdmitReplica_UnusedFeatureNeedsACommittedMemberAndADataShard(t *testing.T) {
	g, _, store := foundedOnOneNode(t)
	store.advertise(t, 9, "n9:7000")
	var refused *UnsupportedReplicaError
	err := g.AdmitReplica(dedicatedShard, "n9:7000")
	require.ErrorAs(t, err, &refused)
	assert.False(t, featureUnused(err), "no activation waits for n9")

	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	eventually(t, func() bool {
		err = g.AdmitReplica(systemShard, "n9:7000")
		return errors.As(err, &refused)
	}, "every member of the system shard has the features, and n9 is still admitted")
	assert.False(t, featureUnused(err), "a replica of the system shard")
}

// A system membership that cannot be read proves no node a member of it.
func TestIsSystemMember(t *testing.T) {
	members := threeNodes()
	g := newGate(t, members)
	assert.True(t, g.isSystemMember("n3:7000"))
	assert.False(t, g.isSystemMember("n9:7000"))
	members.mu.Lock()
	delete(members.groups, systemShard)
	members.mu.Unlock()
	assert.False(t, g.isSystemMember("n3:7000"))
}
