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

package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// TestRaftPromoter_PromoteObserverCarriesItsIdentity promotes a real
// observer on a host with a transport: the promotion must carry the identity
// the shard committed when it admitted the observer, which go-quicraft
// requires of every voter add on such a host.
func TestRaftPromoter_PromoteObserverCarriesItsIdentity(t *testing.T) {
	c := raftharness.NewCluster(t, 2)
	leader, follower := c.Hosts[0], c.Hosts[1]
	const shardID = uint64(1000)

	if err := leader.StartShard(map[uint64]string{1: c.Addrs[0]}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: shardID, ReplicaID: 1, MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(founder): %v", err)
	}
	c.WaitReadable(t, shardID, leader)

	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	if err := leader.SyncRequestAddObserverWithIdentity(ctx, shardID, 2, c.Addrs[1], c.Identities[2], 0); err != nil {
		t.Fatalf("admit observer: %v", err)
	}
	if err := follower.StartShard(nil, true, c.CreateFn(), quicraftconfig.Config{
		ShardID: shardID, ReplicaID: 2, IsObserver: true,
		// A joiner names the replica it takes its bootstrap snapshot from.
		MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(observer): %v", err)
	}
	// The reconciler promotes only a caught-up observer. Promoting a joiner
	// that has not yet heard from the leader makes the shard two voters with
	// one silent, and the leader steps down when its quorum check fires.
	// Replica 2 having applied the entry that admitted it proves the leader
	// replicates to it.
	require.Eventually(t, func() bool {
		m, err := follower.ShardMembership(shardID)
		if err != nil {
			return false
		}
		_, admitted := m.Observers[2]
		return admitted
	}, raftharness.Bound, 10*time.Millisecond, "observer replica 2 never applied its own admission")

	if err := newRaftPromoter(leader, nil).PromoteObserver(ctx, shardID, 2, c.Addrs[1]); err != nil {
		t.Fatalf("PromoteObserver: %v", err)
	}
	m, err := leader.SyncGetShardMembership(ctx, shardID)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if m.Nodes[2] != c.Addrs[1] {
		t.Fatalf("replica 2 is not a voter after the promotion: nodes %v, observers %v", m.Nodes, m.Observers)
	}
	if _, still := m.Observers[2]; still {
		t.Fatalf("replica 2 is still an observer: %v", m.Observers)
	}
	if m.Identities[2] != c.Identities[2] {
		t.Fatalf("promoted replica committed %q, want its host's identity %q", m.Identities[2], c.Identities[2])
	}
}

// TestRaftPromoter_PromoteObserverRefusesAnUnknownHost pins the refusal
// branch: an address no committed membership names has no identity to carry,
// so nothing is proposed and the typed refusal is returned.
func TestRaftPromoter_PromoteObserverRefusesAnUnknownHost(t *testing.T) {
	c := raftharness.NewCluster(t, 1)
	err := newRaftPromoter(c.Hosts[0], nil).PromoteObserver(context.Background(), 1000, 2, "127.0.0.1:9")
	var mie *service.MemberIdentityError
	var unknown *cluster.MemberIdentityUnknownError
	if !errors.As(err, &mie) || !errors.As(err, &unknown) || unknown.ReplicaID != 2 {
		t.Fatalf("PromoteObserver = %v, want a *service.MemberIdentityError naming replica 2", err)
	}
}

// An observer that applied its own admission reports itself ready. Its leader
// promotes it only while it answers and holds what the leader has applied: a
// voter that is behind or gone would count towards the group's majority.
func TestRaftPromoter_PromoteObserverRefusesOneThatIsBehind(t *testing.T) {
	c := raftharness.NewCluster(t, 3)
	leader, follower := c.Hosts[0], c.Hosts[1]
	const shardID = uint64(1000)
	if err := leader.StartShard(map[uint64]string{1: c.Addrs[0]}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: shardID, ReplicaID: 1, MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(founder): %v", err)
	}
	c.WaitReadable(t, shardID, leader)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()
	if err := leader.SyncRequestAddObserverWithIdentity(ctx, shardID, 2, c.Addrs[1], c.Identities[2], 0); err != nil {
		t.Fatalf("admit observer: %v", err)
	}
	startObserver := func() {
		t.Helper()
		if err := follower.StartShard(nil, true, c.CreateFn(), quicraftconfig.Config{
			ShardID: shardID, ReplicaID: 2, IsObserver: true,
			MemberIdentities: map[uint64]string{1: c.Identities[1]},
		}); err != nil {
			t.Fatalf("StartShard(observer): %v", err)
		}
	}
	startObserver()
	require.Eventually(t, func() bool {
		m, err := follower.ShardMembership(shardID)
		if err != nil {
			return false
		}
		_, admitted := m.Observers[2]
		return admitted
	}, raftharness.Bound, 10*time.Millisecond, "observer replica 2 never applied its own admission")

	// The observer stops, and the leader applies one more entry.
	if err := follower.StopShard(shardID); err != nil {
		t.Fatalf("StopShard(observer): %v", err)
	}
	if err := leader.SyncRequestAddObserverWithIdentity(ctx, shardID, 3, c.Addrs[2], c.Identities[3], 0); err != nil {
		t.Fatalf("admit a second observer: %v", err)
	}
	p := newRaftPromoter(leader, nil)
	var behind *observerNotCaughtUpError
	if err := p.PromoteObserver(ctx, shardID, 2, c.Addrs[1]); !errors.As(err, &behind) {
		t.Fatalf("PromoteObserver of a stopped observer = %v, want *observerNotCaughtUpError", err)
	}
	if behind.ReplicaID != 2 || behind.Match >= behind.Applied {
		t.Fatalf("refusal = %+v, want replica 2 behind the leader's applied index", behind)
	}
	m, err := leader.SyncGetShardMembership(ctx, shardID)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if _, still := m.Observers[2]; !still || len(m.Nodes) != 1 {
		t.Fatalf("voters %v, observers %v; want the refused promotion to change nothing", m.Nodes, m.Observers)
	}
}

// upgradingAdverts is a cluster.MembershipStore of two live nodes: node 1 on
// this binary's release and node 2 on the one set last.
type upgradingAdverts struct {
	staticAdverts
	addrs   []string
	release atomic.Pointer[string]
}

func (a *upgradingAdverts) ListMembers(context.Context) ([]cluster.Member, error) {
	return []cluster.Member{
		{NodeID: 1, Address: a.addrs[0], Features: featuregate.SupportedNames(), ReleaseVersion: release.Version()},
		{NodeID: 2, Address: a.addrs[1], Features: featuregate.SupportedNames(), ReleaseVersion: *a.release.Load()},
	}, nil
}

// While a group's nodes run two releases its leader neither adds a placed
// replica nor promotes one that has caught up: the committed membership stays
// what it is. Each step is made once all the nodes run one release.
func TestRaftPromoter_RollingUpgradeKeepsTheMembers(t *testing.T) {
	c := raftharness.NewCluster(t, 2)
	leader, follower := c.Hosts[0], c.Hosts[1]
	const groupShard = uint64(1000)
	if err := leader.StartShard(map[uint64]string{1: c.Addrs[0]}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: groupShard, ReplicaID: 1, MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(founder): %v", err)
	}
	c.WaitReadable(t, groupShard, leader)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()

	adverts := &upgradingAdverts{addrs: c.Addrs}
	runs := func(version string) { adverts.release.Store(&version) }
	const older = "0.59.0-alpha"
	runs(older)
	gate, err := featuregate.New(featuregate.Config{
		Self:          featuregate.Self{ReplicaID: 1},
		SystemShardID: shard.ShardKV,
		Members: staticGroups{
			shard.ShardKV: {ConfigChangeID: 1, Replicas: map[uint64]string{1: c.Addrs[0], 2: c.Addrs[1]}},
			groupShard:    {ConfigChangeID: 1, Replicas: map[uint64]string{1: c.Addrs[0]}},
		},
	})
	if err != nil {
		t.Fatalf("featuregate.New: %v", err)
	}
	t.Cleanup(func() { _ = gate.Close() })
	if err := gate.Start(ctx, noActivations{}, adverts); err != nil {
		t.Fatalf("gate.Start: %v", err)
	}
	p := newRaftPromoter(leader, gate)

	// refused requires change to be refused for the two releases, with the
	// committed membership as it was, its change index included.
	refused := func(what string, change func() error) {
		t.Helper()
		before, err := leader.SyncGetShardMembership(ctx, groupShard)
		if err != nil {
			t.Fatalf("SyncGetShardMembership: %v", err)
		}
		var mixed *mixedReleaseError
		if err := change(); !errors.As(err, &mixed) || mixed.Address != c.Addrs[1] || mixed.Release != older {
			t.Fatalf("%s while node 2 runs %s = %v, want *mixedReleaseError naming it", what, older, err)
		}
		after, err := leader.SyncGetShardMembership(ctx, groupShard)
		if err != nil {
			t.Fatalf("SyncGetShardMembership: %v", err)
		}
		if after.ConfigChangeID != before.ConfigChangeID {
			t.Fatalf("%s changed the membership: voters %v, observers %v", what, after.Nodes, after.Observers)
		}
	}
	add := func() error { return p.addObserver(ctx, groupShard, 2, c.Addrs[1]) }
	promote := func() error { return p.PromoteObserver(ctx, groupShard, 2, c.Addrs[1]) }

	refused("addObserver", add)
	runs(release.Version())
	if err := add(); err != nil {
		t.Fatalf("addObserver with one release on every node: %v", err)
	}
	if err := follower.StartShard(nil, true, c.CreateFn(), quicraftconfig.Config{
		ShardID: groupShard, ReplicaID: 2, IsObserver: true,
		MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(observer): %v", err)
	}
	require.Eventually(t, func() bool {
		return p.awaitCaughtUp(ctx, groupShard, 2) == nil
	}, raftharness.Bound, 10*time.Millisecond, "observer replica 2 never caught up")

	runs(older)
	refused("PromoteObserver", promote)
	runs(release.Version())
	if err := promote(); err != nil {
		t.Fatalf("PromoteObserver with one release on every node: %v", err)
	}
	m, err := p.members(ctx, groupShard)
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if len(m.voters) != 2 || len(m.observers) != 0 {
		t.Fatalf("voters %v, observers %v; want both replicas as voters", m.voters, m.observers)
	}
}

// staticAdverts is a cluster.MembershipStore holding fixed live advertisements.
type staticAdverts []cluster.Member

func (staticAdverts) PutMember(context.Context, uint64, []byte, time.Duration) error { return nil }
func (staticAdverts) DeleteMember(context.Context, uint64) error                     { return nil }
func (staticAdverts) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return nil, errors.New("no watch")
}
func (a staticAdverts) ListMembers(context.Context) ([]cluster.Member, error) {
	return slices.Clone(a), nil
}

// noActivations is a system store with no activated feature.
type noActivations struct{}

func (noActivations) PutIfAbsent(context.Context, string, []byte) (bool, error) { return false, nil }
func (noActivations) ListAll(context.Context, string) ([]string, error)         { return nil, nil }
func (noActivations) ListStale(context.Context, string) ([]string, error)       { return nil, nil }
func (noActivations) Delete(context.Context, string) error                      { return nil }
func (noActivations) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, nil
}
func (noActivations) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("key not found")
}

// decidedActivation is a system store in which feature is decided activated,
// its activation is not recorded yet, and node told was told of it.
type decidedActivation struct {
	noActivations
	feature feature.Feature
	told    uint64
}

func (d decidedActivation) records() map[string]string {
	return map[string]string{
		featuregate.DecisionPrefix + string(d.feature):                                    fmt.Sprintf(`{"feature":%q,"state":%q,"decided_by":1}`, d.feature, featuregate.DecisionActivated),
		featuregate.ToldPrefix + string(d.feature) + "/" + strconv.FormatUint(d.told, 10): "",
	}
}

func (d decidedActivation) ListAll(_ context.Context, prefix string) ([]string, error) {
	var keys []string
	for key := range d.records() {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func (d decidedActivation) Get(ctx context.Context, key string) ([]byte, error) {
	if value, ok := d.records()[key]; ok {
		return []byte(value), nil
	}
	return d.noActivations.Get(ctx, key)
}

// TestRaftPromoter_AddObserver pins what the leader of a founded group does
// for a placed replica: it commits it as a non-voter under the identity its
// host has in the cluster. A host the cluster does not know, and one that does
// not advertise a feature the group's members have, activated or not, are
// refused and change nothing.
func TestRaftPromoter_AddObserver(t *testing.T) {
	c := raftharness.NewCluster(t, 2)
	leader := c.Hosts[0]
	const groupShard = uint64(1000)
	if err := leader.StartShard(map[uint64]string{1: c.Addrs[0]}, false, c.CreateFn(), quicraftconfig.Config{
		ShardID: groupShard, ReplicaID: 1, MemberIdentities: map[uint64]string{1: c.Identities[1]},
	}); err != nil {
		t.Fatalf("StartShard(founder): %v", err)
	}
	c.WaitReadable(t, groupShard, leader)
	ctx, cancel := context.WithTimeout(context.Background(), raftharness.Bound)
	defer cancel()

	requireMembers := func(voters, observers int) groupMembers {
		t.Helper()
		m, err := newRaftPromoter(leader, nil).members(ctx, groupShard)
		if err != nil {
			t.Fatalf("members: %v", err)
		}
		if len(m.voters) != voters || len(m.observers) != observers {
			t.Fatalf("voters %v, observers %v; want %d and %d", m.voters, m.observers, voters, observers)
		}
		return m
	}

	// startGate starts the founder's gate over kv; node 2 has features.
	startGate := func(kv featuregate.ActivationKV, features ...string) *featuregate.Gate {
		t.Helper()
		gate, err := featuregate.New(featuregate.Config{
			Self:          featuregate.Self{ReplicaID: 1},
			SystemShardID: shard.ShardKV,
			Members: staticGroups{
				shard.ShardKV: {ConfigChangeID: 1, Replicas: map[uint64]string{1: c.Addrs[0], 2: c.Addrs[1]}},
				groupShard:    {ConfigChangeID: 1, Replicas: map[uint64]string{1: c.Addrs[0]}},
			},
		})
		if err != nil {
			t.Fatalf("featuregate.New: %v", err)
		}
		t.Cleanup(func() { _ = gate.Close() })
		if err := gate.Start(ctx, kv, staticAdverts{
			{NodeID: 1, Address: c.Addrs[0], Features: featuregate.SupportedNames(), ReleaseVersion: release.Version()},
			{NodeID: 2, Address: c.Addrs[1], Features: features, ReleaseVersion: release.Version()},
		}); err != nil {
			t.Fatalf("gate.Start: %v", err)
		}
		return gate
	}
	decided := startGate(decidedActivation{feature: featuregate.TenantUndo, told: 2})
	var unsupported *featuregate.UnsupportedReplicaError
	if err := newRaftPromoter(leader, decided).addObserver(ctx, groupShard, 2, c.Addrs[1]); !errors.As(err, &unsupported) {
		t.Fatalf("addObserver of a node without a feature decided activated = %v, want *featuregate.UnsupportedReplicaError", err)
	}
	var unknown *service.MemberIdentityError
	if err := newRaftPromoter(leader, nil).addObserver(ctx, groupShard, 3, "127.0.0.1:9"); !errors.As(err, &unknown) {
		t.Fatalf("addObserver of an unknown host = %v, want *service.MemberIdentityError", err)
	}
	if err := newRaftPromoter(leader, startGate(noActivations{})).addObserver(ctx, groupShard, 2, c.Addrs[1]); !errors.As(err, &unsupported) {
		t.Fatalf("addObserver of a node without a feature the founder has = %v, want *featuregate.UnsupportedReplicaError", err)
	}
	requireMembers(1, 0)

	gate := startGate(noActivations{}, featuregate.SupportedNames()...)
	if err := newRaftPromoter(leader, gate).addObserver(ctx, groupShard, 2, c.Addrs[1]); err != nil {
		t.Fatalf("addObserver: %v", err)
	}
	if m := requireMembers(1, 1); m.observers[2] != c.Addrs[1] {
		t.Fatalf("observers = %v, want replica 2 at %s", m.observers, c.Addrs[1])
	}
	committed, err := leader.SyncGetShardMembership(ctx, groupShard)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if committed.Identities[2] != c.Identities[2] {
		t.Fatalf("added replica committed %q, want its host's identity %q", committed.Identities[2], c.Identities[2])
	}
}

// TestRaftPromoter_MembersOfAnUnknownShard pins that a membership that cannot
// be read is an error, never an empty group.
func TestRaftPromoter_MembersOfAnUnknownShard(t *testing.T) {
	c := raftharness.NewCluster(t, 1)
	if m, err := newRaftPromoter(c.Hosts[0], nil).members(context.Background(), 4242); err == nil {
		t.Fatalf("members of an unknown shard = %+v, want an error", m)
	}
}
