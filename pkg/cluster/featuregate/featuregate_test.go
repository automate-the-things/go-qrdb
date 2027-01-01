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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
)

const (
	systemShard    = 1
	dedicatedShard = 70
)

// fakeMembers is a MembershipSource whose groups a test edits.
type fakeMembers struct {
	mu     sync.Mutex
	groups map[uint64]GroupMembership
	err    error
	reads  int
}

func (f *fakeMembers) GroupMembership(shardID uint64) (GroupMembership, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.err != nil {
		return GroupMembership{}, f.err
	}
	g, ok := f.groups[shardID]
	if !ok {
		return GroupMembership{}, errors.New("shard not ready")
	}
	return g, nil
}

func (f *fakeMembers) set(shardID, ccid uint64, replicas map[uint64]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.groups[shardID] = GroupMembership{ConfigChangeID: ccid, Replicas: replicas}
}

func (f *fakeMembers) setWitnesses(shardID uint64, witnesses map[uint64]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.groups[shardID]
	g.Witnesses = witnesses
	f.groups[shardID] = g
}

func (f *fakeMembers) readCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads
}

// leaseStore is a cluster.MembershipStore whose entries live only while
// their lease does, the way the lease-backed system store behaves: expire
// deletes the entry and tells every watcher, exactly as a lease that a
// stopped or rolled-back node no longer refreshes does.
type leaseStore struct {
	mu       sync.Mutex
	entries  map[uint64][]byte
	watchers []chan cluster.MemberEvent
}

func newLeaseStore() *leaseStore { return &leaseStore{entries: map[uint64][]byte{}} }

func (s *leaseStore) PutMember(_ context.Context, nodeID uint64, data []byte, _ time.Duration) error {
	var m cluster.Member
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[nodeID] = append([]byte(nil), data...)
	for _, w := range s.watchers {
		w <- cluster.MemberEvent{Type: cluster.MemberJoined, Member: m}
	}
	return nil
}

func (s *leaseStore) DeleteMember(_ context.Context, nodeID uint64) error {
	s.expire(nodeID)
	return nil
}

func (s *leaseStore) expire(nodeID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[nodeID]; !ok {
		return
	}
	delete(s.entries, nodeID)
	for _, w := range s.watchers {
		w <- cluster.MemberEvent{Type: cluster.MemberLeft, Member: cluster.Member{NodeID: nodeID}}
	}
}

func (s *leaseStore) WatchMembers(ctx context.Context) (<-chan cluster.MemberEvent, error) {
	ch := make(chan cluster.MemberEvent, 64)
	s.mu.Lock()
	s.watchers = append(s.watchers, ch)
	s.mu.Unlock()
	return ch, nil
}

func (s *leaseStore) ListMembers(context.Context) ([]cluster.Member, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]cluster.Member, 0, len(s.entries))
	for _, data := range s.entries {
		var m cluster.Member
		if json.Unmarshal(data, &m) == nil {
			out = append(out, m)
		}
	}
	return out, nil
}

// advertise registers a node through the real cluster.Advertiser, as a
// running node does.
func (s *leaseStore) advertise(t *testing.T, id uint64, addr string, features ...string) {
	t.Helper()
	a, err := cluster.NewAdvertiser(s, cluster.Member{NodeID: id, Address: addr, Features: features, ReleaseVersion: release.Version()}, cluster.AdvertiseConfig{})
	require.NoError(t, err)
	require.NoError(t, a.Register(context.Background()))
}

var _ cluster.MembershipStore = (*leaseStore)(nil)

// memKV is the replicated system KV the activations live in. listErr fails
// its linearizable reads and staleErr its local ones, so a test can model a
// replica that holds a record but cannot reach a leader.
type memKV struct {
	mu       sync.Mutex
	data     map[string][]byte
	listErr  error
	staleErr error
	putErr   error
}

func newMemKV() *memKV { return &memKV{data: map[string][]byte{}} }

func (k *memKV) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.putErr != nil {
		return false, k.putErr
	}
	if _, ok := k.data[key]; ok {
		return false, nil
	}
	k.data[key] = value
	return true, nil
}

// errMemKeyAbsent is memKV's answer to a Get of an absent key.
var errMemKeyAbsent = errors.New("memKV: key not found")

func (k *memKV) Get(_ context.Context, key string) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.listErr != nil {
		return nil, k.listErr
	}
	value, ok := k.data[key]
	if !ok {
		return nil, errMemKeyAbsent
	}
	return value, nil
}

func (k *memKV) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.putErr != nil {
		return false, k.putErr
	}
	current, ok := k.data[key]
	if !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	k.data[key] = next
	return true, nil
}

func (k *memKV) ListAll(_ context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.listLocked(prefix, k.listErr)
}

func (k *memKV) ListStale(_ context.Context, prefix string) ([]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.listLocked(prefix, k.staleErr)
}

// listLocked lists the keys under prefix, or fails with err when it is set.
// The caller holds k.mu.
func (k *memKV) Delete(_ context.Context, key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.putErr != nil {
		return k.putErr
	}
	delete(k.data, key)
	return nil
}

func (k *memKV) listLocked(prefix string, err error) ([]string, error) {
	if err != nil {
		return nil, err
	}
	var keys []string
	for key := range k.data {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

// fail sets the errors memKV's linearizable reads, local reads and writes
// fail with; nil clears one.
func (k *memKV) fail(list, stale, put error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.listErr, k.staleErr, k.putErr = list, stale, put
}

func (k *memKV) has(key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	_, ok := k.data[key]
	return ok
}

var _ ActivationKV = (*memKV)(nil)

// threeNodes is a cluster of three nodes, the local one being node 1: its
// system shard, and a dedicated shard placed on nodes 1 and 2 under replica
// IDs of its own.
func threeNodes() *fakeMembers {
	m := &fakeMembers{groups: map[uint64]GroupMembership{}}
	m.set(systemShard, 3, map[uint64]string{1: "n1:7000", 2: "n2:7000", 3: "n3:7000"})
	m.set(dedicatedShard, 5, map[uint64]string{101: "n1:7000", 102: "n2:7000"})
	return m
}

func newGate(t *testing.T, members MembershipSource) *Gate {
	t.Helper()
	g, err := New(Config{
		Self:            Self{ReplicaID: 1, Address: "n1:7000"},
		SystemShardID:   systemShard,
		Members:         members,
		RefreshInterval: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// startAdmissionGate starts replica 1 for release admission alone over kv
// and an unleased store, with every member recorded at 0.59.
func startAdmissionGate(t *testing.T) (*Gate, *memKV, *leaseStore) {
	t.Helper()
	t.Cleanup(releasetest.Set("0.59.0-alpha"))
	kv, store := newMemKV(), newLeaseStore()
	allOnRelease(t, kv, "0.59.0-alpha")
	joiner := AdvertisementPrefix + "1"
	_, err := kv.PutIfAbsent(context.Background(), joiner, []byte(`{"node_id":1}`))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.StartAdmission(context.Background(), kv, store))
	assert.False(t, kv.has(joiner), "the member's own joiner record outlived its release record")
	var cfg *ConfigError
	require.ErrorAs(t, g.StartAdmission(context.Background(), kv, store), &cfg)
	require.ErrorAs(t, g.Start(context.Background(), kv, store), &cfg)
	return g, kv, store
}

func TestStartAdmission_AdmitsAnAnnouncedSameReleaseCandidate(t *testing.T) {
	g, _, store := startAdmissionGate(t)
	store.advertiseRelease(t, 4, "n4:7000", "0.59.0-alpha")
	binding, err := g.AdmitReplicaAt(systemShard, "n4:7000")
	require.NoError(t, err)
	assert.Equal(t, []string{"0.59.0-alpha"}, binding.CandidateReleases)
	assert.False(t, g.Activated(GuardedWrites), "an admission-only gate activated a feature")
}

func TestStartAdmission_RefusesAReleaseGap(t *testing.T) {
	g, _, store := startAdmissionGate(t)
	store.advertiseRelease(t, 5, "n5:7000", "0.61.0-alpha")
	_, err := g.AdmitReplicaAt(systemShard, "n5:7000")
	var gap *release.GapError
	require.ErrorAs(t, err, &gap)

	_, err = g.AdmitReplicaAt(systemShard, "n6:7000")
	var unannounced *UnannouncedCandidateError
	require.ErrorAs(t, err, &unannounced)
}

// eventually polls cond for up to two seconds.
func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	require.Eventually(t, cond, 2*time.Second, 5*time.Millisecond, msg)
}

// A group holding a replica whose binary does not advertise the feature --
// a node still on the previous release -- never has it enabled, and the
// feature is not activated.
func TestGate_MixedGroupIsNeverEnabled(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 1, "n1:7000", SupportedNames()...)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000") // the previous release: nothing advertised
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	assert.False(t, g.Enabled(systemShard, GuardedWrites))
	assert.False(t, g.Activated(GuardedWrites))
	assert.False(t, kv.has(ActivationPrefix+string(GuardedWrites)), "a mixed cluster must not activate")
}

// Once every member advertises the feature it is enabled, activated, and
// stays enabled -- activation is permanent -- even when a record lapses.
func TestGate_EveryMemberAdvertisingActivates(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.False(t, g.Enabled(systemShard, GuardedWrites))

	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "the feature was not activated once every node advertised it")
	assert.True(t, g.Enabled(systemShard, GuardedWrites))
	assert.True(t, g.Enabled(dedicatedShard, GuardedWrites))
	assert.True(t, kv.has(ActivationPrefix+string(GuardedWrites)))

	store.expire(3)
	eventually(t, func() bool { return !g.Supports("n3:7000", GuardedWrites) }, "the gate never observed node 3's advertisement lapse")
	assert.True(t, g.Enabled(systemShard, GuardedWrites), "activation is permanent")
}

// Before cluster-wide activation, Enabled answers false for every group --
// including one whose own members currently all advertise the feature --
// because Enabled is Activated and nothing else: a later membership change
// could replace a supporting replica with a rolled-back one, and go-quicraft
// would replay that group's committed log onto it. AdmitReplica's own,
// separate per-group check (decide) is what a rolled-back node's lapsed
// lease still affects: while node 2's advertisement is live, the dedicated
// shard's current members (this node, unconditionally, and node 2) all
// support the feature, so a brand-new node that advertises nothing is
// refused admission. Once node 2's lease expires, decide no longer finds
// every current member supporting the feature, so the dedicated shard stops
// requiring it of a new member at all -- the same probe now succeeds.
func TestGate_RolledBackNodeStopsCountingWhenItsLeaseExpires(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, withSystemMemberN4(threeNodes()))
	require.NoError(t, g.Start(context.Background(), kv, store))

	require.False(t, g.Enabled(dedicatedShard, GuardedWrites), "nothing is activated cluster-wide yet")
	require.False(t, g.Activated(GuardedWrites), "node 3 does not advertise, so nothing is activated")

	var refused *UnsupportedReplicaError
	require.ErrorAs(t, g.AdmitReplica(dedicatedShard, "n4:7000"), &refused,
		"every current replica of the dedicated shard advertises, so a new one that advertises nothing must be refused")

	store.expire(2) // node 2 rolled back to a binary that never re-advertises
	eventually(t, func() bool { return g.AdmitReplica(dedicatedShard, "n4:7000") == nil },
		"the dedicated shard kept requiring the feature after a member's advertisement lapsed")
}

// stallingKV is a memKV whose linearizable list of the decisions blocks,
// once armed, until released or its caller's context ends: an activation
// round waiting on a leader that is slow to answer.
type stallingKV struct {
	*memKV
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newStallingKV() *stallingKV {
	return &stallingKV{memKV: newMemKV(), entered: make(chan struct{}), release: make(chan struct{})}
}

func (k *stallingKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if prefix == DecisionPrefix && k.armed.Load() {
		k.once.Do(func() { close(k.entered) })
		select {
		case <-k.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return k.memKV.ListAll(ctx, prefix)
}

// TestGate_WithdrawalIsAppliedWhileAnActivationRoundWaits pins that a
// node's withdrawn advertisement reaches the view, and the log, while the
// gate's activation round is still waiting on the system shard: a graceful
// stop must be seen by the peers at once, not after a round whose reads can
// take many seconds (TestCluster_GracefulShutdownWithdrawsTheAdvertisement).
func TestGate_WithdrawalIsAppliedWhileAnActivationRoundWaits(t *testing.T) {
	store, kv := newLeaseStore(), newStallingKV()
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	var buf syncBuffer
	g, err := New(Config{Self: Self{ReplicaID: 1}, SystemShardID: systemShard, Members: threeNodes(),
		RefreshInterval: time.Hour, Logger: slog.New(slog.NewTextHandler(&buf, nil))})
	require.NoError(t, err)
	require.NoError(t, g.Start(context.Background(), kv, store))
	t.Cleanup(func() {
		close(kv.release)
		_ = g.Close()
	})

	kv.armed.Store(true)
	store.advertise(t, 2, "n2:7001", SupportedNames()...) // wakes the run loop into a round
	select {
	case <-kv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the advertisement event never started an activation round")
	}

	store.expire(3)
	const withdrawn = `msg="feature gate: node withdrew its advertisement" node_id=3`
	eventually(t, func() bool { return strings.Contains(buf.String(), withdrawn) },
		"node 3's withdrawal waited for the stalled activation round")
}

// syncBuffer is a bytes.Buffer safe for a logger writing from the gate's
// goroutines while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A binary refuses to start under a cluster that activated a feature it
// does not implement.
func TestGate_RefusesToStartUnderAnUnknownActivatedFeature(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+"future-opcode", []byte(`{}`))
	require.NoError(t, err)

	g := newGate(t, threeNodes())
	require.NoError(t, g.Refusal())
	err = g.Start(context.Background(), kv, newLeaseStore())
	var unsupported *UnsupportedFeatureError
	require.ErrorAs(t, err, &unsupported)
	require.ErrorAs(t, g.Refusal(), &unsupported, "the refusal is kept for health reporting")
	assert.Equal(t, feature.Feature("future-opcode"), unsupported.Feature)
	assert.Contains(t, unsupported.Error(), "future-opcode")

	require.ErrorAs(t, CheckActivated(context.Background(), kv), &unsupported)
}

// An activated feature this binary implements is enabled from startup on,
// before any advertisement is read.
func TestGate_StartAdoptsAnActivatedFeature(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	require.NoError(t, CheckActivated(context.Background(), kv))

	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	assert.True(t, g.Enabled(systemShard, GuardedWrites))
}

// A record counts only while its (replica ID, address) is a current
// system-shard member: one naming an address its replica does not hold --
// a replaced node's leftover, or another node reusing the address -- does
// not.
func TestGate_RecordMustMatchASystemMember(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "elsewhere:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	assert.False(t, g.Enabled(systemShard, GuardedWrites))
	assert.False(t, g.Enabled(dedicatedShard, GuardedWrites))
}

// A group whose only replica is the local node -- a single-node cluster --
// is enabled and activated at once.
func TestGate_SingleNodeActivatesImmediately(t *testing.T) {
	m := &fakeMembers{groups: map[uint64]GroupMembership{}}
	m.set(systemShard, 1, map[uint64]string{1: "n1:7000"})
	g := newGate(t, m)
	assert.False(t, g.Enabled(systemShard, GuardedWrites), "nothing is activated before Start runs")
	kv := newMemKV()
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	assert.True(t, g.Activated(GuardedWrites))
	assert.True(t, g.Enabled(systemShard, GuardedWrites), "Enabled follows Activated once Start runs it")
}

// orderKV records the order in which the gate writes activation records and,
// at the moment it writes each one, which features the gate already reports
// activated.
type orderKV struct {
	*memKV
	gate    *Gate
	mu      sync.Mutex
	order   []feature.Feature
	before  map[feature.Feature]map[feature.Feature]bool
	tracked []feature.Feature
}

func (k *orderKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if !strings.HasPrefix(key, ActivationPrefix) {
		// Release, recorded and decision keys are not activation records.
		return k.memKV.PutIfAbsent(ctx, key, value)
	}
	f := feature.Feature(strings.TrimPrefix(key, ActivationPrefix))
	k.mu.Lock()
	k.order = append(k.order, f)
	seen := map[feature.Feature]bool{}
	for _, t := range k.tracked {
		seen[t] = k.gate.Activated(t)
	}
	k.before[f] = seen
	k.mu.Unlock()
	return k.memKV.PutIfAbsent(ctx, key, value)
}

func (k *orderKV) index(f feature.Feature) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Index(k.order, f)
}

// TestGate_FirstBootActivationOrder pins the order in which a new cluster's
// features activate on first boot (docs/clustering/engineering.md):
// the activating node writes one activation record per feature in the order
// of Supported(), and marks each active as its record is written. So
// guarded-writes is active before strict-isolation's record is written, on a
// single node (activated inside Start) and on a three-node cluster (activated
// once the last member advertises), and every supported feature activates.
func TestGate_FirstBootActivationOrder(t *testing.T) {
	gw, si := slices.Index(Supported(), GuardedWrites), slices.Index(Supported(), StrictIsolation)
	require.GreaterOrEqual(t, gw, 0)
	require.Greater(t, si, gw, "guarded-writes must precede strict-isolation in Supported()")

	check := func(t *testing.T, kv *orderKV) {
		t.Helper()
		for _, f := range Supported() {
			assert.True(t, kv.gate.Activated(f), "feature %s not activated on first boot", f)
		}
		require.Less(t, kv.index(GuardedWrites), kv.index(StrictIsolation))
		kv.mu.Lock()
		assert.Equal(t, Supported(), kv.order, "activation records are written in Supported() order")
		defer kv.mu.Unlock()
		assert.True(t, kv.before[StrictIsolation][GuardedWrites], "guarded-writes was not active when strict-isolation's record was written")
		assert.False(t, kv.before[GuardedWrites][StrictIsolation], "strict-isolation was active before guarded-writes' record was written")
	}

	t.Run("single node activates in Start", func(t *testing.T) {
		m := &fakeMembers{groups: map[uint64]GroupMembership{}}
		m.set(systemShard, 1, map[uint64]string{1: "n1:7000"})
		g := newGate(t, m)
		kv := &orderKV{memKV: newMemKV(), gate: g, before: map[feature.Feature]map[feature.Feature]bool{}, tracked: []feature.Feature{GuardedWrites, StrictIsolation}}
		require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
		check(t, kv)
	})

	t.Run("three nodes activate once every member advertises", func(t *testing.T) {
		store := newLeaseStore()
		store.advertise(t, 2, "n2:7000", SupportedNames()...)
		g := newGate(t, threeNodes())
		kv := &orderKV{memKV: peersRecordedKV(t), gate: g, before: map[feature.Feature]map[feature.Feature]bool{}, tracked: []feature.Feature{GuardedWrites, StrictIsolation}}
		require.NoError(t, g.Start(context.Background(), kv, store))
		require.False(t, g.Activated(GuardedWrites))
		require.False(t, g.Activated(StrictIsolation))
		store.advertise(t, 3, "n3:7000", SupportedNames()...)
		last := Supported()[len(Supported())-1]
		eventually(t, func() bool { return g.Activated(last) }, "the last supported feature was not activated once every node advertised")
		check(t, kv)
	})
}

// Enabled reads no membership at all -- it is one atomic load of the
// cluster-wide activation flag. AdmitReplica's per-group decide check is the
// one that reads membership, and it reads it fresh on every call, so a
// membership change reaches it immediately, with no refresh delay needed.
func TestGate_AdmitReplicaReadsMembershipFresh(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	m := withSystemMemberN4(threeNodes())
	g := newGate(t, m)
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.False(t, g.Enabled(dedicatedShard, GuardedWrites), "nothing is activated cluster-wide yet")

	before := m.readCount()
	for range 1000 {
		g.Enabled(dedicatedShard, GuardedWrites)
	}
	assert.Equal(t, before, m.readCount(), "Enabled must not read membership at all")

	var refused *UnsupportedReplicaError
	require.ErrorAs(t, g.AdmitReplica(dedicatedShard, "n4:7000"), &refused,
		"every current replica of the dedicated shard advertises, so a new one must too")

	m.set(dedicatedShard, 6, map[uint64]string{101: "n1:7000", 102: "n2:7000", 103: "n3:7000"})
	assert.NoError(t, g.AdmitReplica(dedicatedShard, "n4:7000"),
		"a replica on a non-advertising node must stop the group from requiring the feature of new members, visible on the very next call")
}

// A replica is admitted to a group only on a node that advertises every
// feature the group uses: before activation, what decide finds the group's
// current members already supporting.
func TestGate_AdmitReplicaRefusesANodeMissingAnEnabledFeature(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000") // the previous release
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.False(t, g.Enabled(dedicatedShard, GuardedWrites), "nothing is activated cluster-wide yet")

	var refused *UnsupportedReplicaError
	err := g.AdmitReplica(dedicatedShard, "n3:7000")
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, UnsupportedReplicaError{ShardID: dedicatedShard, Address: "n3:7000", Feature: GuardedWrites}, *refused)
	assert.Contains(t, refused.Error(), "n3:7000")
	assert.NoError(t, g.AdmitReplica(dedicatedShard, "n2:7000"))
	assert.NoError(t, g.AdmitReplica(dedicatedShard, "n1:7000"), "this node supports its own features")

	// The system shard is mixed, so it uses no feature and admits anyone.
	require.False(t, g.Enabled(systemShard, GuardedWrites))
	assert.NoError(t, g.AdmitReplica(systemShard, "n3:7000"))
}

// After activation every group uses the feature, so a new node is admitted
// only once its own lease-backed record -- written before it is a member --
// advertises it.
func TestGate_AdmitReplicaAfterActivationNeedsTheNodesOwnAdvertisement(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "not activated")

	var unannounced *UnannouncedCandidateError
	require.ErrorAs(t, g.AdmitReplica(900, "n4:7000"), &unannounced, "a node that advertises nothing")
	require.False(t, g.Supports("n4:7000", GuardedWrites))

	store.advertise(t, 4, "n4:7000", SupportedNames()...)
	eventually(t, func() bool { return g.AdmitReplica(900, "n4:7000") == nil }, "the advertising node was never admitted")
	assert.NoError(t, g.AdmitReplica(systemShard, "n4:7000"))

	store.expire(4)
	eventually(t, func() bool { return g.AdmitReplica(systemShard, "n4:7000") != nil },
		"a node whose advertisement lapsed was still admitted")
}

// A member registration that carries features -- dynamic membership's --
// admits the node as its feature advertisement would.
func TestGate_MemberRegistrationsAdmitTheNodesTheyDescribe(t *testing.T) {
	adverts, registrations, kv := newLeaseStore(), newLeaseStore(), peersRecordedKV(t)
	adverts.advertise(t, 2, "n2:7000", SupportedNames()...)
	adverts.advertise(t, 3, "n3:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, adverts, registrations))
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "not activated")

	registrations.advertise(t, 4, "n4:7000") // registered by an older binary: no features
	registrations.advertise(t, 5, "n5:7000", SupportedNames()...)
	markTold(t, kv, 5)
	eventually(t, func() bool { return g.AdmitReplica(systemShard, "n5:7000") == nil },
		"a registration carrying the features did not admit its node")
	// The registrations watch delivers in order, so node 4's earlier
	// registration has been observed by the time node 5 is admitted.
	require.Error(t, g.AdmitReplica(systemShard, "n4:7000"))
}

// Witnesses apply nothing, so they do not decide whether a group uses a
// feature; activation enables it everywhere, so it waits for them too.
func TestGate_ActivationCountsWitnesses(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	m := threeNodes()
	m.setWitnesses(systemShard, map[uint64]string{4: "n4:7000"})
	g := newGate(t, m)
	require.NoError(t, g.Start(context.Background(), kv, store))
	assert.False(t, g.Enabled(systemShard, GuardedWrites), "nothing is activated cluster-wide yet")
	assert.False(t, g.Activated(GuardedWrites), "a witness on an older node must hold activation back")

	store.advertise(t, 4, "n4:7000", SupportedNames()...)
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "the witness advertised and activation still did not happen")
	assert.True(t, g.Enabled(systemShard, GuardedWrites), "Enabled follows Activated once the witness catches up")
}

// Anything the gate cannot decide is reported as not enabled.
func TestGate_UndecidableIsNotEnabled(t *testing.T) {
	m := threeNodes()
	g := newGate(t, m)
	assert.False(t, g.Enabled(systemShard, feature.Feature("unknown")))
	assert.False(t, g.Enabled(999, GuardedWrites), "an unknown shard")
	m.set(dedicatedShard, 9, map[uint64]string{})
	assert.False(t, g.Enabled(dedicatedShard, GuardedWrites), "an empty group")
	m.err = errors.New("closed")
	assert.False(t, g.Enabled(systemShard, GuardedWrites))
}

// Activation that cannot be recorded is retried rather than assumed.
func TestGate_ActivationWriteFailureIsNotActivation(t *testing.T) {
	m := &fakeMembers{groups: map[uint64]GroupMembership{}}
	m.set(systemShard, 1, map[uint64]string{1: "n1:7000"})
	kv := newMemKV()
	// The release is on record already, so only the activation write fails.
	_, err := kv.PutIfAbsent(context.Background(), ReleasePrefix+"1/"+release.Version(), []byte("n1:7000"))
	require.NoError(t, err)
	kv.putErr = errors.New("not leader")
	g := newGate(t, m)
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	assert.False(t, g.Activated(GuardedWrites))
}

// Start reports a store it cannot read, and refuses misuse.
func TestGate_StartFailures(t *testing.T) {
	g := newGate(t, threeNodes())
	var cfgErr *ConfigError
	require.ErrorAs(t, g.Start(context.Background(), newMemKV(), nil), &cfgErr)
	assert.Contains(t, cfgErr.Error(), "store")

	kv := newMemKV()
	kv.listErr = errors.New("unavailable")
	var storeErr *StoreError
	require.ErrorAs(t, g.Start(context.Background(), kv, newLeaseStore()), &storeErr)
	assert.ErrorIs(t, storeErr, kv.listErr)
	assert.Contains(t, storeErr.Error(), "list activations")

	require.NoError(t, g.Start(context.Background(), newMemKV(), newLeaseStore()))
	require.ErrorAs(t, g.Start(context.Background(), newMemKV(), newLeaseStore()), &cfgErr)
	require.NoError(t, g.Close())
	require.NoError(t, g.Close())
}

// New refuses an incomplete configuration.
func TestNew_Validates(t *testing.T) {
	var cfgErr *ConfigError
	_, err := New(Config{Self: Self{ReplicaID: 1, Address: "a"}})
	require.ErrorAs(t, err, &cfgErr)
	_, err = New(Config{Members: threeNodes(), Self: Self{Address: "a"}})
	require.ErrorAs(t, err, &cfgErr)
}

// The advertised names are exactly this binary's features.
// testTaggedFeatures are the features a test-only build tag appends to
// supported (upgrade_probe_test.go under qrdb_upgrade_probe).
var testTaggedFeatures []feature.Feature

func TestSupported(t *testing.T) {
	want := append([]feature.Feature{GuardedWrites, ClusterShardIDs, PrefixCompaction, NodeCompaction, ClusterSeal, ImportStaging, RangeDelete, PrefixMove, AuditAppend, VectorEngine, TimeSeriesRetention, LeaseCheckpoint, PerNodeBarrierKeys, VerifiableLog, RollingMigration, TenantUndo, VerifiableLogKeys, VectorManhattan, CommandCaps, LockCreateRevisionToken, TransactionReads, VerifiableLogAudit, PendingUserTTL, VerifiableLogDrop, VerifiableLogSealed, OrderedUniqueCheck, IndexRescope, IndexCatalog, VerifiableLogAuditOnce, EtcdTxn, CredentialSealedValues, IndexKeyOrder, IndexKeyOrderRecord, IndexKeyOrderUnique, IndexNameRanges, EtcdTxnReadOptions, IndexUniqueStrict, IndexNameRangesRebuild, SQLDateMicroseconds, KeyHistoryErase, StrictIsolation, VectorStoredCount, AuditAppendOnce, VerifiableLogCosignatures}, testTaggedFeatures...)
	wantNames := []string{string(GuardedWrites), string(ClusterShardIDs), string(PrefixCompaction), string(NodeCompaction), string(ClusterSeal), string(ImportStaging), string(RangeDelete), string(PrefixMove), string(AuditAppend), string(VectorEngine), string(TimeSeriesRetention), string(LeaseCheckpoint), string(PerNodeBarrierKeys), string(VerifiableLog), string(RollingMigration), string(TenantUndo), string(VerifiableLogKeys), string(VectorManhattan), string(CommandCaps), string(LockCreateRevisionToken), string(TransactionReads), string(VerifiableLogAudit), string(PendingUserTTL), string(VerifiableLogDrop), string(VerifiableLogSealed), string(OrderedUniqueCheck), string(IndexRescope), string(IndexCatalog), string(VerifiableLogAuditOnce), string(EtcdTxn), string(CredentialSealedValues), string(IndexKeyOrder), string(IndexKeyOrderRecord), string(IndexKeyOrderUnique), string(IndexNameRanges), string(EtcdTxnReadOptions), string(IndexUniqueStrict), string(IndexNameRangesRebuild), string(SQLDateMicroseconds), string(KeyHistoryErase), string(StrictIsolation), string(VectorStoredCount), string(AuditAppendOnce), string(VerifiableLogCosignatures)}
	for _, f := range testTaggedFeatures {
		wantNames = append(wantNames, string(f))
	}
	assert.Equal(t, want, Supported())
	assert.Equal(t, wantNames, SupportedNames())
}

// TestSupported_ServingSetPlacementNotAdvertised pins that this binary does not
// advertise serving-set-placement while no placement or key path asks the
// tenant's policy: the gate must not commit it, and so forbid a rollback,
// before enforcement exists (review findings #2603, #2622).
func TestSupported_ServingSetPlacementNotAdvertised(t *testing.T) {
	assert.NotContains(t, Supported(), ServingSetPlacement)
	assert.NotContains(t, SupportedNames(), string(ServingSetPlacement))
}

// TestCheckActivated_AdoptsTenantUndoActivation pins that this binary
// implements tenant-undo: its activation record is adopted, not refused as
// unsupported, and the gate reports the feature active.
func TestCheckActivated_AdoptsTenantUndoActivation(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(TenantUndo), []byte(`{}`))
	require.NoError(t, err)

	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(TenantUndo))
	assert.True(t, g.Enabled(0, TenantUndo))
}

// TestGate_TenantUndoInactiveWithoutRecord pins the other side: with no
// activation record the feature is not active until the gate activates it.
func TestGate_TenantUndoInactiveWithoutRecord(t *testing.T) {
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Activated(TenantUndo))
	assert.False(t, g.Enabled(0, TenantUndo))
}

// TestGate_PendingUserTTLActivation pins that this binary implements
// pending-user-ttl: inactive without an activation record, adopted with one.
func TestGate_PendingUserTTLActivation(t *testing.T) {
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, PendingUserTTL))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(PendingUserTTL), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(PendingUserTTL))
	assert.True(t, g.Enabled(0, PendingUserTTL))
}

// TestGate_VerifiableLogDropActivation pins that this binary implements
// VerifiableLogDrop (the log-drop sub-type) and that it stays off until it
// is activated, like every other gated wire change.
func TestGate_VerifiableLogDropActivation(t *testing.T) {
	assert.Contains(t, Supported(), VerifiableLogDrop)
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, VerifiableLogDrop))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(VerifiableLogDrop), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(VerifiableLogDrop))
	assert.True(t, g.Enabled(0, VerifiableLogDrop))
}

// TestGate_VerifiableLogSealedActivation pins that this binary implements
// VerifiableLogSealed (the sealed-append sub-type) and that it stays off
// until it is activated, like every other gated wire change.
func TestGate_VerifiableLogSealedActivation(t *testing.T) {
	assert.Contains(t, Supported(), VerifiableLogSealed)
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, VerifiableLogSealed))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(VerifiableLogSealed), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(VerifiableLogSealed))
	assert.True(t, g.Enabled(0, VerifiableLogSealed))
}

// TestGate_VerifiableLogCosignaturesActivation pins that this binary
// implements VerifiableLogCosignatures and that it stays off until it is
// activated.
func TestGate_VerifiableLogCosignaturesActivation(t *testing.T) {
	assert.Contains(t, Supported(), VerifiableLogCosignatures)
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, VerifiableLogCosignatures))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(VerifiableLogCosignatures), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(VerifiableLogCosignatures))
	assert.True(t, g.Enabled(0, VerifiableLogCosignatures))
}

// TestGate_IndexCatalogActivation pins that this binary writes the index
// catalog: the feature is supported, off until activated, and on once its
// activation record is read.
func TestGate_IndexCatalogActivation(t *testing.T) {
	assert.Equal(t, feature.Feature("index-catalog"), IndexCatalog)
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, IndexCatalog))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(IndexCatalog), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(IndexCatalog))
	assert.True(t, g.Enabled(0, IndexCatalog))
}

// TestGate_SQLDateMicrosecondsActivation pins that this binary writes SQL
// dates in microseconds only once the feature is activated: supported, off
// without an activation record, on once the record is read.
func TestGate_SQLDateMicrosecondsActivation(t *testing.T) {
	assert.Equal(t, feature.Feature("sql-date-microseconds"), SQLDateMicroseconds)
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Enabled(0, SQLDateMicroseconds))

	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(SQLDateMicroseconds), []byte(`{}`))
	require.NoError(t, err)
	g = newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(SQLDateMicroseconds))
	assert.True(t, g.Enabled(0, SQLDateMicroseconds))
}

// TestCheckActivated_AdoptsPerNodeBarrierKeysActivation pins that this binary
// implements per-node-barrier-keys: its activation record is adopted, not
// refused as unsupported, and the gate reports the feature active.
func TestCheckActivated_AdoptsPerNodeBarrierKeysActivation(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(PerNodeBarrierKeys), []byte(`{}`))
	require.NoError(t, err)

	require.NoError(t, CheckActivated(context.Background(), kv))
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	assert.True(t, g.Activated(PerNodeBarrierKeys))
	assert.True(t, g.Enabled(0, PerNodeBarrierKeys))
}

// TestGate_PerNodeBarrierKeysInactiveWithoutRecord pins the other side: with
// no activation record the feature is not active, whatever the members
// advertise, until the gate itself activates it.
func TestGate_PerNodeBarrierKeysInactiveWithoutRecord(t *testing.T) {
	g := newGate(t, threeNodes())
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.False(t, g.Activated(PerNodeBarrierKeys))
	assert.False(t, g.Enabled(0, PerNodeBarrierKeys))
}

// fakeReader is a quicraft membership reader.
type fakeReader struct {
	ms  *quicraft.Membership
	err error
}

func (r fakeReader) ShardMembership(uint64) (*quicraft.Membership, error) { return r.ms, r.err }

// HostMembership counts voters and observers, which apply the log, and not
// witnesses, which keep no state machine.
func TestHostMembership_CountsReplicasThatApplyTheLog(t *testing.T) {
	src := HostMembership(fakeReader{ms: &quicraft.Membership{
		ConfigChangeID: 12,
		Nodes:          map[uint64]string{1: "a", 2: "b"},
		Observers:      map[uint64]string{3: "c"},
		Witnesses:      map[uint64]string{4: "d"},
	}})
	got, err := src.GroupMembership(1)
	require.NoError(t, err)
	assert.Equal(t, uint64(12), got.ConfigChangeID)
	assert.Equal(t, map[uint64]string{1: "a", 2: "b", 3: "c"}, got.Replicas)
	assert.Equal(t, map[uint64]string{4: "d"}, got.Witnesses)

	_, err = HostMembership(fakeReader{err: errors.New("not ready")}).GroupMembership(1)
	assert.Error(t, err)
}

// The advertised address is the one the system shard committed for the
// local node, whatever address it was configured to listen on.
func TestGate_AdvertisedSelf(t *testing.T) {
	m := threeNodes()
	g := newGate(t, m)
	self, err := g.AdvertisedSelf()
	require.NoError(t, err)
	assert.Equal(t, Self{ReplicaID: 1, Address: "n1:7000"}, self)

	m.set(systemShard, 4, map[uint64]string{2: "n2:7000"})
	var notMember *NotAMemberError
	_, err = g.AdvertisedSelf()
	require.ErrorAs(t, err, &notMember)
	assert.Contains(t, notMember.Error(), "replica 1")

	m.err = errors.New("closed")
	_, err = g.AdvertisedSelf()
	assert.Error(t, err)
}

// noWatchStore is a lease store whose watch is unavailable, so the gate
// learns of advertisements only through its periodic refresh.
type noWatchStore struct{ *leaseStore }

func (noWatchStore) WatchMembers(context.Context) (<-chan cluster.MemberEvent, error) {
	return nil, errors.New("watch unavailable")
}

// Without a watch the background refresh still follows advertisements, and
// activation follows them.
func TestGate_RefreshFollowsAdvertisementsWithoutAWatch(t *testing.T) {
	store, kv := noWatchStore{newLeaseStore()}, peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g, err := New(Config{
		Self:            Self{ReplicaID: 1},
		SystemShardID:   systemShard,
		Members:         threeNodes(),
		RefreshInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.False(t, g.Activated(GuardedWrites))

	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "the refresh did not pick up the new advertisement")
}

// Another node's activation is adopted on refresh.
func TestGate_RefreshAdoptsAnotherNodesActivation(t *testing.T) {
	kv := newMemKV()
	g, err := New(Config{
		Self:            Self{ReplicaID: 1},
		SystemShardID:   systemShard,
		Members:         threeNodes(),
		RefreshInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	require.False(t, g.Enabled(systemShard, GuardedWrites))

	_, err = kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	eventually(t, func() bool { return g.Enabled(systemShard, GuardedWrites) }, "another node's activation was not adopted")
}

// newFastGate is a gate over threeNodes that refreshes every 10ms.
func newFastGate(t *testing.T) *Gate {
	t.Helper()
	g, err := New(Config{
		Self:            Self{ReplicaID: 1},
		SystemShardID:   systemShard,
		Members:         threeNodes(),
		RefreshInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// A node adopts an activation its own replica has applied while no leader
// can serve a linearizable read or take a proposal -- a follower's state
// across a leader change, when it may be the next leader and must not refuse
// the feature's writes once it is.
func TestGate_RefreshAdoptsAnAppliedActivationWithoutALeader(t *testing.T) {
	kv := newMemKV()
	g := newFastGate(t)
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	require.False(t, g.Activated(PrefixCompaction))

	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(PrefixCompaction), []byte(`{}`))
	require.NoError(t, err)
	noLeader := errors.New("not leader")
	kv.fail(noLeader, nil, noLeader)
	eventually(t, func() bool { return g.Enabled(systemShard, PrefixCompaction) },
		"an applied activation was not adopted without a leader")
}

// An advertisement event adopts the applied activations too, without
// waiting for the refresh.
func TestGate_EventAdoptsAnAppliedActivation(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(PrefixCompaction), []byte(`{}`))
	require.NoError(t, err)
	noLeader := errors.New("not leader")
	kv.fail(noLeader, nil, noLeader)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	eventually(t, func() bool { return g.Activated(PrefixCompaction) },
		"an advertisement event did not adopt the applied activation")
}

// An applied activation of a feature this binary lacks is a refusal, as it
// is when read linearizably.
func TestGate_RefreshRefusesAnAppliedUnknownActivation(t *testing.T) {
	kv := newMemKV()
	g := newFastGate(t)
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))

	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+"future-opcode", []byte(`{}`))
	require.NoError(t, err)
	kv.fail(errors.New("not leader"), nil, nil)
	eventually(t, func() bool { return g.Refusal() != nil }, "an applied unknown activation was not refused")
	var unsupported *UnsupportedFeatureError
	require.ErrorAs(t, g.Refusal(), &unsupported)
	assert.Equal(t, feature.Feature("future-opcode"), unsupported.Feature)
}

// A replica whose applied state cannot be read -- a witness applies none --
// still activates through the linearizable path.
func TestGate_UnreadableAppliedStateStillActivates(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	kv.fail(nil, errors.New("witness"), nil)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	eventually(t, func() bool { return g.Activated(GuardedWrites) }, "the feature was not activated")
	assert.True(t, kv.has(ActivationPrefix+string(GuardedWrites)))
}

// adoptApplied enables what it finds but does not mark the activations
// loaded: a local read can lag, so what it does not find may be activated.
func TestGate_AdoptAppliedLeavesActivationsUnloaded(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	g := newGate(t, threeNodes())

	g.adoptApplied(context.Background(), kv)
	assert.True(t, g.Activated(GuardedWrites))
	assert.False(t, g.ActivationsLoaded())

	kv.fail(nil, errors.New("unavailable"), nil)
	unread := newGate(t, threeNodes())
	unread.adoptApplied(context.Background(), kv)
	assert.False(t, unread.Activated(GuardedWrites), "a failed local read adopted something")
}

// loggedGate returns a single-member gate whose log is written to buf.
func loggedGate(t *testing.T, buf *bytes.Buffer) *Gate {
	t.Helper()
	m := &fakeMembers{groups: map[uint64]GroupMembership{}}
	m.set(systemShard, 1, map[uint64]string{1: "n1:7000", 2: "n2:7000"})
	g, err := New(Config{Self: Self{ReplicaID: 1}, SystemShardID: systemShard, Members: m,
		RefreshInterval: time.Hour, Logger: slog.New(slog.NewTextHandler(buf, nil))})
	require.NoError(t, err)
	t.Cleanup(func() { _ = g.Close() })
	return g
}

// A node that learns of an activation only from its replica's applied
// record -- its leader unreachable, so neither the linearizable refresh nor
// activate's write gets through -- still logs it, once, however many passes
// find it.
func TestGate_AppliedActivationIsLoggedOnce(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(RollingMigration), []byte(`{}`))
	require.NoError(t, err)
	noLeader := errors.New("not leader")
	kv.fail(noLeader, nil, noLeader)

	var buf bytes.Buffer
	g := loggedGate(t, &buf)
	g.adoptApplied(context.Background(), kv)
	g.adoptApplied(context.Background(), kv)
	g.activate(context.Background(), kv)

	require.True(t, g.Activated(RollingMigration))
	logged := buf.String()
	assert.Equal(t, 1, strings.Count(logged, "feature activation observed"), logged)
	assert.Contains(t, logged, "feature="+string(RollingMigration))
	assert.NotContains(t, logged, "activated cluster-wide")
}

// A linearizable refresh that finds an activation logs it once, and a
// feature no record names is neither enabled nor logged.
func TestGate_CheckActivatedLogsEachAdoptionOnce(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(TenantUndo), []byte(`{}`))
	require.NoError(t, err)

	var buf bytes.Buffer
	g := loggedGate(t, &buf)
	require.NoError(t, g.CheckActivated(context.Background(), kv))
	require.NoError(t, g.CheckActivated(context.Background(), kv))

	require.True(t, g.Activated(TenantUndo))
	require.False(t, g.Activated(RollingMigration))
	logged := buf.String()
	assert.Equal(t, 1, strings.Count(logged, "feature activation observed"), logged)
	assert.Contains(t, logged, "feature="+string(TenantUndo))
	assert.NotContains(t, logged, "feature="+string(RollingMigration))
}

// failingListStore cannot list advertisements.
type failingListStore struct{ *leaseStore }

func (failingListStore) ListMembers(context.Context) ([]cluster.Member, error) {
	return nil, errors.New("unavailable")
}

// Start fails, rather than running blind, when advertisements cannot be read.
func TestGate_StartFailsWhenAdvertisementsCannotBeRead(t *testing.T) {
	g := newGate(t, threeNodes())
	var storeErr *StoreError
	require.ErrorAs(t, g.Start(context.Background(), newMemKV(), failingListStore{newLeaseStore()}), &storeErr)
	assert.Equal(t, "list advertisements", storeErr.Op)
}

// laterActivationKV is a system store another node activated the feature in
// after this node read the activations: the read shows none, and the claim
// finds the key already there.
type laterActivationKV struct{ *memKV }

func (k laterActivationKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if prefix == ActivationPrefix {
		return nil, nil
	}
	return k.memKV.ListAll(ctx, prefix)
}

// Only the node whose claim created the activation record reports the
// activation; a node that finds it already there reports observing it.
func TestGate_ActivationIsLoggedOnlyByTheNodeThatRecordsIt(t *testing.T) {
	logs := func(kv ActivationKV) string {
		var buf bytes.Buffer
		m := &fakeMembers{groups: map[uint64]GroupMembership{}}
		m.set(systemShard, 1, map[uint64]string{1: "n1:7000"})
		g, err := New(Config{Self: Self{ReplicaID: 1}, SystemShardID: systemShard, Members: m,
			RefreshInterval: time.Hour, Logger: slog.New(slog.NewTextHandler(&buf, nil))})
		require.NoError(t, err)
		t.Cleanup(func() { _ = g.Close() })
		require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
		require.True(t, g.Activated(GuardedWrites))
		return buf.String()
	}

	created := logs(newMemKV())
	assert.Contains(t, created, "feature activated cluster-wide")
	assert.NotContains(t, created, "activation observed")

	// Another node decided and activated every feature this binary
	// supports; this node only observes them.
	existing := newMemKV()
	for _, f := range Supported() {
		putDecision(t, existing, f, DecisionActivated, 2)
		_, err := existing.PutIfAbsent(context.Background(), ActivationPrefix+string(f), []byte(`{}`))
		require.NoError(t, err)
	}
	observed := logs(laterActivationKV{existing})
	assert.Contains(t, observed, "feature activation observed")
	assert.NotContains(t, observed, "activated cluster-wide")
}

// Under the committed round the decider acknowledges first and the last
// member to acknowledge records the activation: that member, not the
// decider, reports it activated cluster-wide, and exactly once across the
// cluster; the decider and the other member report observing it.
func TestGate_RoundCompletedByANonDeciderLogsActivationOnce(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	kv := newMemKV()
	putDecision(t, kv, f, DecisionActivated, 1)
	rec := &DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 1}

	bufs := map[uint64]*bytes.Buffer{}
	gates := map[uint64]*Gate{}
	for _, id := range []uint64{1, 2, 3} {
		bufs[id] = &bytes.Buffer{}
		g, err := New(Config{Self: Self{ReplicaID: id, Address: fmt.Sprintf("n%d:7000", id)},
			SystemShardID: systemShard, Members: threeNodes(), LedgerDir: t.TempDir(),
			RefreshInterval: time.Hour, Logger: slog.New(slog.NewTextHandler(bufs[id], nil))})
		require.NoError(t, err)
		t.Cleanup(func() { _ = g.Close() })
		gates[id] = g
	}

	// The decider and node 2 acknowledge; the round is incomplete.
	gates[1].commit(ctx, kv, f, rec)
	gates[2].commit(ctx, kv, f, rec)
	require.False(t, kv.has(ActivationPrefix+string(f)))
	// Node 3, which did not decide, completes the round and records it.
	gates[3].commit(ctx, kv, f, rec)
	require.True(t, kv.has(ActivationPrefix+string(f)))
	// The others learn the activation on their next pass.
	gates[1].commit(ctx, kv, f, rec)
	gates[2].commit(ctx, kv, f, rec)

	activated := 0
	for id, buf := range bufs {
		require.True(t, gates[id].Activated(f), "node %d not activated", id)
		n := strings.Count(buf.String(), "feature activated cluster-wide")
		activated += n
		if id == 3 {
			assert.Equal(t, 1, n, "the recording node did not report the activation")
		} else {
			assert.Contains(t, buf.String(), "feature activation observed", "node %d", id)
		}
	}
	assert.Equal(t, 1, activated, "activated cluster-wide lines across the nodes")
}

// TestGate_ActivationsLoaded reports whether the gate has read the cluster's
// activations: not before, so a caller cannot mistake "not read yet" for "not
// activated"; yes after a successful read; and not after a read that found a
// feature this binary lacks, since this node must not serve at all then.
func TestGate_ActivationsLoaded(t *testing.T) {
	g := newGate(t, threeNodes())
	assert.False(t, g.ActivationsLoaded(), "loaded before any read")
	require.NoError(t, g.CheckActivated(context.Background(), newMemKV()))
	assert.True(t, g.ActivationsLoaded(), "not loaded after a successful read")

	refused := newGate(t, threeNodes())
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+"feature-from-the-future", []byte(`{}`))
	require.NoError(t, err)
	var unsupported *UnsupportedFeatureError
	require.ErrorAs(t, refused.CheckActivated(context.Background(), kv), &unsupported)
	assert.False(t, refused.ActivationsLoaded(), "loaded after a refused read")
}

// callLog numbers the calls made to one method of a test double and reports
// each number, in order, so a test waits on the call that proves a background
// path ran rather than on the clock. It holds three numbers; a later call
// waits for room or for the gate to stop.
type callLog struct {
	n     atomic.Int32
	calls chan int32
}

func newCallLog() *callLog { return &callLog{calls: make(chan int32, 3)} }

func (l *callLog) record(ctx context.Context) int32 {
	n := l.n.Add(1)
	select {
	case l.calls <- n:
	case <-ctx.Done():
	}
	return n
}

// await returns once the log has reported call n.
func (l *callLog) await(t *testing.T, n int32) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case got := <-l.calls:
			if got >= n {
				return
			}
		case <-timeout:
			t.Fatalf("call %d never came", n)
		}
	}
}

// rewatchStore hands the gate a watch that has already ended, then refuses
// every later watch.
type rewatchStore struct {
	*leaseStore
	watches *callLog
}

func (s rewatchStore) WatchMembers(ctx context.Context) (<-chan cluster.MemberEvent, error) {
	if s.watches.record(ctx) == 1 {
		ch := make(chan cluster.MemberEvent)
		close(ch)
		return ch, nil
	}
	return nil, errors.New("watch unavailable")
}

// A watch that ends is replaced after the refresh interval, and a
// replacement that cannot be had leaves the gate on the refresh until the
// next attempt. The third watch is made only after the second has failed.
func TestGate_EndedWatchIsReplacedOnRefresh(t *testing.T) {
	store := rewatchStore{newLeaseStore(), newCallLog()}
	g, err := New(Config{
		Self:            Self{ReplicaID: 1},
		SystemShardID:   systemShard,
		Members:         threeNodes(),
		RefreshInterval: time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, g.Start(context.Background(), newMemKV(), store))

	store.watches.await(t, 3)
	require.NoError(t, g.Close())
}

// failingRefreshStore lists its advertisements for the seed and fails every
// later list.
type failingRefreshStore struct {
	*leaseStore
	lists *callLog
}

func (s failingRefreshStore) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	if s.lists.record(ctx) == 1 {
		return s.leaseStore.ListMembers(ctx)
	}
	return nil, errors.New("unavailable")
}

// onceReadableKV serves Start's linearizable reads (the activations, and
// the release intents retireIntents and the restart check list) and fails
// every read after Start returned.
type onceReadableKV struct {
	*memKV
	// unreadable is set once Start returned: Start's own reads (the
	// release history and intents, read more than once) succeed, and
	// every later read fails.
	unreadable atomic.Bool
}

func (k *onceReadableKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if k.unreadable.Load() {
		return nil, errors.New("not leader")
	}
	return k.memKV.ListAll(ctx, prefix)
}

// A refresh whose advertisement list and activation read both fail keeps the
// gate running on what it last saw. The third list is made only after the
// first refresh has finished.
func TestGate_RefreshSurvivesUnreadableStores(t *testing.T) {
	store := failingRefreshStore{newLeaseStore(), newCallLog()}
	store.advertise(t, 1, "n1:7000", SupportedNames()...)
	g, err := New(Config{
		Self:            Self{ReplicaID: 1},
		SystemShardID:   systemShard,
		Members:         threeNodes(),
		RefreshInterval: time.Millisecond,
	})
	require.NoError(t, err)
	kv := &onceReadableKV{memKV: newMemKV()}
	require.NoError(t, g.Start(context.Background(), kv, store))
	kv.unreadable.Store(true)

	store.lists.await(t, 3)
	require.NoError(t, g.Close())
	assert.True(t, g.ActivationsLoaded())
	assert.False(t, g.Activated(GuardedWrites))
}

// waitResult runs WaitActivated on its own goroutine, bounded by timeout, and
// returns the channel its result arrives on.
func waitResult(g *Gate, timeout time.Duration, features ...feature.Feature) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		done <- g.WaitActivated(ctx, features...)
	}()
	return done
}

func TestGate_WaitActivated_ReturnsAtOnceWhenActivated(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))

	// An ended context proves the call does not wait for anything.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, g.WaitActivated(ctx, GuardedWrites))
	require.NoError(t, g.WaitActivated(ctx), "no feature named is nothing to wait for")
}

func TestGate_WaitActivated_ReturnsWhenTheLastMemberAdvertises(t *testing.T) {
	// The peers have recorded every feature in their ledgers, so the
	// activation waits only on the last member's advertisement.
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var notActivated *NotActivatedError
	require.ErrorAs(t, g.WaitActivated(ctx, GuardedWrites), &notActivated, "two of three members advertise")

	done := waitResult(g, 10*time.Second, GuardedWrites)
	select {
	case err := <-done:
		t.Fatalf("the wait ended before the last member advertised: %v", err)
	default:
	}
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	require.NoError(t, <-done)
	assert.True(t, kv.has(ActivationPrefix+string(GuardedWrites)), "this node recorded the activation")
}

func TestGate_WaitActivated_SeesAnActivationWrittenByAnotherNode(t *testing.T) {
	kv := newMemKV()
	g := newFastGate(t)
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))
	require.False(t, g.Activated(GuardedWrites))

	done := waitResult(g, 10*time.Second, GuardedWrites)
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	require.NoError(t, <-done)
	assert.True(t, g.Activated(GuardedWrites))
}

func TestGate_WaitActivated_ContextEndNamesTheMissingFeatures(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(GuardedWrites), []byte(`{}`))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err = g.WaitActivated(ctx, VectorEngine, GuardedWrites, ClusterShardIDs)
	var notActivated *NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	assert.Equal(t, []feature.Feature{VectorEngine, ClusterShardIDs}, notActivated.Missing)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), string(VectorEngine))
	assert.Contains(t, err.Error(), string(ClusterShardIDs))
}

func TestGate_WaitActivated_UnknownFeatureIsRefusedAtOnce(t *testing.T) {
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), newMemKV(), newLeaseStore()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := g.WaitActivated(ctx, GuardedWrites, "future-opcode")
	var config *ConfigError
	require.ErrorAs(t, err, &config)
	assert.Equal(t, "feature", config.Field)
	assert.NoError(t, ctx.Err(), "the refusal did not wait for the context")
}

func TestGate_WaitActivated_RefusalEndsTheWait(t *testing.T) {
	kv := newMemKV()
	g := newFastGate(t)
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))

	done := waitResult(g, 10*time.Second, GuardedWrites)
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+"future-opcode", []byte(`{}`))
	require.NoError(t, err)
	err = <-done
	var unsupported *UnsupportedFeatureError
	require.ErrorAs(t, err, &unsupported)
	assert.Equal(t, feature.Feature("future-opcode"), unsupported.Feature)
	var notActivated *NotActivatedError
	assert.False(t, errors.As(err, &notActivated), "a refusal is not a timeout")
}

func TestGate_WaitActivated_NeverStartedGateEndsWithTheContext(t *testing.T) {
	g := newGate(t, threeNodes())

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := g.WaitActivated(ctx, GuardedWrites)
	var notActivated *NotActivatedError
	require.ErrorAs(t, err, &notActivated)
	assert.Equal(t, []feature.Feature{GuardedWrites}, notActivated.Missing)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// awaitAnswer is what one AwaitActivation call returned.
type awaitAnswer struct {
	active bool
	err    error
}

// awaitResult runs AwaitActivation for f in the background.
func awaitResult(ctx context.Context, g *Gate, f feature.Feature) <-chan awaitAnswer {
	done := make(chan awaitAnswer, 1)
	go func() {
		active, err := g.AwaitActivation(ctx, f)
		done <- awaitAnswer{active, err}
	}()
	return done
}

// featuresWithout is what a binary that predates f advertises.
func featuresWithout(f feature.Feature) []string {
	return slices.DeleteFunc(SupportedNames(), func(name string) bool { return name == string(f) })
}

func TestGate_AwaitActivation_ReturnsTrueWhenActivatedDuringTheWait(t *testing.T) {
	store, kv := newLeaseStore(), peersRecordedKV(t)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := awaitResult(ctx, g, SQLDateMicroseconds)
	// Member 3 has no record yet: unknown, not known to lack the feature, for
	// longer than one recheck.
	select {
	case got := <-done:
		t.Fatalf("the wait ended while member 3 was unknown: %+v", got)
	case <-time.After(2 * awaitRecheck):
	}
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	assert.Equal(t, awaitAnswer{active: true}, <-done)
}

func TestGate_AwaitActivation_ActiveNeedsNoWait(t *testing.T) {
	kv := newMemKV()
	_, err := kv.PutIfAbsent(context.Background(), ActivationPrefix+string(SQLDateMicroseconds), []byte(`{}`))
	require.NoError(t, err)
	store := newLeaseStore()
	store.advertise(t, 2, "n2:7000", featuresWithout(SQLDateMicroseconds)...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.Equal(t, awaitAnswer{active: true}, <-awaitResult(ctx, g, SQLDateMicroseconds))
}

func TestGate_AwaitActivation_MemberWithoutTheFeatureEndsTheWait(t *testing.T) {
	for name, features := range map[string][]string{
		"previous release":        featuresWithout(SQLDateMicroseconds),
		"predates advertisements": nil,
	} {
		t.Run(name, func(t *testing.T) {
			store := newLeaseStore()
			g := newGate(t, threeNodes())
			require.NoError(t, g.Start(context.Background(), newMemKV(), store))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Its record arrives while the wait runs.
			done := awaitResult(ctx, g, SQLDateMicroseconds)
			store.advertise(t, 2, "n2:7000", features...)
			assert.Equal(t, awaitAnswer{}, <-done)
			require.NoError(t, ctx.Err(), "the answer did not wait for the context")

			// Known from the start, it is no wait at all.
			assert.Equal(t, awaitAnswer{}, <-awaitResult(ctx, g, SQLDateMicroseconds))
		})
	}
}

func TestGate_AwaitActivation_AFormerMemberIsNoReasonToStopWaiting(t *testing.T) {
	store := newLeaseStore()
	store.advertise(t, 9, "n9:7000", featuresWithout(SQLDateMicroseconds)...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), newMemKV(), store))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := g.AwaitActivation(ctx, SQLDateMicroseconds)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestGate_AwaitActivation_WithdrawnFeatureIsNotAwaited(t *testing.T) {
	kv := newMemKV()
	rec := DecisionRecord{Feature: SQLDateMicroseconds, State: DecisionWithdrawn, ReplicaID: 2, WithdrawnBy: []uint64{2}}
	_, err := kv.PutIfAbsent(context.Background(), decisionKey(SQLDateMicroseconds), encodeDecision(rec))
	require.NoError(t, err)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, newLeaseStore()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.Equal(t, awaitAnswer{}, <-awaitResult(ctx, g, SQLDateMicroseconds))
}

func TestGate_AwaitActivation_AdmissionOnlyGateActivatesNothing(t *testing.T) {
	g, _, _ := startAdmissionGate(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	assert.Equal(t, awaitAnswer{}, <-awaitResult(ctx, g, SQLDateMicroseconds))
}

func TestGate_AwaitActivation_ContextEndsAPendingWait(t *testing.T) {
	g := newGate(t, threeNodes()) // never started: nothing is known
	expired, cancelExpired := context.WithTimeout(context.Background(), 2*awaitRecheck)
	defer cancelExpired()
	cancelled, cancel := context.WithCancel(context.Background())
	done := awaitResult(cancelled, g, SQLDateMicroseconds)
	cancel()
	for want, got := range map[error]awaitAnswer{
		context.DeadlineExceeded: <-awaitResult(expired, g, SQLDateMicroseconds),
		context.Canceled:         <-done,
	} {
		var notActivated *NotActivatedError
		require.ErrorAs(t, got.err, &notActivated)
		assert.Equal(t, []feature.Feature{SQLDateMicroseconds}, notActivated.Missing)
		assert.ErrorIs(t, got.err, want)
		assert.False(t, got.active)
	}
}

func TestGate_AwaitActivation_UnknownFeatureIsRefusedAtOnce(t *testing.T) {
	g := newGate(t, threeNodes())
	_, err := g.AwaitActivation(context.Background(), "future-opcode")
	var config *ConfigError
	require.ErrorAs(t, err, &config)
}
