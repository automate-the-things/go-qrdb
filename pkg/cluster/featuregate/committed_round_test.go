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
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

// racingStore is a leaseStore whose ListMembers, once armed, runs during
// its listing an event the follower applies after the listing was read: a
// refresh racing a node's withdrawal.
type racingStore struct {
	*leaseStore
	mu     sync.Mutex
	during func()
}

func (s *racingStore) ListMembers(ctx context.Context) ([]cluster.Member, error) {
	members, err := s.leaseStore.ListMembers(ctx)
	s.mu.Lock()
	during := s.during
	s.during = nil
	s.mu.Unlock()
	if during != nil {
		during()
	}
	return members, err
}

// viewHas reports whether g's view holds node id's advertisement.
func viewHas(g *Gate, id uint64) bool {
	for k := range *g.view.Load() {
		if k.nodeID == id {
			return true
		}
	}
	return false
}

// A refresh whose listing predates an event applied while it listed does
// not install that listing: a withdrawn advertisement stays withdrawn
// rather than coming back until the next refresh.
func TestGate_ReseedKeepsAnEventAppliedWhileItListed(t *testing.T) {
	store := &racingStore{leaseStore: newLeaseStore()}
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	ctx := context.Background()
	require.NoError(t, g.reseed(ctx, 0, store))
	require.True(t, viewHas(g, 2))

	store.mu.Lock()
	store.during = func() { g.apply(0, cluster.MemberEvent{Type: cluster.MemberLeft, Member: cluster.Member{NodeID: 2}}) }
	store.mu.Unlock()
	require.NoError(t, g.reseed(ctx, 0, store))
	assert.False(t, viewHas(g, 2), "the older listing brought node 2's withdrawn advertisement back")

	// With no event racing it, the next refresh installs the listing.
	require.NoError(t, g.reseed(ctx, 0, store))
	assert.True(t, viewHas(g, 2), "a refresh with no racing event must install its listing")
}

// Followers and the refresh fold into the view concurrently; run under
// -race, this pins that apply and reseed serialize on the view.
func TestGate_ApplyAndReseedAreSafeConcurrently(t *testing.T) {
	store := newLeaseStore()
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	ctx := context.Background()
	var wg sync.WaitGroup
	for source := range 3 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 50 {
				ev := cluster.MemberEvent{Type: cluster.MemberJoined, Member: cluster.Member{NodeID: uint64(10 + i%3)}}
				if i%2 == 1 {
					ev.Type = cluster.MemberLeft
				}
				g.apply(source, ev)
			}
		}()
		go func() {
			defer wg.Done()
			for range 50 {
				assert.NoError(t, g.reseed(ctx, source, store))
			}
		}()
	}
	wg.Wait()
}

// noteWaiting logs the members an activated feature's round waits on at
// Info, once per change of that set, and the round's end once.
func TestCommit_LogsTheMembersTheRoundWaitsOn(t *testing.T) {
	ctx := context.Background()
	f := GuardedWrites
	var buf syncBuffer
	g, err := New(Config{Self: Self{ReplicaID: 1, Address: "n:7000"}, SystemShardID: systemShard,
		Members: threeNodes(), LedgerDir: t.TempDir(), Logger: slog.New(slog.NewTextHandler(&buf, nil))})
	require.NoError(t, err)
	kv := newMemKV()
	rec := &DecisionRecord{Feature: f, State: DecisionActivated, ReplicaID: 1}

	assert.True(t, g.commit(ctx, kv, f, rec), "the round waits on members 2 and 3")
	assert.True(t, g.commit(ctx, kv, f, rec))
	const waiting23 = `level=INFO msg="feature gate: activated feature stays off until these system-shard members commit it; remove a member that will not return from the system shard" feature=guarded-writes waiting_on=2,3`
	assert.Equal(t, 1, strings.Count(buf.String(), waiting23), "logged once per change: %s", buf.String())

	markCommitted(t, kv, f, 2)
	assert.True(t, g.commit(ctx, kv, f, rec))
	assert.Contains(t, buf.String(), "waiting_on=3\n")
	assert.False(t, g.Activated(f))

	markCommitted(t, kv, f, 3)
	assert.False(t, g.commit(ctx, kv, f, rec), "the round is complete")
	assert.True(t, g.Activated(f))
	assert.Equal(t, 1, strings.Count(buf.String(), "every system-shard member committed the feature"))
	g.commit(ctx, kv, f, rec)
	assert.Equal(t, 1, strings.Count(buf.String(), "every system-shard member committed the feature"))

	// An unreadable membership leaves the round waiting, logged at Debug
	// with its cause (PR #2320 review P3), and enables nothing.
	members := threeNodes()
	members.err = errDecisionFault
	var debug syncBuffer
	g2, err := New(Config{Self: Self{ReplicaID: 1, Address: "n:7000"}, SystemShardID: systemShard,
		Members: members, LedgerDir: t.TempDir(),
		Logger: slog.New(slog.NewTextHandler(&debug, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	require.NoError(t, err)
	assert.True(t, g2.commit(ctx, newMemKV(), f, rec))
	assert.False(t, g2.Activated(f))
	assert.Contains(t, debug.String(), "system-shard membership unreadable; the round waits and retries")
	assert.Contains(t, debug.String(), errDecisionFault.Error())

	// An empty system-shard membership waits and logs it too.
	empty := threeNodes()
	empty.set(systemShard, 1, map[uint64]string{})
	var none syncBuffer
	g3, err := New(Config{Self: Self{ReplicaID: 1, Address: "n:7000"}, SystemShardID: systemShard,
		Members: empty, LedgerDir: t.TempDir(),
		Logger: slog.New(slog.NewTextHandler(&none, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	require.NoError(t, err)
	assert.True(t, g3.commit(ctx, newMemKV(), f, rec))
	assert.False(t, g3.Activated(f))
	assert.Contains(t, none.String(), "lists no committed member; the round waits and retries")
}

// roundPoll is a fifth of the refresh, bounded to [50ms, 1s].
func TestGate_RoundPollIsBounded(t *testing.T) {
	for refresh, want := range map[time.Duration]time.Duration{
		time.Hour:              time.Second,
		DefaultRefreshInterval: time.Second,
		time.Second:            200 * time.Millisecond,
		10 * time.Millisecond:  50 * time.Millisecond,
	} {
		assert.Equal(t, want, (&Gate{refresh: refresh}).roundPoll(), "refresh %v", refresh)
	}
}

// A round waiting on peers' acknowledgements completes within roundPoll of
// the last one, though acknowledgements wake no follower: the gate does not
// wait for its refresh (an hour here).
func TestGate_RoundCompletesWithoutWaitingForTheRefresh(t *testing.T) {
	store, kv := newLeaseStore(), newMemKV()
	for _, f := range supported {
		for _, id := range []uint64{2, 3} {
			markRecorded(t, kv, f, id)
		}
	}
	store.advertise(t, 1, "n1:7000", SupportedNames()...)
	store.advertise(t, 2, "n2:7000", SupportedNames()...)
	store.advertise(t, 3, "n3:7000", SupportedNames()...)
	g := newGate(t, threeNodes())
	require.NoError(t, g.Start(context.Background(), kv, store))
	require.True(t, kv.has(committedKey(GuardedWrites, 1)), "this member acknowledged the decided feature")
	require.False(t, g.Activated(GuardedWrites), "the round waits on members 2 and 3")

	for _, f := range supported {
		markCommitted(t, kv, f, 2)
		markCommitted(t, kv, f, 3)
	}
	require.Eventually(t, func() bool { return g.Activated(GuardedWrites) }, 5*time.Second, 10*time.Millisecond,
		"the completed round waited for the refresh")
}
