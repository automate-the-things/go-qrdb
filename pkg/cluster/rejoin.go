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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// A replica takes its state from the group, never from its own disk (row
// ephemeral-replica-join). Its data directory may have been rolled back to an
// older copy, which holds a log and state the group has moved past, and may
// lack entries this replica once acknowledged. Raft's safety rests on a voter
// never forgetting what it acknowledged, so such a replica must not come back
// on its disk: RejoinFromGroup discards every trace of the group the host
// holds locally and starts the replica in join mode under the replica ID the
// leader admitted, so the leader streams it the group's snapshot and log.
//
// The leader side of a rejoin is a membership change: remove the old replica
// ID, then add the new one with a fresh attestation (JoinAttestationGate). A
// fresh replica ID is what keeps the group safe: a wiped replica that came
// back under its old ID could vote twice in a term it already voted in. The
// removal also bans the old replica's node identity from the group for good
// (Membership.RemovedIdentities), so the rejoining replica attests and joins
// under a fresh key and identity: an ephemeral replica.

// RejoinHost is the part of a Raft host a rejoin uses.
type RejoinHost interface {
	StopShard(shardID uint64) error
	SyncRemoveData(ctx context.Context, shardID, replicaID uint64) error
	StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg quicraftconfig.Config) error
	// ShardInfo reports the replica the host runs for a loaded shard
	// (quicraft.ErrShardNotFound when none is loaded), and HasNodeInfo
	// whether the host's LogDB holds a replica's durable Raft record: what
	// RejoinFromGroup reads to recognise a rejoin that already happened.
	ShardInfo(shardID uint64) (*quicraft.ShardInfo, error)
	HasNodeInfo(shardID, replicaID uint64) bool
}

var _ RejoinHost = (*quicraft.Host)(nil)

// RejoinClearAppStore removes the application's persistent store for
// shardID on this host: the state the replica's state machine keeps outside
// the Raft data SyncRemoveData drops. A rolled-back store would otherwise be
// opened again by the rejoined replica's state machine, beside the group's
// snapshot. It runs with the shard stopped and must leave no state behind;
// an application whose state machine keeps nothing on disk passes a func
// that returns nil.
type RejoinClearAppStore func(ctx context.Context, shardID uint64) error

var (
	// ErrRejoinSameReplicaID refuses a rejoin under the replica ID whose
	// state is being discarded.
	ErrRejoinSameReplicaID = errors.New("cluster: a rejoining replica needs a new replica ID")
	// ErrRejoinNothingDiscarded refuses a rejoin that names no replica ID to
	// discard: the local state it exists to drop would be kept.
	ErrRejoinNothingDiscarded = errors.New("cluster: a rejoin must name the replica IDs whose local state it discards")
	// ErrRejoinNoMemberIdentities refuses a rejoin whose config names no
	// member identities, the anchor a joining replica takes its bootstrap
	// snapshot from.
	ErrRejoinNoMemberIdentities = errors.New("cluster: a rejoin needs the group's member identities")
	// ErrRejoinSelfOnlyIdentities refuses a rejoin whose member identities
	// name no member but the rejoining replica: it has no other member to
	// take its bootstrap snapshot from.
	ErrRejoinSelfOnlyIdentities = errors.New("cluster: a rejoin's member identities must name a member other than the rejoining replica")
	// ErrRejoinNoAppStoreClear refuses a rejoin with no RejoinClearAppStore:
	// the application's own store would survive the discard.
	ErrRejoinNoAppStoreClear = errors.New("cluster: a rejoin needs a func that clears the application's persistent store")
	// ErrRejoinRunningNotDiscarded refuses a rejoin on a host that runs the
	// group as a replica that is neither the rejoining one nor named in
	// discard: a delayed retry must not stop a newer replacement.
	ErrRejoinRunningNotDiscarded = errors.New("cluster: the host runs the group as a replica the rejoin does not discard")
	// ErrRejoinNeedsAdmission refuses a rejoin whose destination replica is
	// not running but whose durable Raft record the host holds (a restart
	// after the rejoin): starting it again needs a fresh admission.
	ErrRejoinNeedsAdmission = errors.New("cluster: the rejoining replica's record is on disk but it is not running; request a fresh admission")
)

// RejoinFromGroup stops cfg.ShardID on h if it runs, removes the local data
// of every replica ID in discard (the IDs this host ever held in the group),
// clears the application's persistent store for the shard (clearApp), and
// starts cfg.ReplicaID with join=true, so its state comes only from the
// group. cfg.ReplicaID must already be admitted by the leader and must not be
// in discard, and cfg.MemberIdentities must name the group's other members,
// the anchor a joining replica takes its bootstrap snapshot from. An empty
// discard is refused (ErrRejoinNothingDiscarded), as is a cfg with no
// MemberIdentities (ErrRejoinNoMemberIdentities), one whose MemberIdentities
// name only cfg.ReplicaID (ErrRejoinSelfOnlyIdentities) and a nil clearApp
// (ErrRejoinNoAppStoreClear), before h is touched; identities naming only
// replicas in discard count as naming only cfg.ReplicaID, and the replicas in
// discard are left out of the identities the joiner starts with. A cfg that
// quicraft's Config.Validate refuses is refused before h is touched. A host
// that already runs cfg.ShardID as cfg.ReplicaID has rejoined: RejoinFromGroup
// returns nil without stopping, discarding or clearing anything, so a retry is
// safe. A host that runs it as a replica neither cfg.ReplicaID nor in discard
// is refused (ErrRejoinRunningNotDiscarded), and one that runs no replica but
// holds cfg.ReplicaID's durable record (ErrRejoinNeedsAdmission), both before
// h is changed. Rejoins of one group on one host are serialized.
func RejoinFromGroup(ctx context.Context, h RejoinHost, discard []uint64, clearApp RejoinClearAppStore, create sm.CreateFunc, cfg quicraftconfig.Config) error {
	if len(discard) == 0 {
		return fmt.Errorf("%w: group %d", ErrRejoinNothingDiscarded, cfg.ShardID)
	}
	if len(cfg.MemberIdentities) == 0 {
		return fmt.Errorf("%w: group %d", ErrRejoinNoMemberIdentities, cfg.ShardID)
	}
	if !namesAnotherMember(cfg.MemberIdentities, cfg.ReplicaID, discard) {
		return fmt.Errorf("%w: group %d replica %d", ErrRejoinSelfOnlyIdentities, cfg.ShardID, cfg.ReplicaID)
	}
	if clearApp == nil {
		return fmt.Errorf("%w: group %d", ErrRejoinNoAppStoreClear, cfg.ShardID)
	}
	for _, id := range discard {
		if id == cfg.ReplicaID {
			return fmt.Errorf("%w: %d", ErrRejoinSameReplicaID, id)
		}
	}
	// The startup configuration StartShard would refuse is refused here,
	// before the local state is thrown away: a rejoin that discards and then
	// fails to start leaves the host with neither replica.
	check := cfg
	check.SetDefaults()
	if err := check.Validate(); err != nil {
		return fmt.Errorf("cluster: rejoin group %d as replica %d: %w", cfg.ShardID, cfg.ReplicaID, err)
	}
	// A discarded replica is never a bootstrap anchor: the joiner is started
	// with the identities of the surviving members (and its own) only.
	cfg.MemberIdentities = survivingIdentities(cfg.MemberIdentities, discard)

	// Concurrent rejoins of one group on one host are serialized from the
	// read of the local replica through StartShard, so two retries cannot
	// both decide to stop, discard and start.
	unlock := lockRejoin(h, cfg.ShardID)
	defer unlock()

	// A retry after a rejoin that succeeded (the caller lost the reply)
	// finds the host already running the new replica: stopping, discarding
	// and clearing again would throw away the state the group streamed to it.
	info, err := h.ShardInfo(cfg.ShardID)
	switch {
	case err == nil && info != nil && info.ReplicaID == cfg.ReplicaID:
		return nil
	case err != nil && !errors.Is(err, quicraft.ErrShardNotFound):
		return fmt.Errorf("cluster: rejoin group %d: read the local replica: %w", cfg.ShardID, err)
	case err == nil && info != nil && !slices.Contains(discard, info.ReplicaID):
		// The host runs a replica the caller did not name for discard,
		// such as a newer replacement a delayed retry would destroy.
		return fmt.Errorf("%w: group %d runs replica %d, discard names %v", ErrRejoinRunningNotDiscarded, cfg.ShardID, info.ReplicaID, discard)
	}
	if h.HasNodeInfo(cfg.ShardID, cfg.ReplicaID) {
		// The destination's durable record without a running replica (a
		// restart after the rejoin) is not a rejoin this call can finish:
		// starting it is a fresh admission's decision.
		return fmt.Errorf("%w: group %d replica %d", ErrRejoinNeedsAdmission, cfg.ShardID, cfg.ReplicaID)
	}
	if err := h.StopShard(cfg.ShardID); err != nil && !errors.Is(err, quicraft.ErrShardNotFound) {
		return fmt.Errorf("cluster: rejoin group %d: stop: %w", cfg.ShardID, err)
	}
	for _, id := range discard {
		if err := h.SyncRemoveData(ctx, cfg.ShardID, id); err != nil {
			return fmt.Errorf("cluster: rejoin group %d: discard replica %d: %w", cfg.ShardID, id, err)
		}
	}
	if err := clearApp(ctx, cfg.ShardID); err != nil {
		return fmt.Errorf("cluster: rejoin group %d: clear the application store: %w", cfg.ShardID, err)
	}
	if err := h.StartShard(nil, true, create, cfg); err != nil {
		return fmt.Errorf("cluster: rejoin group %d as replica %d: %w", cfg.ShardID, cfg.ReplicaID, err)
	}
	return nil
}

// namesAnotherMember reports whether ids names a member other than self and
// outside discard: a nonzero replica ID that is neither self nor a replica
// whose local state the rejoin discards (that replica is gone, so it anchors
// nothing), with a well-formed member identity
// (ValidateMemberIdentity). A zero ID names no replica and a malformed
// identity matches no peer, so neither anchors the rejoin.
func namesAnotherMember(ids map[uint64]string, self uint64, discard []uint64) bool {
	for id, identity := range ids {
		if id != 0 && id != self && !slices.Contains(discard, id) && ValidateMemberIdentity(identity) == nil {
			return true
		}
	}
	return false
}

// survivingIdentities returns ids without the replicas in discard, so the
// joiner never names a discarded replica among its bootstrap anchors.
func survivingIdentities(ids map[uint64]string, discard []uint64) map[uint64]string {
	out := make(map[uint64]string, len(ids))
	for id, identity := range ids {
		if !slices.Contains(discard, id) {
			out[id] = identity
		}
	}
	return out
}

// rejoinKey names one group on one host.
type rejoinKey struct {
	h       RejoinHost
	shardID uint64
}

// rejoinLock is the mutex of one rejoinKey and the number of callers that
// hold or wait for it, so an idle entry is dropped.
type rejoinLock struct {
	mu   sync.Mutex
	refs int
}

var (
	rejoinLocksMu sync.Mutex
	rejoinLocks   = map[rejoinKey]*rejoinLock{}
)

// lockRejoin serializes RejoinFromGroup per host and group and returns the
// unlock func.
func lockRejoin(h RejoinHost, shardID uint64) func() {
	key := rejoinKey{h: h, shardID: shardID}
	rejoinLocksMu.Lock()
	l := rejoinLocks[key]
	if l == nil {
		l = &rejoinLock{}
		rejoinLocks[key] = l
	}
	l.refs++
	rejoinLocksMu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		rejoinLocksMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(rejoinLocks, key)
		}
		rejoinLocksMu.Unlock()
	}
}
