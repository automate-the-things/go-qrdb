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
}

var _ RejoinHost = (*quicraft.Host)(nil)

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
)

// RejoinFromGroup stops cfg.ShardID on h if it runs, removes the local data
// of every replica ID in discard (the IDs this host ever held in the group),
// and starts cfg.ReplicaID with join=true, so its state comes only from the
// group. cfg.ReplicaID must already be admitted by the leader and must not be
// in discard, and cfg.MemberIdentities must name the group's other members,
// the anchor a joining replica takes its bootstrap snapshot from. An empty
// discard is refused (ErrRejoinNothingDiscarded), as is a cfg with no
// MemberIdentities (ErrRejoinNoMemberIdentities), before h is touched.
func RejoinFromGroup(ctx context.Context, h RejoinHost, discard []uint64, create sm.CreateFunc, cfg quicraftconfig.Config) error {
	if len(discard) == 0 {
		return fmt.Errorf("%w: group %d", ErrRejoinNothingDiscarded, cfg.ShardID)
	}
	if len(cfg.MemberIdentities) == 0 {
		return fmt.Errorf("%w: group %d", ErrRejoinNoMemberIdentities, cfg.ShardID)
	}
	for _, id := range discard {
		if id == cfg.ReplicaID {
			return fmt.Errorf("%w: %d", ErrRejoinSameReplicaID, id)
		}
	}
	if err := h.StopShard(cfg.ShardID); err != nil && !errors.Is(err, quicraft.ErrShardNotFound) {
		return fmt.Errorf("cluster: rejoin group %d: stop: %w", cfg.ShardID, err)
	}
	for _, id := range discard {
		if err := h.SyncRemoveData(ctx, cfg.ShardID, id); err != nil {
			return fmt.Errorf("cluster: rejoin group %d: discard replica %d: %w", cfg.ShardID, id, err)
		}
	}
	if err := h.StartShard(nil, true, create, cfg); err != nil {
		return fmt.Errorf("cluster: rejoin group %d as replica %d: %w", cfg.ShardID, cfg.ReplicaID, err)
	}
	return nil
}
