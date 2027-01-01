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

package lifecycle

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/shardstart"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errAdminShardStartUngated refuses an admin shard start on a node whose
// shard pauser cannot order a start against its seal (it has PauseShards but
// no start gate shardstart knows): the start could bring up a replica the seal's pause
// never lists, serving unpaused while the seal wipes the keys.
var errAdminShardStartUngated = errors.New("lifecycle: admin shard start refused: the node's shard pauser has no start gate")

// sealGatedAdminHost returns the host the admin service starts shards on:
// host itself when there is no pauser (a nil interface: a standalone node
// pauses nothing); host with StartShard held inside the gate when the pauser
// has a start gate (shardstart.Of: pkg/server hands lifecycle the gate of a
// *server.ShardPauser without exporting it), so a shard an admin starts is
// either refused by a node seal or registered before the seal's pause lists
// the shards it stops; and, failing closed, host with every StartShard
// refused with errAdminShardStartUngated when the pauser has no gate. A
// typed-nil pauser is a non-nil interface and takes the same two branches:
// through its gate when it has one (a nil *server.ShardPauser admits every
// start, as it pauses nothing), refused otherwise.
func sealGatedAdminHost(host service.AdminHost, pauser service.ShardPauser) service.AdminHost {
	if pauser == nil || host == nil {
		return host
	}
	gate := shardstart.Of(pauser)
	if gate == nil {
		gate = refuseShardStart
	}
	gated := &gatedAdminHost{AdminHost: host, gate: gate}
	// The admin service reads replica states through the host's optional
	// StateMachineHasher; keep it visible through the wrapper.
	if hasher, ok := host.(service.StateMachineHasher); ok {
		return &gatedHashingAdminHost{gatedAdminHost: gated, hasher: hasher}
	}
	return gated
}

// refuseShardStart is the start gate of a pauser that has none: it refuses
// every start with errAdminShardStartUngated, so no admin start reaches the
// host unordered against a seal.
func refuseShardStart() (done func(), err error) {
	return nil, errAdminShardStartUngated
}

// gatedAdminHost is an AdminHost whose StartShard passes the node's seal
// start gate.
type gatedAdminHost struct {
	service.AdminHost
	gate shardstart.Gate
}

// StartShard starts the shard on the wrapped host while holding the gate.
func (h *gatedAdminHost) StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
	done, err := h.gate()
	if err != nil {
		return err
	}
	defer done()
	return h.AdminHost.StartShard(members, join, create, cfg)
}

// AdmitReplica forwards the wrapped host's service.ReplicaAdmitter, if it
// has one; without one every replica is admitted, as for the bare host.
func (h *gatedAdminHost) AdmitReplica(shardID uint64, raftAddr string) error {
	if a, ok := h.AdminHost.(service.ReplicaAdmitter); ok {
		return a.AdmitReplica(shardID, raftAddr)
	}
	return nil
}

// WithdrawFeature forwards the wrapped host's service.FeatureWithdrawHost,
// so the admin service withdraws a cluster feature through the raft host's
// gate (go-qrdb#2124). A host without one runs no feature gate and refuses
// with *featuregate.UngatedError, which the admin service reports as
// unsupported, as for the bare host.
func (h *gatedAdminHost) WithdrawFeature(ctx context.Context, f feature.Feature) (featuregate.DecisionRecord, error) {
	if w, ok := h.AdminHost.(service.FeatureWithdrawHost); ok {
		return w.WithdrawFeature(ctx, f)
	}
	return featuregate.DecisionRecord{}, &featuregate.UngatedError{}
}

// gatedHashingAdminHost is a gatedAdminHost over a host that hashes its
// state machines.
type gatedHashingAdminHost struct {
	*gatedAdminHost
	hasher service.StateMachineHasher
}

// StateMachineHash forwards the wrapped host's service.StateMachineHasher.
func (h *gatedHashingAdminHost) StateMachineHash(shardID uint64) (hash, appliedIndex uint64, ok bool, err error) {
	return h.hasher.StateMachineHash(shardID)
}
