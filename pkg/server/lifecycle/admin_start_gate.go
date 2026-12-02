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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// shardStartGate orders a shard start against a whole-node seal:
// BeginShardStart admits the start, or refuses it once a seal has begun
// pausing the node's shards, and holds the pause off until done is called.
// *server.ShardPauser satisfies it.
type shardStartGate interface {
	BeginShardStart() (done func(), err error)
}

// sealGatedAdminHost returns the host the admin service starts shards on:
// host itself when pauser is no shardStartGate (a standalone node pauses
// nothing), otherwise host with StartShard held inside the gate, so a shard
// an admin starts is either refused by a node seal or registered before
// the seal's pause lists the shards it stops.
func sealGatedAdminHost(host service.AdminHost, pauser service.ShardPauser) service.AdminHost {
	gate, ok := pauser.(shardStartGate)
	if !ok || host == nil {
		return host
	}
	gated := &gatedAdminHost{AdminHost: host, gate: gate}
	// The admin service reads replica states through the host's optional
	// StateMachineHasher; keep it visible through the wrapper.
	if hasher, ok := host.(service.StateMachineHasher); ok {
		return &gatedHashingAdminHost{gatedAdminHost: gated, hasher: hasher}
	}
	return gated
}

// gatedAdminHost is an AdminHost whose StartShard passes the node's seal
// start gate.
type gatedAdminHost struct {
	service.AdminHost
	gate shardStartGate
}

// StartShard starts the shard on the wrapped host while holding the gate.
func (h *gatedAdminHost) StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error {
	done, err := h.gate.BeginShardStart()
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
