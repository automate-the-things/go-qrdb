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
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// ShardMembershipReader reads a shard's committed membership from local
// state. *quicraft.Host satisfies it.
type ShardMembershipReader interface {
	ShardMembership(shardID uint64) (*quicraft.Membership, error)
}

// HostMembership adapts a quicraft host to MembershipSource. Voters and
// observers apply the log and are the group's Replicas; witnesses keep no
// state machine and are reported apart (see GroupMembership.Witnesses).
func HostMembership(h ShardMembershipReader) MembershipSource {
	return hostMembership{h: h}
}

type hostMembership struct {
	h ShardMembershipReader
}

func (m hostMembership) GroupMembership(shardID uint64) (GroupMembership, error) {
	ms, err := m.h.ShardMembership(shardID)
	if err != nil {
		return GroupMembership{}, err
	}
	replicas := make(map[uint64]string, len(ms.Nodes)+len(ms.Observers))
	for id, addr := range ms.Nodes {
		replicas[id] = addr
	}
	for id, addr := range ms.Observers {
		replicas[id] = addr
	}
	witnesses := make(map[uint64]string, len(ms.Witnesses))
	for id, addr := range ms.Witnesses {
		witnesses[id] = addr
	}
	return GroupMembership{ConfigChangeID: ms.ConfigChangeID, Replicas: replicas, Witnesses: witnesses}, nil
}
