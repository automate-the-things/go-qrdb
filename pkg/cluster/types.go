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

// Package cluster orchestrates Raft cluster formation. It combines peer
// discovery with quorum validation and shard initialization to bring a
// new cluster from zero to a running Raft group.
package cluster

import (
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/discovery"
)

// RaftNode is the interface that a Host must satisfy for bootstrap operations.
type RaftNode interface {
	// StartShard starts a Raft shard with the given members.
	StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error

	// LeaderID returns the leader ID for the given shard.
	LeaderID(shardID uint64) (uint64, bool, error)
}

// Config holds bootstrap configuration.
type Config struct {
	// NodeID is this node's unique identifier.
	NodeID uint64

	// Address is this node's Raft address.
	Address string

	// ShardID is the shard to bootstrap.
	ShardID uint64

	// ReplicaID is this node's replica ID.
	ReplicaID uint64

	// Discovery is the discovery method to use.
	Discovery discovery.Method

	// CreateFn is the state machine factory.
	CreateFn sm.CreateFunc

	// ShardConfig is the shard-level Raft configuration.
	ShardConfig config.Config

	// MinPeers is the minimum number of peers required for quorum.
	// Default: 3.
	MinPeers int
}
