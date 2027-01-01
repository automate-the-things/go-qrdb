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

package shard

// coreEngineTypes maps well-known core engine shard IDs to their
// state machine types. This is consulted first by Resolve for O(1)
// dispatch of the three reserved engine IDs.
var coreEngineTypes = map[uint64]Type{
	ShardKV:         TypeKV,
	ShardVector:     TypeVector,
	ShardTimeSeries: TypeTimeSeries,
}

// Resolver maps shard IDs to their state machine type based on the
// reserved ID ranges.
type Resolver struct{}

// NewResolver creates a new Resolver.
func NewResolver() *Resolver {
	return &Resolver{}
}

// Resolve returns the Type for the given shard ID based on the reserved
// ID ranges. Core engine IDs (1-3) are mapped to their specific type;
// other IDs within 1-99 default to TypeKV.
func (r *Resolver) Resolve(shardID uint64) Type {
	if t, ok := coreEngineTypes[shardID]; ok {
		return t
	}
	if shardID >= CoreEngineMin && shardID <= CoreEngineMax {
		return TypeKV
	}
	if shardID >= SystemMin && shardID <= SystemMax {
		return TypeSystem
	}
	if shardID >= InfraMin && shardID <= InfraMax {
		return TypeSystem
	}
	return TypeUser
}
