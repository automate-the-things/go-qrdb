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

// Package shardstart carries a shard pauser's start gate from pkg/server to
// pkg/server/lifecycle, where the admin service is composed, without an
// exported start method on server.ShardPauser: the gate is an internal seam
// of the server tree, not public API.
package shardstart

import "sync"

// Gate admits a shard start, or refuses it once a node seal has begun
// pausing the node's shards, and holds that pause off until done is called.
type Gate func() (done func(), err error)

// Lookup returns pauser's start gate and true when it knows pauser's type,
// or nil and false.
type Lookup func(pauser any) (Gate, bool)

var (
	mu      sync.RWMutex
	lookups []Lookup
)

// Register adds a lookup Of consults. pkg/server registers the lookup of
// *server.ShardPauser in its init; a test registers its fake pauser's in its
// own init.
func Register(lookup Lookup) {
	if lookup == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	lookups = append(lookups, lookup)
}

// Of returns pauser's start gate, or nil when no registered lookup knows it.
func Of(pauser any) Gate {
	if pauser == nil {
		return nil
	}
	mu.RLock()
	defer mu.RUnlock()
	for _, lookup := range lookups {
		if gate, ok := lookup(pauser); ok {
			return gate
		}
	}
	return nil
}
