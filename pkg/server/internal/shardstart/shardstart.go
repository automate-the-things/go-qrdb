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
