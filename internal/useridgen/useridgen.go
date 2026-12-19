// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package useridgen holds the process's user-ID generators: one per replica
// seed, shared by every user store in the process.
//
// User IDs are Snowflake-assigned, and two Snowflake generators seeded with
// the same node each start their sequence at zero, so two creates in the same
// millisecond, one through each, get the same id (go-qrdb#2608). A process
// that builds user stores in more than one place takes each store's generator
// from For, so they all draw from one sequence.
package useridgen

import (
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
)

var (
	mu   sync.Mutex
	gens = map[uint64]dao.IDGenerator{}
)

// For returns the process's user-ID generator for replicaID, building it on
// the first call: every call with the same replica id returns the same
// generator. Replica id zero maps to Snowflake node 1, the standalone
// convention. A replica id outside the Snowflake node range is refused and
// nothing is kept for it.
func For(replicaID uint64) (dao.IDGenerator, error) {
	node := replicaID
	if node == 0 {
		node = 1
	}
	mu.Lock()
	defer mu.Unlock()
	if gen, ok := gens[node]; ok {
		return gen, nil
	}
	gen, err := dao.NewSnowflakeGenerator(node)
	if err != nil {
		return nil, err
	}
	gens[node] = gen
	return gen, nil
}
