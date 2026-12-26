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
