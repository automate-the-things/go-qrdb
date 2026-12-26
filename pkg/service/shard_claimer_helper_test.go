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

package service

import (
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// testShardClaimer is the shard ID issuer every production Manager has: a
// shard.Claimer over a replicated store, here an in-memory one. Unconstrained
// so every test file in the package can use it.
func testShardClaimer(t *testing.T) *shard.Claimer {
	t.Helper()
	c, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("shard.NewClaimer: %v", err)
	}
	return c
}

// claimingManager builds a database.Manager the way lifecycle.BuildServices
// does: constructed first, then given its shard-ID claimer.
func claimingManager(t *testing.T, logger *slog.Logger, dir string) *database.Manager {
	t.Helper()
	m := databasetest.NewManager(logger, dir)
	m.SetShardIDClaimer(testShardClaimer(t))
	return m
}
