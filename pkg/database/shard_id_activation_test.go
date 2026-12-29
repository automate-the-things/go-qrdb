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

package database

import (
	"errors"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// TestShardIDs_RaftCreateWaitsForClusterShardIDs: until the cluster activates
// cluster-wide shard IDs, a raft database create is refused with the typed
// not-active error and leaves nothing behind -- a rolling upgrade cannot
// create one while an old node may still allocate per node. Once active, the
// same create succeeds.
func TestShardIDs_RaftCreateWaitsForClusterShardIDs(t *testing.T) {
	var active atomic.Bool
	claimer, err := shard.NewClaimer(kvstore.NewMemoryKVStore(),
		shard.WithActivation(featuregate.ClusterShardIDs, active.Load))
	if err != nil {
		t.Fatalf("shard.NewClaimer: %v", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	m := newCatalogManager(logger, t.TempDir())
	m.SetShardIDClaimer(claimer)
	t.Cleanup(func() { _ = m.Close() })

	cfg := DatabaseConfig{Name: "early", Backend: BackendMemory, Raft: validRaftConfig(0)}
	_, err = m.Create(cfg)
	var inactive *feature.NotActiveError
	if !errors.As(err, &inactive) || inactive.Feature != featuregate.ClusterShardIDs {
		t.Fatalf("raft create before activation = %v, want *feature.NotActiveError", err)
	}
	if inactive.Error() == "" {
		t.Fatal("empty error text")
	}
	if _, err := m.Get("early"); err == nil {
		t.Fatal("a refused raft create left a catalog entry")
	}
	if _, err := os.Stat(m.dbDir("", "early")); !os.IsNotExist(err) {
		t.Fatalf("a refused raft create left its directory: %v", err)
	}

	// A database with no Raft configuration claims nothing and is not held up.
	if _, err := m.Create(DatabaseConfig{Name: "plain", Backend: BackendMemory}); err != nil {
		t.Fatalf("non-raft create before activation: %v", err)
	}

	active.Store(true)
	db, err := m.Create(cfg)
	if err != nil {
		t.Fatalf("raft create after activation: %v", err)
	}
	if info := db.Info(); info.ShardID != shard.UserMin {
		t.Fatalf("shard ID after activation = %d, want %d", info.ShardID, shard.UserMin)
	}
}
