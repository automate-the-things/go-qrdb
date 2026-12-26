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

// Package databasetest builds database Managers for tests outside
// pkg/database. A Manager keeps its database records in the replicated
// catalog that lifecycle.BuildServices attaches; a test with no cluster
// attaches an in-memory one instead, through NewManager. The in-memory store
// applies a multi-key guarded batch, as the catalog requires (D3,
// docs/plans/923.md).
package databasetest

import (
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// catalogs holds one in-memory catalog per data directory, so a second
// Manager over the same data directory -- a restart -- finds the records the
// first one wrote, as a node finds them in the replicated store.
var catalogs sync.Map // filepath.Clean(dataDir) -> *database.KVCatalog

// Catalog returns the in-memory catalog every Manager NewManager builds over
// dataDir shares.
func Catalog(dataDir string) *database.KVCatalog {
	key := filepath.Clean(dataDir)
	if c, ok := catalogs.Load(key); ok {
		return c.(*database.KVCatalog) //nolint:errcheck // the map only ever holds *database.KVCatalog
	}
	cat, err := database.NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		panic(err) // a non-nil system store is the only precondition
	}
	c, _ := catalogs.LoadOrStore(key, cat)
	return c.(*database.KVCatalog) //nolint:errcheck // the map only ever holds *database.KVCatalog
}

// NewManager is database.NewManager with dataDir's in-memory catalog
// attached, the way lifecycle.BuildServices attaches the replicated one.
func NewManager(logger *slog.Logger, dataDir string, opts ...database.ManagerOption) *database.Manager {
	m := database.NewManager(logger, dataDir, opts...)
	m.SetCatalog(Catalog(dataDir))
	return m
}
