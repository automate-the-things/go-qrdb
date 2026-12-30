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
	"context"
	"path/filepath"
	"testing"
)

// TestManager_ConfigUpdateKeepsTheDataDirectory pins that rewriting a
// database's catalog record after a configuration update keeps its dedicated data
// directory. Dropping it reopened the database on the shared default store
// after the next restart: its data out of reach, and an encrypted database
// refused outright (a barrier needs a dedicated store).
func TestManager_ConfigUpdateKeepsTheDataDirectory(t *testing.T) {
	dataDir := t.TempDir()
	mgr := newCatalogManager(nil, dataDir)
	cfg := validDedicatedMemoryConfig(t, "dedicated")
	created, err := mgr.Create(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// cfg.DataDir exists, so it is adopted: the store is a directory of
	// its own inside it, and that directory is what the record keeps.
	storeDir := created.Config().DataDir
	if filepath.Dir(storeDir) != cfg.DataDir {
		t.Fatalf("created DataDir = %q, want a store directory inside %q", storeDir, cfg.DataDir)
	}
	if err := mgr.UpdateProtocol("dedicated", ProtocolConfig{MySQL: true}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := newCatalogManager(nil, dataDir)
	defer func() { _ = reopened.Close() }()
	db, err := reopened.Open(context.Background(), "", "dedicated")
	if err != nil {
		t.Fatal(err)
	}
	if got := db.Config().DataDir; got != storeDir {
		t.Fatalf("reopened DataDir = %q, want %q", got, storeDir)
	}
	if !db.Config().Protocol.MySQL {
		t.Fatal("the update itself was not kept")
	}
}
