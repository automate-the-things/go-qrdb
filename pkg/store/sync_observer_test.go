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

package store

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch/syncwatchtest"
)

const syncFamily = "qrdb_storage_sync_duration_seconds"

func memDB(t *testing.T) *pebble.DB {
	t.Helper()
	db, err := pebble.Open("/sm", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPebbleSyncs_SyncedWrapperRecordsUnderPebble(t *testing.T) {
	reg := syncwatchtest.FreshRegistry(t)
	s := pebbleStorage.NewFromDB(memDB(t), true, pebbleSyncs("/data/shard-7"))

	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	if count, _ := syncwatchtest.HistogramSample(t, reg, syncFamily, "backend", syncwatch.BackendPebble); count != 1 {
		t.Fatalf("sync count = %d, want 1", count)
	}
}

func TestPebbleSyncs_NoSyncWrapperRecordsNothing(t *testing.T) {
	reg := syncwatchtest.FreshRegistry(t)
	s := pebbleStorage.NewFromDB(memDB(t), false, pebbleSyncs("/data/shard-7"))

	if err := s.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	if count, _ := syncwatchtest.HistogramSample(t, reg, syncFamily, "backend", syncwatch.BackendPebble); count != 0 {
		t.Fatalf("sync count = %d for a NoSync write, want 0", count)
	}
}
