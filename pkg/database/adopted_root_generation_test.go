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

package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A root an earlier generation left with its files, its record cleared by
// a later generation's open, is refused rather than opened as the later
// generation's: the record is replaced by a tombstone, not deleted (round
// 8 finding 5 of go-qrdb#923).
func TestForgetEarlierRoots_AnEarlierGenerationsFilesAreRefused(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := t.TempDir()
	root := filepath.Join(t.TempDir(), "store")
	rec := markedRoot(t, root, "gen-1")
	rec.Generation = 1
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
	left := filepath.Join(root, "000001.sst")
	if err := os.WriteFile(left, []byte("generation 1"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := m.forgetEarlierRoots(dbDir, 2, false); err != nil {
		t.Fatalf("forgetEarlierRoots: %v", err)
	}
	if got := mustRootRecord(t, dbDir, root); !got.Cleared || got.Made {
		t.Fatalf("record after the clear = %+v, want a tombstone", got)
	}
	requireUnproven(t, m.prepareStoreRoot(dbDir, root, 0), root)
	if data, err := os.ReadFile(left); err != nil || string(data) != "generation 1" {
		t.Fatalf("the earlier generation's file = %q, %v; want it kept", data, err)
	}

	// Once nothing is left at the path, the root opens.
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
		t.Fatalf("prepare of a tombstoned root that is gone = %v, want nil", err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
		t.Fatalf("prepare of a tombstoned root that is empty = %v, want nil", err)
	}
}

// A Made record with no generation (written before records were numbered)
// no longer blocks a later generation: at a create it is cleared, and at an
// open it is kept, unnumbered, when its root is still the one it records
// and cleared when the root is gone (round 8 finding 7, round 9 finding 5
// of go-qrdb#923).
func TestForgetEarlierRoots_UnnumberedMadeRecords(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}

	t.Run("its root gone, an open is not refused", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		rec := markedRoot(t, root, "old")
		if err := os.RemoveAll(root); err != nil {
			t.Fatal(err)
		}
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
		if err := m.forgetEarlierRoots(dbDir, 2, false); err != nil {
			t.Fatalf("forgetEarlierRoots: %v", err)
		}
		if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
			t.Fatalf("prepare after the clear = %v, want nil", err)
		}
	})

	t.Run("its own root is kept, not numbered, at an open", func(t *testing.T) {
		// Round 9 finding 5: the record does not say which catalog
		// lifetime made its root, so an open never numbers it as its own.
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		rec := markedRoot(t, root, "tok")
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
		if err := m.forgetEarlierRoots(dbDir, 2, false); err != nil {
			t.Fatalf("forgetEarlierRoots: %v", err)
		}
		if got := mustRootRecord(t, dbDir, root); got != rec {
			t.Fatalf("record = %+v, want it unchanged %+v", got, rec)
		}
		if err := m.prepareStoreRoot(dbDir, root, 0); err != nil {
			t.Fatalf("prepare = %v, want nil", err)
		}
	})

	t.Run("a failed inspection fails the open and keeps the record", func(t *testing.T) {
		// Round 9 finding 5: an I/O error proves neither ownership nor its
		// absence, so the record is not erased.
		if os.Geteuid() == 0 {
			t.Skip("root reads every file")
		}
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		rec := markedRoot(t, root, "tok")
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
		marker := filepath.Join(root, storeRootMarker)
		if err := os.Chmod(marker, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(marker, 0o600) })
		if err := m.forgetEarlierRoots(dbDir, 2, false); err == nil {
			t.Fatal("forgetEarlierRoots with an unreadable marker = nil, want the read error")
		}
		if got := mustRootRecord(t, dbDir, root); got != rec {
			t.Fatalf("record = %+v, want it unchanged %+v", got, rec)
		}
	})

	t.Run("a create clears it", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		rec := markedRoot(t, root, "tok")
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
		if err := m.forgetEarlierRoots(dbDir, 2, true); err != nil {
			t.Fatalf("forgetEarlierRoots: %v", err)
		}
		if got := mustRootRecord(t, dbDir, root); !got.Cleared || got.Made {
			t.Fatalf("record = %+v, want a tombstone", got)
		}
	})
}

// readbackFailCatalog fails every Get once a Create has succeeded: the
// create's read-back of its generation.
type readbackFailCatalog struct {
	Catalog
	created bool
	err     error
}

func (c *readbackFailCatalog) Create(ctx context.Context, meta DatabaseMeta) error {
	err := c.Catalog.Create(ctx, meta)
	if err == nil {
		c.created = true
	}
	return err
}

func (c *readbackFailCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	if c.created {
		return DatabaseMeta{}, c.err
	}
	return c.Catalog.Get(ctx, tenantID, name)
}

// A create whose generation cannot be read back is undone, not made with
// generation 0: a root recorded under no generation would block every
// later create of the name (round 8 finding 7 of go-qrdb#923).
func TestCreate_AnUnverifiedGenerationUndoesTheCreate(t *testing.T) {
	boom := errors.New("read back failed")
	inner := newHookCatalog(t)
	cat := &readbackFailCatalog{Catalog: inner, err: boom}
	mgr := NewManager(nil, t.TempDir())
	mgr.SetCatalog(cat)
	t.Cleanup(func() { _ = mgr.Close() })
	cfg := validMemoryConfig("orders")
	cfg.DataDir = filepath.Join(t.TempDir(), "from", "databases", "orders")

	if _, err := mgr.CreateForTenant(tenantContext("tenant-a"), cfg); !errors.Is(err, boom) {
		t.Fatalf("CreateForTenant = %v, want the read-back failure", err)
	}
	if meta, err := inner.Get(context.Background(), "tenant-a", "orders"); err == nil {
		t.Fatalf("catalog still holds %+v after the undone create", meta)
	}
	if _, err := os.Lstat(cfg.DataDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Lstat(data dir) err = %v, want it never made", err)
	}
}

// TestMakeStoreRoot_ATombstonedRootIsRefusedOrClaimed pins round 9 finding
// 3 of go-qrdb#923: a create whose default root already exists under a
// tombstone does not open it while it holds an earlier generation's files,
// and an empty one becomes this generation's own made root.
func TestMakeStoreRoot_ATombstonedRootIsRefusedOrClaimed(t *testing.T) {
	t.Run("holding files", func(t *testing.T) {
		m := &Manager{dataDir: t.TempDir()}
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		writeForeign(t, root, "old.sst")
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: {Cleared: true, Generation: 2}})
		requireUnproven(t, m.makeStoreRoot(&createUndo{m: m, generation: 2}, dbDir, root), root)
		requireForeign(t, "after the refused create", root, []string{"old.sst"}, []string{"old.sst"})
	})
	t.Run("empty", func(t *testing.T) {
		m := &Manager{dataDir: t.TempDir()}
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		if err := os.MkdirAll(root, 0o750); err != nil {
			t.Fatal(err)
		}
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: {Cleared: true, Generation: 2}})
		if err := m.makeStoreRoot(&createUndo{m: m, generation: 2}, dbDir, root); err != nil {
			t.Fatalf("makeStoreRoot of an empty tombstoned root: %v", err)
		}
		if rec := mustRootRecord(t, dbDir, root); !rec.Made || rec.Cleared || rec.Generation != 2 {
			t.Fatalf("record after the create = %+v, want made by generation 2", rec)
		}
	})
}

// TestPrepareStoreRoot_ASuccessorAtAClearedRootReopens pins round 9
// finding 10 of go-qrdb#923: the successor that opens first at a cleared,
// absent root makes it its own, so its next open, the root now holding its
// data, is not refused.
func TestPrepareStoreRoot_ASuccessorAtAClearedRootReopens(t *testing.T) {
	m := &Manager{dataDir: t.TempDir()}
	dbDir := t.TempDir()
	root := filepath.Join(t.TempDir(), "store")
	writeRootRecords(t, dbDir, map[string]storeRootRecord{root: {Cleared: true, Generation: 2}})
	if err := m.prepareStoreRoot(dbDir, root, 2); err != nil {
		t.Fatalf("first open at the cleared root: %v", err)
	}
	if rec := mustRootRecord(t, dbDir, root); !rec.Made || rec.Cleared || rec.Generation != 2 {
		t.Fatalf("record after the first open = %+v, want made by generation 2", rec)
	}
	if err := os.WriteFile(filepath.Join(root, "acked.sst"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root, 2); err != nil {
		t.Fatalf("reopen with the successor's data: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "acked.sst")); err != nil {
		t.Fatalf("successor's data after the reopen: %v", err)
	}
}
