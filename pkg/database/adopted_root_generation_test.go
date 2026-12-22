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
	requireUnproven(t, m.prepareStoreRoot(dbDir, root), root)
	if data, err := os.ReadFile(left); err != nil || string(data) != "generation 1" {
		t.Fatalf("the earlier generation's file = %q, %v; want it kept", data, err)
	}

	// Once nothing is left at the path, the root opens.
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root); err != nil {
		t.Fatalf("prepare of a tombstoned root that is gone = %v, want nil", err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := m.prepareStoreRoot(dbDir, root); err != nil {
		t.Fatalf("prepare of a tombstoned root that is empty = %v, want nil", err)
	}
}

// A Made record with no generation (written before records were numbered)
// no longer blocks a later generation: at a create it is cleared, and at an
// open it is numbered when its root is still the one it records and
// cleared otherwise (round 8 finding 7 of go-qrdb#923).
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
		if err := m.prepareStoreRoot(dbDir, root); err != nil {
			t.Fatalf("prepare after the clear = %v, want nil", err)
		}
	})

	t.Run("its own root is numbered at an open", func(t *testing.T) {
		dbDir := t.TempDir()
		root := filepath.Join(t.TempDir(), "store")
		rec := markedRoot(t, root, "tok")
		writeRootRecords(t, dbDir, map[string]storeRootRecord{root: rec})
		if err := m.forgetEarlierRoots(dbDir, 2, false); err != nil {
			t.Fatalf("forgetEarlierRoots: %v", err)
		}
		if got := mustRootRecord(t, dbDir, root); !got.Made || got.Cleared || got.Generation != 2 || got.Token != "tok" {
			t.Fatalf("record = %+v, want the made record numbered 2", got)
		}
		if err := m.prepareStoreRoot(dbDir, root); err != nil {
			t.Fatalf("prepare = %v, want nil", err)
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
