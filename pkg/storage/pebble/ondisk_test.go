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

package pebble

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// TestOnDisk_DataDirOnRealFS proves a store New opened on a data directory
// over the real file system is durable storage.
func TestOnDisk_DataDirOnRealFS(t *testing.T) {
	s, err := New(&Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if !s.OnDisk() {
		t.Fatal("OnDisk() = false for a store opened on a temp data dir")
	}
}

// TestOnDisk_MemFS proves a store New opened over pebble's in-memory file
// system is not durable storage.
func TestOnDisk_MemFS(t *testing.T) {
	s, err := New(&Config{DataDir: "/db", FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if s.OnDisk() {
		t.Fatal("OnDisk() = true for a store on vfs.NewMem")
	}
}

// TestOnDisk_NewFromDB proves a store wrapping a database it did not open
// is not durable storage, even when that database lives on disk.
func TestOnDisk_NewFromDB(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if NewFromDB(db, false).OnDisk() {
		t.Fatal("OnDisk() = true for a store wrapped by NewFromDB")
	}
}

// TestOnDisk_Nil proves a nil store reports false.
func TestOnDisk_Nil(t *testing.T) {
	var s *PebbleStorage
	if s.OnDisk() {
		t.Fatal("OnDisk() = true for a nil store")
	}
}

// TestNoRecycleFS_ReuseForWriteRemovesAndSignals proves ReuseForWrite
// deletes the old file, creates the new one, and wakes Removal waiters.
func TestNoRecycleFS_ReuseForWriteRemovesAndSignals(t *testing.T) {
	dir := t.TempDir()
	fs := NewNoRecycleFS(nil)
	oldName := filepath.Join(dir, "old.log")
	newName := filepath.Join(dir, "new.log")
	f, err := fs.Create(oldName, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	removal := fs.Removal()
	nf, err := fs.ReuseForWrite(oldName, newName, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("ReuseForWrite: %v", err)
	}
	if err := nf.Close(); err != nil {
		t.Fatalf("Close new: %v", err)
	}
	select {
	case <-removal:
	default:
		t.Fatal("Removal channel not closed after ReuseForWrite")
	}
	if fs.Removal() == removal {
		t.Fatal("Removal returned the closed channel after a removal")
	}
	if _, err := os.Stat(oldName); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old file still present: %v", err)
	}
	if _, err := os.Stat(newName); err != nil {
		t.Fatalf("new file missing: %v", err)
	}

	// A missing old file is not an error: the new file is still created.
	again := filepath.Join(dir, "again.log")
	af, err := fs.ReuseForWrite(filepath.Join(dir, "absent.log"), again, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("ReuseForWrite with absent old file: %v", err)
	}
	_ = af.Close()
}

// TestNoRecycleFS_ReuseForWriteRemoveError proves a removal failure other
// than not-exist is returned and no new file is created.
func TestNoRecycleFS_ReuseForWriteRemoveError(t *testing.T) {
	dir := t.TempDir()
	fs := NewNoRecycleFS(nil)
	// A non-empty directory cannot be removed.
	busy := filepath.Join(dir, "busy")
	if err := os.MkdirAll(filepath.Join(busy, "child"), 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	newName := filepath.Join(dir, "new.log")
	if _, err := fs.ReuseForWrite(busy, newName, vfs.WriteCategoryUnspecified); err == nil {
		t.Fatal("ReuseForWrite succeeded although the old name could not be removed")
	}
	if _, err := os.Stat(newName); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("new file created after a failed removal: %v", err)
	}
}

// TestFormatVersionError_Message proves the error names the directory and
// both format versions.
func TestFormatVersionError_Message(t *testing.T) {
	e := &FormatVersionError{Dir: "/data", OnDisk: pebble.FormatNewest, Pinned: pebble.FormatMinSupported}
	msg := e.Error()
	for _, want := range []string{"/data", pebble.FormatNewest.String(), pebble.FormatMinSupported.String()} {
		if !strings.Contains(msg, want) {
			t.Fatalf("Error() = %q, missing %q", msg, want)
		}
	}
}
