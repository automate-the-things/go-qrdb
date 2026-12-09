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

package lifecycle

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// recordDirSyncs swaps the directory fsync for a recorder for the test.
func recordDirSyncs(t *testing.T) func() []string {
	t.Helper()
	var (
		mu     sync.Mutex
		synced []string
	)
	restore := fsync.SetForTest(func(dir string) error {
		mu.Lock()
		defer mu.Unlock()
		synced = append(synced, filepath.Clean(dir))
		return nil
	})
	t.Cleanup(restore)
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(synced)
	}
}

// A first open on a data path with several missing components fsyncs the
// parent of every component it creates, so none of them can vanish after a
// power loss once a write under the store is acknowledged.
func TestNewLocalStorage_FirstOpenCreatesTheDataPathDurably(t *testing.T) {
	for _, backend := range []database.BackendType{database.BackendFile, database.BackendPebble} {
		t.Run(string(backend), func(t *testing.T) {
			root := t.TempDir()
			dataDir := filepath.Join(root, "a", "b", "data")
			synced := recordDirSyncs(t)

			stg, err := NewLocalStorage(backend, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatalf("NewLocalStorage: %v", err)
			}
			t.Cleanup(func() { _ = stg.Close() })

			got := synced()
			for _, created := range []string{
				filepath.Join(root, "a"),
				filepath.Join(root, "a", "b"),
				dataDir,
			} {
				if parent := filepath.Dir(created); !slices.Contains(got, parent) {
					t.Errorf("parent %s of created %s was not synced; synced %v", parent, created, got)
				}
			}
		})
	}
}

// TestNewLocalStorage_ReopenSyncsNothingAboveTheDataDir: reopening a store
// whose data directory exists syncs no directory above it, so a service with
// traverse-only permission on the parent reopens its own store. The data
// directory's entry was synced when the first open created it. Standalone
// only: a raft node opens its store through the state machine, not here.
// Objstore is not covered: its local bucket syncs every ancestor of the
// bucket root on open (objstore.ensureDurableRoot), which predates this row.
func TestNewLocalStorage_ReopenSyncsNothingAboveTheDataDir(t *testing.T) {
	for _, backend := range []database.BackendType{database.BackendFile, database.BackendPebble} {
		t.Run(string(backend), func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			stg, err := NewLocalStorage(backend, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatalf("first open: %v", err)
			}
			if err := stg.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			synced := recordDirSyncs(t)
			again, err := NewLocalStorage(backend, dataDir, nil, qrdbconfig.StorageConfig{})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = again.Close() })
			for _, dir := range synced() {
				if rel, err := filepath.Rel(dataDir, dir); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					t.Errorf("reopen synced %s, outside the data directory %s", dir, dataDir)
				}
			}
		})
	}
}

// The durable creation refuses a data path whose component is a file.
func TestMkdirAllDurable_RefusesAFileInThePath(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "f")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mkdirAllDurable(file); err == nil {
		t.Fatal("mkdirAllDurable on a file: nil error")
	}
	if err := mkdirAllDurable(filepath.Join(file, "x")); err == nil {
		t.Fatal("mkdirAllDurable under a file: nil error")
	}
}

// A failed directory sync fails the open: the store is not opened on a
// path whose creation is not durable.
func TestNewLocalStorage_DirSyncFailureFailsTheOpen(t *testing.T) {
	syncErr := errors.New("dir sync failed")
	t.Cleanup(fsync.SetForTest(func(string) error { return syncErr }))
	dataDir := filepath.Join(t.TempDir(), "data")
	stg, err := NewLocalStorage(database.BackendFile, dataDir, nil, qrdbconfig.StorageConfig{})
	if stg != nil {
		_ = stg.Close()
	}
	if !errors.Is(err, syncErr) {
		t.Fatalf("NewLocalStorage = %v, want the sync error", err)
	}
}

func wantObjstoreSealed(t *testing.T, err error) {
	t.Helper()
	var sealed *ObjstoreBarrierSealedError
	if !errors.As(err, &sealed) {
		t.Fatalf("NewLocalStorage = %v, want ObjstoreBarrierSealedError", err)
	}
}

// A sealed objstore open through the public entry point refuses before it
// creates the data directory or the node-store lock.
func TestNewLocalStorage_SealedObjstore_FreshPathCreatesNothing(t *testing.T) {
	enc := atrest.New(newObjstoreLSMBarrier(t, true))
	dataDir := filepath.Join(t.TempDir(), "fresh", "data")

	stg, err := NewLocalStorage(database.BackendObjstore, dataDir, enc, qrdbconfig.StorageConfig{})
	if stg != nil {
		_ = stg.Close()
	}
	wantObjstoreSealed(t, err)
	if _, statErr := os.Stat(filepath.Dir(dataDir)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("stat %s after the refusal = %v, want not exist", filepath.Dir(dataDir), statErr)
	}
}

// On a read-only data directory a sealed objstore open reports the sealed
// barrier, not a lock-creation error, and leaves no lock behind.
// chmodDirHeld sets dir's mode through a handle opened on it first, and at
// cleanup puts owner rwx back through the same handle, so t.TempDir can
// remove the tree whatever mode the test left on dir.
func chmodDirHeld(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = d.Chmod(0o700)
		_ = d.Close()
	})
	if err := d.Chmod(mode); err != nil {
		t.Fatal(err)
	}
}

func TestNewLocalStorage_SealedObjstore_ReadOnlyPathReportsSealed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes through the mode bits")
	}
	enc := atrest.New(newObjstoreLSMBarrier(t, true))
	dataDir := t.TempDir()
	chmodDirHeld(t, dataDir, 0o500)

	stg, err := NewLocalStorage(database.BackendObjstore, dataDir, enc, qrdbconfig.StorageConfig{})
	if stg != nil {
		_ = stg.Close()
	}
	wantObjstoreSealed(t, err)
	if _, statErr := os.Stat(filepath.Join(dataDir, nodestore.LockName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("lock after the refusal: stat = %v, want not exist", statErr)
	}
}
