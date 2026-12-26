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
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// openStoreRootForTest makes root (with its parents) and opens it as the
// drop opens a store root.
func openStoreRootForTest(t *testing.T, root string) *os.Root {
	t.Helper()
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatalf("MkdirAll(%q): %v", root, err)
	}
	dir, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("OpenRoot(%q): %v", root, err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return dir
}

// madeRecordFor is the record a create that made root leaves: Made, with
// root's device and inode, and token as the marker's content.
func madeRecordFor(t *testing.T, root, token string) storeRootRecord {
	t.Helper()
	fi, err := os.Stat(root)
	if err != nil {
		t.Fatalf("Stat(%q): %v", root, err)
	}
	dev, ino, known := fileIdentity(fi)
	if !known {
		t.Skip("this platform reports no directory identity")
	}
	return storeRootRecord{Made: true, Token: token, Dev: dev, Ino: ino}
}

// An unrecorded root that is empty holds nothing to prove: the drop may
// remove it.
func TestOwnOpenedRoot_UnrecordedEmptyRootIsOwned(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	dir := openStoreRootForTest(t, root)
	if err := ownOpenedRoot(root, storeRootRecord{}, false, dir); err != nil {
		t.Fatalf("ownOpenedRoot(empty, unrecorded) = %v, want nil", err)
	}
}

// An unrecorded root inside the database's own directory that holds entries
// is not proven the database's either: another store may have been put at
// its path, and its marker would name that store's objects (round 8
// finding 1 of go-qrdb#923).
func TestOwnOpenedRoot_UnrecordedRootInsideTheDatabaseDirIsUnproven(t *testing.T) {
	dbDir := t.TempDir()
	root := filepath.Join(dbDir, "store")
	dir := openStoreRootForTest(t, root)
	if err := os.WriteFile(filepath.Join(root, "000001.sst"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	var unproven *StoreRootUnprovenError
	if err := ownOpenedRoot(root, storeRootRecord{}, false, dir); !errors.As(err, &unproven) || unproven.Root != root {
		t.Fatalf("ownOpenedRoot(inside dbDir) = %v, want *StoreRootUnprovenError", err)
	}
}

// A database whose default root has no record (made before roots were
// recorded) and whose default path now holds another store, marker and
// all, gets no handle to that store: the drop is refused and the other
// store's files stay (round 8 finding 1 of go-qrdb#923).
func TestOpenOwnStoreRoot_ReplacedUnrecordedDefaultRootIsRefused(t *testing.T) {
	dbDir := t.TempDir()
	root := filepath.Join(dbDir, "data")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	foreign := map[string]string{storeRootMarker: "other-store-token", "instance": "other-store"}
	for n, body := range foreign {
		if err := os.WriteFile(filepath.Join(root, n), []byte(body), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}
	dir, err := openOwnStoreRoot(dbDir, root)
	if dir != nil {
		_ = dir.Close()
	}
	var unproven *StoreRootUnprovenError
	if !errors.As(err, &unproven) || unproven.Root != root {
		t.Fatalf("openOwnStoreRoot(replaced default root) = %v, want *StoreRootUnprovenError", err)
	}
	for n, body := range foreign {
		got, rerr := os.ReadFile(filepath.Join(root, n))
		if rerr != nil || string(got) != body {
			t.Fatalf("foreign %s = %q, %v; want it kept", n, got, rerr)
		}
	}
}

// An unrecorded root outside the database's directory that holds entries, or
// a recorded one the create did not make, is not proven the database's: the
// drop is refused with the count of what it holds.
func TestOwnOpenedRoot_UnprovenRootOutsideTheDatabaseDirIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rec      storeRootRecord
		recorded bool
	}{
		{name: "unrecorded", recorded: false},
		{name: "recorded but not made", rec: storeRootRecord{Adopted: "/elsewhere"}, recorded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "operator-dir")
			dir := openStoreRootForTest(t, root)
			for _, n := range []string{"a", "b"} {
				if err := os.WriteFile(filepath.Join(root, n), []byte(n), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			}
			err := ownOpenedRoot(root, tc.rec, tc.recorded, dir)
			var unproven *StoreRootUnprovenError
			if !errors.As(err, &unproven) || unproven.Root != root || unproven.Entries != 2 {
				t.Fatalf("ownOpenedRoot = %v, want *StoreRootUnprovenError{%q, 2}", err, root)
			}
			if msg := err.Error(); !strings.Contains(msg, strconv.Quote(root)) || !strings.Contains(msg, "holds 2 entries") {
				t.Fatalf("error text %q names neither the root nor its entries", msg)
			}
			for _, n := range []string{"a", "b"} {
				if _, serr := os.Stat(filepath.Join(root, n)); serr != nil {
					t.Fatalf("the refused root lost %q: %v", n, serr)
				}
			}
		})
	}
}

// A directory put at the root's path after the drop opened the root is not
// the one it opened: the drop is refused as swapped.
func TestOwnOpenedRoot_DirectoryRenamedIntoPlaceIsSwapped(t *testing.T) {
	dbDir := t.TempDir()
	root := filepath.Join(dbDir, "store")
	dir := openStoreRootForTest(t, root)
	if err := os.Rename(root, filepath.Join(dbDir, "moved")); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	err := ownOpenedRoot(root, storeRootRecord{}, false, dir)
	var swapped *StoreRootSwappedError
	if !errors.As(err, &swapped) || swapped.Root != root || !swapped.Replaced {
		t.Fatalf("ownOpenedRoot = %v, want *StoreRootSwappedError{Root: %q, Replaced: true}", err, root)
	}
}

// A root whose path is gone once it was opened cannot be checked: the drop
// is refused with the cause, not let through.
func TestOwnOpenedRoot_RootPathGoneIsRefused(t *testing.T) {
	dbDir := t.TempDir()
	root := filepath.Join(dbDir, "store")
	dir := openStoreRootForTest(t, root)
	if err := os.Rename(root, filepath.Join(dbDir, "moved")); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	err := ownOpenedRoot(root, storeRootRecord{}, false, dir)
	if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), strconv.Quote(root)) {
		t.Fatalf("ownOpenedRoot = %v, want a not-exist error naming %q", err, root)
	}
}

// A made root without its marker is the create's only while it is still the
// directory the record names (device and inode); a marker that is not a
// regular file is no marker.
func TestOwnOpenedRoot_UnmarkedMadeRootIsJudgedByIdentity(t *testing.T) {
	for _, tc := range []struct {
		name      string
		markerDir bool
		otherIno  bool
		wantOwned bool
	}{
		{name: "same directory", wantOwned: true},
		{name: "same directory, marker is a directory", markerDir: true, wantOwned: true},
		{name: "another directory", otherIno: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := t.TempDir()
			root := filepath.Join(dbDir, "store")
			dir := openStoreRootForTest(t, root)
			if tc.markerDir {
				if err := os.Mkdir(filepath.Join(root, storeRootMarker), 0o700); err != nil {
					t.Fatalf("Mkdir marker: %v", err)
				}
			}
			rec := madeRecordFor(t, root, "token-1")
			if tc.otherIno {
				rec.Ino++
			}
			err := ownOpenedRoot(root, rec, true, dir)
			if tc.wantOwned {
				if err != nil {
					t.Fatalf("ownOpenedRoot = %v, want nil", err)
				}
				return
			}
			var swapped *StoreRootSwappedError
			if !errors.As(err, &swapped) || swapped.Root != root || !swapped.Replaced {
				t.Fatalf("ownOpenedRoot = %v, want *StoreRootSwappedError{Root: %q, Replaced: true}", err, root)
			}
		})
	}
}

// A made root's marker must hold the record's token: another token is
// another create's root, even at the same inode.
func TestOwnOpenedRoot_MarkerTokenMustMatchTheRecord(t *testing.T) {
	for _, tc := range []struct {
		name      string
		marker    string
		wantOwned bool
	}{
		{name: "the record's token", marker: "token-1", wantOwned: true},
		{name: "another token", marker: "token-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbDir := t.TempDir()
			root := filepath.Join(dbDir, "store")
			dir := openStoreRootForTest(t, root)
			if err := os.WriteFile(filepath.Join(root, storeRootMarker), []byte(tc.marker), 0o600); err != nil {
				t.Fatalf("WriteFile marker: %v", err)
			}
			rec := madeRecordFor(t, root, "token-1")
			err := ownOpenedRoot(root, rec, true, dir)
			if tc.wantOwned {
				if err != nil {
					t.Fatalf("ownOpenedRoot = %v, want nil", err)
				}
				return
			}
			var swapped *StoreRootSwappedError
			if !errors.As(err, &swapped) || swapped.Root != root {
				t.Fatalf("ownOpenedRoot = %v, want *StoreRootSwappedError{Root: %q}", err, root)
			}
		})
	}
}

// removeEmptyDir removes an empty root and keeps one that holds an entry.
func TestRemoveEmptyDir_KeepsARootThatHoldsAnEntry(t *testing.T) {
	parent := t.TempDir()
	full := filepath.Join(parent, "full")
	if err := os.Mkdir(full, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(full, "keep"), []byte("k"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := removeEmptyDir(full); err != nil {
		t.Fatalf("removeEmptyDir(non-empty) = %v, want nil", err)
	}
	if _, err := os.Stat(filepath.Join(full, "keep")); err != nil {
		t.Fatalf("removeEmptyDir removed a root that held an entry: %v", err)
	}

	empty := filepath.Join(parent, "empty")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := removeEmptyDir(empty); err != nil {
		t.Fatalf("removeEmptyDir(empty) = %v, want nil", err)
	}
	if _, err := os.Stat(empty); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("removeEmptyDir left the empty root: Stat = %v", err)
	}
}

// SetEtcdObserver tells a newly registered observer of every open database
// that enables etcd and of no other; the observer's failure is logged; nil
// unregisters it.
func TestSetEtcdObserver_ReportsOpenEtcdDatabasesAndUnregisters(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	m := newCatalogManager(logger, t.TempDir())
	m.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = m.Close() })

	const etcdName, plainName = "etcd-observed-db", "plain-db"
	if _, err := m.Create(DatabaseConfig{
		Name:     etcdName,
		Backend:  BackendRaft,
		Protocol: ProtocolConfig{Etcd: &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"}},
	}); err != nil {
		t.Fatalf("Create(%s): %v", etcdName, err)
	}
	if _, err := m.Create(validMemoryConfig(plainName)); err != nil {
		t.Fatalf("Create(%s): %v", plainName, err)
	}

	var mu sync.Mutex
	var seen []string
	m.SetEtcdObserver(func(_, name string, cfg *EtcdConfig) error {
		mu.Lock()
		defer mu.Unlock()
		if cfg == nil || !cfg.Enabled {
			t.Errorf("observer told of %s with etcd %+v, want enabled", name, cfg)
		}
		seen = append(seen, name)
		return errors.New("listener refused")
	})
	mu.Lock()
	got := append([]string(nil), seen...)
	mu.Unlock()
	if len(got) != 1 || got[0] != etcdName {
		t.Fatalf("observer saw %v, want [%s]", got, etcdName)
	}
	if out := logs.String(); !strings.Contains(out, "listener refused") || !strings.Contains(out, etcdName) {
		t.Fatalf("the observer's failure was not logged with the database: %q", out)
	}

	m.SetEtcdObserver(nil)
	if err := m.notifyEtcd("", etcdName, nil); err != nil {
		t.Fatalf("notifyEtcd after unregister = %v, want nil", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 1 {
		t.Fatalf("an unregistered observer was called: %v", seen)
	}
}
