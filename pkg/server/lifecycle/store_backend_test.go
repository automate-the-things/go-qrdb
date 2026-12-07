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

package lifecycle_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// nodeStoreRoot names the directory under the data directory each persistent
// backend's node store is created in.
var nodeStoreRoot = map[database.BackendType]string{
	database.BackendFile:     "file",
	database.BackendPebble:   "pebble",
	database.BackendObjstore: "objstore-lsm",
}

// writeNodeStore opens backend's node store on dataDir through
// NewLocalStorage, writes key=value and closes it.
func writeNodeStore(t *testing.T, backend database.BackendType, dataDir string, key, value []byte) {
	t.Helper()
	stg, err := lifecycle.NewLocalStorage(backend, dataDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage(%s): %v", backend, err)
	}
	if err := stg.Set(key, value); err != nil {
		_ = stg.Close()
		t.Fatalf("Set on %s: %v", backend, err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close %s: %v", backend, err)
	}
}

// wantMismatch asserts err is a *StoreBackendMismatchError naming dataDir,
// found and configured.
func wantMismatch(t *testing.T, err error, dataDir string, found, configured database.BackendType) {
	t.Helper()
	var mm *lifecycle.StoreBackendMismatchError
	if !errors.As(err, &mm) {
		t.Fatalf("err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	}
	if mm.DataDir != dataDir || mm.Found != found || mm.Configured != configured {
		t.Fatalf("mismatch = %+v, want {DataDir:%s Found:%s Configured:%s}", mm, dataDir, found, configured)
	}
}

// TestNewLocalStorage_RefusesOtherBackendStore proves invariant S1 on
// NewLocalStorage: a data directory that holds a node store of one backend
// is never served as a fresh store of another; the refusal comes before the
// other backend's root is created, and the existing store stays readable.
func TestNewLocalStorage_RefusesOtherBackendStore(t *testing.T) {
	persistent := []database.BackendType{database.BackendFile, database.BackendPebble, database.BackendObjstore}
	key, value := []byte("s1-key"), []byte("s1-value")

	for _, first := range persistent {
		for _, second := range persistent {
			if first == second {
				continue
			}
			t.Run(string(first)+"_then_"+string(second), func(t *testing.T) {
				dataDir := t.TempDir()
				writeNodeStore(t, first, dataDir, key, value)

				stg, err := lifecycle.NewLocalStorage(second, dataDir, nil, qrdbconfig.StorageConfig{})
				if err == nil {
					_ = stg.Close()
				}
				wantMismatch(t, err, dataDir, first, second)
				if _, statErr := os.Stat(filepath.Join(dataDir, nodeStoreRoot[second])); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("%s root after the refusal: stat err = %v, want not exist", second, statErr)
				}

				again, err := lifecycle.NewLocalStorage(first, dataDir, nil, qrdbconfig.StorageConfig{})
				if err != nil {
					t.Fatalf("reopen %s: %v", first, err)
				}
				defer func() { _ = again.Close() }()
				got, err := again.Get(key)
				if err != nil || string(got) != string(value) {
					t.Fatalf("reopen %s: Get = %q, %v; want %q", first, got, err, value)
				}
			})
		}
	}

	for _, held := range persistent {
		t.Run("memory_over_"+string(held), func(t *testing.T) {
			dataDir := t.TempDir()
			writeNodeStore(t, held, dataDir, key, value)
			stg, err := lifecycle.NewLocalStorage(database.BackendMemory, dataDir, nil, qrdbconfig.StorageConfig{})
			if err == nil {
				_ = stg.Close()
			}
			wantMismatch(t, err, dataDir, held, database.BackendMemory)
		})
	}

	t.Run("empty_root_of_another_backend_does_not_refuse", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dataDir, "file"), 0o700); err != nil {
			t.Fatal(err)
		}
		writeNodeStore(t, database.BackendPebble, dataDir, key, value)
	})

	for _, same := range persistent {
		t.Run("same_backend_reopens_"+string(same), func(t *testing.T) {
			dataDir := t.TempDir()
			writeNodeStore(t, same, dataDir, key, value)
			writeNodeStore(t, same, dataDir, key, value)
		})
	}

	t.Run("objstore_default_bucket_alone_is_objstore", func(t *testing.T) {
		dataDir := t.TempDir()
		bucket := filepath.Join(dataDir, "objstore")
		if err := os.MkdirAll(bucket, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bucket, "000001.sst"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
		if err == nil {
			_ = stg.Close()
		}
		wantMismatch(t, err, dataDir, database.BackendObjstore, database.BackendPebble)
	})
}

// TestNewLocalStorage_RefusesADanglingStoreRoot: another backend's store
// root that is a symlink to an unavailable target (an unmounted volume) may
// hold a store, so the configured backend is refused and not created beside
// it. Standalone only: a raft node's store is chosen by its state machine,
// not by these roots.
func TestNewLocalStorage_RefusesADanglingStoreRoot(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.Symlink(filepath.Join(t.TempDir(), "unmounted", "file"), filepath.Join(dataDir, "file")); err != nil {
		t.Fatal(err)
	}
	stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	if err == nil {
		_ = stg.Close()
	}
	var ure *nodestore.UnresolvedRootError
	if !errors.As(err, &ure) || ure.Path != filepath.Join(dataDir, "file") {
		t.Fatalf("NewLocalStorage(pebble) over a dangling file root = %v; want a *nodestore.UnresolvedRootError naming it", err)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, nodeStoreRoot[database.BackendPebble])); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("pebble root after the refusal: stat err = %v, want not exist", statErr)
	}
}

// TestCheckNodeStoreBackend_EmptyDataDirHoldsNoStore: an ephemeral node has
// no data directory and nothing to refuse.
func TestCheckNodeStoreBackend_EmptyDataDirHoldsNoStore(t *testing.T) {
	if err := lifecycle.CheckNodeStoreBackend("", database.BackendMemory); err != nil {
		t.Fatalf("CheckNodeStoreBackend(\"\", memory) = %v, want nil", err)
	}
}
