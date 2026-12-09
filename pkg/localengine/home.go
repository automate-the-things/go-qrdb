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

package localengine

import (
	"path/filepath"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/util/filelock"
)

// HomeBackend is the store backend of a tenant home on a node whose own store
// is nodeBackend: memory on a memory node, Pebble on every persistent one
// (pebble, file, objstore). An objstore-backed tenant store is not built here.
func HomeBackend(nodeBackend database.BackendType) (database.BackendType, error) {
	switch nodeBackend {
	case database.BackendMemory:
		return database.BackendMemory, nil
	case database.BackendPebble, database.BackendFile, database.BackendObjstore:
		return database.BackendPebble, nil
	default:
		return "", &UnsupportedLocalBackendError{Backend: nodeBackend}
	}
}

// NewHomeStorage opens one tenant home's store in homeDir, under enc (the
// tenant barrier's encryptor), on a node whose own store is nodeBackend. It is
// NewStorage with the per-home bounds: a 4 MiB memtable with at most two
// memtables, HomeMaxOpenFiles table files and one concurrent compaction,
// reading through cache (the node-wide block cache; nil gives the store its
// own). storage.wal_dir is never applied: the WAL is inside homeDir. The
// directory carries its own node-store lock and backend check, so a home
// directory holding another backend's store is refused like a node's.
func NewHomeStorage(nodeBackend database.BackendType, homeDir string, enc *atrest.Encryptor, cache *pebble.Cache) (storage.Storage, error) {
	backendType, err := HomeBackend(nodeBackend)
	if err != nil {
		return nil, err
	}
	if backendType == database.BackendMemory {
		return memory.NewStorage(), nil
	}
	if homeDir == "" {
		return nil, &LocalStorageError{Backend: backendType, Err: &nodestore.NoDataDirError{Backend: backendType}}
	}
	if err := CheckNodeStoreBackend(homeDir, backendType); err != nil {
		return nil, err
	}
	if err := mkdirAllDurable(homeDir); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	lock, err := filelock.Open(filepath.Join(homeDir, nodestore.LockName))
	if err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	defer func() { _ = lock.Close() }()
	if err := lock.Lock(); err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	if err := CheckNodeStoreBackend(homeDir, backendType); err != nil {
		return nil, err
	}
	stg, err := pebbleStorage.New(HomePebbleConfig(filepath.Join(homeDir, "pebble"), enc, cache))
	if err != nil {
		return nil, &LocalStorageError{Backend: backendType, Err: err}
	}
	return stg, nil
}

// HomePebbleConfig is the Pebble configuration of a tenant home's data store
// in dir: the per-home bounds, the shared cache and enc's file wrapping. No
// WAL directory is set, so the WAL stays inside dir.
func HomePebbleConfig(dir string, enc *atrest.Encryptor, cache *pebble.Cache) *pebbleStorage.Config {
	cfg := pebbleStorage.DefaultConfig(dir)
	cfg.MemTableSize = HomeMemTableSize
	cfg.MemTableStopWritesThreshold = 2
	cfg.MaxOpenFiles = HomeMaxOpenFiles
	cfg.MaxConcurrentCompactions = 1
	cfg.Cache = cache
	cfg.WALDir = ""
	if enc.Enabled() {
		cfg.FS = pebbleStorage.WrapVFS(nil, enc.Wrap)
	}
	return cfg
}
