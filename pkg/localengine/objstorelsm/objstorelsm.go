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

// Package objstorelsm is the objstore node store (object-storage-lsm): the
// Pebble engine with its SSTables in the configured object store. It
// registers its opener with pkg/localengine when it is linked, so
// localengine.NewStorage serves database.BackendObjstore only in binaries
// that import it (pkg/server/lifecycle does); a lean embedder that never
// links it compiles no object-store client.
package objstorelsm

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/cockroachdb/pebble/v2/objstorage/remote"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble/remotelsm"
)

func init() {
	localengine.RegisterObjstoreOpener(openNodeStore)
}

// Prefix is the object-name prefix the LSM store's SSTables live under. A
// dedicated object store holds one owning instance, the dedication rule the
// flat engine's New states, so the prefix is a constant (object-storage-lsm
// OS-3 A).
const Prefix = "lsm"

// locator names the shared storage the Pebble engine places its SSTables in;
// one store per instance, so one constant locator.
const locator remote.Locator = "qrdb"

// Dir is the directory under the data dir holding the LSM store's local
// Pebble state (WAL, MANIFEST, QRDB-CREATORID). It is distinct from the
// pebble backend's "pebble" and the local provider's default "objstore".
const Dir = nodestore.ObjstoreLSMDir

// CacheDir is the directory under the data dir holding the local object
// cache (objstore.CachedRemote, OS-6 A interim): one file per fetched or
// created SSTable, as stored (sealed when the barrier is on). It is a sibling
// of Dir so Pebble never sees foreign files in its dir.
const CacheDir = "objstore-lsm-cache"

// openNodeStore opens the node's objstore store in dataDir: Open with the
// node layout (Prefix, local state and provider default both under dataDir).
// localengine.NewStorage's objstore case calls it after its checks.
func openNodeStore(dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (storage.Storage, error) {
	return Open(Layout{
		Prefix:      Prefix,
		LocalDir:    dataDir,
		ProviderDir: dataDir,
	}, enc, storageCfg)
}

// Layout places one objstore LSM store: the node's store, or one database's
// store (DatabaseObjstoreOpener).
type Layout struct {
	// Prefix is the bucket prefix the store's SSTables live under.
	Prefix string
	// LocalDir holds the store's local Pebble directory (Dir) and its
	// object cache (CacheDir).
	LocalDir string
	// ProviderDir is the directory the local provider's bucket defaults
	// under when the configuration names no path: the node data directory.
	ProviderDir string
}

// OpenStore opens the node's configured go-objstore store, the local
// provider defaulting under providerDir. Archive tiers are refused.
func OpenStore(storageCfg qrdbconfig.StorageConfig, providerDir string) (objstore.Store, error) {
	objCfg := storageCfg.Objstore
	provider, settings := localengine.ObjstoreSettings(objCfg, providerDir)
	return objstore.OpenStore(provider, settings, objstore.WithCredentialFiles(objstore.CredentialFiles{
		KeyFile:    objCfg.Credentials.KeyFile,
		SecretFile: objCfg.Credentials.SecretFile,
	}))
}

// Open opens the Pebble engine over the configured object store placed by
// layout: the store is resolved by OpenStore (archive tiers refused), refused
// unless it is empty or already carries the LSM format marker, and handed to
// Pebble as shared storage under layout.Prefix, encrypted object by object
// with the at-rest barrier when the barrier is on. Every new SSTable is
// created on the shared store; the WAL and MANIFEST stay in
// <LocalDir>/objstore-lsm, encrypted by the same barrier through the local
// VFS. A sealed barrier fails closed (*localengine.ObjstoreBarrierSealedError)
// before any store is opened or file created.
//
// Reads go through the local object cache in <LocalDir>/objstore-lsm-cache
// (objstore.CachedRemote, OS-6 A interim), below the encrypting wrapper so it
// holds only the stored bytes: each SSTable is fetched from the store at most
// once, and a freshly created one is written through and never fetched.
//
// Neither it nor the returned storage closes the go-objstore store. The local
// object cache it builds is closed on any failure after it is built and by
// the returned storage's Close: Pebble never closes a remote.Storage it is
// given.
func Open(layout Layout, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (*Storage, error) {
	if enc.Enabled() && enc.Barrier().IsSealed() {
		return nil, &localengine.ObjstoreBarrierSealedError{}
	}
	store, err := OpenStore(storageCfg, layout.ProviderDir)
	if err != nil {
		return nil, err
	}
	if err := objstore.EnsureLSMFormat(context.Background(), store); err != nil {
		return nil, err
	}
	var shared remote.Storage
	rs, err := objstore.NewRemote(store, layout.Prefix)
	if err != nil {
		return nil, err
	}
	cached, err := objstore.NewCachedRemote(rs, filepath.Join(layout.LocalDir, CacheDir))
	if err != nil {
		return nil, err
	}
	shared = cached
	if enc.Enabled() {
		encrypted, err := objstore.NewEncryptedRemote(cached, enc.Barrier())
		if err != nil {
			return nil, errors.Join(err, cached.Close())
		}
		shared = encrypted
	}
	cfg := localengine.PebbleConfig(filepath.Join(layout.LocalDir, Dir), enc, storageCfg)
	stg, err := pebbleStorage.New(cfg, remotelsm.WithRemote(shared, locator, remote.CreateOnSharedAll))
	if err != nil {
		return nil, errors.Join(err, cached.Close())
	}
	return &Storage{PebbleStorage: stg, cache: cached}, nil
}

// Storage is the object-storage-lsm engine: the Pebble storage plus the local
// object cache under it, which its Close releases after the storage.
type Storage struct {
	*pebbleStorage.PebbleStorage
	cache *objstore.CachedRemote
}

// Close closes the Pebble storage, then the object cache (its directory
// lock and root). Both are idempotent, so a second Close is a no-op.
func (s *Storage) Close() error {
	return errors.Join(s.PebbleStorage.Close(), s.cache.Close())
}

// NodeStoreBackend names the objstore node store's backend, which its type
// (a Pebble store over a bucket) does not (nodestore.BackendOf).
func (s *Storage) NodeStoreBackend() database.BackendType {
	return database.BackendObjstore
}
