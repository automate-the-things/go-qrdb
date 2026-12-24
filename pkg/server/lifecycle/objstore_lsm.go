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
	"context"
	"errors"
	"path/filepath"
	"sync"

	"github.com/cockroachdb/pebble/v2/objstorage/remote"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble/remotelsm"
)

// objstoreLSMPrefix is the object-name prefix the LSM store's SSTables live
// under. A dedicated object store holds one owning instance, the dedication
// rule the flat engine's New states, so the prefix is a constant
// (object-storage-lsm OS-3 A).
const objstoreLSMPrefix = "lsm"

// objstoreLSMLocator names the shared storage the Pebble engine places its
// SSTables in; one store per instance, so one constant locator.
const objstoreLSMLocator remote.Locator = "qrdb"

// objstoreLSMDir is the directory under the data dir holding the LSM store's
// local Pebble state (WAL, MANIFEST, QRDB-CREATORID). It is distinct from the
// pebble backend's "pebble" and the local provider's default "objstore".
const objstoreLSMDir = nodestore.ObjstoreLSMDir

// objstoreLSMCacheDir is the directory under the data dir holding the local
// object cache (objstore.CachedRemote, OS-6 A interim): one file per fetched
// or created SSTable, as stored (sealed when the barrier is on). It is a
// sibling of objstoreLSMDir so Pebble never sees foreign files in its dir.
const objstoreLSMCacheDir = "objstore-lsm-cache"

// openObjstoreProvider opens the go-objstore store openObjstoreStore builds
// on; a test replaces it to observe the store's Close.
var openObjstoreProvider = objstore.OpenStore

// newObjstoreLSMStorage opens the Pebble engine over the configured object
// store (object-storage-lsm): the store is resolved by objstore.OpenStore
// (archive tiers refused), refused unless it is empty or already carries the
// LSM format marker, and handed to Pebble as shared storage under
// objstoreLSMPrefix, encrypted object by object with the at-rest barrier when
// the barrier is on. Every new SSTable is created on the shared store; the
// WAL and MANIFEST stay in <dataDir>/objstore-lsm, encrypted by the same
// barrier through the local VFS. A sealed barrier fails closed before any
// store is opened or file created.
//
// Reads go through the local object cache in <dataDir>/objstore-lsm-cache
// (objstore.CachedRemote, OS-6 A interim), below the encrypting wrapper so it
// holds only the stored bytes: each SSTable is fetched from the store at most
// once, and a freshly created one is written through and never fetched.
//
// NewLocalStorage's objstore case calls it. The returned storage does not
// close the go-objstore store; a failed open closes the store it opened
// (objstore.CloseStore). The local object cache it builds is closed on any
// failure after it is built and by the returned storage's Close: Pebble
// never closes a remote.Storage it is given.
func newObjstoreLSMStorage(dataDir string, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig) (*objstoreLSMStorage, error) {
	return openObjstoreLSM(objstoreLSMLayout{
		prefix:      objstoreLSMPrefix,
		localDir:    dataDir,
		providerDir: dataDir,
		claimOwner:  objstore.NodeStoreOwner,
	}, enc, storageCfg)
}

// objstoreLSMLayout places one objstore LSM store: the node's store, or one
// database's store (DatabaseObjstoreOpener).
type objstoreLSMLayout struct {
	// prefix is the bucket prefix the store's SSTables live under.
	prefix string
	// localDir holds the store's local Pebble directory (objstoreLSMDir)
	// and its object cache (objstoreLSMCacheDir).
	localDir string
	// providerDir is the directory the local provider's bucket defaults
	// under when the configuration names no path: the node data directory.
	providerDir string
	// claimOwner is the owner the store claims its namespace for
	// (objstore.NodeStoreOwner for the node's store), or empty to claim
	// nothing: a database store under its own prefix of the node's
	// namespace.
	claimOwner string
}

// openObjstoreStore opens the node's configured go-objstore store, the
// local provider defaulting under providerDir. Archive tiers are refused.
func openObjstoreStore(storageCfg qrdbconfig.StorageConfig, providerDir string) (objstore.Store, error) {
	objCfg := storageCfg.Objstore
	provider, settings := resolveObjstoreSettings(objCfg, providerDir)
	return openObjstoreProvider(provider, settings, objstoreCredentialOption(objCfg))
}

// openObjstoreLSM is newObjstoreLSMStorage over an explicit layout.
func openObjstoreLSM(layout objstoreLSMLayout, enc *atrest.Encryptor, storageCfg qrdbconfig.StorageConfig, opts ...pebbleStorage.Option) (*objstoreLSMStorage, error) {
	if enc.Enabled() && enc.Barrier().IsSealed() {
		return nil, &ObjstoreBarrierSealedError{}
	}
	store, err := openObjstoreStore(storageCfg, layout.providerDir)
	if err != nil {
		return nil, err
	}
	if err := objstore.EnsureLSMFormat(context.Background(), store); err != nil {
		return nil, errors.Join(err, objstore.CloseStore(store))
	}
	// The node owns its store's namespace: no database with an Objstore
	// block of its own is opened onto the node's bucket or path. The claim
	// follows the format check, which refuses a non-empty namespace without
	// its marker. A database store in the node's provider (row #1862) lives
	// under its own prefix of that namespace and claims nothing.
	var claim *objstore.NamespaceClaim
	if layout.claimOwner != "" {
		provider, settings := resolveObjstoreSettings(storageCfg.Objstore, layout.providerDir)
		claim, err = objstore.ClaimNamespace(provider, settings, store, layout.claimOwner)
		if err != nil {
			return nil, errors.Join(err, objstore.CloseStore(store))
		}
	}
	var shared remote.Storage
	rs, err := objstore.NewRemote(store, layout.prefix)
	if err != nil {
		claim.Release()
		return nil, errors.Join(err, objstore.CloseStore(store))
	}
	cached, err := objstore.NewCachedRemote(rs, filepath.Join(layout.localDir, objstoreLSMCacheDir))
	if err != nil {
		claim.Release()
		return nil, errors.Join(err, objstore.CloseStore(store))
	}
	shared = cached
	if enc.Enabled() {
		encrypted, err := objstore.NewEncryptedRemote(cached, enc.Barrier())
		if err != nil {
			claim.Release()
			return nil, errors.Join(err, cached.Close(), objstore.CloseStore(store))
		}
		shared = encrypted
	}
	cfg := localPebbleConfig(filepath.Join(layout.localDir, objstoreLSMDir), enc, storageCfg)
	stg, err := pebbleStorage.New(cfg, append(opts, remotelsm.WithRemote(shared, objstoreLSMLocator, remote.CreateOnSharedAll))...)
	if err != nil {
		claim.Release()
		return nil, errors.Join(err, cached.Close(), objstore.CloseStore(store))
	}
	return &objstoreLSMStorage{PebbleStorage: stg, cache: cached, claim: claim, store: store}, nil
}

// objstoreLSMStorage is the object-storage-lsm engine: the Pebble storage
// plus the local object cache under it, which its Close releases after the
// storage.
type objstoreLSMStorage struct {
	*pebbleStorage.PebbleStorage
	cache *objstore.CachedRemote
	// claim is the node's owner claim on the store's namespace
	// (NodeStoreOwner), released on Close.
	claim *objstore.NamespaceClaim
	// store is the provider client the cache reads and writes through,
	// closed (objstore.CloseStore) once the storage and the cache have
	// finished with it, so a reopened store does not leak one per open.
	store     objstore.Store
	storeOnce sync.Once
	storeErr  error
}

// Close closes the Pebble storage, then the object cache (its directory
// lock and root), releases the namespace claim, then closes the provider
// client. Each step is idempotent, so a second Close is a no-op.
func (s *objstoreLSMStorage) Close() error {
	err := errors.Join(s.PebbleStorage.Close(), s.cache.Close())
	s.claim.Release()
	s.storeOnce.Do(func() {
		if s.store != nil {
			s.storeErr = objstore.CloseStore(s.store)
		}
	})
	return errors.Join(err, s.storeErr)
}
