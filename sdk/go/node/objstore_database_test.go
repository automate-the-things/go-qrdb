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

package node

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A seal-enabled standalone node whose first database is pebble reports no
// unencrypted store, and the report stays true: the node's database manager
// refuses an additional objstore database, with or without a barrier of its
// own, so no database writes plaintext to an object provider that neither
// unencryptedAtRest nor the startup warning names.
func TestStandaloneNode_SealedPebbleNodeRefusesAnObjstoreDatabase(t *testing.T) {
	cfg := &qrdbconfig.Config{
		Mode:      "standalone",
		Seal:      qrdbconfig.SealConfig{Enabled: true},
		Databases: []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}},
	}
	require.Empty(t, cfg.EffectiveCapabilities().UnencryptedAtRest, "a sealed pebble node reports no unencrypted store")

	// The node validates an Objstore block's settings, so the refusal below
	// is the seal's, not a missing validator's.
	n := &Node{logger: slog.New(slog.DiscardHandler), objectStorageValidate: acceptSettings}
	dataDir := t.TempDir()
	mgr := n.newStandaloneDatabaseManager(dataDir, cfg)
	mgr.SetCatalog(databasetest.Catalog(dataDir))
	t.Cleanup(func() { _ = mgr.Close() })

	// A database with its own Objstore block lies outside the seal barrier;
	// one with no block is served from the node's provider under the node
	// barrier (TestStandaloneNode_ObjstoreDatabaseServedAfterSealedBootUnseal).
	for _, dbCfg := range []database.DatabaseConfig{
		blockObjstoreDatabase("blobs"),
		{Name: "sealed-blobs", Backend: database.BackendObjstore, Barrier: &database.DatabaseBarrierConfig{Enabled: true}},
	} {
		_, err := mgr.Create(dbCfg)
		require.Errorf(t, err, "Create(%s) is refused", dbCfg.Name)
		if dbCfg.Barrier == nil {
			var sealed *database.SealedNodeBackendError
			require.ErrorAsf(t, err, &sealed, "Create(%s) = %v, want *database.SealedNodeBackendError", dbCfg.Name, err)
		} else {
			var shared *database.SharedStoreBarrierUnsupportedError
			require.ErrorAsf(t, err, &shared, "Create(%s) = %v, want *database.SharedStoreBarrierUnsupportedError", dbCfg.Name, err)
		}
		_, err = mgr.Get(dbCfg.Name)
		require.Errorf(t, err, "the refused %s database is not served", dbCfg.Name)
	}
}

// standaloneObjstoreManager builds an unsealed standalone node's database
// manager with opts applied as the constructor applies them.
func standaloneObjstoreManager(t *testing.T, sealed bool, opts ...NodeOption) *database.Manager {
	t.Helper()
	var o nodeOptions
	for _, opt := range opts {
		opt(&o)
	}
	cfg := &qrdbconfig.Config{
		Mode:      "standalone",
		Seal:      qrdbconfig.SealConfig{Enabled: sealed},
		Databases: []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}},
	}
	n := &Node{logger: slog.New(slog.DiscardHandler), objectStorage: o.objectStorage,
		objectStorageValidate: o.objectStorageValidate, objectStorageNamespace: o.objectStorageNamespace,
		objectStorageCheck: o.objectStorageCheck}
	dataDir := t.TempDir()
	mgr := n.newStandaloneDatabaseManager(dataDir, cfg)
	mgr.SetCatalog(databasetest.Catalog(dataDir))
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// fakeObjectStorage is a database.ObjectStorageOpener over an in-memory store
// that records the databases it opened.
type fakeObjectStorage struct{ opened []string }

func (f *fakeObjectStorage) open(cfg database.DatabaseConfig) (storage.Storage, error) {
	f.opened = append(f.opened, cfg.Name)
	return reclaimableMemory{Storage: memory.NewStorage()}, nil
}

// reclaimableMemory is the fake opener's in-memory store. The factory refuses
// an opener's store that a drop cannot reclaim (storage.Reclaimer), so it
// reclaims by deleting every key it holds.
type reclaimableMemory struct{ storage.Storage }

func (s reclaimableMemory) Reclaim() error {
	keys, err := s.List(nil)
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := s.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

// blockObjstoreDatabase is a backend "objstore" database with an Objstore
// block of its own: the database WithObjectStorage's opener serves. One with
// no block lives in the node's configured provider and opens through the
// manager's ObjstoreOpener instead (row #1862).
func blockObjstoreDatabase(name string) database.DatabaseConfig {
	return database.DatabaseConfig{Name: name, Backend: database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{Provider: "memory"}}
}

// acceptSettings is an ObjectStorageSettingsValidator that refuses nothing.
func acceptSettings(map[string]string) error { return nil }

// namespaceByName is an ObjectStorageNamespacer that gives each database a
// namespace of its own.
func namespaceByName(cfg database.DatabaseConfig) (string, error) {
	return cfg.Objstore.Provider + ":" + cfg.Name, nil
}

func TestStandaloneNode_WithObjectStorageOpensAnObjstoreDatabase(t *testing.T) {
	fake := &fakeObjectStorage{}
	mgr := standaloneObjstoreManager(t, false, WithObjectStorage(fake.open),
		WithObjectStorageValidator(acceptSettings), WithObjectStorageNamespace(namespaceByName))
	_, err := mgr.Create(blockObjstoreDatabase("blobs"))
	require.NoError(t, err)
	require.Equal(t, []string{"blobs"}, fake.opened, "the node's opener opened the database")
	_, err = mgr.Get("blobs")
	require.NoError(t, err, "the objstore database is served")
}

func TestStandaloneNode_WithoutObjectStorageRefusesAnObjstoreDatabase(t *testing.T) {
	mgr := standaloneObjstoreManager(t, false)
	_, err := mgr.Create(blockObjstoreDatabase("blobs"))
	var notWired *database.ObjectStorageNotWiredError
	require.ErrorAsf(t, err, &notWired, "Create(blobs) = %v, want *database.ObjectStorageNotWiredError", err)
	_, err = mgr.Get("blobs")
	require.Error(t, err, "the refused objstore database is not served")
}

func TestStandaloneNode_SealedNodeWithObjectStorageStillRefuses(t *testing.T) {
	fake := &fakeObjectStorage{}
	mgr := standaloneObjstoreManager(t, true, WithObjectStorage(fake.open),
		WithObjectStorageValidator(acceptSettings), WithObjectStorageNamespace(namespaceByName))
	_, err := mgr.Create(blockObjstoreDatabase("blobs"))
	var sealed *database.SealedNodeBackendError
	require.ErrorAsf(t, err, &sealed, "Create(blobs) = %v, want *database.SealedNodeBackendError", err)
	require.Empty(t, fake.opened, "a sealed node never reaches the opener")
}
