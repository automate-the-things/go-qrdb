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

package database

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// fakeObjstoreOpener is an ObjstoreOpener over in-memory stores that records
// every call, in order, in events.
type fakeObjstoreOpener struct {
	mu         sync.Mutex
	events     []string
	opened     []ObjstoreStore
	destroyed  []ObjstoreStore
	openErr    error
	destroyErr error
	// onDestroy runs inside Destroy, before it returns.
	onDestroy func(s ObjstoreStore)
}

type closeRecordingStore struct {
	storage.Storage
	o *fakeObjstoreOpener
}

func (s *closeRecordingStore) Close() error {
	s.o.record("close")
	return s.Storage.Close()
}

func (o *fakeObjstoreOpener) record(event string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, event)
}

func (o *fakeObjstoreOpener) Open(s ObjstoreStore) (storage.Storage, error) {
	o.record("open")
	o.mu.Lock()
	o.opened = append(o.opened, s)
	o.mu.Unlock()
	if o.openErr != nil {
		return nil, o.openErr
	}
	return &closeRecordingStore{Storage: memory.NewStorage(), o: o}, nil
}

func (o *fakeObjstoreOpener) Destroy(_ context.Context, s ObjstoreStore) error {
	o.record("destroy")
	o.mu.Lock()
	o.destroyed = append(o.destroyed, s)
	err := o.destroyErr
	hook := o.onDestroy
	o.mu.Unlock()
	if hook != nil {
		hook(s)
	}
	return err
}

func (o *fakeObjstoreOpener) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.events...)
}

// objstoreConfig is a node-scoped (no tenant) objstore database, so Drop
// reaches it by name.
func objstoreConfig(name string) DatabaseConfig {
	return DatabaseConfig{Name: name, Backend: BackendObjstore}
}

func TestOpenStorage_Objstore_UsesTheOpener(t *testing.T) {
	opener := &fakeObjstoreOpener{}
	dataDir := t.TempDir()
	store, err := openStorage(objstoreConfig("orders"), dataDir, nil, opener)
	require.NoError(t, err)
	require.IsType(t, &closeRecordingStore{}, store)
	require.Equal(t, []ObjstoreStore{{TenantID: "", Name: "orders", DataDir: dataDir}}, opener.opened)
	require.NoError(t, store.Close())
}

func TestOpenStorage_Objstore_OpenerErrorWrapped(t *testing.T) {
	cause := errors.New("bucket unreachable")
	_, err := openStorage(objstoreConfig("orders"), t.TempDir(), nil, &fakeObjstoreOpener{openErr: cause})
	var createErr *StorageCreateError
	require.ErrorAs(t, err, &createErr)
	require.Equal(t, string(BackendObjstore), createErr.Backend)
	require.ErrorIs(t, err, cause)
}

func TestOpenStorage_Objstore_NoOpenerRefused(t *testing.T) {
	_, err := openStorage(objstoreConfig("orders"), t.TempDir(), nil, nil)
	var createErr *StorageCreateError
	require.ErrorAs(t, err, &createErr)
	var required *ObjstoreOpenerRequiredError
	require.ErrorAs(t, err, &required)
	require.Equal(t, "orders", required.Name)
	var invalid *InvalidBackendError
	require.False(t, errors.As(err, &invalid), "objstore is a known backend")
}

func TestManager_Create_Objstore_NoOpenerRefusedBeforeCatalog(t *testing.T) {
	dataDir := t.TempDir()
	mgr := newCatalogManager(nil, dataDir)
	_, err := mgr.Create(objstoreConfig("orders"))
	var required *ObjstoreOpenerRequiredError
	require.ErrorAs(t, err, &required)

	_, err = testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound, "no catalog record")
	_, statErr := os.Stat(mgr.dbDir("", "orders"))
	require.True(t, os.IsNotExist(statErr), "no database directory: %v", statErr)
}

func TestManager_Create_Objstore_UsesTheOpener(t *testing.T) {
	opener := &fakeObjstoreOpener{}
	mgr := newCatalogManager(nil, t.TempDir(), WithObjstoreOpener(opener))
	db, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)
	require.Equal(t, []ObjstoreStore{{TenantID: "", Name: "orders", DataDir: db.DataDir()}}, opener.opened)
	require.Equal(t, filepath.Join(mgr.dbDir("", "orders"), dataSubDir), db.DataDir())
	require.NoError(t, mgr.Close())
}

func TestManager_Create_Objstore_OpenFailureUndone(t *testing.T) {
	dataDir := t.TempDir()
	opener := &fakeObjstoreOpener{openErr: errors.New("bucket unreachable")}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	_, err := mgr.Create(objstoreConfig("orders"))
	var createErr *StorageCreateError
	require.ErrorAs(t, err, &createErr)

	_, err = testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound, "catalog record removed")
	_, statErr := os.Stat(mgr.dbDir("", "orders"))
	require.True(t, os.IsNotExist(statErr), "database directory removed: %v", statErr)
	require.Empty(t, opener.destroyed, "a store that never opened is not destroyed")
}

func TestManager_Create_Objstore_LaterFailureDestroysTheStore(t *testing.T) {
	dataDir := t.TempDir()
	opener := &fakeObjstoreOpener{}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	mgr.SetKeyspaceReclaimer(&spyReclaimer{unfenceErr: errors.New("store unavailable")})

	_, err := mgr.Create(objstoreConfig("orders"))
	require.Error(t, err)
	require.Equal(t, []string{"open", "close", "destroy"}, opener.snapshot(),
		"the store is closed, then destroyed, once")
	require.Equal(t, opener.opened, opener.destroyed)

	_, err = testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound, "catalog record removed")
}

func TestManager_Drop_Objstore_DestroysAfterClose(t *testing.T) {
	dataDir := t.TempDir()
	opener := &fakeObjstoreOpener{}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	db, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)

	recordAtDestroy := false
	opener.onDestroy = func(ObjstoreStore) {
		_, gerr := testCatalogFor(dataDir).Get(context.Background(), "", "orders")
		recordAtDestroy = gerr == nil
	}
	require.NoError(t, mgr.Drop(context.Background(), "orders"))

	require.Equal(t, []string{"open", "close", "destroy"}, opener.snapshot())
	require.Equal(t, []ObjstoreStore{{TenantID: "", Name: "orders", DataDir: db.DataDir()}}, opener.destroyed)
	require.True(t, recordAtDestroy, "the catalog record is deleted after the store is destroyed")
	_, err = testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound)
}

func TestManager_Drop_Objstore_DestroyFailureKeepsTheDatabaseFenced(t *testing.T) {
	dataDir := t.TempDir()
	opener := &fakeObjstoreOpener{destroyErr: errors.New("bucket unreachable")}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	_, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)

	err = mgr.Drop(context.Background(), "orders")
	var dropErr *DropError
	require.ErrorAs(t, err, &dropErr)
	meta, err := testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	require.NoError(t, err, "the record stays for the retry")
	require.True(t, meta.Dropping, "the record stays fenced")

	opener.mu.Lock()
	opener.destroyErr = nil
	opener.mu.Unlock()
	require.NoError(t, mgr.Drop(context.Background(), "orders"))
	require.Len(t, opener.destroyed, 2, "the retry destroys again")
	_, err = testCatalogFor(dataDir).Get(context.Background(), "", "orders")
	var notFound *NotFoundError
	require.ErrorAs(t, err, &notFound)
}

func TestManager_Open_Objstore_Reopens(t *testing.T) {
	dataDir := t.TempDir()
	opener := &fakeObjstoreOpener{}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	_, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)
	require.NoError(t, mgr.Close())

	reopened := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	_, err = reopened.Open(context.Background(), "", "orders")
	require.NoError(t, err)
	require.Len(t, opener.opened, 2)
	require.Equal(t, opener.opened[0], opener.opened[1], "the reopen names the same store")
	require.NoError(t, reopened.Close())
}

func TestManager_Open_Objstore_NoOpenerRefused(t *testing.T) {
	dataDir := t.TempDir()
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(&fakeObjstoreOpener{}))
	_, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)
	require.NoError(t, mgr.Close())

	_, err = newCatalogManager(nil, dataDir).Open(context.Background(), "", "orders")
	var required *ObjstoreOpenerRequiredError
	require.ErrorAs(t, err, &required)
}
