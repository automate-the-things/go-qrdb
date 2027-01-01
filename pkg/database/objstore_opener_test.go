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
	mu        sync.Mutex
	events    []string
	opened    []ObjstoreStore
	destroyed []ObjstoreStore
	// rooted reports, per Destroy, whether it was given an open Root.
	rooted     []bool
	openErr    error
	destroyErr error
	// onDestroy runs inside Destroy, before it returns.
	onDestroy func(s ObjstoreStore)
	// onOpen runs inside Open, before it returns a store; an error fails
	// the open.
	onOpen func(s ObjstoreStore) error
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
	if o.onOpen != nil {
		if err := o.onOpen(s); err != nil {
			return nil, err
		}
	}
	return &closeRecordingStore{Storage: memory.NewStorage(), o: o}, nil
}

func (o *fakeObjstoreOpener) Destroy(_ context.Context, s ObjstoreStore) error {
	o.record("destroy")
	o.mu.Lock()
	// The open directory a drop passes is recorded apart (rooted), so the
	// recorded store compares by its names.
	o.rooted = append(o.rooted, s.Root != nil)
	recorded := s
	recorded.Root = nil
	o.destroyed = append(o.destroyed, recorded)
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

// TestManager_Drop_Objstore_RemovesTheAdoptedStoreDir: an objstore database
// created over an existing --data-dir is adopted, like a pebble or file one:
// its local state goes in a qrdb-<name>-<hex> directory of its own, which the
// drop removes once the opener has destroyed the store, while the adopted
// directory and what it held before stay.
func TestManager_Drop_Objstore_RemovesTheAdoptedStoreDir(t *testing.T) {
	const marker = "QRDB-OBJSTORE-INSTANCE"
	adopted := t.TempDir()
	foreign := filepath.Join(adopted, "operator-notes.txt")
	require.NoError(t, os.WriteFile(foreign, []byte("keep"), 0o600))

	opener := &fakeObjstoreOpener{}
	// As the node's opener does, the open makes the store's directory and
	// records the store's instance in it.
	opener.onOpen = func(s ObjstoreStore) error {
		if err := os.MkdirAll(s.DataDir, 0o700); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(s.DataDir, marker), []byte("instance"), 0o600)
	}
	markerAtDestroy := false
	opener.onDestroy = func(s ObjstoreStore) {
		_, err := os.Stat(filepath.Join(s.DataDir, marker))
		markerAtDestroy = err == nil
	}
	mgr := newCatalogManager(nil, t.TempDir(), WithObjstoreOpener(opener))
	t.Cleanup(func() { _ = mgr.Close() })

	cfg := objstoreConfig("orders")
	cfg.DataDir = adopted
	db, err := mgr.Create(cfg)
	require.NoError(t, err)
	store := db.DataDir()
	require.Equal(t, adopted, filepath.Dir(store), "the store directory is made inside the adopted one")
	require.NotEqual(t, adopted, store)
	_, err = os.Stat(filepath.Join(store, marker))
	require.NoError(t, err, "the open recorded the instance in the store directory")

	require.NoError(t, mgr.Drop(context.Background(), "orders"))

	require.Equal(t, []string{"open", "close", "destroy"}, opener.snapshot())
	require.True(t, markerAtDestroy, "the store directory is removed only after the store is destroyed")
	_, err = os.Lstat(store)
	require.True(t, errors.Is(err, os.ErrNotExist), "store directory after the drop: stat err = %v, want it removed", err)
	data, err := os.ReadFile(foreign)
	require.NoError(t, err, "the adopted directory's own file is kept")
	require.Equal(t, "keep", string(data))
}

// TestManager_Drop_BarrierObjstore_RemovesTheAdoptedStoreDir is the drop of
// an adopted objstore database whose barrier wraps its store in a
// BarrierBackend: the drop still finds the store's root through the
// barrier and removes it, keeping the adopted directory's own file.
func TestManager_Drop_BarrierObjstore_RemovesTheAdoptedStoreDir(t *testing.T) {
	adopted := t.TempDir()
	foreign := filepath.Join(adopted, "operator-notes.txt")
	require.NoError(t, os.WriteFile(foreign, []byte("keep"), 0o600))

	opener := &fakeObjstoreOpener{}
	opener.onOpen = func(s ObjstoreStore) error {
		if err := os.MkdirAll(s.DataDir, 0o700); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(s.DataDir, "QRDB-OBJSTORE-INSTANCE"), []byte("instance"), 0o600)
	}
	mgr := newCatalogManager(nil, t.TempDir(), WithObjstoreOpener(opener), WithBarrierManager(newTestBarrierManager(t)))
	t.Cleanup(func() { _ = mgr.Close() })

	cfg := objstoreConfig("sealed-orders")
	cfg.DataDir = adopted
	cfg.Barrier = &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	db, err := mgr.CreateWithCredentials(context.Background(), cfg, testCreds())
	require.NoError(t, err)
	require.True(t, db.BarrierEnabled())
	_, wrapped := db.rawDataBackend().(*BarrierBackend)
	require.True(t, wrapped, "the barrier wraps the store the factory opened")
	store := db.DataDir()
	require.Equal(t, adopted, filepath.Dir(store), "the store directory is made inside the adopted one")

	require.NoError(t, mgr.Drop(context.Background(), "sealed-orders"))

	_, err = os.Lstat(store)
	require.True(t, errors.Is(err, os.ErrNotExist), "store directory after the drop: stat err = %v, want it removed", err)
	data, err := os.ReadFile(foreign)
	require.NoError(t, err, "the adopted directory's own file is kept")
	require.Equal(t, "keep", string(data))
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

// TestManager_Drop_Objstore_RefusesAReplacedRootBeforeDestroy pins the round
// 5 P0 of go-qrdb#923: a fenced object-storage database whose data
// directory was replaced reopens droppable -- opened, or registered
// unopened when its store does not open -- and its retried drop refuses the
// replacement before the opener's Destroy, which removes the store's local
// state under it, runs. The replacement keeps its files and the record
// stays fenced for a retry once the directory is the store's again.
func TestManager_Drop_Objstore_RefusesAReplacedRootBeforeDestroy(t *testing.T) {
	for name, openErr := range map[string]error{
		"store opens":         nil,
		"store does not open": errors.New("bucket unreachable"),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			first := &fakeObjstoreOpener{destroyErr: errors.New("bucket unreachable")}
			mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(first))
			db, err := mgr.Create(objstoreConfig("orders"))
			require.NoError(t, err)
			root := filepath.Clean(db.DataDir())
			var dropErr *DropError
			require.ErrorAs(t, mgr.Drop(ctx, "orders"), &dropErr, "the first drop fails at Destroy and stays fenced")
			require.NoError(t, mgr.Close())

			require.NoError(t, os.Rename(root, root+".moved"))
			require.NoError(t, os.MkdirAll(root, 0o750))
			foreign := filepath.Join(root, "theirs")
			require.NoError(t, os.WriteFile(foreign, []byte("keep"), 0o600))

			opener := &fakeObjstoreOpener{openErr: openErr}
			reopened := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
			t.Cleanup(func() { _ = reopened.Close() })
			require.NoError(t, reopened.OpenAll(ctx), "the fenced record reopens droppable")
			err = reopened.Drop(ctx, "orders")
			var swapped *StoreRootSwappedError
			require.ErrorAs(t, err, &swapped)
			require.Equal(t, root, swapped.Root)
			require.True(t, swapped.Replaced)
			opener.mu.Lock()
			destroyed := len(opener.destroyed)
			opener.mu.Unlock()
			require.Zero(t, destroyed, "Destroy never runs against the replacement")
			data, err := os.ReadFile(foreign)
			require.NoError(t, err, "the replacement's own file is kept")
			require.Equal(t, "keep", string(data))
			meta, err := testCatalogFor(dataDir).Get(ctx, "", "orders")
			require.NoError(t, err, "the record stays for a retry")
			require.True(t, meta.Dropping, "the record stays fenced")
		})
	}
}

// TestManager_Drop_Objstore_LegacyReplacedRootRefused pins round 7 finding
// 1 of go-qrdb#923: an object-storage database no ownership record proves
// (a create of an earlier version) whose explicit data directory now holds
// another store is refused before Destroy, which would read the
// replacement's instance marker and delete its objects and local state.
func TestManager_Drop_Objstore_LegacyReplacedRootRefused(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := objstoreConfig("orders")
	cfg.DataDir = filepath.Join(t.TempDir(), "ext")
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(&fakeObjstoreOpener{}))
	db, err := mgr.Create(cfg)
	require.NoError(t, err)
	root := filepath.Clean(db.DataDir())
	dbDir := mgr.dbDir("", "orders")
	require.NoError(t, mgr.Close())

	// A legacy database: no record of its roots.
	require.NoError(t, os.Remove(filepath.Join(dbDir, adoptedRootsFile)))
	require.NoError(t, os.Rename(root, root+".moved"))
	require.NoError(t, os.MkdirAll(root, 0o750))
	foreign := filepath.Join(root, "QRDB-OBJSTORE-INSTANCE")
	require.NoError(t, os.WriteFile(foreign, []byte("theirs"), 0o600))

	opener := &fakeObjstoreOpener{}
	reopened := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	t.Cleanup(func() { _ = reopened.Close() })
	require.NoError(t, reopened.OpenAll(ctx))
	var unproven *StoreRootUnprovenError
	require.ErrorAs(t, reopened.Drop(ctx, "orders"), &unproven)
	require.Equal(t, root, unproven.Root)
	opener.mu.Lock()
	destroyed := len(opener.destroyed)
	opener.mu.Unlock()
	require.Zero(t, destroyed, "Destroy never runs against an unproven root holding entries")
	data, err := os.ReadFile(foreign)
	require.NoError(t, err, "the replacement's marker is kept")
	require.Equal(t, "theirs", string(data))
}

// TestManager_Drop_Objstore_DestroysThroughTheProvedRoot pins round 7
// finding 2 of go-qrdb#923: the drop hands Destroy the data directory it
// opened and proved, so a directory renamed into the path while Destroy
// runs is not the one Destroy acts on. Round 8 finding 2: nor is it
// removed by name after Destroy returns -- the drop is refused at the
// final removal, and everything the replacement holds survives the
// complete manager drop.
func TestManager_Drop_Objstore_DestroysThroughTheProvedRoot(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	var swapped, proved bool
	var foreign string
	opener := &fakeObjstoreOpener{}
	opener.onDestroy = func(s ObjstoreStore) {
		require.NotNil(t, s.Root, "the drop passes the directory it proved")
		require.NoError(t, os.Rename(s.DataDir, s.DataDir+".moved"))
		require.NoError(t, os.MkdirAll(s.DataDir, 0o750))
		foreign = filepath.Join(s.DataDir, "QRDB-OBJSTORE-INSTANCE")
		require.NoError(t, os.WriteFile(foreign, []byte("theirs"), 0o600))
		swapped = true
		opened, err := s.Root.Stat(".")
		require.NoError(t, err)
		moved, err := os.Lstat(s.DataDir + ".moved")
		require.NoError(t, err)
		proved = os.SameFile(opened, moved)
	}
	mgr := newCatalogManager(nil, dataDir, WithObjstoreOpener(opener))
	t.Cleanup(func() { _ = mgr.Close() })
	_, err := mgr.Create(objstoreConfig("orders"))
	require.NoError(t, err)
	var replaced *StoreRootSwappedError
	require.ErrorAs(t, mgr.Drop(ctx, "orders"), &replaced, "the replacement is refused at the final removal")
	require.True(t, swapped)
	require.True(t, proved, "Root is the directory proved, not the one renamed into place")
	require.Equal(t, []bool{true}, opener.rooted)
	data, err := os.ReadFile(foreign)
	require.NoError(t, err, "the replacement's file survives the drop")
	require.Equal(t, "theirs", string(data))
}
