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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// memoryObjstoreOpener stands in for the node's composed opener
// (lifecycle.DatabaseObjstoreOpener, which pkg/server cannot import): every
// objstore database is served from a fresh memory store.
type memoryObjstoreOpener struct{}

func (memoryObjstoreOpener) Open(database.ObjstoreStore) (storage.Storage, error) {
	return memory.NewStorage(), nil
}

func (memoryObjstoreOpener) Destroy(context.Context, database.ObjstoreStore) error { return nil }

// newObjstoreBarrierDatabase creates a barrier-enabled objstore database
// with a data directory -- the shape that is served from its own store --
// on a Manager holding a real database barrier manager.
func newObjstoreBarrierDatabase(t *testing.T, name string) (*database.Manager, *database.DatabaseBarrierManager, *database.Database) {
	t.Helper()
	bm := newSealedDBBarrierManager(t)
	mgr := databasetest.NewManager(nil, t.TempDir(),
		database.WithBarrierManager(bm), database.WithObjstoreOpener(memoryObjstoreOpener{}))
	t.Cleanup(func() { _ = mgr.Close() })
	db, err := mgr.CreateWithCredentials(context.Background(), database.DatabaseConfig{
		Name:    name,
		Backend: database.BackendObjstore,
		DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
	}, seal.MustCredentials(context.Background(), []byte("objstore-services-test")))
	if err != nil {
		t.Fatalf("CreateWithCredentials(objstore, barrier, data dir): %v", err)
	}
	if !db.BarrierEnabled() {
		t.Fatal("BarrierEnabled() = false, want true")
	}
	return mgr, bm, db
}

// TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_ServesKVAndCollections
// pins row #1862 slice 3: a barrier-enabled objstore database with a data
// directory serves KV and collections from its own store.
func TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_ServesKVAndCollections(t *testing.T) {
	_, _, db := newObjstoreBarrierDatabase(t, "lake")
	svcs := buildDedicatedStoreServices(db, nil)
	ctx := context.Background()

	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put() = %v", err)
	}
	got, err := svcs.KV.Get(ctx, "k")
	if err != nil {
		t.Fatalf("KV.Get() = %v", err)
	}
	if string(got) != "v" {
		t.Errorf("KV.Get() = %q, want %q", got, "v")
	}

	if _, err := svcs.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Name: "events", Database: "lake"}); err != nil {
		t.Fatalf("CreateCollection() = %v", err)
	}
	ins, err := svcs.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{
		Collection: "events", Database: "lake", Document: map[string]interface{}{"note": "first"},
	})
	if err != nil {
		t.Fatalf("InsertDocument() = %v", err)
	}
	doc, err := svcs.Collection.GetDocument(ctx, &service.GetDocumentRequest{Collection: "events", Database: "lake", ID: ins.ID})
	if err != nil {
		t.Fatalf("GetDocument() = %v", err)
	}
	if doc.Document["note"] != "first" {
		t.Errorf("GetDocument().Document = %v, want note=first", doc.Document)
	}
}

// TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_SealedFailsClosed:
// with the database barrier sealed, a handle built while it was unsealed
// reads and writes nothing, and the registry refuses the database with
// *service.BarrierSealedError.
func TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_SealedFailsClosed(t *testing.T) {
	mgr, bm, db := newObjstoreBarrierDatabase(t, "lake")
	svcs := buildDedicatedStoreServices(db, nil)
	ctx := context.Background()
	if err := svcs.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put() before the seal = %v", err)
	}

	if err := bm.SealDatabase("lake", db.TenantID()); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	db.SetStatus(database.StatusSealed)

	if got, err := svcs.KV.Get(ctx, "k"); err == nil {
		t.Fatalf("KV.Get() under a sealed barrier = %q, nil; want an error", got)
	}
	if err := svcs.KV.Put(ctx, "k2", []byte("v2")); err == nil {
		t.Fatal("KV.Put() under a sealed barrier = nil, want an error")
	}

	reg, ok := NewRESTServiceRegistry(newFilledRegistry(), nil, tenantid.System,
		WithRegistryDatabaseManager(mgr),
	).(*restServiceRegistry)
	if !ok {
		t.Fatal("NewRESTServiceRegistry did not return *restServiceRegistry")
	}
	for _, a := range everyDataPlaneAccessor {
		t.Run(a.engine, func(t *testing.T) {
			err := a.resolve(reg, tenantid.System, "lake")
			var sealed *service.BarrierSealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("%s on a sealed objstore database: err = %v (%T), want *service.BarrierSealedError", a.engine, err, err)
			}
		})
	}
}

// TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_DroppingRefused: a
// handle resolved before Drop answers *database.DroppingError.
func TestBuildDedicatedStoreServices_ObjstoreBarrierDatabase_DroppingRefused(t *testing.T) {
	_, _, db := newObjstoreBarrierDatabase(t, "lake")
	svcs := buildDedicatedStoreServices(db, nil)
	if err := svcs.KV.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("KV.Put() before the fence = %v", err)
	}

	db.SetDropping(true)

	err := svcs.KV.Put(context.Background(), "k2", []byte("v2"))
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) {
		t.Fatalf("KV.Put() on a handle resolved before the fence = %v (%T), want *database.DroppingError", err, err)
	}
}

// newBarrierServicesTestDatabase builds a *database.Database backed by an
// in-memory standalone Backend, standing in for a dedicated-store database's
// own encrypting Backend() without needing a real DatabaseBarrierManager --
// buildDedicatedStoreServices only cares about db.Backend()/db.Dropping(),
// not about barrier state.
func newBarrierServicesTestDatabase(t *testing.T, name string) *database.Database {
	t.Helper()
	backend := database.NewStandaloneBackend(memory.NewStorage())
	cfg := database.DatabaseConfig{Name: name, Backend: database.BackendMemory}
	return database.NewDatabase(cfg, backend, t.TempDir())
}

// ---------------------------------------------------------------------------
// go-qrdb#482 round-2 finding (1), the dedicated-store-barrier path: a
// caller that resolved buildDedicatedStoreServices' KV bundle before a
// concurrent Manager.Drop set the fence on the SAME *database.Database must
// still be refused when it actually writes, not only when it resolves.
// ---------------------------------------------------------------------------

// TestBuildDedicatedStoreServices_RefusesWriteOnHandleResolvedBeforeTheFence
// is the failing-first regression: the KV handle is resolved first --
// succeeding, because nothing is fenced yet -- and the fence is set
// afterward, directly on the same *database.Database the handle was built
// over, standing in for a Drop that fences the database while a caller
// holds a handle obtained a moment earlier.
func TestBuildDedicatedStoreServices_RefusesWriteOnHandleResolvedBeforeTheFence(t *testing.T) {
	db := newBarrierServicesTestDatabase(t, "orders")
	svcs := buildDedicatedStoreServices(db, nil)

	if err := svcs.KV.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put() before the fence = %v, want success", err)
	}

	db.SetDropping(true)

	err := svcs.KV.Put(context.Background(), "k2", []byte("v2"))
	var dropping *database.DroppingError
	if !errors.As(err, &dropping) {
		t.Fatalf("Put() on a handle resolved before the fence = %v (%T), want *database.DroppingError", err, err)
	}
}

// TestBuildDedicatedStoreServices_AllowsWriteBeforeTheFence is the control:
// an ordinary write on a freshly built, non-dropping bundle must still
// succeed.
func TestBuildDedicatedStoreServices_AllowsWriteBeforeTheFence(t *testing.T) {
	db := newBarrierServicesTestDatabase(t, "orders")
	svcs := buildDedicatedStoreServices(db, nil)

	if err := svcs.KV.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatalf("Put() error = %v, want success", err)
	}
	got, err := svcs.KV.Get(context.Background(), "k")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if string(got) != "v" {
		t.Errorf("Get() = %q, want %q", got, "v")
	}
}
