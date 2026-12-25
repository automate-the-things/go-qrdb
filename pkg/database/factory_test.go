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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// ---------------------------------------------------------------------------
// Mock transport for RemoteBackend tests
// ---------------------------------------------------------------------------

// mockRemoteTransport implements RemoteTransport and records all calls for
// verification. Each method returns the pre-configured result fields.
type mockRemoteTransport struct {
	// Return values
	getValue   []byte
	getErr     error
	putErr     error
	deleteErr  error
	listValue  []string
	listErr    error
	rangeValue []KeyValue
	rangeErr   error
	batchErr   error
	closeErr   error

	// Recorded call arguments
	getCalled    bool
	getKey       []byte
	putCalled    bool
	putKey       []byte
	putValue     []byte
	deleteCalled bool
	deleteKey    []byte
	listCalled   bool
	listPrefix   string
	rangeCalled  bool
	rangeStart   []byte
	rangeEnd     []byte
	rangeLimit   int
	batchCalled  bool
	batchOps     []BatchOp
	closeCalled  bool
}

func (m *mockRemoteTransport) Get(_ context.Context, key []byte) ([]byte, error) {
	m.getCalled = true
	m.getKey = key
	return m.getValue, m.getErr
}

func (m *mockRemoteTransport) Put(_ context.Context, key, value []byte) error {
	m.putCalled = true
	m.putKey = key
	m.putValue = value
	return m.putErr
}

func (m *mockRemoteTransport) Delete(_ context.Context, key []byte) error {
	m.deleteCalled = true
	m.deleteKey = key
	return m.deleteErr
}

func (m *mockRemoteTransport) DeleteRange(_ context.Context, start, end []byte) error {
	m.deleteCalled = true
	m.deleteKey = append(append([]byte(nil), start...), end...)
	return m.deleteErr
}

func (m *mockRemoteTransport) List(_ context.Context, prefix string) ([]string, error) {
	m.listCalled = true
	m.listPrefix = prefix
	return m.listValue, m.listErr
}

func (m *mockRemoteTransport) Range(_ context.Context, start, end []byte, limit int) ([]KeyValue, error) {
	m.rangeCalled = true
	m.rangeStart = start
	m.rangeEnd = end
	m.rangeLimit = limit
	return m.rangeValue, m.rangeErr
}

func (m *mockRemoteTransport) Batch(_ context.Context, ops []BatchOp) error {
	m.batchCalled = true
	m.batchOps = ops
	return m.batchErr
}

func (m *mockRemoteTransport) Close() error {
	m.closeCalled = true
	return m.closeErr
}

// ---------------------------------------------------------------------------
// EmbeddedBackendFactory tests
// ---------------------------------------------------------------------------

var _ BackendFactory = (*EmbeddedBackendFactory)(nil)

func TestEmbeddedBackendFactory_Create_Memory(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	cfg := DatabaseConfig{
		Name:    "test-mem",
		Backend: BackendMemory,
	}

	backend, err := factory.Create(cfg, "")
	if err != nil {
		t.Fatalf("Create memory backend: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = backend.Close()
	})

	// Verify the backend is functional by performing a round-trip.
	ctx := context.Background()
	if err := backend.Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}
	got, err := backend.Get(ctx, []byte("k"))
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "v" {
		t.Errorf("Get: got %q, want %q", got, "v")
	}
}

func TestEmbeddedBackendFactory_Create_File(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	dataDir := t.TempDir()
	cfg := DatabaseConfig{
		Name:    "test-file",
		Backend: BackendFile,
	}

	backend, err := factory.Create(cfg, dataDir)
	if err != nil {
		t.Fatalf("Create file backend: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = backend.Close()
	})

	// Verify the backend is functional by performing a round-trip.
	ctx := context.Background()
	if err := backend.Put(ctx, []byte("file-key"), []byte("file-value")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}
	got, err := backend.Get(ctx, []byte("file-key"))
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "file-value" {
		t.Errorf("Get: got %q, want %q", got, "file-value")
	}
}

func TestEmbeddedBackendFactory_Create_Pebble(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	dataDir := t.TempDir()
	cfg := DatabaseConfig{
		Name:    "test-pebble",
		Backend: BackendPebble,
	}

	backend, err := factory.Create(cfg, dataDir)
	if err != nil {
		t.Fatalf("Create pebble backend: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = backend.Close()
	})

	// Verify the backend is functional by performing a round-trip.
	ctx := context.Background()
	if err := backend.Put(ctx, []byte("pebble-key"), []byte("pebble-value")); err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}
	got, err := backend.Get(ctx, []byte("pebble-key"))
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "pebble-value" {
		t.Errorf("Get: got %q, want %q", got, "pebble-value")
	}
}

func TestEmbeddedBackendFactory_Create_InvalidBackend(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	cfg := DatabaseConfig{
		Name:    "test-invalid",
		Backend: BackendType("nosql"),
	}

	_, err := factory.Create(cfg, "")
	if err == nil {
		t.Fatal("Create invalid backend: expected error, got nil")
	}

	var target *InvalidBackendError
	if !errors.As(err, &target) {
		t.Fatalf("Create invalid backend: expected *InvalidBackendError, got %T: %v", err, err)
	}
	if target.Backend != "nosql" {
		t.Errorf("InvalidBackendError.Backend: got %q, want %q", target.Backend, "nosql")
	}
}

func TestEmbeddedBackendFactory_Create_RaftBackend(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	cfg := DatabaseConfig{
		Name:    "test-raft",
		Backend: BackendRaft,
	}

	// A dedicated-raft database's authoritative data plane is a per-database
	// shard on the shared system Host managed by the server-layer
	// RaftBackendFactory (IsolationRaft). The Manager still opens a Backend so
	// the database's catalog record and shard-ID allocation are
	// tracked uniformly; that bookkeeping role is served by a lightweight
	// in-memory placeholder, which must be created without error.
	backend, err := factory.Create(cfg, "")
	if err != nil {
		t.Fatalf("Create raft backend: unexpected error: %v", err)
	}
	if backend == nil {
		t.Fatal("Create raft backend: expected non-nil placeholder backend")
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("Close raft placeholder backend: %v", err)
	}
}

func TestEmbeddedBackendFactory_Close(t *testing.T) {
	factory := NewEmbeddedBackendFactory()
	if err := factory.Close(); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
}

// ---------------------------------------------------------------------------
// RemoteBackend tests
// ---------------------------------------------------------------------------

var _ Backend = (*RemoteBackend)(nil)

func TestRemoteBackend_Get(t *testing.T) {
	mock := &mockRemoteTransport{
		getValue: []byte("remote-value"),
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	got, err := backend.Get(ctx, []byte("remote-key"))
	if err != nil {
		t.Fatalf("Get: unexpected error: %v", err)
	}
	if string(got) != "remote-value" {
		t.Errorf("Get: got %q, want %q", got, "remote-value")
	}
	if !mock.getCalled {
		t.Error("Get: transport.Get was not called")
	}
	if string(mock.getKey) != "remote-key" {
		t.Errorf("Get: transport received key %q, want %q", mock.getKey, "remote-key")
	}
}

func TestRemoteBackend_Get_Error(t *testing.T) {
	transportErr := errors.New("connection refused")
	mock := &mockRemoteTransport{
		getErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	_, err := backend.Get(ctx, []byte("key"))
	if err == nil {
		t.Fatal("Get error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Get error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_Put(t *testing.T) {
	mock := &mockRemoteTransport{}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	err := backend.Put(ctx, []byte("put-key"), []byte("put-value"))
	if err != nil {
		t.Fatalf("Put: unexpected error: %v", err)
	}
	if !mock.putCalled {
		t.Error("Put: transport.Put was not called")
	}
	if string(mock.putKey) != "put-key" {
		t.Errorf("Put: transport received key %q, want %q", mock.putKey, "put-key")
	}
	if string(mock.putValue) != "put-value" {
		t.Errorf("Put: transport received value %q, want %q", mock.putValue, "put-value")
	}
}

func TestRemoteBackend_Put_Error(t *testing.T) {
	transportErr := errors.New("write failed")
	mock := &mockRemoteTransport{
		putErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	err := backend.Put(ctx, []byte("k"), []byte("v"))
	if err == nil {
		t.Fatal("Put error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Put error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_Delete(t *testing.T) {
	mock := &mockRemoteTransport{}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	err := backend.Delete(ctx, []byte("del-key"))
	if err != nil {
		t.Fatalf("Delete: unexpected error: %v", err)
	}
	if !mock.deleteCalled {
		t.Error("Delete: transport.Delete was not called")
	}
	if string(mock.deleteKey) != "del-key" {
		t.Errorf("Delete: transport received key %q, want %q", mock.deleteKey, "del-key")
	}
}

func TestRemoteBackend_Delete_Error(t *testing.T) {
	transportErr := errors.New("delete failed")
	mock := &mockRemoteTransport{
		deleteErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	err := backend.Delete(ctx, []byte("k"))
	if err == nil {
		t.Fatal("Delete error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Delete error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_DeleteRange(t *testing.T) {
	mock := &mockRemoteTransport{}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	if err := backend.DeleteRange(ctx, []byte("a"), []byte("z")); err != nil {
		t.Fatalf("DeleteRange: unexpected error: %v", err)
	}
	if !mock.deleteCalled {
		t.Error("DeleteRange: transport.DeleteRange not called")
	}
	if string(mock.deleteKey) != "az" {
		t.Errorf("DeleteRange: transport got bounds %q, want %q", mock.deleteKey, "az")
	}
}

func TestRemoteBackend_DeleteRange_Error(t *testing.T) {
	transportErr := errors.New("delete range failed")
	mock := &mockRemoteTransport{deleteErr: transportErr}
	backend := NewRemoteBackend(mock)

	err := backend.DeleteRange(context.Background(), []byte("a"), []byte("z"))
	if !errors.Is(err, transportErr) {
		t.Errorf("DeleteRange error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_List(t *testing.T) {
	mock := &mockRemoteTransport{
		listValue: []string{"users/alice", "users/bob"},
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	got, err := backend.List(ctx, "users/")
	if err != nil {
		t.Fatalf("List: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("List: got %d keys, want 2", len(got))
	}
	if got[0] != "users/alice" || got[1] != "users/bob" {
		t.Errorf("List: got %v, want [users/alice users/bob]", got)
	}
	if !mock.listCalled {
		t.Error("List: transport.List was not called")
	}
	if mock.listPrefix != "users/" {
		t.Errorf("List: transport received prefix %q, want %q", mock.listPrefix, "users/")
	}
}

func TestRemoteBackend_List_Error(t *testing.T) {
	transportErr := errors.New("list failed")
	mock := &mockRemoteTransport{
		listErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	_, err := backend.List(ctx, "prefix")
	if err == nil {
		t.Fatal("List error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("List error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_Range(t *testing.T) {
	expected := []KeyValue{
		{Key: []byte("b"), Value: []byte("val-b")},
		{Key: []byte("c"), Value: []byte("val-c")},
	}
	mock := &mockRemoteTransport{
		rangeValue: expected,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	got, err := backend.Range(ctx, []byte("b"), []byte("d"), 10)
	if err != nil {
		t.Fatalf("Range: unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("Range: got %d results, want 2", len(got))
	}
	if string(got[0].Key) != "b" || string(got[1].Key) != "c" {
		t.Errorf("Range: got unexpected keys: %v", got)
	}
	if !mock.rangeCalled {
		t.Error("Range: transport.Range was not called")
	}
	if string(mock.rangeStart) != "b" {
		t.Errorf("Range: transport received start %q, want %q", mock.rangeStart, "b")
	}
	if string(mock.rangeEnd) != "d" {
		t.Errorf("Range: transport received end %q, want %q", mock.rangeEnd, "d")
	}
	if mock.rangeLimit != 10 {
		t.Errorf("Range: transport received limit %d, want 10", mock.rangeLimit)
	}
}

func TestRemoteBackend_Range_Error(t *testing.T) {
	transportErr := errors.New("range failed")
	mock := &mockRemoteTransport{
		rangeErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	_, err := backend.Range(ctx, []byte("a"), []byte("z"), 0)
	if err == nil {
		t.Fatal("Range error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Range error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_Batch(t *testing.T) {
	mock := &mockRemoteTransport{}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	ops := []BatchOp{
		{Op: BatchOpPut, Key: []byte("a"), Value: []byte("1")},
		{Op: BatchOpDelete, Key: []byte("b")},
	}

	err := backend.Batch(ctx, ops)
	if err != nil {
		t.Fatalf("Batch: unexpected error: %v", err)
	}
	if !mock.batchCalled {
		t.Error("Batch: transport.Batch was not called")
	}
	if len(mock.batchOps) != 2 {
		t.Fatalf("Batch: transport received %d ops, want 2", len(mock.batchOps))
	}
	if mock.batchOps[0].Op != BatchOpPut {
		t.Errorf("Batch: ops[0].Op = %d, want %d", mock.batchOps[0].Op, BatchOpPut)
	}
	if mock.batchOps[1].Op != BatchOpDelete {
		t.Errorf("Batch: ops[1].Op = %d, want %d", mock.batchOps[1].Op, BatchOpDelete)
	}
}

func TestRemoteBackend_Batch_Error(t *testing.T) {
	transportErr := errors.New("batch failed")
	mock := &mockRemoteTransport{
		batchErr: transportErr,
	}
	backend := NewRemoteBackend(mock)
	ctx := context.Background()

	err := backend.Batch(ctx, []BatchOp{{Op: BatchOpPut, Key: []byte("k"), Value: []byte("v")}})
	if err == nil {
		t.Fatal("Batch error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Batch error: got %v, want %v", err, transportErr)
	}
}

func TestRemoteBackend_Close(t *testing.T) {
	mock := &mockRemoteTransport{}
	backend := NewRemoteBackend(mock)

	err := backend.Close()
	if err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	if !mock.closeCalled {
		t.Error("Close: transport.Close was not called")
	}
}

func TestRemoteBackend_Close_Error(t *testing.T) {
	transportErr := errors.New("close failed")
	mock := &mockRemoteTransport{
		closeErr: transportErr,
	}
	backend := NewRemoteBackend(mock)

	err := backend.Close()
	if err == nil {
		t.Fatal("Close error: expected error, got nil")
	}
	if !errors.Is(err, transportErr) {
		t.Errorf("Close error: got %v, want %v", err, transportErr)
	}
}

// ---------------------------------------------------------------------------
// openStorage tests (exercised indirectly through factory, but also directly)
// ---------------------------------------------------------------------------

func TestOpenStorage_Memory(t *testing.T) {
	store, err := openStorage(DatabaseConfig{Name: "mem-db", Backend: BackendMemory}, "", nil, nil)
	if err != nil {
		t.Fatalf("openStorage memory: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	if store == nil {
		t.Fatal("openStorage memory: returned nil store")
	}
}

func TestOpenStorage_File(t *testing.T) {
	dataDir := t.TempDir()
	store, err := openStorage(DatabaseConfig{Name: "file-db", Backend: BackendFile}, dataDir, nil, nil)
	if err != nil {
		t.Fatalf("openStorage file: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	if store == nil {
		t.Fatal("openStorage file: returned nil store")
	}
}

func TestOpenStorage_Pebble(t *testing.T) {
	dataDir := t.TempDir()
	store, err := openStorage(DatabaseConfig{Name: "pebble-db", Backend: BackendPebble}, dataDir, nil, nil)
	if err != nil {
		t.Fatalf("openStorage pebble: unexpected error: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	if store == nil {
		t.Fatal("openStorage pebble: returned nil store")
	}
}

// writeObjstoreCredential writes one credential file the way an operator
// provisions it: owner-only, with a trailing newline.
// openerStore is a fake ObjectStorageOpener that records the config it got.
type openerStore struct {
	got   []DatabaseConfig
	store storage.Storage
	err   error
}

func (o *openerStore) open(cfg DatabaseConfig) (storage.Storage, error) {
	o.got = append(o.got, cfg)
	if o.err != nil {
		return nil, o.err
	}
	return o.store, nil
}

func TestOpenStorage_ObjstoreUsesTheOpener(t *testing.T) {
	opener := &openerStore{store: &reclaimingStore{Storage: memory.NewStorage()}}
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "s3"}}
	store, err := openStorage(cfg, "", opener.open, nil)
	if err != nil {
		t.Fatalf("openStorage objstore: unexpected error: %v", err)
	}
	if store != opener.store {
		t.Fatalf("openStorage objstore: got %T, want the opener's store", store)
	}
	if len(opener.got) != 1 || opener.got[0].Name != "blobs" || opener.got[0].Objstore.Provider != "s3" {
		t.Fatalf("opener got %+v, want the database's config", opener.got)
	}
}

func TestOpenStorage_ObjstoreOpenerErrorWrapped(t *testing.T) {
	cause := errors.New("provider refused")
	opener := &openerStore{err: cause}
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "s3"}}
	store, err := openStorage(cfg, "", opener.open, nil)
	if store != nil {
		t.Fatal("openStorage objstore: got a store from a failed opener")
	}
	var createErr *StorageCreateError
	if !errors.As(err, &createErr) || createErr.Name != "blobs" || createErr.Backend != string(BackendObjstore) {
		t.Fatalf("openStorage objstore = %v, want *StorageCreateError", err)
	}
	if !errors.Is(err, cause) {
		t.Fatalf("openStorage objstore = %v, want it to wrap the opener's error", err)
	}
}

// reclaimingStore is an in-memory object-storage store for the fake opener:
// it implements storage.Reclaimer, as the factory requires of the opener's
// store, by deleting every key it holds.
type reclaimingStore struct {
	storage.Storage
}

func (s *reclaimingStore) Reclaim() error {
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

// A factory built without WithObjectStorage (a lean embedder) refuses an
// objstore database with *ObjectStorageNotWiredError.
func TestEmbeddedBackendFactory_ObjstoreNotWired(t *testing.T) {
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "s3"}}
	backend, err := NewEmbeddedBackendFactory().Create(cfg, "")
	if backend != nil {
		t.Fatal("Create objstore without an opener returned a backend")
	}
	var notWired *ObjectStorageNotWiredError
	if !errors.As(err, &notWired) || notWired.Name != "blobs" {
		t.Fatalf("Create objstore = %v, want *ObjectStorageNotWiredError", err)
	}
}

// TestEmbeddedBackendFactory_ObjectStorageNamespace pins the namespace seam:
// a wired namespacer answers for the factory and through
// objectStorageNamespace; with none wired, or a factory without the seam,
// the namespace is ErrObjectStorageNamespaceUnknown.
func TestEmbeddedBackendFactory_ObjectStorageNamespace(t *testing.T) {
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "local"}}
	wired := NewEmbeddedBackendFactory(WithObjectStorageNamespace(func(c DatabaseConfig) (string, error) {
		return "ns:" + c.Objstore.Provider, nil
	}))
	for name, get := range map[string]func() (string, error){
		"method": func() (string, error) { return wired.ObjectStorageNamespace(cfg) },
		"helper": func() (string, error) { return objectStorageNamespace(wired, cfg) },
	} {
		got, err := get()
		if err != nil || got != "ns:local" {
			t.Fatalf("%s: namespace = %q, %v; want \"ns:local\"", name, got, err)
		}
	}

	bare := NewEmbeddedBackendFactory()
	if _, err := bare.ObjectStorageNamespace(cfg); !errors.Is(err, ErrObjectStorageNamespaceUnknown) {
		t.Fatalf("unwired namespace error = %v, want ErrObjectStorageNamespaceUnknown", err)
	}
	if _, err := objectStorageNamespace(nil, cfg); !errors.Is(err, ErrObjectStorageNamespaceUnknown) {
		t.Fatalf("seamless factory namespace error = %v, want ErrObjectStorageNamespaceUnknown", err)
	}
}

// A sealed node's manager refuses an objstore database before anything is
// created, while an unsealed node's manager opens it.
func TestManager_SealedNodeRefusesObjstoreDatabase(t *testing.T) {
	opener := &openerStore{store: &reclaimingStore{Storage: memory.NewStorage()}}
	factory := WithBackendFactory(NewEmbeddedBackendFactory(WithObjectStorage(opener.open), WithObjectStorageValidator(refuseSecretKey),
		WithObjectStorageNamespace(func(DatabaseConfig) (string, error) { return "s3\x00blobs\x00", nil })))
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "s3"}}

	sealed := newCatalogManager(nil, t.TempDir(), WithSealedNode(true), factory)
	t.Cleanup(func() { _ = sealed.Close() })
	_, err := sealed.Create(cfg)
	var refused *SealedNodeBackendError
	if !errors.As(err, &refused) || refused.Name != "blobs" || refused.Backend != BackendObjstore {
		t.Fatalf("sealed Create(objstore) = %v, want *SealedNodeBackendError", err)
	}
	if _, err := sealed.Get("blobs"); err == nil {
		t.Fatal("the refused objstore database is served")
	}
	if len(opener.got) != 0 {
		t.Fatal("the refused objstore database reached the opener")
	}
	if _, err := sealed.Create(DatabaseConfig{Name: "kv", Backend: BackendMemory}); err != nil {
		t.Fatalf("sealed Create(memory): %v", err)
	}

	unsealed := newCatalogManager(nil, t.TempDir(), WithSealedNode(false), factory)
	t.Cleanup(func() { _ = unsealed.Close() })
	if _, err := unsealed.Create(cfg); err != nil {
		t.Fatalf("unsealed Create(objstore): %v", err)
	}
}

// TestManager_SealedNodeRefusesToReopenObjstoreRecord pins that the sealed
// node's refusal covers a catalog record as well as a create: an objstore
// database recorded while the node was unsealed is not reopened once it is
// sealed, and never reaches the opener, while the node's other databases
// still open.
func TestManager_SealedNodeRefusesToReopenObjstoreRecord(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	opener := &openerStore{store: &reclaimingStore{Storage: memory.NewStorage()}}
	factory := WithBackendFactory(NewEmbeddedBackendFactory(WithObjectStorage(opener.open), WithObjectStorageValidator(refuseSecretKey),
		WithObjectStorageNamespace(func(DatabaseConfig) (string, error) { return "s3\x00blobs\x00", nil })))
	cfg := DatabaseConfig{Name: "blobs", Backend: BackendObjstore, Objstore: &DatabaseObjstoreConfig{Provider: "s3"}}

	unsealed := newCatalogManager(nil, dir, WithSealedNode(false), factory)
	if _, err := unsealed.Create(cfg); err != nil {
		t.Fatalf("unsealed Create(objstore): %v", err)
	}
	if _, err := unsealed.Create(DatabaseConfig{Name: "kv", Backend: BackendFile}); err != nil {
		t.Fatalf("unsealed Create(file): %v", err)
	}
	if err := unsealed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	opened := len(opener.got)

	sealed := newCatalogManager(nil, dir, WithSealedNode(true), factory)
	t.Cleanup(func() { _ = sealed.Close() })
	if err := sealed.OpenAll(ctx); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	// The record is registered refused: listed and droppable, never opened.
	rec, err := sealed.Get("blobs")
	if err != nil {
		t.Fatalf("Get(blobs) on the sealed node = %v, want the refused record", err)
	}
	var refusedRec *SealedNodeBackendError
	if !errors.As(rec.OpenRefusal(), &refusedRec) {
		t.Fatalf("OpenRefusal = %v, want *SealedNodeBackendError", rec.OpenRefusal())
	}
	if len(opener.got) != opened {
		t.Fatal("the sealed node's reopen reached the opener")
	}
	if _, err := sealed.Get("kv"); err != nil {
		t.Fatalf("Get(kv) on the sealed node: %v", err)
	}
	var refused *SealedNodeBackendError
	if again, err := sealed.Open(ctx, "", "blobs"); err != nil || !errors.As(again.OpenRefusal(), &refused) {
		t.Fatalf("sealed Open(objstore) = %v, want the refused record", err)
	}
	if len(opener.got) != opened {
		t.Fatal("a second Open on the sealed node reached the opener")
	}
}

func TestOpenStorage_Raft(t *testing.T) {
	// openStorage returns a lightweight in-memory placeholder for the raft
	// backend: the authoritative data plane is the per-database shard on the
	// shared system Host (IsolationRaft), wired at the server layer. The
	// placeholder lets the Manager track the catalog record and shard ID
	// uniformly.
	store, err := openStorage(DatabaseConfig{Name: "raft-db", Backend: BackendRaft}, "", nil, nil)
	if err != nil {
		t.Fatalf("openStorage raft: unexpected error: %v", err)
	}
	if store == nil {
		t.Fatal("openStorage raft: returned nil placeholder store")
	}
}

func TestOpenStorage_InvalidBackend(t *testing.T) {
	_, err := openStorage(DatabaseConfig{Name: "bad-db", Backend: BackendType("unknown")}, "", nil, nil)
	if err == nil {
		t.Fatal("openStorage invalid: expected error, got nil")
	}

	var target *InvalidBackendError
	if !errors.As(err, &target) {
		t.Fatalf("openStorage invalid: expected *InvalidBackendError, got %T: %v", err, err)
	}
	if target.Backend != "unknown" {
		t.Errorf("InvalidBackendError.Backend: got %q, want %q", target.Backend, "unknown")
	}
}
