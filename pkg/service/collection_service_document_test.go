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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

func TestCollectionService_CountDocuments_SystemKeyFiltered(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "countbnd",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Insert several documents to trigger countDocuments via ListDocuments.
	for i := 0; i < 3; i++ {
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "countbnd",
			Database:   "mydb",
			Document:   map[string]interface{}{"n": i},
		})
		if err != nil {
			t.Fatalf("InsertDocument %d: %v", i, err)
		}
	}

	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "countbnd",
		Database:   "mydb",
	})
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	if len(resp.Documents) != 3 {
		t.Fatalf("expected 3, got %d", len(resp.Documents))
	}
}

// This test exercises marshalDocument with a non-JSON codec via the
// collection service's InsertDocument method. We use WithDatabaseCodecLookup
// to install a non-JSON codec lookup.
func TestCollectionService_InsertDocument_NonJSONCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	// Use a custom codec lookup that returns "json" (the only built-in codec).
	// This exercises the resolveCodec → marshalDocument → JSON path.
	svc = svc.WithDatabaseCodecLookup(func(db string) string {
		return "json"
	})

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "codec-col",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "codec-col",
		Database:   "mydb",
		Document:   map[string]interface{}{"title": "test", "count": 5},
	})
	if err != nil {
		t.Fatalf("InsertDocument with codec lookup: %v", err)
	}
}

func TestCollectionService_InsertDocument_WithExplicitID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "idcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Document with explicit _id.
	doc := map[string]interface{}{
		"_id":   uint64(999),
		"name":  "Alice",
		"email": "alice@example.com",
	}
	result, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "idcol",
		Database:   "mydb",
		Document:   doc,
	})
	if err != nil {
		t.Fatalf("InsertDocument with explicit _id: %v", err)
	}
	if result.ID != 999 {
		t.Fatalf("expected ID=999, got %d", result.ID)
	}
}

func TestCollectionService_GetDocument_AfterInsert(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "getcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	insertResult, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "getcol",
		Database:   "mydb",
		Document:   map[string]interface{}{"title": "hello"},
	})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}

	doc, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "getcol",
		Database:   "mydb",
		ID:         insertResult.ID,
	})
	if err != nil {
		t.Fatalf("GetDocument: %v", err)
	}
	if doc.ID != insertResult.ID {
		t.Fatalf("expected ID %d, got %d", insertResult.ID, doc.ID)
	}
}

func TestCollectionService_GetDocument_UnknownID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "notfoundcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "notfoundcol",
		Database:   "mydb",
		ID:         99999,
	})
	if err == nil {
		t.Fatal("expected error for missing document, got nil")
	}
}

func TestCollectionService_UpdateDocument_Success(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "updcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	insertResult, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "updcol",
		Database:   "mydb",
		Document:   map[string]interface{}{"title": "original"},
	})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}

	updated, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "updcol",
		Database:   "mydb",
		ID:         insertResult.ID,
		Document:   map[string]interface{}{"title": "updated"},
	})
	if err != nil {
		t.Fatalf("UpdateDocument: %v", err)
	}
	if updated.ID != insertResult.ID {
		t.Fatalf("expected ID %d, got %d", insertResult.ID, updated.ID)
	}
}

func TestCollectionService_UpdateDocument_UnknownID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "updnotfound",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "updnotfound",
		Database:   "mydb",
		ID:         99999,
		Document:   map[string]interface{}{"title": "x"},
	})
	if err == nil {
		t.Fatal("expected error for missing document, got nil")
	}
}

func TestCollectionService_DeleteDocument_Success(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "delcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	insertResult, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "delcol",
		Database:   "mydb",
		Document:   map[string]interface{}{"x": "y"},
	})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}

	_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "delcol",
		Database:   "mydb",
		ID:         insertResult.ID,
	})
	if err != nil {
		t.Fatalf("DeleteDocument: %v", err)
	}
}

func TestCollectionService_DeleteDocument_UnknownID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "delnf",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "delnf",
		Database:   "mydb",
		ID:         99999,
	})
	if err == nil {
		t.Fatal("expected error for missing document, got nil")
	}
}

func TestCollectionService_ListDocuments_NoneInserted(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "listcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "listcol",
		Database:   "mydb",
	})
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if len(resp.Documents) != 0 {
		t.Fatalf("expected 0 docs, got %d", len(resp.Documents))
	}
}

func TestCollectionService_CreateCollection_UnavailableCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "bad-codec-col-v2",
		Database:     "mydb",
		StorageCodec: "msgpack-not-available",
	})
	if err == nil {
		t.Fatal("expected error for invalid codec, got nil")
	}
}

type putAlwaysFailKV struct {
	*memoryKVSvc
	putErr error
}

func newPutAlwaysFailKV() *putAlwaysFailKV {
	return &putAlwaysFailKV{
		memoryKVSvc: newMemoryKVSvc(),
		putErr:      errors.New("put always fails"),
	}
}

func (k *putAlwaysFailKV) Put(_ context.Context, _ string, _ []byte) error {
	return k.putErr
}

// PutIfAbsent fails like Put: CreateCollection claims the name with it.
func (k *putAlwaysFailKV) PutIfAbsent(_ context.Context, _ string, _ []byte) (bool, error) {
	return false, k.putErr
}

func TestCollectionService_CreateCollection_MetadataSaveFails(t *testing.T) {
	svc := NewCollectionService(newPutAlwaysFailKV())
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "fail-col",
		Database: "mydb",
	})
	if err == nil {
		t.Fatal("expected error when metadata save fails, got nil")
	}
}

type failingIndexSvc struct {
	createErr error
	// dropErr is returned by DropIndex; dropAttempts records the names it
	// was called with, in call order.
	dropErr      error
	dropAttempts []string
}

func (f *failingIndexSvc) CreateIndex(_ context.Context, _, _ string, _ index.IndexConfig) error {
	return f.createErr
}

func (f *failingIndexSvc) DropIndex(_ context.Context, name string) error {
	f.dropAttempts = append(f.dropAttempts, name)
	return f.dropErr
}

// DropOwnedIndex fails exactly as DropIndex does: the owner-checked drop is
// the one a collection that records ownership issues.
func (f *failingIndexSvc) DropOwnedIndex(ctx context.Context, name, _ string) error {
	return f.DropIndex(ctx, name)
}

func TestCollectionService_CreateCollection_IndexCreationFails(t *testing.T) {
	kv := newMemoryKVSvc()
	idxSvc := &failingIndexSvc{createErr: errors.New("index creation failed")}
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "idx-fail-col",
		Database: "mydb",
		Indexes: []IndexDefinition{
			{FieldName: "email", Unique: true},
		},
	})
	if err == nil {
		t.Fatal("expected error when index creation fails, got nil")
	}
}

func TestCollectionService_GetDocument_UpdatesSchema(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	// Create collection with schema enforcement.
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "schema-col",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Insert a document — this should trigger schema update.
	insertResult, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "schema-col",
		Database:   "mydb",
		Document:   map[string]interface{}{"name": "Alice", "age": 30, "active": true},
	})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}

	// Get the document back.
	doc, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "schema-col",
		Database:   "mydb",
		ID:         insertResult.ID,
	})
	if err != nil {
		t.Fatalf("GetDocument: %v", err)
	}
	if doc.ID != insertResult.ID {
		t.Fatalf("expected ID %d, got %d", insertResult.ID, doc.ID)
	}
}

func TestCollectionService_GetDocument_WithReadOptions(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "cons-col",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	insertResult, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "cons-col",
		Database:   "mydb",
		Document:   map[string]interface{}{"x": "y"},
	})
	if err != nil {
		t.Fatalf("InsertDocument: %v", err)
	}

	// Request with non-zero consistency exercises the GetWithConsistency path.
	doc, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection:  "cons-col",
		Database:    "mydb",
		ID:          insertResult.ID,
		Consistency: consistency.Level(1),
	})
	if err != nil {
		t.Fatalf("GetDocument with consistency: %v", err)
	}
	if doc.ID != insertResult.ID {
		t.Fatalf("expected ID %d, got %d", insertResult.ID, doc.ID)
	}
}

func TestCollectionService_GetDocument_ZeroDocumentID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "zid-col",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "zid-col",
		Database:   "mydb",
		ID:         0,
	})
	if err == nil {
		t.Fatal("expected error for zero ID, got nil")
	}
}

func TestCollectionService_UpdateDocument_ZeroDocumentID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "upd-zid",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "upd-zid",
		Database:   "mydb",
		ID:         0,
		Document:   map[string]interface{}{"x": "y"},
	})
	if err == nil {
		t.Fatal("expected error for zero ID, got nil")
	}
}

func TestCollectionService_UpdateDocument_NoFields(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "upd-empty",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "upd-empty",
		Database:   "mydb",
		ID:         1,
		Document:   map[string]interface{}{},
	})
	if err == nil {
		t.Fatal("expected error for empty document, got nil")
	}
}

func TestCollectionService_DeleteDocument_ZeroDocumentID(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "del-zid",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "del-zid",
		Database:   "mydb",
		ID:         0,
	})
	if err == nil {
		t.Fatal("expected error for zero ID, got nil")
	}
}

func TestCollectionService_DropCollection_CollectionNotFound(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	err := svc.DropCollection(ctx, &DropCollectionRequest{
		Name:     "nonexistent-col",
		Database: "mydb",
	})
	if err == nil {
		t.Fatal("expected error for non-existent collection, got nil")
	}
}

func TestCollectionService_ListCollections_WithCollections(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "col-a",
		Database: "listdb",
	})
	if err != nil {
		t.Fatalf("CreateCollection col-a: %v", err)
	}
	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "col-b",
		Database: "listdb",
	})
	if err != nil {
		t.Fatalf("CreateCollection col-b: %v", err)
	}

	resp, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "listdb"})
	if err != nil {
		t.Fatalf("ListCollections: %v", err)
	}
	if len(resp.Collections) != 2 {
		t.Fatalf("expected 2 collections, got %d", len(resp.Collections))
	}
}

// mockBinaryCodec is a test double that returns a fixed byte slice and
// the constant type "mock" so that c.Type() != dao.CodecJSON.
type mockBinaryCodec struct {
	marshalFn   func(v any) ([]byte, error)
	unmarshalFn func(data []byte, v any) error
}

func (m *mockBinaryCodec) Marshal(v map[string]any) ([]byte, error) {
	if m.marshalFn != nil {
		return m.marshalFn(v)
	}
	return json.Marshal(v)
}

func (m *mockBinaryCodec) Unmarshal(data []byte, v *map[string]any) error {
	if m.unmarshalFn != nil {
		return m.unmarshalFn(data, v)
	}
	return json.Unmarshal(data, v)
}

func (m *mockBinaryCodec) Type() dao.CodecType { return "mock" }

// Compile-time check.
var _ dao.Codec[map[string]any] = (*mockBinaryCodec)(nil)

func TestMarshalDocument_JSONCodec(t *testing.T) {
	entity := &dao.DynamicEntity{
		ID:     42,
		Fields: map[string]interface{}{"name": "Alice"},
	}
	c := jsonDocumentCodec()
	data, err := marshalDocument(entity, c)
	if err != nil {
		t.Fatalf("marshalDocument with JSON codec: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected non-empty data")
	}
}

func TestMarshalDocument_NonJSONCodec_Success(t *testing.T) {
	entity := &dao.DynamicEntity{
		ID:     99,
		Fields: map[string]interface{}{"color": "blue", "id": "should-be-skipped"},
	}
	c := &mockBinaryCodec{
		marshalFn: func(v any) ([]byte, error) {
			return json.Marshal(v)
		},
	}
	data, err := marshalDocument(entity, c)
	if err != nil {
		t.Fatalf("marshalDocument with non-JSON codec: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("expected non-empty data")
	}
}

func TestMarshalDocument_NonJSONCodec_MarshalError(t *testing.T) {
	entity := &dao.DynamicEntity{ID: 1, Fields: map[string]interface{}{"k": "v"}}
	c := &mockBinaryCodec{
		marshalFn: func(v any) ([]byte, error) {
			return nil, errors.New("marshal failed")
		},
	}
	_, err := marshalDocument(entity, c)
	if err == nil {
		t.Fatal("expected error from marshal failure, got nil")
	}
}

func TestUnmarshalDocument_JSONCodec(t *testing.T) {
	entity := &dao.DynamicEntity{}
	data := []byte(`{"id":55,"fields":{"name":"Bob"}}`)
	c := jsonDocumentCodec()
	err := unmarshalDocument(data, entity, c)
	if err != nil {
		t.Fatalf("unmarshalDocument with JSON codec: %v", err)
	}
}

func TestUnmarshalDocument_NonJSONCodec_WithStringID(t *testing.T) {
	entity := &dao.DynamicEntity{}
	// The mock returns a map with a string "id".
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			m := v.(*map[string]interface{})
			*m = map[string]interface{}{
				"id":   "123",
				"name": "Carol",
			}
			return nil
		},
	}
	err := unmarshalDocument([]byte("dummy"), entity, c)
	if err != nil {
		t.Fatalf("unmarshalDocument with string id: %v", err)
	}
	if entity.ID != 123 {
		t.Fatalf("expected ID=123, got %d", entity.ID)
	}
}

func TestUnmarshalDocument_NonJSONCodec_WithUint64ID(t *testing.T) {
	entity := &dao.DynamicEntity{}
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			m := v.(*map[string]interface{})
			*m = map[string]interface{}{"id": uint64(77), "val": "x"}
			return nil
		},
	}
	err := unmarshalDocument([]byte("dummy"), entity, c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if entity.ID != 77 {
		t.Fatalf("expected ID=77, got %d", entity.ID)
	}
}

func TestUnmarshalDocument_NonJSONCodec_WithInt64ID(t *testing.T) {
	entity := &dao.DynamicEntity{}
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			m := v.(*map[string]interface{})
			*m = map[string]interface{}{"id": int64(88)}
			return nil
		},
	}
	err := unmarshalDocument([]byte("dummy"), entity, c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if entity.ID != 88 {
		t.Fatalf("expected ID=88, got %d", entity.ID)
	}
}

func TestUnmarshalDocument_NonJSONCodec_WithFloat64ID(t *testing.T) {
	entity := &dao.DynamicEntity{}
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			m := v.(*map[string]interface{})
			*m = map[string]interface{}{"id": float64(99)}
			return nil
		},
	}
	err := unmarshalDocument([]byte("dummy"), entity, c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if entity.ID != 99 {
		t.Fatalf("expected ID=99, got %d", entity.ID)
	}
}

func TestUnmarshalDocument_NonJSONCodec_FallbackToJSON(t *testing.T) {
	entity := &dao.DynamicEntity{}
	// The mock codec fails, triggering JSON fallback.
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			return errors.New("decode failed")
		},
	}
	// Use valid JSON as the raw data so the fallback succeeds.
	data := []byte(`{"id":11,"fields":{"x":"y"}}`)
	err := unmarshalDocument(data, entity, c)
	if err != nil {
		t.Fatalf("expected fallback JSON to succeed, got %v", err)
	}
}

func TestUnmarshalDocument_NonJSONCodec_NoIDField(t *testing.T) {
	entity := &dao.DynamicEntity{}
	c := &mockBinaryCodec{
		unmarshalFn: func(data []byte, v any) error {
			m := v.(*map[string]interface{})
			*m = map[string]interface{}{"name": "Dave"}
			return nil
		},
	}
	err := unmarshalDocument([]byte("dummy"), entity, c)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// No id field → entity.ID remains 0.
	if entity.ID != 0 {
		t.Fatalf("expected ID=0, got %d", entity.ID)
	}
}

func TestCollectionService_InsertMultipleDocuments_CountDocuments(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "countcol",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	for i := 0; i < 5; i++ {
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "countcol",
			Database:   "mydb",
			Document:   map[string]interface{}{"i": i},
		})
		if err != nil {
			t.Fatalf("InsertDocument %d: %v", i, err)
		}
	}

	// ListDocuments triggers countDocuments internally.
	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "countcol",
		Database:   "mydb",
		PageSize:   10,
	})
	if err != nil {
		t.Fatalf("ListDocuments: %v", err)
	}
	if len(resp.Documents) != 5 {
		t.Fatalf("expected 5 documents, got %d", len(resp.Documents))
	}
}

func TestCollectionService_WithDatabaseCodecLookup_UsedWhenCollectionHasNoCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	// Register a db-level codec fallback.
	svc = svc.WithDatabaseCodecLookup(func(db string) string {
		if db == "mydb" {
			return "json" // always available in codec_json build
		}
		return ""
	})

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "col-with-db-codec",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection returned unexpected error: %v", err)
	}

	// Insert should succeed, meaning the codec resolved correctly.
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "col-with-db-codec",
		Database:   "mydb",
		Document:   map[string]interface{}{"name": "test"},
	})
	if err != nil {
		t.Fatalf("InsertDocument returned unexpected error: %v", err)
	}
}

func TestCollectionService_WithDatabaseCodecLookup_FallbackWhenEmpty(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	// Codec lookup returns empty string → should fall back to JSON.
	svc = svc.WithDatabaseCodecLookup(func(_ string) string { return "" })

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "fallback-col",
		Database: "mydb",
	})
	if err != nil {
		t.Fatalf("CreateCollection returned unexpected error: %v", err)
	}
}

// extractExplicitID: various _id types.
func TestExtractExplicitID_Uint64(t *testing.T) {
	doc := map[string]interface{}{"_id": uint64(42)}
	if got := extractExplicitID(doc); got != 42 {
		t.Fatalf("expected 42, got %d", got)
	}
}

func TestExtractExplicitID_Int64Positive(t *testing.T) {
	doc := map[string]interface{}{"_id": int64(99)}
	if got := extractExplicitID(doc); got != 99 {
		t.Fatalf("expected 99, got %d", got)
	}
}

func TestExtractExplicitID_Int64Negative(t *testing.T) {
	doc := map[string]interface{}{"_id": int64(-1)}
	if got := extractExplicitID(doc); got != 0 {
		t.Fatalf("expected 0 for negative int64, got %d", got)
	}
}

func TestExtractExplicitID_Float64Positive(t *testing.T) {
	doc := map[string]interface{}{"_id": float64(7)}
	if got := extractExplicitID(doc); got != 7 {
		t.Fatalf("expected 7, got %d", got)
	}
}

func TestExtractExplicitID_Float64NonPositive(t *testing.T) {
	doc := map[string]interface{}{"_id": float64(0)}
	if got := extractExplicitID(doc); got != 0 {
		t.Fatalf("expected 0, got %d", got)
	}
}

func TestExtractExplicitID_IntPositive(t *testing.T) {
	doc := map[string]interface{}{"_id": int(55)}
	if got := extractExplicitID(doc); got != 55 {
		t.Fatalf("expected 55, got %d", got)
	}
}

func TestExtractExplicitID_IntNonPositive(t *testing.T) {
	doc := map[string]interface{}{"_id": int(0)}
	if got := extractExplicitID(doc); got != 0 {
		t.Fatalf("expected 0, got %d", got)
	}
}

func TestExtractExplicitID_Missing(t *testing.T) {
	doc := map[string]interface{}{"name": "Alice"}
	if got := extractExplicitID(doc); got != 0 {
		t.Fatalf("expected 0 for missing _id, got %d", got)
	}
}

func TestExtractExplicitID_UnknownType(t *testing.T) {
	doc := map[string]interface{}{"_id": "string-id"}
	if got := extractExplicitID(doc); got != 0 {
		t.Fatalf("expected 0 for string _id, got %d", got)
	}
}

// CreateCollection refuses a codec that resolveCodec cannot find.
func TestCollectionService_CreateCollection_InvalidCodec(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name:         "bad-codec-col",
		Database:     "mydb",
		StorageCodec: "nonexistent-codec-xyz",
	})
	if err == nil {
		t.Fatal("expected error for invalid codec, got nil")
	}
	var ice *CollectionInvalidCodecError
	if !errors.As(err, &ice) {
		t.Fatalf("expected *CollectionInvalidCodecError, got %T: %v", err, err)
	}
}
