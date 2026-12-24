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

package service

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
)

// This file covers what a field_hash collection does with a document that
// does not carry the hash field (go-qrdb#2926). Every such document used to be
// stored under ID 0, each overwriting the one before it.

// documentCount returns how many document keys kv holds.
func documentCount(kv *memoryKVSvc) int {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	n := 0
	for key := range kv.data {
		if isDoc(strings.TrimPrefix(key, kv.ns)) {
			n++
		}
	}
	return n
}

func TestCollectionService_FieldHash_MissingFieldIsRefused(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyFieldHash, "email")

	for _, doc := range []map[string]interface{}{
		{"name": "alice"},
		{"name": "bob"},
		{"_id": 0, "name": "carol"},
	} {
		_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: doc})
		var missing *CollectionMissingFieldHashError
		require.ErrorAs(t, err, &missing)
		assert.Contains(t, err.Error(), `"email"`, "the refusal must name the field")
	}
	assert.Zero(t, documentCount(kv), "a refused insert must store nothing")

	info, err := svc.loadActiveCollection(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Empty(t, info.Schema, "a refused insert must not teach the schema")
}

func TestCollectionService_FieldHash_ExplicitIDNeedsNoHashField(t *testing.T) {
	svc := newTestCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyFieldHash, "email")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 9, "name": "alice"})
	assert.Equal(t, uint64(9), id)
}

func TestCollectionService_FieldHash_IdentityFieldIsRefusedAtCreate(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Database: "mydb", Name: "users", IDStrategy: IDStrategyFieldHash, FieldHash: DocumentIDField,
	})
	var missing *CollectionMissingFieldHashError
	require.ErrorAs(t, err, &missing)
	assert.Contains(t, err.Error(), `"_id"`)

	_, err = svc.loadActiveCollection(ctx, "mydb", "users")
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound, "a refused create must create nothing")
}

// TestCollectionService_FieldHash_IdentityFieldInStoredCollection covers a
// collection whose metadata already names "_id" as the hash field: the
// identity is stripped before hashing, so a generated ID is impossible there
// and the insert is refused rather than stored under ID 0.
func TestCollectionService_FieldHash_IdentityFieldInStoredCollection(t *testing.T) {
	svc := newTestCollectionService()
	info := &CollectionInfo{Database: "mydb", Name: "old", IDStrategy: IDStrategyFieldHash, FieldHash: DocumentIDField}
	fields := documentFields(map[string]interface{}{"_id": 0, "name": "alice"})
	id, err := svc.nextDocumentID(context.Background(), info, &dao.DynamicEntity{Fields: fields})
	var missing *CollectionMissingFieldHashError
	require.ErrorAs(t, err, &missing)
	assert.Zero(t, id)
}

// zeroIDGenerator stands in for a value whose hash comes out as 0.
type zeroIDGenerator struct{}

func (zeroIDGenerator) NextID(dao.Entity) uint64 { return 0 }

func TestCollectionService_FieldHash_ZeroHashIsRefused(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyFieldHash, "email")
	info, err := svc.loadActiveCollection(ctx, "mydb", "users")
	require.NoError(t, err)
	svc.idGens.Store(collectionIDGenKey(info), dao.IDGenerator(zeroIDGenerator{}))

	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users", Document: map[string]interface{}{"email": "a@example.com"},
	})
	var zero *CollectionInvalidDocumentIDError
	require.ErrorAs(t, err, &zero)
	assert.Zero(t, documentCount(kv))
}

// TestCollectionService_FieldHash_NullValuesShareOneID pins the documented
// behaviour: null is a value like any other, so all documents whose hash field
// is null have one natural key and the last insert replaces the others.
func TestCollectionService_FieldHash_NullValuesShareOneID(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyFieldHash, "email")

	first := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"email": nil, "name": "alice"})
	require.NotZero(t, first)
	resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users", Document: map[string]interface{}{"email": nil, "name": "bob"},
	})
	require.NoError(t, err)
	assert.Equal(t, first, resp.ID)
	assert.True(t, resp.Replaced)
	assert.Equal(t, "alice", resp.Previous["name"])
}

// TestCollectionService_FieldHash_UpdateAndUpsertKeepTheRequestID pins that
// both verbs take the identity from the request: changing or dropping the hash
// field neither moves the document nor is refused.
func TestCollectionService_FieldHash_UpdateAndUpsertKeepTheRequestID(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyFieldHash, "email")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"email": "a@example.com"})

	for _, doc := range []map[string]interface{}{
		{"email": "b@example.com"},
		{"name": "no hash field"},
	} {
		updated, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{Database: "mydb", Collection: "users", ID: id, Document: doc})
		require.NoError(t, err)
		assert.Equal(t, id, updated.ID)

		upserted, err := svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: id, Document: doc})
		require.NoError(t, err)
		assert.True(t, upserted.Replaced)

		got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id})
		require.NoError(t, err)
		assert.Equal(t, doc, got.Document)
	}
	assert.Equal(t, 1, documentCount(kv), "the document must not have moved")
}
