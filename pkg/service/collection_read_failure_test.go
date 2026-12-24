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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
)

// This file covers what get, update and delete answer when the store cannot
// read the document (go-qrdb#2926): the failure and its cause, never "not
// found", which is reserved for a document that is absent.

// consistencyFaultKVSvc fails document reads made at an explicit consistency
// level. faultingKVSvc's hook covers only the plain Get.
type consistencyFaultKVSvc struct {
	*faultingKVSvc
	err error
}

func (f *consistencyFaultKVSvc) GetWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) ([]byte, error) {
	if f.err != nil && isDoc(key) {
		return nil, f.err
	}
	return f.faultingKVSvc.GetWithConsistency(ctx, key, opts)
}

// failDocumentReads makes every plain document read of kv answer err.
func failDocumentReads(kv *faultingKVSvc, err error) {
	kv.onGet = func(key string) (bool, []byte, error) {
		return isDoc(key), nil, err
	}
}

// requireReadFailure asserts err reports a failed document read with its
// cause, and is not a not-found.
func requireReadFailure(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var notFound *CollectionDocumentNotFoundError
	require.NotErrorAs(t, err, &notFound, "a failed read must not answer that the document is absent")
	require.ErrorIs(t, err, errStorage, "the cause must be kept")
	var meta *CollectionMetadataError
	require.ErrorAs(t, err, &meta)
	assert.False(t, meta.OutcomeUnknown(), "nothing was written, so the outcome is known")
}

func TestCollectionService_GetDocument_FailedReadIsNotNotFound(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyUnixNano, "")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"name": "alice"})

	failDocumentReads(kv, errStorage)
	_, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id})
	requireReadFailure(t, err)
}

func TestCollectionService_GetDocument_FailedConsistencyReadIsNotNotFound(t *testing.T) {
	ctx := context.Background()
	kv := &consistencyFaultKVSvc{faultingKVSvc: newFaultingKVSvc()}
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyUnixNano, "")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"name": "alice"})

	req := &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id, Consistency: consistency.Eventual}
	_, err := svc.GetDocument(ctx, req)
	require.NoError(t, err)

	kv.err = errStorage
	_, err = svc.GetDocument(ctx, req)
	requireReadFailure(t, err)
}

func TestCollectionService_UpdateDocument_FailedReadIsNotNotFound(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyUnixNano, "")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"name": "alice"})

	failDocumentReads(kv, errStorage)
	_, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Database: "mydb", Collection: "users", ID: id, Document: map[string]interface{}{"name": "bob"},
	})
	requireReadFailure(t, err)

	kv.onGet = nil
	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id})
	require.NoError(t, err)
	assert.Equal(t, "alice", got.Document["name"], "the refused update must not have written")
}

func TestCollectionService_DeleteDocument_FailedReadIsNotNotFound(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyUnixNano, "")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"name": "alice"})

	failDocumentReads(kv, errStorage)
	_, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "mydb", Collection: "users", ID: id})
	requireReadFailure(t, err)

	kv.onGet = nil
	_, err = svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id})
	require.NoError(t, err, "the refused delete must not have removed the document")
}

// TestCollectionService_AbsentDocumentIsNotFound pins the other half: every
// way a store reports an absent key -- a not-found error, that error wrapped
// in a read error, or no value and no error -- is still not-found.
func TestCollectionService_AbsentDocumentIsNotFound(t *testing.T) {
	for name, storeErr := range map[string]error{
		"not-found error":         &KeyNotFoundError{Key: "k"},
		"wrapped not-found error": &ReadError{Err: &KeyNotFoundError{Key: "k"}},
		"no value and no error":   nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := newFaultingKVSvc()
			svc := NewCollectionService(kv)
			createCollection(t, svc, "mydb", "users", IDStrategyUnixNano, "")
			failDocumentReads(kv, storeErr)

			var notFound *CollectionDocumentNotFoundError
			_, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 7})
			require.ErrorAs(t, err, &notFound)
			_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
				Database: "mydb", Collection: "users", ID: 7, Document: map[string]interface{}{"name": "bob"},
			})
			require.ErrorAs(t, err, &notFound)
			_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "mydb", Collection: "users", ID: 7})
			require.ErrorAs(t, err, &notFound)
		})
	}
}
