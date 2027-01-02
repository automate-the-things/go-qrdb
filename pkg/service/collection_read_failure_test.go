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
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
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

// recordingJournal records each Record call, and what the collection's
// metadata held at that moment, so a test can check the entry is written
// BEFORE the transition it announces.
type recordingJournal struct {
	mu      sync.Mutex
	kv      *memoryKVSvc
	calls   []string
	stateAt []string
	err     error
}

var _ CollectionWorkJournal = (*recordingJournal)(nil)

func (r *recordingJournal) Record(ctx context.Context, database, name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, database+"/"+name)
	state := "absent"
	if raw, err := r.kv.Get(ctx, collectionMetadataKey(database, name)); err == nil && raw != nil {
		info, _, lerr := (&CollectionService{kvSvc: r.kv}).loadCollectionRecord(ctx, database, name)
		if lerr == nil {
			state = info.State
		}
	}
	r.stateAt = append(r.stateAt, state)
	return r.err
}

// TestWorkJournal_RecordedBeforeEveryTransition: a create is recorded before
// its CREATING record exists, and a drop before its DROPPING mark, so a crash
// right after either transition always leaves the sweeper an entry. A drop
// re-issued on a collection already DROPPING records nothing new.
func TestWorkJournal_RecordedBeforeEveryTransition(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	j := &recordingJournal{kv: kv}
	svc := NewCollectionService(kv).WithWorkJournal(j)

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	markStored(t, kv, "db", "c", CollectionStateActive)
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))

	assert.Equal(t, []string{"db/c", "db/c"}, j.calls)
	assert.Equal(t, []string{"absent", CollectionStateActive}, j.stateAt, "each entry precedes its transition")

	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "d"})
	require.NoError(t, err)
	markStored(t, kv, "db", "d", CollectionStateDropping)
	j.calls = nil
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "d"}))
	assert.Empty(t, j.calls, "resuming a drop already recorded records nothing")
}

// TestWorkJournal_FailureFailsTheTransition: a transition the sweeper could
// not find is one nobody finishes, so a journal that cannot be written fails
// the create or drop before anything changes.
func TestWorkJournal_FailureFailsTheTransition(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	j := &recordingJournal{kv: kv, err: errors.New("journal unavailable")}
	svc := NewCollectionService(kv).WithWorkJournal(j)

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	assert.Equal(t, "journal", metadataOp(t, err))
	_, gerr := svc.GetCollectionInfo(ctx, "db", "c")
	var notFound *CollectionNotFoundError
	assert.ErrorAs(t, gerr, &notFound, "nothing is created")

	j.err = nil
	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	j.err = errors.New("journal unavailable")
	err = svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	assert.Equal(t, "journal", metadataOp(t, err))
	info, gerr := svc.GetCollectionInfo(ctx, "db", "c")
	require.NoError(t, gerr)
	assert.Equal(t, CollectionStateActive, info.State, "the collection is not marked")
}
