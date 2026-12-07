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
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// This file covers what an explicitly supplied document _id does to a
// collection (go-qrdb#447): it reserves the collection's ID counter against
// itself, and it never writes over a document that already holds it.
//
// The replicated wiring here is the production one -- newIncrementCollectionService
// builds a real SequenceService over a store that evaluates compare-and-swap
// preconditions the way the state machine does -- so SequenceServicer.Advance
// is exercised as implemented, not as stubbed.

// insertDoc inserts doc and returns the ID the service assigned.
func insertDoc(t *testing.T, svc *CollectionService, database, collection string, doc map[string]interface{}) uint64 {
	t.Helper()
	resp, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{
		Database:   database,
		Collection: collection,
		Document:   doc,
	})
	require.NoError(t, err)
	return resp.ID
}

// createCollection creates a collection with the given strategy.
func createCollection(t *testing.T, svc *CollectionService, database, name, strategy, fieldHash string) {
	t.Helper()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Database:   database,
		Name:       name,
		IDStrategy: strategy,
		FieldHash:  fieldHash,
	})
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// The defect
// ---------------------------------------------------------------------------

// TestCollectionService_ExplicitIDReservesTheCounter is the failing-first
// test for go-qrdb#447.
//
// Measured on the commit before this change, with exactly this wiring:
//
//	insert {"_id": 1, "who": "explicit"}   -> id 1
//	insert {"who": "auto"}                 -> id 1        <-- reissued
//	get id 1                               -> map[who:auto]
//	list                                   -> 1 document
//
// Two successful inserts, one surviving document, no error anywhere.
func TestCollectionService_ExplicitIDReservesTheCounter(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	explicitID := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 1, "who": "explicit"})
	require.Equal(t, uint64(1), explicitID, "an explicit _id must be honoured verbatim")

	generatedID := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "auto"})
	assert.Equal(t, uint64(2), generatedID, "the counter must have been advanced past the explicit id")

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 1})
	require.NoError(t, err)
	assert.Equal(t, "explicit", got.Document["who"], "the explicitly inserted document must still be there")

	list, err := svc.ListDocuments(ctx, &ListDocumentsRequest{Database: "mydb", Collection: "users"})
	require.NoError(t, err)
	assert.Equal(t, int64(2), list.TotalCount, "two successful inserts must leave two documents")
}

// TestCollectionService_ExplicitIDReservesTheCounter_ProcessLocalFallback
// runs the same measurement against the OTHER implementation of
// IDStrategyIncrement -- the process-local dao.AtomicIncrementGenerator used
// when no SequenceServicer is wired (the dedicated-store bundle, see
// pkg/server/database_barrier_services.go).
//
// The two must not disagree about this. go-qrdb#411 found them disagreeing
// about what a recreated collection does, and the only wiring that matched
// the documentation was the one that cannot deliver unique IDs at all.
func TestCollectionService_ExplicitIDReservesTheCounter_ProcessLocalFallback(t *testing.T) {
	svc := NewCollectionService(newResolvedKVSvc())
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	require.Equal(t, uint64(1), insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 1, "who": "explicit"}))
	assert.Equal(t, uint64(2), insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "auto"}))
}

// TestCollectionService_ExplicitID_BothIncrementWiringsAgree pins the two
// implementations to the same observable sequence of IDs across a mixed run
// of explicit and generated inserts, rather than checking each separately
// and hoping the expectations were written consistently.
func TestCollectionService_ExplicitID_BothIncrementWiringsAgree(t *testing.T) {
	run := func(svc *CollectionService) []uint64 {
		createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
		return []uint64{
			insertDoc(t, svc, "mydb", "users", map[string]interface{}{"n": 0}),
			insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 5, "n": 1}),
			insertDoc(t, svc, "mydb", "users", map[string]interface{}{"n": 2}),
			insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 3, "n": 3}),
			insertDoc(t, svc, "mydb", "users", map[string]interface{}{"n": 4}),
		}
	}

	replicated, _, _ := newIncrementCollectionService()
	fallback := NewCollectionService(newResolvedKVSvc())

	replicatedIDs := run(replicated)
	fallbackIDs := run(fallback)

	assert.Equal(t, []uint64{1, 5, 6, 3, 7}, replicatedIDs,
		"an explicit id below the watermark must not lower it, and one above it must raise it")
	assert.Equal(t, replicatedIDs, fallbackIDs,
		"the replicated and process-local implementations of IDStrategyIncrement must agree about an explicit _id")
}

// TestCollectionService_RecreateThenReimport is the workflow go-qrdb#411
// created and go-qrdb#447 made dangerous: drop a collection, recreate it
// under the same name (the counter now restarts at 1), re-import the
// documents carrying their original IDs, then insert without one.
func TestCollectionService_RecreateThenReimport(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()

	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	for i := 1; i <= 3; i++ {
		insertDoc(t, svc, "mydb", "users", map[string]interface{}{"n": i})
	}
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	for i := 1; i <= 3; i++ {
		require.Equal(t, uint64(i), insertDoc(t, svc, "mydb", "users",
			map[string]interface{}{"_id": i, "imported": true}))
	}

	assert.Equal(t, uint64(4), insertDoc(t, svc, "mydb", "users", map[string]interface{}{"fresh": true}),
		"the first generated id after a re-import must clear every re-imported id")

	list, err := svc.ListDocuments(ctx, &ListDocumentsRequest{Database: "mydb", Collection: "users"})
	require.NoError(t, err)
	assert.Equal(t, int64(4), list.TotalCount, "no re-imported document may have been overwritten")
}

// ---------------------------------------------------------------------------
// The guard: an insert may not destroy a stored document silently
// ---------------------------------------------------------------------------

// TestCollectionService_InsertDocument_ExplicitIDCollisionIsRefused covers
// every ID strategy, because an explicit _id is a claim on an identity on
// all three of them -- it is never a strategy's generated value. Measured
// before the change: all three silently overwrote and reported success.
func TestCollectionService_InsertDocument_ExplicitIDCollisionIsRefused(t *testing.T) {
	for _, tc := range []struct {
		strategy  string
		fieldHash string
	}{
		{IDStrategyUnixNano, ""},
		{IDStrategyIncrement, ""},
		{IDStrategyFieldHash, "name"},
	} {
		t.Run(tc.strategy, func(t *testing.T) {
			ctx := context.Background()
			svc, _, _ := newIncrementCollectionService()
			createCollection(t, svc, "mydb", "c", tc.strategy, tc.fieldHash)

			require.Equal(t, uint64(7), insertDoc(t, svc, "mydb", "c",
				map[string]interface{}{"_id": 7, "name": "first", "who": "first"}))

			_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
				Database: "mydb", Collection: "c",
				Document: map[string]interface{}{"_id": 7, "name": "second", "who": "second"},
			})
			var exists *CollectionDocumentExistsError
			require.ErrorAs(t, err, &exists, "a second insert claiming a taken _id must be refused")
			assert.True(t, exists.Explicit, "the error must record that the caller supplied the id")
			assert.Equal(t, uint64(7), exists.ID)
			assert.Equal(t, "mydb", exists.Database)
			assert.Equal(t, "c", exists.Collection)

			got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "c", ID: 7})
			require.NoError(t, err)
			assert.Equal(t, "first", got.Document["who"], "the refused insert must not have written anything")
		})
	}
}

// TestCollectionService_InsertDocument_FieldHashReinsertStaysIdempotent is
// the one collision the guard must NOT refuse. docs/collections/architecture.md
// promises field_hash for the case where "the document has a natural key and
// re-inserting it must be idempotent"; the ID is derived from that key, so
// resolving to an occupied ID is the strategy working, not data loss.
func TestCollectionService_InsertDocument_FieldHashReinsertStaysIdempotent(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "c", IDStrategyFieldHash, "name")

	first := insertDoc(t, svc, "mydb", "c", map[string]interface{}{"name": "bob", "v": float64(1)})
	second := insertDoc(t, svc, "mydb", "c", map[string]interface{}{"name": "bob", "v": float64(2)})
	require.Equal(t, first, second, "the same natural key must resolve to the same document id")

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "c", ID: first})
	require.NoError(t, err)
	assert.Equal(t, float64(2), got.Document["v"], "the re-insert must have replaced the document")

	list, err := svc.ListDocuments(ctx, &ListDocumentsRequest{Database: "mydb", Collection: "c"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), list.TotalCount)
}

// TestCollectionService_InsertDocument_GeneratedIDCollisionIsRefused proves
// the guard also covers a GENERATED id on a strategy that may not overwrite.
// It is reached by planting a document under the id the counter is about to
// hand out -- which is what the world looked like before this change, and
// what a restored backup or a hand-written key still looks like.
func TestCollectionService_InsertDocument_GeneratedIDCollisionIsRefused(t *testing.T) {
	ctx := context.Background()
	svc, kv, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	docKey := docKeyForTest(t, svc, "mydb", "users", 1)
	require.NoError(t, kv.Put(ctx, docKey, []byte(`{"id":"1","who":"planted"}`)))

	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users",
		Document: map[string]interface{}{"who": "auto"},
	})
	var exists *CollectionDocumentExistsError
	require.ErrorAs(t, err, &exists)
	assert.False(t, exists.Explicit, "the id came from the collection's allocator, not the caller")
	assert.Equal(t, uint64(1), exists.ID)

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 1})
	require.NoError(t, err)
	assert.Equal(t, "planted", got.Document["who"])
}

// TestCollectionService_InsertDocument_ExplicitIDInAFreshCollectionSucceeds
// is the other half of the guard: refusing a collision must not turn into
// refusing explicit IDs, which is the re-import workflow.
func TestCollectionService_InsertDocument_ExplicitIDInAFreshCollectionSucceeds(t *testing.T) {
	for _, tc := range []struct {
		strategy  string
		fieldHash string
	}{
		{IDStrategyUnixNano, ""},
		{IDStrategyIncrement, ""},
		{IDStrategyFieldHash, "name"},
	} {
		t.Run(tc.strategy, func(t *testing.T) {
			svc, _, _ := newIncrementCollectionService()
			createCollection(t, svc, "mydb", "c", tc.strategy, tc.fieldHash)
			assert.Equal(t, uint64(99), insertDoc(t, svc, "mydb", "c",
				map[string]interface{}{"_id": 99, "name": "n"}))
		})
	}
}

// ---------------------------------------------------------------------------
// mayOverwrite
// ---------------------------------------------------------------------------

func TestMayOverwrite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		strategy string
		explicit bool
		want     bool
	}{
		{"field_hash generated is the documented idempotent re-insert", IDStrategyFieldHash, false, true},
		{"field_hash explicit is a claim, not a natural key", IDStrategyFieldHash, true, false},
		{"increment generated must never land on a live document", IDStrategyIncrement, false, false},
		{"increment explicit", IDStrategyIncrement, true, false},
		{"unix_nano generated collides only on a same-nanosecond insert", IDStrategyUnixNano, false, false},
		{"unix_nano explicit", IDStrategyUnixNano, true, false},
		{"an unknown strategy is never allowed to overwrite", "no-such-strategy", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, mayOverwrite(tc.strategy, tc.explicit))
		})
	}
}

// ---------------------------------------------------------------------------
// reserveExplicitDocumentID
// ---------------------------------------------------------------------------

// TestCollectionService_ReserveExplicitDocumentID_RaisesTheReplicatedCounter
// asserts the effect on the sequence itself rather than on a later insert,
// so a regression names the counter instead of the symptom.
func TestCollectionService_ReserveExplicitDocumentID_RaisesTheReplicatedCounter(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	seq := NewSequenceService(seqStore, seqStore)
	svc := NewCollectionService(kv).WithSequenceService(seq)

	info := &CollectionInfo{Database: "mydb", Name: "users", IDStrategy: IDStrategyIncrement}
	require.NoError(t, svc.reserveExplicitDocumentID(ctx, info, 40))

	current, err := seq.Peek(ctx, "mydb", collectionSequenceName(info))
	require.NoError(t, err)
	assert.Equal(t, uint64(40), current)

	// Advance is defined to be a no-op once the counter is at or past the
	// target, so a lower explicit id must not lower the watermark.
	require.NoError(t, svc.reserveExplicitDocumentID(ctx, info, 7))
	current, err = seq.Peek(ctx, "mydb", collectionSequenceName(info))
	require.NoError(t, err)
	assert.Equal(t, uint64(40), current, "an explicit id below the watermark must not lower it")
}

// TestCollectionService_ReserveExplicitDocumentID_NoCounterToReserve covers
// the strategies whose IDs are not drawn from a counter. They must reserve
// nothing at all -- not "reserve zero", nothing: a sequence key created for
// a unix_nano collection would be a leak with no owner.
func TestCollectionService_ReserveExplicitDocumentID_NoCounterToReserve(t *testing.T) {
	for _, strategy := range []string{IDStrategyUnixNano, IDStrategyFieldHash, "no-such-strategy"} {
		t.Run(strategy, func(t *testing.T) {
			ctx := context.Background()
			kv := newResolvedKVSvc()
			seqStore := newFakeCatalogStore()
			svc := NewCollectionService(kv).WithSequenceService(NewSequenceService(seqStore, seqStore))

			info := &CollectionInfo{Database: "mydb", Name: "c", IDStrategy: strategy, FieldHash: "name"}
			require.NoError(t, svc.reserveExplicitDocumentID(ctx, info, 500))

			_, err := seqStore.Get(ctx, tableSequenceKey("mydb", collectionSequenceName(info)))
			var notFound *KeyNotFoundError
			assert.ErrorAs(t, err, &notFound, "a strategy with no counter must not create a sequence key")
		})
	}
}

// TestCollectionService_ReserveExplicitDocumentID_SequenceFailureFailsTheInsert
// is the failure direction: if the counter cannot be raised, the insert must
// not proceed. Proceeding would store the document under an id the collection
// is still free to hand out, which is the defect itself.
func TestCollectionService_ReserveExplicitDocumentID_SequenceFailureFailsTheInsert(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	svc := NewCollectionService(kv).WithSequenceService(NewSequenceService(seqStore, seqStore))
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	seqStore.injectGetRevisionErr = assert.AnError
	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users",
		Document: map[string]interface{}{"_id": 9, "who": "explicit"},
	})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "reserve-id", metaErr.Op)

	_, getErr := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 9})
	var notFound *CollectionDocumentNotFoundError
	assert.ErrorAs(t, getErr, &notFound, "an insert whose reservation failed must not have stored anything")
}

// ---------------------------------------------------------------------------
// storeNewDocument
// ---------------------------------------------------------------------------

// failingGuardedKVSvc is the in-memory KV service with one key's guarded write
// replaced by a transport-shaped failure. It embeds the real double rather
// than reimplementing it, so every other verb behaves exactly as production's
// caller sees it.
type failingGuardedKVSvc struct {
	*memoryKVSvc
	failKey string
	err     error
}

func (f *failingGuardedKVSvc) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if key == f.failKey {
		return false, f.err
	}
	return f.memoryKVSvc.PutIfAbsent(ctx, key, value)
}

// TestCollectionService_StoreNewDocument_GuardedWhenOverwriteRefused proves
// the refusal is the backend declining to store rather than a check this
// service performed: the document is written with PutIfAbsent, and a second
// claim on the same ID is refused by the write itself.
func TestCollectionService_StoreNewDocument_GuardedWhenOverwriteRefused(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	info, err := svc.loadCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	docKey := collectionDocumentKey(info, 1)
	req := &InsertDocumentRequest{Database: "mydb", Collection: "users"}
	c := svc.resolveCodec(info)

	resp, err := svc.storeNewDocument(ctx, info, req, docKey, []byte(`{"id":"1","who":"first"}`), 1, true, c)
	require.NoError(t, err)
	assert.False(t, resp.Replaced)

	_, err = svc.storeNewDocument(ctx, info, req, docKey, []byte(`{"id":"1","who":"second"}`), 1, true, c)
	var exists *CollectionDocumentExistsError
	require.ErrorAs(t, err, &exists)
	assert.Equal(t, uint64(1), exists.ID)
	assert.True(t, exists.Explicit)

	stored, err := kv.Get(ctx, docKey)
	require.NoError(t, err)
	assert.Contains(t, string(stored), "first", "the refused claim must not have replaced the stored document")
}

// TestCollectionService_StoreNewDocument_OverwriteAllowedIsGuardedUpsert
// covers the other branch: a field_hash re-insert is the documented
// idempotent update, written with the guarded upsert so the insert reports
// exactly the document it displaced (go-qrdb#456 B-4). It is synchronous, so a
// requested WriteMode changes nothing about it.
func TestCollectionService_StoreNewDocument_OverwriteAllowedIsGuardedUpsert(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	createCollection(t, svc, "mydb", "hashed", IDStrategyFieldHash, "email")
	info, err := svc.loadCollectionInfo(ctx, "mydb", "hashed")
	require.NoError(t, err)
	docKey := collectionDocumentKey(info, 1)
	c := svc.resolveCodec(info)
	encode := func(who string) []byte {
		data, merr := marshalDocument(&dao.DynamicEntity{ID: 1, Fields: map[string]interface{}{"who": who}}, c)
		require.NoError(t, merr)
		return data
	}

	req := &InsertDocumentRequest{Database: "mydb", Collection: "hashed"}
	first, err := svc.storeNewDocument(ctx, info, req, docKey, encode("first"), 1, false, c)
	require.NoError(t, err)
	assert.False(t, first.Replaced, "the first insert of a natural key stores a new document")
	assert.Nil(t, first.Previous)

	second, err := svc.storeNewDocument(ctx, info, req, docKey, encode("second"), 1, false, c)
	require.NoError(t, err)
	assert.True(t, second.Replaced)
	assert.Equal(t, "first", second.Previous["who"], "the displaced document is reported exactly")

	modeReq := &InsertDocumentRequest{Database: "mydb", Collection: "hashed", WriteMode: writemode.WALDurable}
	third, err := svc.storeNewDocument(ctx, info, modeReq, docKey, encode("third"), 1, false, c)
	require.NoError(t, err)
	assert.Equal(t, "second", third.Previous["who"])

	stored, err := kv.Get(ctx, docKey)
	require.NoError(t, err)
	assert.Contains(t, string(stored), "third")
}

// TestCollectionService_StoreNewDocument_OverwriteWriteFailuresAreTyped: an
// idempotent re-insert whose guarded write fails surfaces as a typed upsert
// failure -- one whose outcome is unknown, so a quota keeps its reservation --
// rather than a partially applied insert reporting success.
func TestCollectionService_StoreNewDocument_OverwriteWriteFailuresAreTyped(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	failing := &failingGuardedKVSvc{memoryKVSvc: kv, err: assert.AnError}
	svc := NewCollectionService(failing)
	createCollection(t, svc, "mydb", "hashed", IDStrategyFieldHash, "email")
	info, err := svc.loadCollectionInfo(ctx, "mydb", "hashed")
	require.NoError(t, err)
	docKey := collectionDocumentKey(info, 1)
	failing.failKey = docKey

	_, err = svc.storeNewDocument(ctx, info, &InsertDocumentRequest{Database: "mydb", Collection: "hashed"}, docKey, []byte(`{"who":"first"}`), 1, false, svc.resolveCodec(info))
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "upsert-document", metaErr.Op)
	assert.True(t, metaErr.OutcomeUnknown())
}

// TestCollectionService_StoreNewDocument_WriteFailureIsNotAbsence is the
// property that makes the guard worth having: a guarded write that FAILS is
// never read as "no document here", because that would wave through exactly
// the overwrite the guard exists to prevent.
func TestCollectionService_StoreNewDocument_WriteFailureIsNotAbsence(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	failing := &failingGuardedKVSvc{memoryKVSvc: kv, err: assert.AnError}
	svc := NewCollectionService(failing)

	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	docKey := docKeyForTest(t, svc, "mydb", "users", 1)
	failing.failKey = docKey
	require.NoError(t, kv.Put(ctx, docKey, []byte(`{"id":"1","who":"stored"}`)))

	_, insertErr := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users",
		Document: map[string]interface{}{"_id": 1, "who": "overwriter"},
	})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, insertErr, &metaErr)
	assert.Equal(t, "insert-document", metaErr.Op)

	stored, err := kv.Get(ctx, docKey)
	require.NoError(t, err)
	assert.Contains(t, string(stored), "stored", "the document must be untouched")
}

// ---------------------------------------------------------------------------
// CollectionDocumentExistsError
// ---------------------------------------------------------------------------

func TestCollectionDocumentExistsError_Error(t *testing.T) {
	explicit := &CollectionDocumentExistsError{Database: "mydb", Collection: "users", ID: 7, Explicit: true}
	assert.Equal(t, "service: document already exists: mydb/users/7 (explicit id)", explicit.Error())

	generated := &CollectionDocumentExistsError{Database: "mydb", Collection: "users", ID: 7}
	assert.Equal(t, "service: document already exists: mydb/users/7 (generated id)", generated.Error())
}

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

// ---------------------------------------------------------------------------
// Incarnations: a collection dropped and created again is a different
// collection, and nothing still working on the old one may touch the new one.
// ---------------------------------------------------------------------------

// raceKV is the faithful in-memory KV with one-shot hooks at the moments a
// slow teardown or a slow writer is exposed: just after a teardown scans the
// documents, just before the metadata is compare-and-deleted, and just after
// the first metadata read. Each hook runs once, with no lock held.
type raceKV struct {
	*memoryKVSvc
	mu            sync.Mutex
	afterDocScan  func()
	beforeMetaCAD func()
	afterMetaGet  func()
}

var _ kvService = (*raceKV)(nil)

func takeHook(mu *sync.Mutex, h *func()) func() {
	mu.Lock()
	defer mu.Unlock()
	hook := *h
	*h = nil
	return hook
}

func (r *raceKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	out, err := r.memoryKVSvc.Scan(ctx, prefix)
	if strings.HasPrefix(prefix, collectionDataPrefix) {
		if hook := takeHook(&r.mu, &r.afterDocScan); hook != nil {
			hook()
		}
	}
	return out, err
}

func (r *raceKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if strings.HasPrefix(key, collectionMetadataPrefix) {
		if hook := takeHook(&r.mu, &r.beforeMetaCAD); hook != nil {
			hook()
		}
	}
	return r.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

func (r *raceKV) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := r.memoryKVSvc.Get(ctx, key)
	if strings.HasPrefix(key, collectionMetadataPrefix) {
		if hook := takeHook(&r.mu, &r.afterMetaGet); hook != nil {
			hook()
		}
	}
	return out, err
}

// staleDropping rewrites a stored collection into a DROPPING state entered an
// hour ago -- a drop that crashed after its first write.
func staleDropping(t *testing.T, kv kvService, database, name string) {
	t.Helper()
	raw, err := kv.Get(context.Background(), collectionMetadataKey(database, name))
	require.NoError(t, err)
	var info CollectionInfo
	require.NoError(t, json.Unmarshal(raw, &info))
	info.State = CollectionStateDropping
	info.StateSince = time.Now().Add(-time.Hour)
	putMetadata(t, kv, &info)
}

// recreate drops the collection to completion and creates it again, with the
// document the old incarnation held -- byte-identical, so only a guard that
// knows WHICH collection it is tearing down can tell them apart -- and one
// generated document.
func recreate(t *testing.T, svc *CollectionService) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: IDStrategyIncrement})
	require.NoError(t, err)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 1.0, "k": "v"}})
	require.NoError(t, err)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "new"}})
	require.NoError(t, err)
}

// assertNewCollectionIntact checks the re-created collection survived a
// teardown of its predecessor untouched.
func assertNewCollectionIntact(t *testing.T, svc *CollectionService, seq SequenceServicer) {
	t.Helper()
	ctx := context.Background()
	info, err := svc.GetCollectionInfo(ctx, "db", "c")
	require.NoError(t, err, "the new collection's metadata must survive")
	assert.Equal(t, CollectionStateActive, info.State)
	for _, id := range []uint64{1, 2} {
		_, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "c", ID: id})
		assert.NoError(t, err, "document %d of the new collection must survive", id)
	}
	current, err := seq.(*SequenceService).Peek(ctx, "db", seqNameForTest(t, svc, "db", "c"))
	require.NoError(t, err)
	assert.Equal(t, uint64(2), current, "the new collection's counter must not be reset")
}

func newIncarnationHarness(t *testing.T) (*raceKV, *CollectionService, SequenceServicer) {
	t.Helper()
	kv := &raceKV{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	seq := NewSequenceService(seqStore, seqStore)
	svc := NewCollectionService(kv).WithSequenceService(seq)
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: IDStrategyIncrement})
	require.NoError(t, err)
	_, err = svc.InsertDocument(context.Background(), &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 1.0, "k": "v"}})
	require.NoError(t, err)
	return kv, svc, seq
}

// TestTeardown_ResumingSweepLeavesARecreatedCollectionAlone is the data-loss
// case: a sweep of a stale DROPPING collection stalls after scanning its
// documents; meanwhile the collection is dropped by someone else, created
// again and written to. The resumed sweep must touch nothing of the new
// collection -- not its documents, not its counter, not its metadata.
//
// The new collection's documents and counter live in its own incarnation's
// keyspace, which the resumed sweep never names: it reclaims only the dead
// incarnation's prefix and sequence.
func TestTeardown_ResumingSweepLeavesARecreatedCollectionAlone(t *testing.T) {
	kv, svc, seq := newIncarnationHarness(t)
	staleDropping(t, kv, "db", "c")
	kv.afterDocScan = func() { recreate(t, svc) }

	res, err := svc.SweepStuckCollections(context.Background(), "db", time.Minute)
	require.NoError(t, err, "a teardown finished by somebody else is not a failure")
	assert.Equal(t, 0, res.Swept)
	assertNewCollectionIntact(t, svc, seq)
}

// TestTeardown_MetadataDeleteIsGuardedByTheRecord lands the re-create in the
// last window: after every check, just before the metadata delete. The
// delete is a compare-and-delete of the DROPPING record the teardown started
// from, so it cannot remove the new collection's metadata.
//
// Mutation-checked: with a plain Delete the new collection's metadata is
// removed and this test fails.
func TestTeardown_MetadataDeleteIsGuardedByTheRecord(t *testing.T) {
	kv, svc, _ := newIncarnationHarness(t)
	staleDropping(t, kv, "db", "c")
	var recreated bool
	kv.beforeMetaCAD = func() {
		// Finish the teardown's own record out from under it, then create
		// the name again. The nested drop's metadata delete finds the hook
		// already taken.
		info, raw, err := svc.loadCollectionRecord(context.Background(), "db", "c")
		require.NoError(t, err)
		_, terr := svc.teardownCollection(context.Background(), info, raw)
		require.NoError(t, terr)
		_, err = svc.CreateCollection(context.Background(), &CreateCollectionRequest{Database: "db", Name: "c"})
		require.NoError(t, err)
		recreated = true
	}

	_, err := svc.SweepStuckCollections(context.Background(), "db", time.Minute)
	require.NoError(t, err)
	require.True(t, recreated)
	info, err := svc.GetCollectionInfo(context.Background(), "db", "c")
	require.NoError(t, err, "the re-created collection's metadata must survive")
	assert.Equal(t, CollectionStateActive, info.State)
}

// TestFence_WriteDecidedAgainstAnEarlierIncarnationIsRetracted lets a
// collection be dropped and created again between an insert's decision (the
// metadata it loaded) and its write. The new collection is ACTIVE, so only
// the incarnation tells the fence the write was decided against something
// else.
//
// Mutation-checked: without the incarnation comparison the write lands in
// the new collection and this test fails.
func TestFence_WriteDecidedAgainstAnEarlierIncarnationIsRetracted(t *testing.T) {
	kv, svc, _ := newIncarnationHarness(t)
	var newIncarnation string
	kv.afterMetaGet = func() {
		ctx := context.Background()
		require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))
		info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
		require.NoError(t, err)
		newIncarnation = info.Incarnation
	}

	_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{
		Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 7.0, "k": "stale"},
	})
	var conflict *CollectionStateConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Equal(t, "write", conflict.Op)
	require.NotEmpty(t, newIncarnation)
	_, gerr := svc.GetDocument(context.Background(), &GetDocumentRequest{Database: "db", Collection: "c", ID: 7})
	var notFound *CollectionDocumentNotFoundError
	assert.ErrorAs(t, gerr, &notFound, "the stale write must not appear in the new collection")
}

// TestCreate_EarlierKeyspacesAreUnreachable covers the orphan a crashed
// writer can leave: a document that committed into a dropped incarnation's
// keyspace after its teardown scanned it. A new incarnation of the name reads
// and lists only its own keyspace, so neither that orphan nor a document
// under the legacy unsuffixed prefix appears in it -- with no purge, and so
// nothing a stale create could purge from the live collection.
func TestCreate_EarlierKeyspacesAreUnreachable(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	dead := &CollectionInfo{Database: "db", Name: "c", Incarnation: "0123456789abcdef"}
	legacy := &CollectionInfo{Database: "db", Name: "c"}
	require.NoError(t, kv.Put(ctx, collectionDocumentKey(dead, 9), []byte(`{"id":"9","k":"orphan"}`)))
	require.NoError(t, kv.Put(ctx, collectionDocumentKey(legacy, 8), []byte(`{"id":"8","k":"legacy"}`)))

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	assert.NotEqual(t, dead.documentPrefix(), info.documentPrefix())
	list, err := svc.ListDocuments(ctx, &ListDocumentsRequest{Database: "db", Collection: "c"})
	require.NoError(t, err)
	assert.Empty(t, list.Documents, "no earlier keyspace's document may appear in a new collection")
	for _, id := range []uint64{8, 9} {
		_, gerr := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "c", ID: id})
		var notFound *CollectionDocumentNotFoundError
		assert.ErrorAs(t, gerr, &notFound)
	}
	got, err := svc.GetCollectionInfo(ctx, "db", "c")
	require.NoError(t, err)
	assert.Zero(t, got.DocumentCount)
}

// TestCreate_EveryCollectionHasAnIncarnation pins that the incarnation is
// drawn for every create, not only for collections with indexes, and that a
// re-created name draws a new one.
func TestCreate_EveryCollectionHasAnIncarnation(t *testing.T) {
	ctx := context.Background()
	svc := NewCollectionService(newResolvedKVSvc())
	first, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	require.NotEmpty(t, first.Incarnation)
	assert.Empty(t, first.IndexOwner, "a collection without indexes owns none")
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))
	second, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	assert.NotEqual(t, first.Incarnation, second.Incarnation)
}

// TestValidateIndexDefinitions_RefusesADuplicateField pins that two
// definitions naming one field -- which derive one index name, so the second
// would silently be the first -- are refused before anything is stored.
func TestValidateIndexDefinitions_RefusesADuplicateField(t *testing.T) {
	ctx := context.Background()
	svc, idx := newTestCollectionServiceWithIndex()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Database: "db", Name: "c",
		Indexes: []IndexDefinition{{FieldName: "email"}, {FieldName: "email", Unique: true}},
	})
	var invalid *CollectionInvalidIndexError
	require.ErrorAs(t, err, &invalid)
	assert.Contains(t, invalid.Error(), "more than once")
	assert.Empty(t, idx.names())
	_, err = svc.GetCollectionInfo(ctx, "db", "c")
	require.Error(t, err)
}

// TestSweep_RemovesIndexesAnOrphanedLedgerNames covers a creator that died
// after building an index and after its collection's metadata was removed.
// Only the index ledger still names the index's owner; the sweeper drops it
// once the entry is stale and no metadata names its incarnation, and leaves
// a live incarnation's ledger alone.
//
// Mutation-checked: without the ledger sweep the orphaned index survives.
func TestSweep_RemovesIndexesAnOrphanedLedgerNames(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idx := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idx)

	live, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "live", Indexes: []IndexDefinition{{FieldName: "f"}}})
	require.NoError(t, err)

	orphanOwner := index.CollectionOwner("db", "gone", "dead")
	require.NoError(t, idx.CreateIndex(ctx, "db.gone.f", "f", index.IndexConfig{Owner: orphanOwner}))
	entry, err := json.Marshal(&collectionIndexLedger{
		Database: "db", Name: "gone", Incarnation: "dead", Owner: orphanOwner,
		Indexes: []string{"db.gone.f"}, CreatedAt: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	require.NoError(t, kv.Put(ctx, collectionIndexLedgerKey("db", "dead"), entry))

	// A fresh orphan entry is not touched yet: its creator may still be running.
	svc.now = func() time.Time { return time.Now().Add(-2 * time.Hour) }
	res, err := svc.SweepStuckCollections(ctx, "db", time.Minute)
	require.NoError(t, err)
	assert.Zero(t, res.Swept)
	svc.now = time.Now

	res, err = svc.SweepStuckCollections(ctx, "db", time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 1, res.Swept)
	_, exists := idx.ownerOf("db.gone.f")
	assert.False(t, exists, "the orphaned index must be dropped")
	_, err = kv.Get(ctx, collectionIndexLedgerKey("db", "dead"))
	assert.Error(t, err, "the orphan's ledger entry goes with it")

	owner, exists := idx.ownerOf("db.live.f")
	require.True(t, exists, "a live incarnation's index is left alone")
	assert.Equal(t, live.IndexOwner, owner)
	_, err = kv.Get(ctx, collectionIndexLedgerKey("db", live.Incarnation))
	assert.NoError(t, err)

	// Dropping the live collection removes its own ledger entry.
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "live"}))
	_, err = kv.Get(ctx, collectionIndexLedgerKey("db", live.Incarnation))
	assert.Error(t, err)
}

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

// ---------------------------------------------------------------------------
// Per-collection storage codec tests
// ---------------------------------------------------------------------------

func TestCollectionService_CreateCollection_WithStorageCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "users",
		Database:     "mydb",
		StorageCodec: string(dao.CodecMsgPack),
	})
	require.NoError(t, err)
	assert.Equal(t, string(dao.CodecMsgPack), info.StorageCodec)
}

func TestCollectionService_CreateCollection_InvalidStorageCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "users",
		Database:     "mydb",
		StorageCodec: "nonexistent_codec",
	})
	assert.IsType(t, &CollectionInvalidCodecError{}, err)
}

func TestCollectionService_InsertGet_MsgpackCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "products",
		Database:     "mydb",
		IDStrategy:   IDStrategyIncrement,
		StorageCodec: string(dao.CodecMsgPack),
	})
	require.NoError(t, err)

	insertResp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "products",
		Database:   "mydb",
		Document:   map[string]interface{}{"name": "widget", "price": float64(9.99)},
	})
	require.NoError(t, err)
	assert.NotZero(t, insertResp.ID)

	getResp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "products",
		Database:   "mydb",
		ID:         insertResp.ID,
	})
	require.NoError(t, err)
	assert.Equal(t, "widget", getResp.Document["name"])
}

func TestCollectionService_UpdateDocument_MsgpackCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "items",
		Database:     "mydb",
		IDStrategy:   IDStrategyIncrement,
		StorageCodec: string(dao.CodecMsgPack),
	})
	require.NoError(t, err)

	insertResp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "items",
		Database:   "mydb",
		Document:   map[string]interface{}{"status": "new"},
	})
	require.NoError(t, err)

	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "items",
		Database:   "mydb",
		ID:         insertResp.ID,
		Document:   map[string]interface{}{"status": "updated"},
	})
	require.NoError(t, err)

	getResp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "items",
		Database:   "mydb",
		ID:         insertResp.ID,
	})
	require.NoError(t, err)
	assert.Equal(t, "updated", getResp.Document["status"])
}

func TestCollectionService_ListDocuments_MsgpackCodec(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "logs",
		Database:     "mydb",
		IDStrategy:   IDStrategyIncrement,
		StorageCodec: string(dao.CodecMsgPack),
	})
	require.NoError(t, err)

	for i := 0; i < 3; i++ {
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "logs",
			Database:   "mydb",
			Document:   map[string]interface{}{"seq": float64(i)},
		})
		require.NoError(t, err)
	}

	listResp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "logs",
		Database:   "mydb",
	})
	require.NoError(t, err)
	assert.Len(t, listResp.Documents, 3)
	assert.Equal(t, int64(3), listResp.TotalCount)
}

// TestCollectionService_BackwardCompatibility verifies that JSON-encoded
// documents written before a codec was configured can still be read when
// a collection's StorageCodec is set to msgpack.
func TestCollectionService_BackwardCompatibility(t *testing.T) {
	kvSvc := newResolvedKVSvc()
	ctx := context.Background()

	// Manually write a JSON-encoded document into the KV store,
	// simulating a document written before the codec was configured.
	// Use a pointer to ensure MarshalJSON (pointer receiver) is called.
	entity := &dao.DynamicEntity{
		ID:     42,
		Fields: map[string]interface{}{"legacy": "value"},
	}
	jsonBytes, err := json.Marshal(entity)
	require.NoError(t, err)

	docKey := collectionDocumentKey(&CollectionInfo{Database: "mydb", Name: "legacy"}, 42)
	require.NoError(t, kvSvc.Put(ctx, docKey, jsonBytes))

	// Create a collection service with the msgpack codec configured on an
	// existing collection (as if the codec was added after initial documents
	// were written).
	svc := NewCollectionService(kvSvc)

	// Store collection metadata with msgpack codec set.
	info := &CollectionInfo{
		Name:         "legacy",
		Database:     "mydb",
		IDStrategy:   IDStrategyUnixNano,
		StorageCodec: string(dao.CodecMsgPack),
		Schema:       make(map[string]string),
	}
	metaBytes, err := json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, kvSvc.Put(ctx, collectionMetadataKey("mydb", "legacy"), metaBytes))

	// Reading the legacy JSON document through the msgpack-configured
	// collection should succeed via the JSON fallback path.
	getResp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "legacy",
		Database:   "mydb",
		ID:         42,
	})
	require.NoError(t, err)
	assert.Equal(t, "value", getResp.Document["legacy"])
}

// ---------------------------------------------------------------------------
// Per-database codec lookup tests
// ---------------------------------------------------------------------------

func TestCollectionService_DatabaseCodecLookup(t *testing.T) {
	svc := newTestCollectionService().WithDatabaseCodecLookup(func(db string) string {
		if db == "msgpack_db" {
			return string(dao.CodecMsgPack)
		}
		return ""
	})
	ctx := context.Background()

	// Create a collection with no per-collection codec. The database-level
	// default should be resolved via the lookup callback.
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "events",
		Database: "msgpack_db",
	})
	require.NoError(t, err)

	insertResp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "events",
		Database:   "msgpack_db",
		Document:   map[string]interface{}{"type": "click"},
	})
	require.NoError(t, err)

	getResp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "events",
		Database:   "msgpack_db",
		ID:         insertResp.ID,
	})
	require.NoError(t, err)
	assert.Equal(t, "click", getResp.Document["type"])
}

func TestCollectionService_DatabaseCodecLookup_CollectionOverrides(t *testing.T) {
	svc := newTestCollectionService().WithDatabaseCodecLookup(func(_ string) string {
		return string(dao.CodecMsgPack)
	})
	ctx := context.Background()

	// Per-collection codec takes priority over the database-level default.
	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:         "override",
		Database:     "mydb",
		StorageCodec: string(dao.CodecJSON),
	})
	require.NoError(t, err)
	assert.Equal(t, string(dao.CodecJSON), info.StorageCodec)

	c := svc.resolveCodec(info)
	assert.Equal(t, dao.CodecJSON, c.Type())
}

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

// "_id" names a document; it is not one of its fields (go-qrdb#467).
//
// Storing it as one made a document's shape depend on how its ID was decided
// -- an explicitly identified document carried a field a generated one did
// not -- and, because updateSchema records every key it is given, it put
// "_id" into the collection's schema. The SQL surface builds its collection
// table from that schema and already declares "_id" as column 0, so
// `SELECT *` returned two columns with the same name.

// TestDocumentFields_StripsTheIdentity covers the strip.
func TestDocumentFields_StripsTheIdentity(t *testing.T) {
	got := documentFields(map[string]interface{}{"_id": uint64(42), "kind": "deploy"})
	assert.Equal(t, map[string]interface{}{"kind": "deploy"}, got)
}

// TestDocumentFields_StripsANonNumericIdentity pins that the key is removed
// for naming the identity, not for carrying a usable value: a string "_id" is
// not an ID the service can honour, but it is still the identity key and must
// not become a column shadowing the real one.
func TestDocumentFields_StripsANonNumericIdentity(t *testing.T) {
	got := documentFields(map[string]interface{}{"_id": "abc", "kind": "deploy"})
	assert.Equal(t, map[string]interface{}{"kind": "deploy"}, got)
}

// TestDocumentFields_PassesThroughADocumentWithoutAnIdentity covers the
// common path, which must not allocate a copy.
func TestDocumentFields_PassesThroughADocumentWithoutAnIdentity(t *testing.T) {
	doc := map[string]interface{}{"kind": "deploy"}
	got := documentFields(doc)
	assert.Equal(t, doc, got)
	doc["added"] = true
	assert.Contains(t, got, "added", "a document without _id is returned as-is, not copied")
}

// TestDocumentFields_DoesNotMutateTheCaller is load-bearing: on several
// transports the map handed to InsertDocument was decoded straight from the
// request body, and InsertDocument reads the identity out of it AFTER the
// strip would have run.
func TestDocumentFields_DoesNotMutateTheCaller(t *testing.T) {
	doc := map[string]interface{}{"_id": uint64(42), "kind": "deploy"}
	_ = documentFields(doc)
	assert.Equal(t, uint64(42), doc["_id"], "the caller's map must be untouched")
	assert.Equal(t, uint64(42), extractExplicitID(doc), "the claim must still be readable")
}

// TestDocumentFields_EmptyDocument covers the degenerate input.
func TestDocumentFields_EmptyDocument(t *testing.T) {
	assert.Empty(t, documentFields(map[string]interface{}{}))
	assert.Empty(t, documentFields(map[string]interface{}{"_id": uint64(1)}))
}

// TestCollectionService_ExplicitIDIsNotStoredAsAField is the property through
// the verb: the same document inserted with and without an explicit _id is
// the same document.
func TestCollectionService_ExplicitIDIsNotStoredAsAField(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	explicit := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 7, "who": "explicit"})
	generated := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "generated"})

	withID, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: explicit})
	require.NoError(t, err)
	withoutID, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: generated})
	require.NoError(t, err)

	assert.NotContains(t, withID.Document, "_id", "the identity is the document's ID, not one of its fields")
	assert.Len(t, withID.Document, len(withoutID.Document),
		"how a document's ID was decided must not change its shape")
	assert.Equal(t, uint64(7), withID.ID, "the identity is still honoured")
}

// TestCollectionService_ExplicitIDDoesNotEnterTheSchema is the half the SQL
// surface depends on: CollectionInfo.Schema is what
// pkg/sql/provider.buildCollectionSchema builds a collection table's columns
// from.
func TestCollectionService_ExplicitIDDoesNotEnterTheSchema(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")

	insertDoc(t, svc, "mydb", "users", map[string]interface{}{"_id": 7, "who": "explicit"})

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"who": "VARCHAR"}, info.Schema)
}

// TestCollectionService_UpdateDocumentDropsTheIdentityKey pins the same rule
// on the other write verb. An updated document must have the same shape as an
// inserted one, or a read-modify-write through any transport that echoes the
// ID back reintroduces the field.
func TestCollectionService_UpdateDocumentDropsTheIdentityKey(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	id := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "before"})

	_, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Database: "mydb", Collection: "users", ID: id,
		Document: map[string]interface{}{"_id": id, "who": "after"},
	})
	require.NoError(t, err)

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: id})
	require.NoError(t, err)
	assert.Equal(t, map[string]interface{}{"who": "after"}, got.Document)

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.NotContains(t, info.Schema, "_id")
}

// TestCollectionService_UpdateDocumentTakesItsIDFromTheRequest pins which of
// the two spellings wins when they disagree. UpdateDocument addresses a
// document that already exists; the body carries its fields, never its
// identity.
func TestCollectionService_UpdateDocumentTakesItsIDFromTheRequest(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()
	createCollection(t, svc, "mydb", "users", IDStrategyIncrement, "")
	first := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "first"})
	second := insertDoc(t, svc, "mydb", "users", map[string]interface{}{"who": "second"})

	_, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Database: "mydb", Collection: "users", ID: second,
		Document: map[string]interface{}{"_id": first, "who": "updated"},
	})
	require.NoError(t, err)

	untouched, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: first})
	require.NoError(t, err)
	assert.Equal(t, "first", untouched.Document["who"], "the body's _id must not redirect the update")

	updated, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: second})
	require.NoError(t, err)
	assert.Equal(t, "updated", updated.Document["who"])
}

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

// collectionCodecGoldens are documents {"id":"7","name":"a","n":1.5} as
// the removed pkg/codec wrapper wrote them to disk. Collections written
// before the switch to go-codec must still decode.
var collectionCodecGoldens = map[dao.CodecType]string{
	dao.CodecMsgPack: "83a26964a137a46e616d65a161a16ecb3ff8000000000000",
	dao.CodecBSON:    "2600000002696400020000003700026e616d6500020000006100016e00000000000000f83f00",
	dao.CodecYAML:    "69643a202237220a226e223a20312e350a6e616d653a20610a",
}

func TestCollectionCodecCompat_GoldenDocumentsDecode(t *testing.T) {
	for ct, golden := range collectionCodecGoldens {
		t.Run(string(ct), func(t *testing.T) {
			data, err := hex.DecodeString(golden)
			require.NoError(t, err)
			c, err := dao.NewDocumentCodec(ct)
			require.NoError(t, err)

			var entity dao.DynamicEntity
			require.NoError(t, unmarshalDocument(data, &entity, c))
			assert.Equal(t, uint64(7), entity.ID)
			assert.Equal(t, "a", entity.Fields["name"])
			assert.InDelta(t, 1.5, entity.Fields["n"], 0)
			assert.NotContains(t, entity.Fields, "id")
		})
	}
}

func TestCollectionCodecCompat_RoundTripEveryDocumentCodec(t *testing.T) {
	for _, ct := range dao.DocumentCodecs() {
		t.Run(string(ct), func(t *testing.T) {
			c, err := dao.NewDocumentCodec(ct)
			require.NoError(t, err)

			in := &dao.DynamicEntity{ID: 7, Fields: map[string]any{"name": "a", "n": 1.5}}
			data, err := marshalDocument(in, c)
			require.NoError(t, err)

			var out dao.DynamicEntity
			require.NoError(t, unmarshalDocument(data, &out, c))
			assert.Equal(t, uint64(7), out.ID)
			assert.Equal(t, "a", out.Fields["name"])
			assert.InDelta(t, 1.5, out.Fields["n"], 0)
		})
	}
}

// TestCollectionCodecCompat_LosslessDocumentRoundTrip proves every storage
// codec returns a JSON document unchanged: a null field stays present and
// null, nested objects come back as string-keyed maps, and the quota charge
// on write equals the release on delete.
func TestCollectionCodecCompat_LosslessDocumentRoundTrip(t *testing.T) {
	for _, ct := range dao.DocumentCodecs() {
		t.Run(string(ct), func(t *testing.T) {
			c, err := dao.NewDocumentCodec(ct)
			require.NoError(t, err)

			in := &dao.DynamicEntity{ID: 9, Fields: map[string]any{
				"name":     "a",
				"optional": nil,
				"profile":  map[string]any{"name": "a"},
				"items":    []any{map[string]any{"k": "v"}, 1.5},
			}}
			wantJSON, err := json.Marshal(in.Fields)
			require.NoError(t, err)

			data, err := marshalDocument(in, c)
			require.NoError(t, err)
			var out dao.DynamicEntity
			require.NoError(t, unmarshalDocument(data, &out, c))

			gotJSON, err := json.Marshal(out.Fields)
			require.NoError(t, err)
			assert.JSONEq(t, string(wantJSON), string(gotJSON))

			// encoding/json also marshals map[interface{}]interface{}, so
			// the JSON check alone misses a codec that decodes nested
			// objects with non-string keys or arrays as a named type.
			assert.IsType(t, map[string]any{}, out.Fields["profile"], "nested object")
			items, ok := out.Fields["items"].([]any)
			require.True(t, ok, "array decoded as %T", out.Fields["items"])
			require.Len(t, items, 2)
			assert.IsType(t, map[string]any{}, items[0], "object inside an array")

			v, ok := out.Fields["optional"]
			assert.True(t, ok, "null field dropped")
			assert.Nil(t, v)

			inBytes := DocumentBodyBytes(in.Fields)
			assert.Positive(t, inBytes)
			assert.Equal(t, inBytes, DocumentBodyBytes(out.Fields))
		})
	}
}

func TestCollectionCodecCompat_ProtobufRefused(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name:         "users",
		Database:     "mydb",
		StorageCodec: string(dao.CodecProtoBuf),
	})
	assert.IsType(t, &CollectionInvalidCodecError{}, err)
}

// TestCollectionCodecCompat_TOMLRefused proves a collection cannot store
// documents as TOML: TOML has no null, so null fields would be lost.
func TestCollectionCodecCompat_TOMLRefused(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name:         "users",
		Database:     "mydb",
		StorageCodec: string(dao.CodecTOML),
	})
	assert.IsType(t, &CollectionInvalidCodecError{}, err)
}

func TestCollectionCodecCompat_EveryDocumentCodecAccepted(t *testing.T) {
	svc := newTestCollectionService()
	for _, ct := range dao.DocumentCodecs() {
		info, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
			Name:         "c_" + string(ct),
			Database:     "mydb",
			StorageCodec: string(ct),
		})
		require.NoError(t, err, "codec %s", ct)
		assert.Equal(t, ct, svc.resolveCodec(info).Type())
	}
}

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

func TestCollectionAlreadyExistsError(t *testing.T) {
	err := &CollectionAlreadyExistsError{Database: "mydb", Collection: "users"}
	assert.Equal(t, "service: collection already exists: mydb/users", err.Error())
}

func TestCollectionAlreadyExistsError_EmptyFields(t *testing.T) {
	err := &CollectionAlreadyExistsError{}
	assert.Equal(t, "service: collection already exists: /", err.Error())
}

func TestCollectionNotFoundError(t *testing.T) {
	err := &CollectionNotFoundError{Database: "mydb", Collection: "users"}
	assert.Equal(t, "service: collection not found: mydb/users", err.Error())
}

func TestCollectionNotFoundError_EmptyFields(t *testing.T) {
	err := &CollectionNotFoundError{}
	assert.Equal(t, "service: collection not found: /", err.Error())
}

func TestCollectionEmptyNameError(t *testing.T) {
	err := &CollectionEmptyNameError{}
	assert.Equal(t, "service: collection name must not be empty", err.Error())
}

func TestCollectionEmptyDatabaseError(t *testing.T) {
	err := &CollectionEmptyDatabaseError{}
	assert.Equal(t, "service: database name must not be empty for collection operation", err.Error())
}

func TestCollectionInvalidIDStrategyError(t *testing.T) {
	err := &CollectionInvalidIDStrategyError{Strategy: "random"}
	assert.Equal(t, "service: invalid collection ID strategy: random", err.Error())
}

func TestCollectionInvalidIDStrategyError_EmptyStrategy(t *testing.T) {
	err := &CollectionInvalidIDStrategyError{}
	assert.Equal(t, "service: invalid collection ID strategy: ", err.Error())
}

func TestCollectionMissingFieldHashError(t *testing.T) {
	err := &CollectionMissingFieldHashError{}
	assert.Equal(t, "service: field_hash ID strategy requires a field_hash field name", err.Error())
}

func TestCollectionDocumentNotFoundError(t *testing.T) {
	err := &CollectionDocumentNotFoundError{Database: "mydb", Collection: "users", ID: 42}
	assert.Equal(t, "service: document not found: mydb/users/42", err.Error())
}

func TestCollectionDocumentNotFoundError_Zero(t *testing.T) {
	err := &CollectionDocumentNotFoundError{Database: "db", Collection: "col", ID: 0}
	assert.Equal(t, "service: document not found: db/col/0", err.Error())
}

func TestCollectionEmptyDocumentError(t *testing.T) {
	err := &CollectionEmptyDocumentError{}
	assert.Equal(t, "service: document must not be empty", err.Error())
}

func TestCollectionInvalidDocumentIDError(t *testing.T) {
	err := &CollectionInvalidDocumentIDError{}
	assert.Equal(t, "service: document ID must not be zero", err.Error())
}

func TestCollectionMetadataError(t *testing.T) {
	cause := errors.New("disk full")
	err := &CollectionMetadataError{Op: "save", Err: cause}
	assert.Equal(t, "service: collection metadata save failed: disk full", err.Error())
}

func TestCollectionMetadataError_Unwrap(t *testing.T) {
	cause := errors.New("timeout")
	err := &CollectionMetadataError{Op: "load", Err: cause}
	assert.Equal(t, cause, errors.Unwrap(err))
}

func TestCollectionMetadataError_ErrorsIs(t *testing.T) {
	cause := errors.New("not found")
	err := &CollectionMetadataError{Op: "get", Err: cause}
	assert.True(t, errors.Is(err, cause))
}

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

// BenchmarkDropCollection measures the teardown of a collection's documents
// against the in-memory KV, for sizes that expose its complexity: a teardown
// linear in the collection's size takes ten times as long for ten times the
// documents. It exists because the teardown once sorted its keys with an
// insertion sort, which made a large drop unable to finish inside the
// sweeper's per-database budget.
func BenchmarkDropCollection(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			ctx := context.Background()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				kv := newResolvedKVSvc()
				svc := NewCollectionService(kv)
				info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: IDStrategyIncrement})
				if err != nil {
					b.Fatal(err)
				}
				c := svc.resolveCodec(info)
				for id := uint64(1); id <= uint64(n); id++ {
					data, err := marshalDocument(&dao.DynamicEntity{ID: id, Fields: map[string]interface{}{"n": float64(id), "s": "0123456789"}}, c)
					if err != nil {
						b.Fatal(err)
					}
					if err := kv.Put(ctx, collectionDocumentKey(info, id), data); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()

				freed, err := svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
				if err != nil {
					b.Fatal(err)
				}
				if freed == 0 {
					b.Fatal("the drop freed nothing")
				}
			}
		})
	}
}

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

// A value yaml.v3 cannot encode panics inside the encoder; the collection
// returns its encoding error on insert and update instead.
func TestCollectionService_InsertUpdate_YAMLEncodePanic(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "docs", Database: "mydb", StorageCodec: string(dao.CodecYAML),
	})
	require.NoError(t, err)

	bad := map[string]interface{}{"value": func() {}}

	require.NotPanics(t, func() {
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "docs", Database: "mydb", Document: bad,
		})
	})
	var cme *CollectionMetadataError
	require.Truef(t, errors.As(err, &cme), "insert: want *CollectionMetadataError, got %v", err)
	require.Equal(t, "marshal-document", cme.Op)

	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "docs", Database: "mydb", Document: map[string]interface{}{"value": "ok"},
	})
	require.NoError(t, err)

	require.NotPanics(t, func() {
		_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
			Collection: "docs", Database: "mydb", ID: ins.ID, Document: bad,
		})
	})
	cme = nil
	require.Truef(t, errors.As(err, &cme), "update: want *CollectionMetadataError, got %v", err)
	require.Equal(t, "marshal-document", cme.Op)
}
