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
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// afterDocWriteKV is the faithful in-memory KV with a one-shot hook that runs
// just after a document is stored by a guarded insert: the moment a writer has
// written and not yet fenced.
type afterDocWriteKV struct {
	*memoryKVSvc
	mu            sync.Mutex
	afterDocWrite func()
	cadFails      int // CompareAndDelete of a document fails once this many succeed
	cadDone       int
}

var _ kvService = (*afterDocWriteKV)(nil)

func (k *afterDocWriteKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := k.memoryKVSvc.PutIfAbsent(ctx, key, value)
	if stored && strings.HasPrefix(key, collectionDataPrefix) {
		if hook := takeHook(&k.mu, &k.afterDocWrite); hook != nil {
			hook()
		}
	}
	return stored, err
}

func (k *afterDocWriteKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if k.cadFails > 0 && strings.HasPrefix(key, collectionDataPrefix) {
		k.mu.Lock()
		done := k.cadDone
		k.cadDone++
		k.mu.Unlock()
		if done >= k.cadFails {
			return false, errStorage
		}
	}
	return k.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

// TestKeyspace_DropReportsExactlyTheBytesItRemoved: the metered drop reports
// the body bytes of the documents its own deletes removed -- the measure a
// write is charged by -- and a document somebody else removed first is not
// counted.
func TestKeyspace_DropReportsExactlyTheBytesItRemoved(t *testing.T) {
	ctx := context.Background()
	svc := NewCollectionService(newResolvedKVSvc())
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	docs := []map[string]interface{}{{"k": "one"}, {"k": "twotwo"}, {"k": "three", "n": 3.0}}
	var want int64
	var ids []uint64
	for _, d := range docs {
		resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: d})
		require.NoError(t, err)
		ids = append(ids, resp.ID)
		want += DocumentBodyBytes(d)
	}
	// One document is deleted before the drop; the drop must not count it.
	_, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "db", Collection: "c", ID: ids[0]})
	require.NoError(t, err)
	want -= DocumentBodyBytes(docs[0])

	freed, err := svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	assert.Equal(t, want, freed)
}

// TestKeyspace_PartialDropReportsWhatItRemoved: a teardown that fails part-way
// still reports the documents it removed before failing, so a quota releases
// them rather than holding them forever.
func TestKeyspace_PartialDropReportsWhatItRemoved(t *testing.T) {
	ctx := context.Background()
	kv := &afterDocWriteKV{memoryKVSvc: newResolvedKVSvc()}
	svc := NewCollectionService(kv)
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	doc := map[string]interface{}{"k": "same"}
	for i := 0; i < 3; i++ {
		_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
		require.NoError(t, err)
	}
	kv.cadFails = 2

	freed, err := svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	assert.Equal(t, "delete-document", metadataOp(t, err))
	assert.Equal(t, 2*DocumentBodyBytes(doc), freed)

	kv.cadFails = 0
	freed, err = svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	assert.Equal(t, DocumentBodyBytes(doc), freed, "the resumed drop counts only what it removed")
}

// TestKeyspace_TeardownStopsOnACancelledContext: a teardown bounded by a
// deadline stops at its next batch check and reports what it removed.
func TestKeyspace_TeardownStopsOnACancelledContext(t *testing.T) {
	svc := NewCollectionService(newResolvedKVSvc())
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "v"}})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	info, raw, err := svc.markDropping(context.Background(), "db", "c")
	require.NoError(t, err)

	freed, err := svc.teardownCollection(ctx, info, raw)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, freed)
	_, err = svc.GetCollectionInfo(context.Background(), "db", "c")
	require.NoError(t, err, "the drop is left DROPPING for a retry or the sweeper")
}

// TestKeyspace_StaleWriteReclaimsTheDeadSequence: a stale insert on an
// increment collection allocates from -- and so recreates -- the dead
// incarnation's sequence after its teardown deleted it. The refusal reclaims
// it, and the process-local generator cached for the dead incarnation.
func TestKeyspace_StaleWriteReclaimsTheDeadSequence(t *testing.T) {
	kv := &keyspaceKV{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	svc := NewCollectionService(kv).WithSequenceService(NewSequenceService(seqStore, seqStore))
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	ctx := context.Background()
	dead := storedCollectionForTest(t, svc, "db", "c")
	kv.afterMetaGet = func() { dropAndRecreate(t, svc, IDStrategyIncrement, "", map[string]interface{}{"k": "live"}) }

	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "stale"}})
	var conflict *CollectionStateConflictError
	require.ErrorAs(t, err, &conflict)

	_, perr := seqStore.Get(ctx, tableSequenceKey("db", collectionSequenceName(dead)))
	var notFound *KeyNotFoundError
	assert.ErrorAs(t, perr, &notFound, "the dead incarnation's recreated counter is reclaimed")
	_, cached := svc.idGens.Load(collectionIDGenKey(dead))
	assert.False(t, cached)
	assert.Equal(t, "live", liveDoc(t, svc, 1)["k"])
}

// TestKeyspace_RetractionThatFindsItsWriteGoneIsSuperseded: a write whose
// collection is dropped between the write and its fence -- and whose document
// the drop's teardown removed and counted -- is refused as superseded, so a
// quota keeps the write's reservation instead of releasing the bytes twice.
func TestKeyspace_RetractionThatFindsItsWriteGoneIsSuperseded(t *testing.T) {
	ctx := context.Background()
	kv := &afterDocWriteKV{memoryKVSvc: newResolvedKVSvc()}
	svc := NewCollectionService(kv)
	createCollection(t, svc, "db", "c", IDStrategyUnixNano, "")
	doc := map[string]interface{}{"k": "v"}
	var freed int64
	kv.afterDocWrite = func() {
		var err error
		freed, err = svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
		require.NoError(t, err)
	}

	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
	var superseded *CollectionWriteSupersededError
	require.ErrorAs(t, err, &superseded)
	var notFound *CollectionNotFoundError
	assert.ErrorAs(t, err, &notFound, "the refusal is still the refusal")
	assert.Equal(t, notFound.Error(), superseded.Error())
	assert.Equal(t, DocumentBodyBytes(doc), freed, "the teardown counted the write it removed")
}

// TestKeyspace_RetractionSequenceFailureIsReported: a reclamation of the dead
// incarnation's counter that fails is reported with the refusal; the refusal
// is still what the caller matches.
func TestKeyspace_RetractionSequenceFailureIsReported(t *testing.T) {
	ctx := context.Background()
	kv := &keyspaceKV{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	rec := &recordingSequenceService{SequenceServicer: NewSequenceService(seqStore, seqStore)}
	svc := NewCollectionService(kv).WithSequenceService(rec)
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	kv.afterMetaGet = func() {
		dropAndRecreate(t, svc, IDStrategyIncrement, "", map[string]interface{}{"k": "live"})
		rec.mu.Lock()
		rec.deleteErr = errStorage
		rec.mu.Unlock()
	}

	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "stale"}})
	assert.Equal(t, "retract-sequence", metadataOp(t, err))
	var meta *CollectionMetadataError
	require.ErrorAs(t, err, &meta)
	assert.False(t, meta.OutcomeUnknown(), "the write itself was retracted")
	var conflict *CollectionStateConflictError
	assert.ErrorAs(t, err, &conflict)
	assert.ErrorIs(t, err, errStorage)
}

// TestKeyspace_LegacyCollectionKeepsItsUnsuffixedKeyspace: metadata written
// before incarnations existed is read, written and dropped where its
// documents and counter already are -- the unsuffixed prefix and sequence
// name -- with no migration.
func TestKeyspace_LegacyCollectionKeepsItsUnsuffixedKeyspace(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	seq := NewSequenceService(seqStore, seqStore)
	svc := NewCollectionService(kv).WithSequenceService(seq)
	putMetadata(t, kv, &CollectionInfo{Name: "old", Database: "db", IDStrategy: IDStrategyIncrement})
	require.NoError(t, kv.Put(ctx, "__col:db:old/5", []byte(`{"id":"5","k":"legacy"}`)))
	require.NoError(t, seq.Advance(ctx, "db", "__collection:old", 5))

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "old", ID: 5})
	require.NoError(t, err)
	assert.Equal(t, "legacy", got.Document["k"])
	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "old", Document: map[string]interface{}{"k": "next"}})
	require.NoError(t, err)
	assert.Equal(t, uint64(6), ins.ID, "the legacy counter is the one advanced")
	_, err = kv.Get(ctx, "__col:db:old/6")
	require.NoError(t, err, "a legacy collection's new document lands in its existing keyspace")

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "old"}))
	assert.Empty(t, kv.listAll("__col:db:old/"))
	_, err = seqStore.Get(ctx, tableSequenceKey("db", "__collection:old"))
	var notFound *KeyNotFoundError
	assert.ErrorAs(t, err, &notFound)
}

// TestKeyspace_DeleteRefusedOnANonActiveCollection: a delete is refused on a
// collection that is not ACTIVE, and removes nothing.
func TestKeyspace_DeleteRefusedOnANonActiveCollection(t *testing.T) {
	for _, state := range []string{CollectionStateCreating, CollectionStateDropping} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			kv := newResolvedKVSvc()
			svc := NewCollectionService(kv)
			createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
			ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "v"}})
			require.NoError(t, err)
			markStored(t, kv, "db", "c", state)

			_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "db", Collection: "c", ID: ins.ID})
			var notActive *CollectionNotActiveError
			require.ErrorAs(t, err, &notActive)
			assert.Equal(t, state, notActive.State)
			_, err = kv.Get(ctx, docKeyForTest(t, svc, "db", "c", ins.ID))
			assert.NoError(t, err)
		})
	}
}

// TestKeyspace_FieldHashReinsertReportsTheDisplacedDocument: the insert
// response of a field_hash re-insert names the document it replaced.
func TestKeyspace_FieldHashReinsertReportsTheDisplacedDocument(t *testing.T) {
	ctx := context.Background()
	svc := NewCollectionService(newResolvedKVSvc())
	createCollection(t, svc, "db", "u", IDStrategyFieldHash, "email")
	first, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "u", Document: map[string]interface{}{"email": "a@example.com", "n": "1"}})
	require.NoError(t, err)
	assert.False(t, first.Replaced)
	second, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "u", Document: map[string]interface{}{"email": "a@example.com", "n": "2"}})
	require.NoError(t, err)
	assert.Equal(t, first.ID, second.ID)
	assert.True(t, second.Replaced)
	assert.Equal(t, map[string]interface{}{"email": "a@example.com", "n": "1"}, second.Previous)
	assert.NotEqual(t, first.Revision, second.Revision)
}

// TestCollectionRecordConsistent covers every refusal of a record the
// sweeper would act on.
func TestCollectionRecordConsistent(t *testing.T) {
	owner := index.CollectionOwner("db", "c", "inc")
	defs := []IndexDefinition{{FieldName: "f"}}
	tests := []struct {
		name string
		key  string
		info CollectionInfo
		ok   bool
	}{
		{"consistent", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", Incarnation: "inc", IndexOwner: owner, Indexes: defs}, true},
		{"no indexes, no owner", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", Incarnation: "inc"}, true},
		{"legacy", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", Indexes: defs}, true},
		{"another database", collectionMetadataKey("other", "c"), CollectionInfo{Database: "other", Name: "c"}, false},
		{"stored under another name", collectionMetadataKey("db", "x"), CollectionInfo{Database: "db", Name: "c"}, false},
		{"no name", collectionMetadataKey("db", ""), CollectionInfo{Database: "db"}, false},
		{"owner from another incarnation", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", Incarnation: "other", IndexOwner: owner, Indexes: defs}, false},
		{"owner without indexes", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", Incarnation: "inc", IndexOwner: owner}, false},
		{"legacy claiming an owner", collectionMetadataKey("db", "c"), CollectionInfo{Database: "db", Name: "c", IndexOwner: owner, Indexes: defs}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := collectionRecordConsistent(tc.key, "db", &tc.info)
			if tc.ok {
				assert.NoError(t, err)
				return
			}
			var inconsistent *CollectionInconsistentRecordError
			require.ErrorAs(t, err, &inconsistent)
			assert.Contains(t, inconsistent.Error(), "is inconsistent")
		})
	}
}

// TestLedgerEntryConsistent covers every refusal of an index-ledger entry the
// sweeper would act on.
func TestLedgerEntryConsistent(t *testing.T) {
	good := func() collectionIndexLedger {
		return collectionIndexLedger{
			Database: "db", Name: "c", Incarnation: "inc",
			Owner: index.CollectionOwner("db", "c", "inc"), Indexes: []string{"db.c.f"},
		}
	}
	tests := []struct {
		name   string
		key    string
		mutate func(*collectionIndexLedger)
		ok     bool
	}{
		{"consistent", collectionIndexLedgerKey("db", "inc"), func(*collectionIndexLedger) {}, true},
		{"another database", collectionIndexLedgerKey("db", "inc"), func(e *collectionIndexLedger) { e.Database = "other" }, false},
		{"stored under another incarnation", collectionIndexLedgerKey("db", "x"), func(*collectionIndexLedger) {}, false},
		{"no incarnation", collectionIndexLedgerKey("db", ""), func(e *collectionIndexLedger) { e.Incarnation = "" }, false},
		{"no name", collectionIndexLedgerKey("db", "inc"), func(e *collectionIndexLedger) { e.Name = "" }, false},
		{"foreign owner", collectionIndexLedgerKey("db", "inc"), func(e *collectionIndexLedger) { e.Owner = index.CollectionOwner("db", "v", "inc") }, false},
		{"another collection's index", collectionIndexLedgerKey("db", "inc"), func(e *collectionIndexLedger) { e.Indexes = []string{"db.v.f"} }, false},
		{"an index with no field", collectionIndexLedgerKey("db", "inc"), func(e *collectionIndexLedger) { e.Indexes = []string{"db.c."} }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			entry := good()
			tc.mutate(&entry)
			err := ledgerEntryConsistent(tc.key, "db", &entry)
			if tc.ok {
				assert.NoError(t, err)
				return
			}
			var inconsistent *CollectionInconsistentRecordError
			assert.ErrorAs(t, err, &inconsistent)
		})
	}
}

// TestKeyspace_SweeperStillFinishesConsistentRecordsBesideAnInconsistentOne:
// a refused record does not stop the pass.
func TestKeyspace_SweeperStillFinishesConsistentRecordsBesideAnInconsistentOne(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	stale := time.Now().Add(-time.Hour)
	putMetadata(t, kv, &CollectionInfo{Name: "bad", Database: "db", State: CollectionStateDropping, StateSince: stale, Incarnation: "i", IndexOwner: "someone"})
	putMetadata(t, kv, &CollectionInfo{Name: "good", Database: "db", State: CollectionStateDropping, StateSince: stale, Incarnation: "j"})

	res, err := svc.SweepStuckCollections(ctx, "db", time.Minute)
	var inconsistent *CollectionInconsistentRecordError
	require.ErrorAs(t, err, &inconsistent)
	assert.Equal(t, "bad", inconsistent.Collection)
	assert.Equal(t, 1, res.Swept)
	raw, gerr := kv.Get(ctx, collectionMetadataKey("db", "bad"))
	require.NoError(t, gerr)
	var left CollectionInfo
	require.NoError(t, json.Unmarshal(raw, &left))
	assert.Equal(t, CollectionStateDropping, left.State)
	assert.False(t, errors.Is(err, context.Canceled))
}

// TestDocumentBodyBytes pins the one measure writes are charged and
// reclamations released by: the JSON body without the identity key.
func TestDocumentBodyBytes(t *testing.T) {
	assert.Zero(t, DocumentBodyBytes(nil), "an empty document costs nothing")
	with := DocumentBodyBytes(map[string]interface{}{"_id": 7, "v": "x"})
	without := DocumentBodyBytes(map[string]interface{}{"v": "x"})
	assert.Equal(t, without, with, "the identity is not a stored field")
	assert.Zero(t, DocumentBodyBytes(map[string]interface{}{"bad": make(chan int)}), "an unencodable document measures zero")
}

// TestStoredDocumentBodyBytes: a stored document is measured by its decoded
// body, and one that cannot be decoded by its stored size.
func TestStoredDocumentBodyBytes(t *testing.T) {
	svc := NewCollectionService(newResolvedKVSvc())
	c := svc.resolveCodec(&CollectionInfo{Database: "db"})
	data, err := marshalDocument(&dao.DynamicEntity{ID: 3, Fields: map[string]interface{}{"v": "x"}}, c)
	require.NoError(t, err)
	assert.Equal(t, DocumentBodyBytes(map[string]interface{}{"v": "x"}), storedDocumentBodyBytes(data, c))
	assert.Equal(t, int64(len("{not json")), storedDocumentBodyBytes([]byte("{not json"), c))
}

// TestKeyspace_TeardownDoesNotCountADocumentRemovedUnderIt: a guarded delete
// decided while the collection was still active lands between the teardown's
// scan and its delete of that document. The delete released the document
// itself, so the teardown -- whose compare-and-delete then removes nothing --
// must not count it again.
func TestKeyspace_TeardownDoesNotCountADocumentRemovedUnderIt(t *testing.T) {
	ctx := context.Background()
	kv := &keyspaceKV{memoryKVSvc: newResolvedKVSvc()}
	svc := NewCollectionService(kv)
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	doc := map[string]interface{}{"k": "v"}
	for i := 0; i < 2; i++ {
		_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
		require.NoError(t, err)
	}
	prefix := docPrefixForTest(t, svc, "db", "c")
	kv.beforeDocDelete = func() {
		// The in-flight delete removes both documents first.
		for _, key := range kv.listAll(prefix) {
			require.NoError(t, kv.memoryKVSvc.Delete(ctx, key))
		}
	}

	freed, err := svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	require.NoError(t, err)
	assert.Zero(t, freed, "documents another delete removed are that delete's to release")
}

// TestCreateCollection_RefusesTheIncarnationSeparator: '#' separates a name
// from its incarnation in every per-incarnation key, so a new name containing
// it is refused before anything is stored -- which makes a new collection's
// keys impossible to confuse with another's by construction.
func TestCreateCollection_RefusesTheIncarnationSeparator(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	for _, name := range []string{"a#0123456789abcdef", "#", "trailing#"} {
		_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: name})
		var invalid *CollectionInvalidNameError
		require.ErrorAs(t, err, &invalid, name)
		assert.Equal(t, name, invalid.Name)
		assert.Contains(t, invalid.Error(), `must not contain "#"`)
	}
	assert.Empty(t, kv.listAll(collectionMetadataPrefix), "a refused name stores nothing")
}

// TestLegacyCollectionWithTheSeparatorKeepsWorking: a collection that
// already exists under a name containing '#' -- written before the refusal --
// is still read, written and dropped.
func TestLegacyCollectionWithTheSeparatorKeepsWorking(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	putMetadata(t, kv, &CollectionInfo{Name: "old#x", Database: "db", IDStrategy: IDStrategyUnixNano})

	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "old#x", Document: map[string]interface{}{"k": "v"}})
	require.NoError(t, err)
	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "old#x", ID: ins.ID})
	require.NoError(t, err)
	assert.Equal(t, "v", got.Document["k"])
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "old#x"}))
	assert.Empty(t, kv.listAll("__col:db:old#x/"))
}

// TestDocumentBodyBytes_ChargeEqualsRelease: for every document the service
// accepts, the bytes a write is charged (measured on the request) equal the
// bytes its reclamation releases (measured on what was stored), under every
// codec built into this binary that can encode a document map.
func TestDocumentBodyBytes_ChargeEqualsRelease(t *testing.T) {
	docs := []map[string]interface{}{
		{"a": 1.0, "s": "x"},
		{"n": map[string]interface{}{"x": 1.0, "y": "z"}, "arr": []interface{}{1.0, "two", true}},
		{"big": 12345678901234.0, "f": 0.1, "b": false},
		{"_id": 3.0, "k": "v"},
		{"fields": map[string]interface{}{"a": 1.0}, "other": "x"},
	}
	checked := 0
	for _, name := range []dao.CodecType{dao.CodecJSON, dao.CodecMsgPack, dao.CodecBSON, dao.CodecYAML} {
		c, err := dao.NewDocumentCodec(name)
		require.NoError(t, err, "codec %s", name)
		for i, d := range docs {
			fields := documentFields(d)
			require.NoError(t, validateStoredFields(fields))
			raw, err := marshalDocument(&dao.DynamicEntity{ID: 3, Fields: fields}, c)
			require.NoError(t, err)
			assert.Equal(t, DocumentBodyBytes(d), storedDocumentBodyBytes(raw, c), "%s doc %d", name, i)
			checked++
		}
	}
	assert.NotZero(t, checked, "the JSON codec is always built")
}

// cancelOnDocDeleteKV cancels a context the moment the first document is
// compare-and-deleted: a teardown whose deadline expires mid-way.
type cancelOnDocDeleteKV struct {
	*memoryKVSvc
	cancel context.CancelFunc
}

var _ kvService = (*cancelOnDocDeleteKV)(nil)

func (k *cancelOnDocDeleteKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	deleted, err := k.memoryKVSvc.CompareAndDelete(ctx, key, expected)
	if strings.HasPrefix(key, collectionDataPrefix) {
		k.cancel()
	}
	return deleted, err
}

// TestKeyspace_TeardownChecksItsContextBeforeEveryDelete: a teardown whose
// context ends stops before its very next delete, not at the next batch
// boundary, and reports exactly what it removed.
func TestKeyspace_TeardownChecksItsContextBeforeEveryDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kv := &cancelOnDocDeleteKV{memoryKVSvc: newResolvedKVSvc(), cancel: cancel}
	svc := NewCollectionService(kv)
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	doc := map[string]interface{}{"k": "v"}
	for i := 0; i < 3; i++ {
		_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
		require.NoError(t, err)
	}
	prefix := docPrefixForTest(t, svc, "db", "c")

	freed, err := svc.DropCollectionMetered(ctx, &DropCollectionRequest{Database: "db", Name: "c"})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, DocumentBodyBytes(doc), freed, "exactly one document was removed")
	assert.Len(t, kv.listAll(prefix), 2, "the teardown stopped before its next delete")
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
// Collection index lifecycle: what CreateCollection creates, DropCollection
// must destroy.
//
// The engine's index-create handler is idempotent BY NAME: re-creating an
// existing name is a no-op and the ORIGINAL definition wins. So an index the
// drop leaves behind is not inert -- it silently overrides the definition a
// later CreateCollection asks for on the same (database, collection, field),
// and a unique constraint requested by the second collection is never
// enforced. That consequence is proved end to end against the real engine in
// pkg/engine (TestMVCCEngine_OrphanedCollectionIndex_*); these tests pin the
// service-layer behaviour that prevents it.
// ---------------------------------------------------------------------------

func TestCollectionService_DropCollection_DropsSecondaryIndexes(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes: []IndexDefinition{
			{FieldName: "email", Unique: true},
			{FieldName: "team"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []string{"mydb.users.email", "mydb.users.team"}, idxSvc.names(),
		"CreateCollection should have registered both indexes")

	for _, doc := range []map[string]interface{}{
		{"email": "alice@example.com", "team": "core"},
		{"email": "bob@example.com", "team": "core"},
	} {
		_, insErr := svc.InsertDocument(ctx, &InsertDocumentRequest{
			Database:   "mydb",
			Collection: "users",
			Document:   doc,
		})
		require.NoError(t, insErr)
	}

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{
		Name:     "users",
		Database: "mydb",
	}))

	assert.Empty(t, idxSvc.names(),
		"DropCollection must leave no secondary index behind")
	assert.ElementsMatch(t,
		[]string{"mydb.users.email", "mydb.users.team"}, idxSvc.dropCalls(),
		"DropCollection must drop exactly the indexes CreateCollection created")
}

// TestCollectionService_DropCollection_DropsIndexesBeforeMetadata pins the
// teardown ORDER. The metadata key is the drop's own commit record: while it
// is present the collection still resolves, so a drop interrupted after the
// documents or after the indexes can simply be re-issued and will finish.
// Deleting the metadata first would strand the index definitions with nothing
// left in the store naming them.
func TestCollectionService_DropCollection_DropsIndexesBeforeMetadata(t *testing.T) {
	kv := newResolvedKVSvc()
	idxSvc := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)

	metaKey := collectionMetadataKey("mydb", "users")
	observed := &metadataProbeKV{memoryKVSvc: kv, metaKey: metaKey, idxSvc: idxSvc}
	svc = NewCollectionServiceWithIndex(observed, idxSvc)

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{
		Name:     "users",
		Database: "mydb",
	}))

	require.True(t, observed.metaDeleted, "metadata key should have been deleted")
	assert.Equal(t, []string{"mydb.users.email"}, observed.dropsAtMetaDelete,
		"every index must already be dropped when the metadata key is deleted")
}

// metadataProbeKV wraps the in-memory KV service and snapshots the index
// service's drop log at the moment the collection metadata key is deleted.
type metadataProbeKV struct {
	*memoryKVSvc
	metaKey           string
	idxSvc            *memoryIndexSvc
	metaDeleted       bool
	dropsAtMetaDelete []string
}

// CompareAndDelete is how the teardown removes the metadata: guarded by the
// exact DROPPING record it started from.
func (p *metadataProbeKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if key == p.metaKey {
		p.metaDeleted = true
		p.dropsAtMetaDelete = p.idxSvc.dropCalls()
	}
	return p.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

// TestCollectionService_DropCollection_IndexDropFailureIsFatal pins the
// failure policy: a drop that cannot tear an index down reports the failure
// instead of returning success over an orphan. The metadata key survives, so
// the collection still resolves and the drop is retryable.
func TestCollectionService_DropCollection_IndexDropFailureIsFatal(t *testing.T) {
	kv := newResolvedKVSvc()
	idxSvc := &failingIndexSvc{}
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)

	idxSvc.dropErr = errors.New("raft: not leader")

	err = svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"})
	require.Error(t, err)

	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "drop-index", metaErr.Op)
	assert.Equal(t, []string{"mydb.users.email"}, idxSvc.dropAttempts)

	// The collection still resolves, so the operator can retry the drop.
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err, "a failed drop must leave the collection retrievable and its drop retryable")

	// And the retry succeeds once the index service recovers.
	idxSvc.dropErr = nil
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"}))
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err, "the retried drop must remove the collection")
}

// TestCollectionService_DropCollection_WithoutIndexService covers the
// NewCollectionService construction, which has no index service at all,
// dropping metadata that declares an index anyway -- a record another
// composition wrote. The drop has nothing to drop indexes with and still
// completes.
func TestCollectionService_DropCollection_WithoutIndexService(t *testing.T) {
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	ctx := context.Background()

	legacy := []byte(`{"name":"users","database":"mydb","id_strategy":"unix_nano",` +
		`"indexes":[{"field_name":"email"}],"document_count":0,"created_at":"2026-01-01T00:00:00Z"}`)
	require.NoError(t, kv.Put(ctx, collectionMetadataKey("mydb", "users"), legacy))

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{
		Name:     "users",
		Database: "mydb",
	}))
}

// TestCollectionService_DropCollection_NoIndexesDefined asserts a collection
// with no index definitions makes no DropIndex calls at all.
func TestCollectionService_DropCollection_NoIndexesDefined(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "plain",
		Database: "mydb",
	})
	require.NoError(t, err)

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{
		Name:     "plain",
		Database: "mydb",
	}))
	assert.Empty(t, idxSvc.dropCalls())
}

// TestCollectionService_DropCollection_CorruptMetadata asserts that metadata
// which cannot be parsed fails the drop with a typed error rather than
// half-dropping the collection. The index definitions live in that metadata,
// so a drop that cannot read it cannot know what it owns -- and proceeding
// would produce exactly the silent orphan this change removes. Every other
// CollectionService verb already refuses a collection in this state.
func TestCollectionService_DropCollection_CorruptMetadata(t *testing.T) {
	kv := newResolvedKVSvc()
	idxSvc := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	ctx := context.Background()

	require.NoError(t, kv.Put(ctx, collectionMetadataKey("mydb", "broken"), []byte("{not json")))

	err := svc.DropCollection(ctx, &DropCollectionRequest{Name: "broken", Database: "mydb"})
	require.Error(t, err)

	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "unmarshal-metadata", metaErr.Op)
	assert.Empty(t, idxSvc.dropCalls())
}

// ---------------------------------------------------------------------------
// collectionIndexName
// ---------------------------------------------------------------------------

func TestCollectionIndexName(t *testing.T) {
	tests := []struct {
		name       string
		database   string
		collection string
		field      string
		want       string
	}{
		{"simple", "mydb", "users", "email", "mydb.users.email"},
		{"default database", "system", "audit", "actor", "system.audit.actor"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, collectionIndexName(tc.database, tc.collection, tc.field))
		})
	}
}

// TestCollectionIndexName_MatchesCreateAndDrop asserts the create and drop
// paths derive the SAME name, which is the property the orphan defect broke.
func TestCollectionIndexName_MatchesCreateAndDrop(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)
	created := idxSvc.names()

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"}))
	assert.Equal(t, created, idxSvc.dropCalls())
}

// faultKV wraps the in-memory KV service and injects one failure, so a test
// can interrupt DropCollection at a chosen stage and inspect what survived.
type faultKV struct {
	*memoryKVSvc
	listErr      error // returned from List when the prefix matches listPrefix
	listPrefix   string
	deleteErr    error // returned from Delete when the key matches deleteKey
	deleteKey    string
	deleteSuffix string // ...or when the key carries this suffix
}

func (f *faultKV) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil && prefix == f.listPrefix {
		return nil, f.listErr
	}
	return f.memoryKVSvc.List(ctx, prefix)
}

// Scan is how the teardown enumerates documents (with their values, which
// its guarded deletes compare against), so the listing fault applies to it.
func (f *faultKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	if f.listErr != nil && prefix == f.listPrefix {
		return nil, f.listErr
	}
	return f.memoryKVSvc.Scan(ctx, prefix)
}

func (f *faultKV) deleteFault(key string) error {
	if f.deleteErr != nil {
		if key == f.deleteKey {
			return f.deleteErr
		}
		if f.deleteSuffix != "" && strings.HasSuffix(key, f.deleteSuffix) {
			return f.deleteErr
		}
	}
	return nil
}

func (f *faultKV) Delete(ctx context.Context, key string) error {
	if err := f.deleteFault(key); err != nil {
		return err
	}
	return f.memoryKVSvc.Delete(ctx, key)
}

// CompareAndDelete is how the teardown removes documents and the metadata,
// so the delete fault applies to it too.
func (f *faultKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := f.deleteFault(key); err != nil {
		return false, err
	}
	return f.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

// TestCollectionService_DropCollection_InterruptedAtEachStage walks the three
// storage faults DropCollection can hit and asserts the property the teardown
// order exists to provide: whatever fails, the metadata key survives, so the
// collection still resolves and re-issuing the drop finishes it.
func TestCollectionService_DropCollection_InterruptedAtEachStage(t *testing.T) {
	boom := errors.New("storage: unavailable")
	metaKey := collectionMetadataKey("mydb", "users")

	tests := []struct {
		name string
		// fault configures the injected failure on a freshly populated store.
		fault  func(kv *faultKV, docPrefix string)
		wantOp string
		// wantDropsBeforeFailure is the index names already dropped when the
		// failure surfaced.
		wantDropsBeforeFailure []string
	}{
		{
			name: "listing the documents fails",
			fault: func(kv *faultKV, docPrefix string) {
				kv.listErr = boom
				kv.listPrefix = docPrefix
			},
			wantOp:                 "list-documents",
			wantDropsBeforeFailure: nil,
		},
		{
			name: "deleting a document fails",
			fault: func(kv *faultKV, docPrefix string) {
				kv.deleteErr = boom
				kv.deleteSuffix = "/1"
			},
			wantOp:                 "delete-document",
			wantDropsBeforeFailure: nil,
		},
		{
			name: "deleting the metadata fails",
			fault: func(kv *faultKV, docPrefix string) {
				kv.deleteErr = boom
				kv.deleteKey = metaKey
			},
			wantOp: "delete-metadata",
			// The indexes are torn down BEFORE the metadata, so by the time
			// this fault fires they are already gone -- and the retry drops
			// them again as an idempotent no-op.
			wantDropsBeforeFailure: []string{"mydb.users.email"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kv := &faultKV{memoryKVSvc: newResolvedKVSvc()}
			idxSvc := newMemoryIndexSvc()
			svc := NewCollectionServiceWithIndex(kv, idxSvc)

			_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
				Name:     "users",
				Database: "mydb",
				Indexes:  []IndexDefinition{{FieldName: "email"}},
			})
			require.NoError(t, err)
			_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
				Database:   "mydb",
				Collection: "users",
				Document:   map[string]interface{}{"_id": 1, "email": "alice@example.com"},
			})
			require.NoError(t, err)

			tc.fault(kv, docPrefixForTest(t, svc, "mydb", "users"))

			err = svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"})
			require.Error(t, err)
			var metaErr *CollectionMetadataError
			require.ErrorAs(t, err, &metaErr)
			assert.Equal(t, tc.wantOp, metaErr.Op)
			assert.ErrorIs(t, err, boom)
			assert.Equal(t, tc.wantDropsBeforeFailure, idxSvc.dropCalls())

			// The metadata key survived, so the drop is retryable.
			_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
			require.NoError(t, err)

			// Clear the fault and retry: the drop completes.
			kv.listErr, kv.deleteErr = nil, nil
			require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"}))
			assert.Empty(t, idxSvc.names())
			_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
			require.Error(t, err)
		})
	}
}

// TestCollectionService_DropCollection_ToleratesAlreadyGoneIndex covers the
// retry path against an index service that follows the canonical
// index.IndexServicer contract, which permits DropIndex to report
// IndexNotFoundError for a name that is not registered. A teardown asked to
// remove something already absent has got what it asked for; anything else
// would wedge the retry short of the metadata delete.
func TestCollectionService_DropCollection_ToleratesAlreadyGoneIndex(t *testing.T) {
	kv := newResolvedKVSvc()
	idxSvc := &failingIndexSvc{}
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)

	idxSvc.dropErr = &IndexNotFoundError{Name: "mydb.users.email"}

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"}),
		"an index that is already gone must not fail the drop")
	assert.Equal(t, []string{"mydb.users.email"}, idxSvc.dropAttempts)

	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err, "the drop must have completed through to the metadata")
}

// TestIndexAlreadyGone is the unit-level companion: only a not-found result
// counts as an index that was already gone.
func TestIndexAlreadyGone(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not found", &IndexNotFoundError{Name: "a.b.c"}, true},
		{"wrapped not found", &CollectionMetadataError{Op: "x", Err: &IndexNotFoundError{Name: "a.b.c"}}, true},
		{"not leader", &NotLeaderError{ShardID: 1}, false},
		{"opaque", errors.New("raft: timeout"), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, indexAlreadyGone(tc.err))
		})
	}
}

// nthDropFailIndexSvc fails the Nth DropIndex call and succeeds on the rest,
// so a test can interrupt the drop PARTWAY THROUGH a multi-index collection.
type nthDropFailIndexSvc struct {
	*memoryIndexSvc
	failOn int
	n      int
	err    error
}

func (f *nthDropFailIndexSvc) DropIndex(ctx context.Context, name string) error {
	f.n++
	if f.n == f.failOn {
		return f.err
	}
	return f.memoryIndexSvc.DropIndex(ctx, name)
}

// DropOwnedIndex counts toward the same Nth failure: a collection that
// records ownership drops its indexes with it.
func (f *nthDropFailIndexSvc) DropOwnedIndex(ctx context.Context, name, owner string) error {
	f.n++
	if f.n == f.failOn {
		return f.err
	}
	return f.memoryIndexSvc.DropOwnedIndex(ctx, name, owner)
}

// TestCollectionService_DropCollection_PartialIndexDropIsWiderThanOneWrite
// pins the widest interruption state the teardown ordering admits. With
// several indexes and a failure on a later one, the drop returns leaving the
// collection PARTIALLY indexed until someone -- or the sweeper -- retries.
//
// It used to leave that collection LIVE, accepting writes with its declared
// unique constraints unenforced, and this test asserted the insert
// succeeded. Since go-qrdb#425 the drop marks the collection DROPPING before
// it tears anything down, so the same interrupted state refuses the write
// and reports itself.
func TestCollectionService_DropCollection_PartialIndexDropIsWiderThanOneWrite(t *testing.T) {
	ctx := context.Background()
	idxSvc := &nthDropFailIndexSvc{
		memoryIndexSvc: newMemoryIndexSvc(),
		failOn:         2,
		err:            errors.New("raft: not leader"),
	}
	svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), idxSvc)

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes: []IndexDefinition{
			{FieldName: "a"}, {FieldName: "b"}, {FieldName: "c"},
		},
	})
	require.NoError(t, err)
	require.Len(t, idxSvc.names(), 3)

	err = svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"})
	require.Error(t, err)
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "drop-index", metaErr.Op)

	// The first index is gone and the other two remain, but the collection
	// is no longer live: it reports DROPPING and refuses the write that used
	// to land here with its unique constraints unenforced.
	assert.Equal(t, []string{"mydb.users.b", "mydb.users.c"}, idxSvc.names())
	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Len(t, info.Indexes, 3, "the metadata still declares all three")
	assert.Equal(t, CollectionStateDropping, info.State)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database:   "mydb",
		Collection: "users",
		Document:   map[string]interface{}{"a": "no-longer-writable"},
	})
	var notActive *CollectionNotActiveError
	require.ErrorAs(t, err, &notActive, "a dropping collection must refuse writes")
	assert.Equal(t, CollectionStateDropping, notActive.State)

	// The retry converges: the already-dropped index is dropped again as a
	// no-op and the drop completes.
	idxSvc.failOn = 0
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "users", Database: "mydb"}))
	assert.Empty(t, idxSvc.names())
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err)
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

// assertIndexesRequireJSON creates a collection with a unique index under
// codec (set on the collection, or as the database default when viaDatabase)
// and asserts the definition is refused: the engine decodes indexed values as
// JSON, so under any other codec a unique index would pass every document.
func assertIndexesRequireJSON(t *testing.T, codec dao.CodecType, viaDatabase bool) {
	t.Helper()
	svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), newMemoryIndexSvc())
	req := &CreateCollectionRequest{
		Name: "users", Database: "mydb",
		Indexes: []IndexDefinition{{FieldName: "email", Unique: true}},
	}
	if viaDatabase {
		svc.WithDatabaseCodecLookup(func(string) string { return string(codec) })
	} else {
		req.StorageCodec = string(codec)
	}
	_, err := svc.CreateCollection(context.Background(), req)
	var iie *CollectionInvalidIndexError
	require.Truef(t, errors.As(err, &iie), "codec %s: want *CollectionInvalidIndexError, got %v", codec, err)
}

func TestCollectionService_CreateCollection_IndexesRequireJSONCodec(t *testing.T) {
	cases := []struct {
		name        string
		codec       dao.CodecType
		viaDatabase bool
	}{
		{"msgpack", dao.CodecMsgPack, false},
		{"yaml", dao.CodecYAML, false},
		{"bson", dao.CodecBSON, false},
		{"database default msgpack", dao.CodecMsgPack, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertIndexesRequireJSON(t, tc.codec, tc.viaDatabase)
		})
	}

	t.Run("json accepted", func(t *testing.T) {
		svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), newMemoryIndexSvc())
		_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
			Name: "users", Database: "mydb", StorageCodec: string(dao.CodecJSON),
			Indexes: []IndexDefinition{{FieldName: "email", Unique: true}},
		})
		require.NoError(t, err)
	})

	t.Run("non-json codec without indexes accepted", func(t *testing.T) {
		svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), newMemoryIndexSvc())
		_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
			Name: "users", Database: "mydb", StorageCodec: string(dao.CodecMsgPack),
		})
		require.NoError(t, err)
	})
}

// assertWritesRefusedBeforePropose runs Insert, Update and Upsert against
// mydb.users and checks each returns *CollectionInvalidIndexError with the
// store byte-for-byte unchanged: no ID reserved, nothing proposed.
func assertWritesRefusedBeforePropose(t *testing.T, svc *CollectionService, kv *memoryKVSvc) {
	t.Helper()
	ctx := context.Background()
	before, err := kv.Scan(ctx, "")
	require.NoError(t, err)
	doc := map[string]interface{}{"email": "a@example.com"}

	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: doc})
	var iie *CollectionInvalidIndexError
	require.Truef(t, errors.As(err, &iie), "insert: want *CollectionInvalidIndexError, got %v", err)

	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{Database: "mydb", Collection: "users", ID: 1, Document: doc})
	require.Truef(t, errors.As(err, &iie), "update: want *CollectionInvalidIndexError, got %v", err)

	_, err = svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 1, Document: doc})
	require.Truef(t, errors.As(err, &iie), "upsert: want *CollectionInvalidIndexError, got %v", err)

	after, err := kv.Scan(ctx, "")
	require.NoError(t, err)
	require.Equal(t, before, after, "a refused write changed the store")
}

// TestCollectionService_WritesToLegacyIndexedNonJSONCollectionRefused pins
// the propose-side refusal of document writes to an indexed collection whose
// effective codec is not JSON: one created before CreateCollection refused
// the combination (seeded here by writing its metadata record directly), or
// one whose database default codec changed after creation. The engine's
// apply path keeps storing such values unindexed so old logs replay.
func TestCollectionService_WritesToLegacyIndexedNonJSONCollectionRefused(t *testing.T) {
	ctx := context.Background()
	newIndexed := func(t *testing.T) (*CollectionService, *memoryKVSvc) {
		t.Helper()
		kv := newResolvedKVSvc()
		svc := NewCollectionServiceWithIndex(kv, newMemoryIndexSvc())
		_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
			Name: "users", Database: "mydb",
			Indexes: []IndexDefinition{{FieldName: "email", Unique: true}},
		})
		require.NoError(t, err)
		return svc, kv
	}

	t.Run("legacy msgpack collection", func(t *testing.T) {
		svc, kv := newIndexed(t)
		info, _, err := svc.loadCollectionRecord(ctx, "mydb", "users")
		require.NoError(t, err)
		require.NotEmpty(t, info.Indexes)
		info.StorageCodec = string(dao.CodecMsgPack)
		data, err := json.Marshal(info)
		require.NoError(t, err)
		require.NoError(t, kv.Put(ctx, collectionMetadataKey("mydb", "users"), data))
		assertWritesRefusedBeforePropose(t, svc, kv)
	})

	t.Run("database default changed to msgpack", func(t *testing.T) {
		svc, kv := newIndexed(t)
		svc.WithDatabaseCodecLookup(func(string) string { return string(dao.CodecMsgPack) })
		assertWritesRefusedBeforePropose(t, svc, kv)
	})

	t.Run("json collection still writes", func(t *testing.T) {
		svc, _ := newIndexed(t)
		_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
			Database: "mydb", Collection: "users",
			Document: map[string]interface{}{"email": "a@example.com"},
		})
		require.NoError(t, err)
	})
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
// A collection's index is scoped to the collection's documents (go-qrdb#410)
// ---------------------------------------------------------------------------

// TestCollectionService_CreateCollection_DeclaresDocumentKeyScope states that
// CreateCollection tells the index subsystem which keys the index it asks for
// covers. The index NAME, "{database}.{collection}.{field}", is a routing
// label the apply path cannot turn into a key predicate: without the declared
// scope the index took every JSON value written anywhere in the state machine.
func TestCollectionService_CreateCollection_DeclaresDocumentKeyScope(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()

	info, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes: []IndexDefinition{
			{FieldName: "email", Unique: true},
			{FieldName: "city"},
		},
	})
	require.NoError(t, err)
	require.NotEmpty(t, info.Incarnation)

	idxSvc.mu.Lock()
	defer idxSvc.mu.Unlock()

	for _, name := range []string{"mydb.users.email", "mydb.users.city"} {
		cfg, ok := idxSvc.indexes[name]
		require.Truef(t, ok, "index %q was not created", name)
		assert.Equal(t, "__col:mydb:users#"+info.Incarnation+"/", cfg.KeyPrefix,
			"index %q must be scoped to the collection's document keyspace", name)
	}
}

// TestCollectionService_CreateCollection_KeyScopeMatchesDocumentKeys pins the
// declared scope against the key the service actually writes a document
// under, so the two cannot drift apart: a scope that does not prefix the
// document key produces an index that is created, never populated, and
// answers every query empty with a nil error.
func TestCollectionService_CreateCollection_KeyScopeMatchesDocumentKeys(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)

	resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database:   "mydb",
		Collection: "users",
		Document:   map[string]interface{}{"email": "a@example.com"},
	})
	require.NoError(t, err)

	idxSvc.mu.Lock()
	cfg := idxSvc.indexes["mydb.users.email"]
	idxSvc.mu.Unlock()

	docKey := docKeyForTest(t, svc, "mydb", "users", resp.ID)
	assert.Truef(t, len(cfg.KeyPrefix) > 0 && len(docKey) >= len(cfg.KeyPrefix) &&
		docKey[:len(cfg.KeyPrefix)] == cfg.KeyPrefix,
		"document key %q is not inside the declared index scope %q", docKey, cfg.KeyPrefix)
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

// Every collection created by CreateCollection keeps its documents and its ID
// sequence in keyspaces named by its incarnation, which is random. A test that
// needs a raw key reads the incarnation back from the stored record rather
// than spelling the key out.

// storedCollectionForTest returns the stored record of database/name, in
// whatever lifecycle state it is in.
func storedCollectionForTest(t *testing.T, svc *CollectionService, database, name string) *CollectionInfo {
	t.Helper()
	info, err := svc.loadCollectionInfo(context.Background(), database, name)
	require.NoError(t, err)
	return info
}

// docKeyForTest returns the storage key of document id in the current
// incarnation of database/name.
func docKeyForTest(t *testing.T, svc *CollectionService, database, name string, id uint64) string {
	t.Helper()
	return collectionDocumentKey(storedCollectionForTest(t, svc, database, name), id)
}

// docPrefixForTest returns the document key prefix of the current
// incarnation of database/name.
func docPrefixForTest(t *testing.T, svc *CollectionService, database, name string) string {
	t.Helper()
	return storedCollectionForTest(t, svc, database, name).documentPrefix()
}

// seqNameForTest returns the ID sequence name of the current incarnation of
// database/name.
func seqNameForTest(t *testing.T, svc *CollectionService, database, name string) string {
	t.Helper()
	return collectionSequenceName(storedCollectionForTest(t, svc, database, name))
}
