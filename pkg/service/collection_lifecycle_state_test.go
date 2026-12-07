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

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// ---------------------------------------------------------------------------
// Doubles
// ---------------------------------------------------------------------------

// hookKVSvc is the faithful in-memory KV with hooks at the two moments the
// lifecycle races turn on: just after a document write commits, and just
// before a guarded metadata swap is attempted. A hook runs with no lock held,
// exactly as a concurrent caller's operation would interleave.
type hookKVSvc struct {
	*memoryKVSvc

	mu            sync.Mutex
	afterDocWrite func(key string)
	beforeSwap    func(key string)
}

var _ kvService = (*hookKVSvc)(nil)

func newHookKVSvc() *hookKVSvc {
	return &hookKVSvc{memoryKVSvc: newResolvedKVSvc()}
}

func (h *hookKVSvc) fireAfterDocWrite(key string) {
	h.mu.Lock()
	hook := h.afterDocWrite
	h.afterDocWrite = nil
	h.mu.Unlock()
	if hook != nil && strings.HasPrefix(key, collectionDataPrefix) {
		hook(key)
	}
}

func (h *hookKVSvc) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := h.memoryKVSvc.PutIfAbsent(ctx, key, value)
	if stored && strings.HasPrefix(key, collectionDataPrefix) {
		h.fireAfterDocWrite(key)
	}
	return stored, err
}

func (h *hookKVSvc) Put(ctx context.Context, key string, value []byte) error {
	err := h.memoryKVSvc.Put(ctx, key, value)
	if err == nil && strings.HasPrefix(key, collectionDataPrefix) {
		h.fireAfterDocWrite(key)
	}
	return err
}

func (h *hookKVSvc) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	h.mu.Lock()
	hook := h.beforeSwap
	if strings.HasPrefix(key, collectionMetadataPrefix) {
		h.beforeSwap = nil
	} else {
		hook = nil
	}
	h.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	return h.memoryKVSvc.CompareAndSwap(ctx, key, expected, next)
}

// nthCreateFailIndexSvc fails the Nth CreateIndex call and delegates the rest
// to the faithful in-memory index service.
type nthCreateFailIndexSvc struct {
	*memoryIndexSvc
	failOn int
	n      int
	err    error
	// beforeCreate, when set, runs before each create is applied.
	beforeCreate func()
}

func (f *nthCreateFailIndexSvc) CreateIndex(ctx context.Context, name, field string, cfg index.IndexConfig) error {
	f.n++
	if f.beforeCreate != nil {
		hook := f.beforeCreate
		f.beforeCreate = nil
		hook()
	}
	if f.n == f.failOn {
		return f.err
	}
	return f.memoryIndexSvc.CreateIndex(ctx, name, field, cfg)
}

// ownerOf returns the owner recorded on name, and whether it exists.
func (m *memoryIndexSvc) ownerOf(name string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cfg, ok := m.indexes[name]
	return cfg.Owner, ok
}

func putMetadata(t *testing.T, kv kvService, info *CollectionInfo) {
	t.Helper()
	data, err := json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, kv.Put(context.Background(), collectionMetadataKey(info.Database, info.Name), data))
}

// ---------------------------------------------------------------------------
// go-qrdb#415: a create never exposes a collection whose indexes are not built
// ---------------------------------------------------------------------------

// TestCollectionService_CreateCollection_FailedIndexUnwinds is the #415
// measurement turned into a test. With three index definitions and the second
// failing, the create used to leave the collection resolvable, claiming three
// indexes with one built, and a retry failed with AlreadyExists. Now the
// failed create has created nothing and the retry succeeds.
func TestCollectionService_CreateCollection_FailedIndexUnwinds(t *testing.T) {
	ctx := context.Background()
	idxSvc := &nthCreateFailIndexSvc{memoryIndexSvc: newMemoryIndexSvc(), failOn: 2, err: errors.New("boom")}
	svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), idxSvc)
	req := &CreateCollectionRequest{
		Name: "users", Database: "mydb",
		Indexes: []IndexDefinition{{FieldName: "a"}, {FieldName: "b"}, {FieldName: "c"}},
	}

	_, err := svc.CreateCollection(ctx, req)
	var meta *CollectionMetadataError
	require.ErrorAs(t, err, &meta)
	assert.Equal(t, "create-index", meta.Op)

	assert.Empty(t, idxSvc.names(), "the index built before the failure must be unwound")
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound, "a failed create must not leave a collection behind")

	idxSvc.failOn = 0
	info, err := svc.CreateCollection(ctx, req)
	require.NoError(t, err, "the retry must converge")
	assert.Equal(t, CollectionStateActive, info.State)
	assert.Equal(t, []string{"mydb.users.a", "mydb.users.b", "mydb.users.c"}, idxSvc.names())
}

// TestCollectionService_CreatingCollectionIsVisibleButServesNoDocuments pins
// what a collection in the CREATING state is: reported, with its state, by
// both metadata reads, and refused by every document verb that reads or
// stores documents.
func TestCollectionService_CreatingCollectionIsVisibleButServesNoDocuments(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	now := time.Now()
	putMetadata(t, kv, &CollectionInfo{
		Name: "users", Database: "mydb", IDStrategy: IDStrategyIncrement,
		CreatedAt: now, State: CollectionStateCreating, StateSince: now,
	})

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Equal(t, CollectionStateCreating, info.State)

	list, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "mydb"})
	require.NoError(t, err)
	require.Len(t, list.Collections, 1)
	assert.Equal(t, CollectionStateCreating, list.Collections[0].State)

	doc := map[string]interface{}{"a": "b"}
	_, insErr := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: doc})
	_, getErr := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 1})
	_, updErr := svc.UpdateDocument(ctx, &UpdateDocumentRequest{Database: "mydb", Collection: "users", ID: 1, Document: doc})
	_, upsErr := svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 1, Document: doc})
	_, lstErr := svc.ListDocuments(ctx, &ListDocumentsRequest{Database: "mydb", Collection: "users"})
	for name, err := range map[string]error{"insert": insErr, "get": getErr, "update": updErr, "upsert": upsErr, "list": lstErr} {
		var notActive *CollectionNotActiveError
		require.ErrorAs(t, err, &notActive, name)
		assert.Equal(t, CollectionStateCreating, notActive.State, name)
	}
	assert.Empty(t, kv.listAll(collectionDataPrefix), "nothing may be written into a creating collection")
}

// TestCollectionService_LegacyMetadataReadsActive pins the reading of a
// record written before the lifecycle state existed.
func TestCollectionService_LegacyMetadataReadsActive(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	require.NoError(t, kv.Put(ctx, collectionMetadataKey("mydb", "old"),
		[]byte(`{"name":"old","database":"mydb","id_strategy":"unix_nano","created_at":"2026-01-01T00:00:00Z"}`)))

	info, err := svc.GetCollectionInfo(ctx, "mydb", "old")
	require.NoError(t, err)
	assert.Equal(t, CollectionStateActive, info.State)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "old", Document: map[string]interface{}{"k": "v"}})
	require.NoError(t, err)
}

// TestCollectionService_CreateCollection_ActivationLosesToConcurrentDrop
// drops the collection while its index is being built. The drop's teardown
// runs before the index exists, so the creator -- whose activation then finds
// the record gone -- must remove the index itself, or it is orphaned.
func TestCollectionService_CreateCollection_ActivationLosesToConcurrentDrop(t *testing.T) {
	ctx := context.Background()
	idxSvc := &nthCreateFailIndexSvc{memoryIndexSvc: newMemoryIndexSvc()}
	svc := NewCollectionServiceWithIndex(newResolvedKVSvc(), idxSvc)
	var dropErr error
	idxSvc.beforeCreate = func() {
		dropErr = svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"})
	}

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email", Unique: true}},
	})
	require.NoError(t, dropErr, "a CREATING collection can be dropped")
	var conflict *CollectionStateConflictError
	require.ErrorAs(t, err, &conflict)
	assert.Equal(t, "activate", conflict.Op)
	assert.Empty(t, idxSvc.names(), "the creator must remove the index the drop could not see")
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// go-qrdb#426: persisted index ownership
// ---------------------------------------------------------------------------

// TestCollectionService_CreateCollection_RefusesAnIndexItDoesNotOwn is the
// adoption half of #426: an index the explicit API created under the name a
// collection derives used to be silently adopted, with its own definition.
func TestCollectionService_CreateCollection_RefusesAnIndexItDoesNotOwn(t *testing.T) {
	ctx := context.Background()
	svc, idxSvc := newTestCollectionServiceWithIndex()
	require.NoError(t, idxSvc.CreateIndex(ctx, "mydb.users.email", "email", index.IndexConfig{}))

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email", Unique: true}},
	})
	var own *index.OwnershipError
	require.ErrorAs(t, err, &own)
	assert.Equal(t, "mydb.users.email", own.Name)
	assert.Empty(t, own.Owner, "the recorded owner is the explicit API")

	owner, ok := idxSvc.ownerOf("mydb.users.email")
	require.True(t, ok, "the unwind must not remove the index the refusal was about")
	assert.Empty(t, owner)
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err)
}

// TestCollectionService_CreateCollection_DottedNameCollisionRefused is the
// rider on #426: "users"+"v2.email" and "users.v2"+"email" derive the same
// index name. The second collection is refused instead of sharing the first's
// index.
func TestCollectionService_CreateCollection_DottedNameCollisionRefused(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestCollectionServiceWithIndex()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "v2.email"}},
	})
	require.NoError(t, err)

	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users.v2", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email"}},
	})
	var own *index.OwnershipError
	require.ErrorAs(t, err, &own)
}

// TestCollectionService_DropCollection_LeavesAnIndexItDoesNotOwn is the
// destruction half of #426: an index under the collection's derived name that
// somebody else now holds survives the collection's drop.
func TestCollectionService_DropCollection_LeavesAnIndexItDoesNotOwn(t *testing.T) {
	ctx := context.Background()
	svc, idxSvc := newTestCollectionServiceWithIndex()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email"}},
	})
	require.NoError(t, err)

	// The explicit API removes the collection's index and creates its own
	// under the same name.
	require.NoError(t, idxSvc.DropIndex(ctx, "mydb.users.email"))
	require.NoError(t, idxSvc.CreateIndex(ctx, "mydb.users.email", "email", index.IndexConfig{}))

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	owner, ok := idxSvc.ownerOf("mydb.users.email")
	require.True(t, ok, "the drop must leave an index it does not own")
	assert.Empty(t, owner)
}

// TestCollectionService_RecreatedCollectionDoesNotShareAnIncarnation pins
// the incarnation in the owner: a collection dropped and created again under
// the same name records a different owner.
func TestCollectionService_RecreatedCollectionDoesNotShareAnIncarnation(t *testing.T) {
	ctx := context.Background()
	svc, _ := newTestCollectionServiceWithIndex()
	req := &CreateCollectionRequest{Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email"}}}
	first, err := svc.CreateCollection(ctx, req)
	require.NoError(t, err)
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	second, err := svc.CreateCollection(ctx, req)
	require.NoError(t, err)

	assert.NotEmpty(t, first.IndexOwner)
	assert.NotEqual(t, first.IndexOwner, second.IndexOwner)
	assert.True(t, strings.HasPrefix(second.IndexOwner, "collection:mydb/users#"))
}

// TestCollectionService_DropCollection_LegacyRecordDropsDeclaredIndexes
// pins the reading of metadata written before ownership existed: its indexes
// were created ownerless, so its drop removes the names it declares.
func TestCollectionService_DropCollection_LegacyRecordDropsDeclaredIndexes(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idxSvc := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	require.NoError(t, idxSvc.CreateIndex(ctx, "mydb.old.email", "email", index.IndexConfig{}))
	putMetadata(t, kv, &CollectionInfo{
		Name: "old", Database: "mydb", IDStrategy: IDStrategyUnixNano,
		Indexes: []IndexDefinition{{FieldName: "email"}},
	})

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "old"}))
	assert.Empty(t, idxSvc.names())
}

// ---------------------------------------------------------------------------
// go-qrdb#425: the dropping state and the write fence
// ---------------------------------------------------------------------------

// markStored rewrites a collection's stored metadata into state, the way a
// concurrent drop's first write does.
func markStored(t *testing.T, kv kvService, database, name, state string) {
	t.Helper()
	ctx := context.Background()
	raw, err := kv.Get(ctx, collectionMetadataKey(database, name))
	require.NoError(t, err)
	var info CollectionInfo
	require.NoError(t, json.Unmarshal(raw, &info))
	info.State = state
	info.StateSince = time.Now()
	putMetadata(t, kv, &info)
}

// TestCollectionService_InsertFencedByConcurrentDropMark lands a drop's
// DROPPING mark between an insert's write and the insert's return. The write
// committed after the drop could have listed it, so the insert must retract
// it and refuse -- otherwise it outlives the drop.
func TestCollectionService_InsertFencedByConcurrentDropMark(t *testing.T) {
	ctx := context.Background()
	kv := newHookKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb", IDStrategy: IDStrategyIncrement})
	require.NoError(t, err)

	kv.afterDocWrite = func(string) { markStored(t, kv, "mydb", "users", CollectionStateDropping) }
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "users", Document: map[string]interface{}{"_id": float64(7), "k": "v"},
	})
	var notActive *CollectionNotActiveError
	require.ErrorAs(t, err, &notActive)
	assert.Equal(t, CollectionStateDropping, notActive.State)
	assert.Empty(t, kv.listAll(collectionDataPrefix), "the fenced-out write must be retracted")
}

// TestCollectionService_UpdateFencedByCompletedDrop lets a whole drop finish
// between an update's write and its return: the metadata is gone, so the
// update's document would be an orphan no name reaches.
func TestCollectionService_UpdateFencedByCompletedDrop(t *testing.T) {
	ctx := context.Background()
	kv := newHookKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)
	resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: map[string]interface{}{"k": "v"}})
	require.NoError(t, err)

	kv.afterDocWrite = func(string) {
		require.NoError(t, kv.memoryKVSvc.Delete(ctx, collectionMetadataKey("mydb", "users")))
	}
	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Database: "mydb", Collection: "users", ID: resp.ID, Document: map[string]interface{}{"k": "v2"},
	})
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Empty(t, kv.listAll(collectionDataPrefix), "the orphaned update must be retracted")
}

// TestCollectionService_SchemaMergeDoesNotRevertDropping lands a drop's mark
// between an insert's fence and its schema merge. The merge used to be a
// plain Put of the copy it read first, which wrote the collection back to
// ACTIVE.
func TestCollectionService_SchemaMergeDoesNotRevertDropping(t *testing.T) {
	ctx := context.Background()
	kv := newHookKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)

	kv.beforeSwap = func(string) { markStored(t, kv, "mydb", "users", CollectionStateDropping) }
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: map[string]interface{}{"new_field": "v"}})
	require.NoError(t, err, "the write itself committed before the mark")

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Equal(t, CollectionStateDropping, info.State, "the schema merge must not revert the drop's mark")
}

// TestCollectionService_DropOfDroppingCollectionResumes pins that re-issuing
// a drop on a DROPPING collection finishes it rather than conflicting.
func TestCollectionService_DropOfDroppingCollectionResumes(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)
	markStored(t, kv, "mydb", "users", CollectionStateDropping)

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// The sweeper
// ---------------------------------------------------------------------------

// TestCollectionService_SweepStuckCollections finishes a stale DROPPING
// collection and unwinds a stale CREATING one, and leaves alone both a fresh
// transitional collection -- whose operation may still be running -- and an
// active one.
func TestCollectionService_SweepStuckCollections(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idxSvc := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idxSvc)
	base := time.Date(2026, 9, 25, 12, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return base }

	for _, name := range []string{"dropping", "creating", "fresh", "live"} {
		_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
			Name: name, Database: "mydb", Indexes: []IndexDefinition{{FieldName: "email"}},
		})
		require.NoError(t, err)
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: name, Document: map[string]interface{}{"email": name}})
		require.NoError(t, err)
	}
	setState := func(name, state string, since time.Time) {
		raw, err := kv.Get(ctx, collectionMetadataKey("mydb", name))
		require.NoError(t, err)
		var info CollectionInfo
		require.NoError(t, json.Unmarshal(raw, &info))
		info.State, info.StateSince = state, since
		putMetadata(t, kv, &info)
	}
	setState("dropping", CollectionStateDropping, base.Add(-time.Hour))
	setState("creating", CollectionStateCreating, base.Add(-time.Hour))
	setState("fresh", CollectionStateCreating, base.Add(-time.Second))
	prefixes := map[string]string{}
	for _, gone := range []string{"dropping", "creating"} {
		prefixes[gone] = docPrefixForTest(t, svc, "mydb", gone)
	}

	res, err := svc.SweepStuckCollections(ctx, "mydb", time.Minute)
	require.NoError(t, err)
	assert.Equal(t, 2, res.Swept)
	assert.Equal(t, DocumentBodyBytes(map[string]interface{}{"email": "dropping"})+DocumentBodyBytes(map[string]interface{}{"email": "creating"}), res.FreedBytes,
		"the sweep reports the body bytes of exactly the documents it removed")

	list, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "mydb"})
	require.NoError(t, err)
	states := map[string]string{}
	for _, c := range list.Collections {
		states[c.Name] = c.State
	}
	assert.Equal(t, map[string]string{"fresh": CollectionStateCreating, "live": CollectionStateActive}, states)
	assert.Equal(t, []string{"mydb.fresh.email", "mydb.live.email"}, idxSvc.names())
	for _, gone := range []string{"dropping", "creating"} {
		assert.Empty(t, kv.listAll(prefixes[gone]), gone)
	}
}

// TestCollectionService_SweepStuckCollections_Errors covers the refusals and
// the per-collection failure that does not stop the pass.
func TestCollectionService_SweepStuckCollections_Errors(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.SweepStuckCollections(ctx, "", time.Minute)
	var empty *CollectionEmptyDatabaseError
	require.ErrorAs(t, err, &empty)

	kv := &failingKVSvc{memoryKVSvc: newResolvedKVSvc()}
	svc = NewCollectionService(kv)
	putMetadata(t, kv, &CollectionInfo{Name: "a", Database: "mydb", State: CollectionStateDropping})
	putMetadata(t, kv, &CollectionInfo{Name: "b", Database: "mydb", State: CollectionStateDropping})
	kv.listErr = errors.New("list failed")
	res, err := svc.SweepStuckCollections(ctx, "mydb", 0)
	assert.Equal(t, 0, res.Swept)
	var meta *CollectionMetadataError
	require.ErrorAs(t, err, &meta)
	assert.Equal(t, "list-documents", meta.Op)
}

// ---------------------------------------------------------------------------
// go-qrdb#497: the guarded upsert
// ---------------------------------------------------------------------------

func TestCollectionService_UpsertDocument_InsertThenReplace(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb", IDStrategy: IDStrategyIncrement})
	require.NoError(t, err)

	first, err := svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 10, Document: map[string]interface{}{"v": "one"}})
	require.NoError(t, err)
	assert.False(t, first.Replaced)
	assert.Nil(t, first.Previous)

	second, err := svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 10, Document: map[string]interface{}{"v": "two"}})
	require.NoError(t, err)
	assert.True(t, second.Replaced)
	assert.Equal(t, "one", second.Previous["v"])

	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 10})
	require.NoError(t, err)
	assert.Equal(t, "two", got.Document["v"])
	assert.Equal(t, second.Revision, got.Revision)

	// The explicit ID reserved the increment counter.
	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: map[string]interface{}{"v": "gen"}})
	require.NoError(t, err)
	assert.Greater(t, ins.ID, uint64(10))
}

func TestCollectionService_UpsertDocument_IfRevision(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)

	req := func(rev string, v string) *UpsertDocumentRequest {
		return &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 5, Document: map[string]interface{}{"v": v}, IfRevision: rev}
	}
	var conflict *CollectionDocumentConflictError
	_, err = svc.UpsertDocument(ctx, req("anything", "x"))
	require.ErrorAs(t, err, &conflict, "a guarded replace of an absent document is refused")

	_, err = svc.UpsertDocument(ctx, req("", "base"))
	require.NoError(t, err)
	read, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 5})
	require.NoError(t, err)

	_, err = svc.UpsertDocument(ctx, req("stale", "x"))
	require.ErrorAs(t, err, &conflict)

	out, err := svc.UpsertDocument(ctx, req(read.Revision, "next"))
	require.NoError(t, err)
	assert.True(t, out.Replaced)

	_, err = svc.UpsertDocument(ctx, req(read.Revision, "lost"))
	require.ErrorAs(t, err, &conflict, "the revision read before the replace is stale now")
}

func TestCollectionService_UpsertDocument_Validation(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", Document: map[string]interface{}{"v": 1}})
	var invalidID *CollectionInvalidDocumentIDError
	require.ErrorAs(t, err, &invalidID)
	_, err = svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 1})
	var emptyDoc *CollectionEmptyDocumentError
	require.ErrorAs(t, err, &emptyDoc)
	_, err = svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "mydb", Collection: "users", ID: 1, Document: map[string]interface{}{"v": 1}})
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound)
	_, err = svc.UpsertDocument(ctx, &UpsertDocumentRequest{Collection: "users", ID: 1, Document: map[string]interface{}{"v": 1}})
	require.Error(t, err)
}

// TestCollectionService_UpsertDocument_ConcurrentWritersLoseNothingSilently
// is the #497 property at the service seam. N writers upsert one ID at once.
// Every call succeeds; exactly one reports an insert; and every value written
// is accounted for exactly once -- either displaced by a replace that REPORTED
// displacing it, or the survivor. A write lost with nobody told would appear
// in neither place.
//
// Mutation-checked: with guardedUpsert's CompareAndSwap replaced by an
// unguarded Put, two writers read the same prior value and both report
// displacing it, so a value goes unaccounted for and this test fails.
func TestCollectionService_UpsertDocument_ConcurrentWritersLoseNothingSilently(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)

	const writers = 32
	results := make([]*UpsertDocumentResponse, writers)
	errs := make([]error, writers)
	var start, done sync.WaitGroup
	start.Add(1)
	for i := 0; i < writers; i++ {
		done.Add(1)
		go func(i int) {
			defer done.Done()
			start.Wait()
			results[i], errs[i] = svc.UpsertDocument(ctx, &UpsertDocumentRequest{
				Database: "mydb", Collection: "users", ID: 1,
				Document: map[string]interface{}{"writer": float64(i)},
			})
		}(i)
	}
	start.Done()
	done.Wait()

	inserts := 0
	displaced := map[float64]int{}
	for i := 0; i < writers; i++ {
		var conflict *CollectionDocumentConflictError
		if errors.As(errs[i], &conflict) {
			// Sustained contention may exhaust the bounded retry; a writer
			// told so has not lost a value silently. It is excluded from the
			// accounting because it wrote nothing.
			continue
		}
		require.NoError(t, errs[i])
		if !results[i].Replaced {
			inserts++
			continue
		}
		displaced[results[i].Previous["writer"].(float64)]++
	}
	assert.Equal(t, 1, inserts, "exactly one writer found the ID free")

	final, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: 1})
	require.NoError(t, err)
	survivor := final.Document["writer"].(float64)
	for i := 0; i < writers; i++ {
		if errs[i] != nil {
			continue
		}
		v := float64(i)
		if v == survivor {
			assert.Zero(t, displaced[v], "the survivor cannot also have been displaced")
			continue
		}
		assert.Equal(t, 1, displaced[v], "writer %d's value must be displaced exactly once, by a replace that reported it", i)
	}
}

// ---------------------------------------------------------------------------
// Guarded delete
// ---------------------------------------------------------------------------

func TestCollectionService_DeleteDocument_IfRevision(t *testing.T) {
	ctx := context.Background()
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "users", Database: "mydb"})
	require.NoError(t, err)
	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "mydb", Collection: "users", Document: map[string]interface{}{"v": "a"}})
	require.NoError(t, err)

	var conflict *CollectionDocumentConflictError
	_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "mydb", Collection: "users", ID: ins.ID, IfRevision: "stale"})
	require.ErrorAs(t, err, &conflict)
	_, err = svc.GetDocument(ctx, &GetDocumentRequest{Database: "mydb", Collection: "users", ID: ins.ID})
	require.NoError(t, err, "a refused guarded delete removes nothing")

	out, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "mydb", Collection: "users", ID: ins.ID, IfRevision: ins.Revision})
	require.NoError(t, err)
	assert.True(t, out.Deleted)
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
// Fault injection for the collection lifecycle.
//
// Every guarded write the lifecycle performs has three outcomes -- stored,
// refused, unknown -- and each is handled differently. These tests reach the
// refused and unknown branches the happy-path tests cannot.
// ---------------------------------------------------------------------------

// errStorage is the fault these tests inject.
var errStorage = errors.New("storage unavailable")

// faultingKVSvc is the faithful in-memory KV with per-operation fault hooks.
// A hook returning (handled=true) replaces the operation's result; otherwise
// the real operation runs.
type faultingKVSvc struct {
	*memoryKVSvc
	onCAS func(key string) (handled, swapped bool, err error)
	onCAD func(key string) (handled, deleted bool, err error)
	onPIA func(key string) (handled, stored bool, err error)
	onGet func(key string) (handled bool, value []byte, err error)
	onDel func(key string) error
}

var _ kvService = (*faultingKVSvc)(nil)

func newFaultingKVSvc() *faultingKVSvc {
	return &faultingKVSvc{memoryKVSvc: newResolvedKVSvc()}
}

func (f *faultingKVSvc) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if f.onCAS != nil {
		if handled, swapped, err := f.onCAS(key); handled {
			return swapped, err
		}
	}
	return f.memoryKVSvc.CompareAndSwap(ctx, key, expected, next)
}

func (f *faultingKVSvc) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.onCAD != nil {
		if handled, deleted, err := f.onCAD(key); handled {
			return deleted, err
		}
	}
	return f.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

func (f *faultingKVSvc) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if f.onPIA != nil {
		if handled, stored, err := f.onPIA(key); handled {
			return stored, err
		}
	}
	return f.memoryKVSvc.PutIfAbsent(ctx, key, value)
}

func (f *faultingKVSvc) Get(ctx context.Context, key string) ([]byte, error) {
	if f.onGet != nil {
		if handled, value, err := f.onGet(key); handled {
			return value, err
		}
	}
	return f.memoryKVSvc.Get(ctx, key)
}

func (f *faultingKVSvc) Delete(ctx context.Context, key string) error {
	if f.onDel != nil {
		if err := f.onDel(key); err != nil {
			return err
		}
	}
	return f.memoryKVSvc.Delete(ctx, key)
}

func isMeta(key string) bool { return strings.HasPrefix(key, collectionMetadataPrefix) }
func isDoc(key string) bool  { return strings.HasPrefix(key, collectionDataPrefix) }

func metadataOp(t *testing.T, err error) string {
	t.Helper()
	var meta *CollectionMetadataError
	require.ErrorAs(t, err, &meta)
	return meta.Op
}

// failingSecondIndex builds a service whose index service fails its second
// create, over kv.
func failingSecondIndex(kv kvService) (*CollectionService, *nthCreateFailIndexSvc) {
	idx := &nthCreateFailIndexSvc{memoryIndexSvc: newMemoryIndexSvc(), failOn: 2, err: errors.New("boom")}
	return NewCollectionServiceWithIndex(kv, idx), idx
}

var twoIndexes = &CreateCollectionRequest{
	Name: "users", Database: "mydb", Indexes: []IndexDefinition{{FieldName: "a"}, {FieldName: "b"}},
}

func TestCreateCollection_UnwindFaults(t *testing.T) {
	ctx := context.Background()

	t.Run("mark fails: the collection is left to the sweeper", func(t *testing.T) {
		kv := newFaultingKVSvc()
		kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
		svc, _ := failingSecondIndex(kv)
		_, err := svc.CreateCollection(ctx, twoIndexes)
		assert.Equal(t, "create-index", metadataOp(t, err))
		assert.ErrorIs(t, err, errStorage, "the unwind's failure is joined to the cause")
		info, gerr := svc.GetCollectionInfo(ctx, "mydb", "users")
		require.NoError(t, gerr)
		assert.Equal(t, CollectionStateCreating, info.State)
	})

	t.Run("record already moved on: this incarnation removes its own indexes", func(t *testing.T) {
		kv := newFaultingKVSvc()
		kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, nil }
		svc, idx := failingSecondIndex(kv)
		_, err := svc.CreateCollection(ctx, twoIndexes)
		assert.Equal(t, "create-index", metadataOp(t, err))
		assert.NotErrorIs(t, err, errStorage)
		// Index "a" was built before "b" failed. Whoever moved the record on
		// may have torn down before "a" existed, so the create removes it.
		_, exists := idx.ownerOf("mydb.users.a")
		assert.False(t, exists, "the index this create built must not survive it")
		ledger, lerr := kv.memoryKVSvc.Scan(ctx, collectionIndexLedgerPrefix)
		require.NoError(t, lerr)
		assert.Empty(t, ledger, "its index ledger entry goes with the indexes")
	})

	t.Run("record already moved on and the index drop fails: joined", func(t *testing.T) {
		kv := newFaultingKVSvc()
		kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, nil }
		idx := &nthCreateFailIndexSvc{memoryIndexSvc: newMemoryIndexSvc(), failOn: 2, err: errors.New("boom")}
		svc := NewCollectionServiceWithIndex(kv, &dropFailIndexSvc{nthCreateFailIndexSvc: idx})
		_, err := svc.CreateCollection(ctx, twoIndexes)
		assert.Equal(t, "create-index", metadataOp(t, err))
		assert.ErrorIs(t, err, errStorage)
	})

	t.Run("teardown fails: joined and left dropping", func(t *testing.T) {
		kv := newFaultingKVSvc()
		kv.onCAD = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
		svc, _ := failingSecondIndex(kv)
		_, err := svc.CreateCollection(ctx, twoIndexes)
		assert.ErrorIs(t, err, errStorage)
		info, gerr := svc.GetCollectionInfo(ctx, "mydb", "users")
		require.NoError(t, gerr)
		assert.Equal(t, CollectionStateDropping, info.State)
	})
}

func TestCreateCollection_WriteFaults(t *testing.T) {
	ctx := context.Background()

	kv := newFaultingKVSvc()
	kv.onPIA = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
	_, err := NewCollectionService(kv).CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	assert.Equal(t, "save", metadataOp(t, err))

	kv = newFaultingKVSvc()
	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
	_, err = NewCollectionService(kv).CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	assert.Equal(t, "activate", metadataOp(t, err))
}

func TestDropCollection_MarkFaults(t *testing.T) {
	ctx := context.Background()

	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)

	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
	assert.Equal(t, "mark-dropping", metadataOp(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "c", Database: "db"})))

	// A mark that loses every swap is a conflict, reported, not looped on.
	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, nil }
	var conflict *CollectionStateConflictError
	require.ErrorAs(t, svc.DropCollection(ctx, &DropCollectionRequest{Name: "c", Database: "db"}), &conflict)
	assert.Equal(t, "mark-dropping", conflict.Op)
}

func TestSweepStuckCollections_Faults(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	putMetadata(t, kv, &CollectionInfo{Name: "stuck", Database: "db", State: CollectionStateCreating, StateSince: time.Now().Add(-time.Hour)})
	require.NoError(t, kv.Put(ctx, collectionMetadataKey("db", "garbled"), []byte("{not json")))

	// The mark that unwinds a stuck create fails: reported, the pass continues.
	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
	res, err := svc.SweepStuckCollections(ctx, "db", time.Minute)
	assert.Equal(t, 0, res.Swept)
	assert.Equal(t, "mark-dropping", metadataOp(t, err))

	// The record moved on since the scan: skipped, no failure.
	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, nil }
	res, err = svc.SweepStuckCollections(ctx, "db", time.Minute)
	assert.Equal(t, 0, res.Swept)
	assert.NoError(t, err)

	// The scan itself fails.
	scanFail := &scanFailKV{memoryKVSvc: newResolvedKVSvc()}
	_, err = NewCollectionService(scanFail).SweepStuckCollections(ctx, "db", time.Minute)
	assert.Equal(t, "list", metadataOp(t, err))
}

// scanFailKV fails every Scan.
type scanFailKV struct{ *memoryKVSvc }

func (s *scanFailKV) Scan(context.Context, string) (map[string][]byte, error) {
	return nil, errStorage
}

func TestUpsertDocument_Faults(t *testing.T) {
	ctx := context.Background()
	setup := func() (*faultingKVSvc, *CollectionService) {
		kv := newFaultingKVSvc()
		svc := NewCollectionService(kv)
		_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
		require.NoError(t, err)
		return kv, svc
	}
	req := func() *UpsertDocumentRequest {
		return &UpsertDocumentRequest{Database: "db", Collection: "c", ID: 9, Document: map[string]interface{}{"v": "x"}}
	}

	kv, svc := setup()
	kv.onGet = func(key string) (bool, []byte, error) { return isDoc(key), nil, errStorage }
	_, err := svc.UpsertDocument(ctx, req())
	assert.Equal(t, "check-document", metadataOp(t, err))

	kv, svc = setup()
	kv.onPIA = func(key string) (bool, bool, error) { return isDoc(key), false, errStorage }
	_, err = svc.UpsertDocument(ctx, req())
	assert.Equal(t, "upsert-document", metadataOp(t, err))

	// A PutIfAbsent that always loses, with nothing ever readable, runs out.
	kv, svc = setup()
	kv.onPIA = func(key string) (bool, bool, error) { return isDoc(key), false, nil }
	var conflict *CollectionDocumentConflictError
	_, err = svc.UpsertDocument(ctx, req())
	require.ErrorAs(t, err, &conflict)

	kv, svc = setup()
	_, err = svc.UpsertDocument(ctx, req())
	require.NoError(t, err)
	kv.onCAS = func(key string) (bool, bool, error) { return isDoc(key), false, errStorage }
	_, err = svc.UpsertDocument(ctx, req())
	assert.Equal(t, "upsert-document", metadataOp(t, err))

	// A guarded replace whose swap loses is a conflict at once, not a retry.
	got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "c", ID: 9})
	require.NoError(t, err)
	kv.onCAS = func(key string) (bool, bool, error) { return isDoc(key), false, nil }
	guarded := req()
	guarded.IfRevision = got.Revision
	_, err = svc.UpsertDocument(ctx, guarded)
	require.ErrorAs(t, err, &conflict)

	// An unguarded one whose swap keeps losing runs out.
	_, err = svc.UpsertDocument(ctx, req())
	require.ErrorAs(t, err, &conflict)

	// A stored document the collection's codec cannot decode is reported.
	kv.onCAS = nil
	require.NoError(t, kv.memoryKVSvc.Put(ctx, docKeyForTest(t, svc, "db", "c", 9), []byte("{not json")))
	_, err = svc.UpsertDocument(ctx, req())
	assert.Equal(t, "unmarshal-document", metadataOp(t, err))
}

func TestDeleteDocument_GuardFaults(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)
	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"v": 1.0}})
	require.NoError(t, err)
	req := &DeleteDocumentRequest{Database: "db", Collection: "c", ID: ins.ID, IfRevision: ins.Revision}

	kv.onCAD = func(key string) (bool, bool, error) { return isDoc(key), false, errStorage }
	_, err = svc.DeleteDocument(ctx, req)
	assert.Equal(t, "delete-document", metadataOp(t, err))

	kv.onCAD = func(key string) (bool, bool, error) { return isDoc(key), false, nil }
	var conflict *CollectionDocumentConflictError
	_, err = svc.DeleteDocument(ctx, req)
	require.ErrorAs(t, err, &conflict)
}

func TestFenceWrite_Faults(t *testing.T) {
	ctx := context.Background()

	// The re-read fails for a reason other than absence: the write stands and
	// the failure is reported.
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)
	reads := 0
	kv.onGet = func(key string) (bool, []byte, error) {
		if !isMeta(key) {
			return false, nil, nil
		}
		reads++
		if reads == 2 {
			return true, nil, errStorage
		}
		return false, nil, nil
	}
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 5.0, "v": 1.0}})
	assert.Equal(t, "fence", metadataOp(t, err))
	_, gerr := kv.memoryKVSvc.Get(ctx, docKeyForTest(t, svc, "db", "c", 5))
	assert.NoError(t, gerr, "an unknown answer must not retract a write into a live collection")

	// The retraction itself fails: reported with the refusal.
	kv2 := newHookKVSvc()
	svc2 := NewCollectionService(&retractFailKV{hookKVSvc: kv2})
	_, err = svc2.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)
	kv2.afterDocWrite = func(string) { markStored(t, kv2, "db", "c", CollectionStateDropping) }
	_, err = svc2.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"v": 1.0}})
	assert.Equal(t, "retract-write", metadataOp(t, err))
	var notActive *CollectionNotActiveError
	assert.ErrorAs(t, err, &notActive, "the refusal travels with the retraction failure")
}

// retractFailKV fails every compare-and-delete.
type retractFailKV struct{ *hookKVSvc }

func (r *retractFailKV) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return false, errStorage
}

func TestLoadCollectionRecord_Answers(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)

	kv.onGet = func(key string) (bool, []byte, error) { return true, nil, nil }
	var notFound *CollectionNotFoundError
	_, err := svc.GetCollectionInfo(ctx, "db", "c")
	require.ErrorAs(t, err, &notFound, "an absent value with no error is absence")

	kv.onGet = func(key string) (bool, []byte, error) { return true, nil, errStorage }
	_, err = svc.GetCollectionInfo(ctx, "db", "c")
	assert.Equal(t, "load-metadata", metadataOp(t, err), "a failed read is not reported as absence")
}

func TestUpdateSchema_RereadsALostSwap(t *testing.T) {
	ctx := context.Background()
	kv := newFaultingKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)

	// The first schema swap loses to a concurrent merge; the re-read and
	// re-merge land both fields.
	lost := false
	kv.onCAS = func(key string) (bool, bool, error) {
		if !isMeta(key) || lost {
			return false, false, nil
		}
		lost = true
		info, _, lerr := svc.loadCollectionRecord(ctx, "db", "c")
		require.NoError(t, lerr)
		info.Schema = map[string]string{"concurrent": "VARCHAR"}
		putMetadata(t, kv, info)
		return true, false, nil
	}
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"mine": "x"}})
	require.NoError(t, err)
	info, err := svc.GetCollectionInfo(ctx, "db", "c")
	require.NoError(t, err)
	assert.Contains(t, info.Schema, "mine")
	assert.Contains(t, info.Schema, "concurrent")

	// A swap that errors gives up quietly: the schema is best effort.
	kv.onCAS = func(key string) (bool, bool, error) { return isMeta(key), false, errStorage }
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"other": "x"}})
	require.NoError(t, err)
}

func TestCollectionService_ClockDefaultsToWallTime(t *testing.T) {
	svc := &CollectionService{}
	assert.WithinDuration(t, time.Now(), svc.clock(), time.Minute)
}

// TestUpdateDocument_RefusedOnADroppingCollection: every document verb,
// delete included, refuses a collection being dropped. The teardown removes
// every document itself, counting exactly the ones it removed.
func TestUpdateDocument_RefusedOnADroppingCollection(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "db"})
	require.NoError(t, err)
	ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"v": 1.0}})
	require.NoError(t, err)
	markStored(t, kv, "db", "c", CollectionStateDropping)

	var notActive *CollectionNotActiveError
	_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{Database: "db", Collection: "c", ID: ins.ID, Document: map[string]interface{}{"v": 2.0}})
	require.ErrorAs(t, err, &notActive)
	_, err = svc.DeleteDocument(ctx, &DeleteDocumentRequest{Database: "db", Collection: "c", ID: ins.ID})
	require.ErrorAs(t, err, &notActive)
	_, err = kv.Get(ctx, docKeyForTest(t, svc, "db", "c", ins.ID))
	require.NoError(t, err, "a refused delete removes nothing")
}

// dropFailIndexSvc fails every owner-checked drop.
type dropFailIndexSvc struct {
	*nthCreateFailIndexSvc
}

func (d *dropFailIndexSvc) DropOwnedIndex(context.Context, string, string) error {
	return errStorage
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
// Incarnation-scoped keyspaces.
//
// Every piece of a collection's per-incarnation state -- its documents, its
// ID sequence, its indexes -- lives in a keyspace named by the incarnation,
// so nothing still working on a dead incarnation can reach a live one. Each
// test below was written against the shared-keyspace implementation and
// failed there; see the report for the recorded red runs.
// ---------------------------------------------------------------------------

// keyspaceKV is the faithful in-memory KV with one-shot hooks at moments a
// stale operation is exposed: just after the creating record is claimed, and
// just before the first document key is deleted.
type keyspaceKV struct {
	*memoryKVSvc
	mu              sync.Mutex
	afterMetaClaim  func()
	beforeDocDelete func()
	afterMetaGet    func()
}

var _ kvService = (*keyspaceKV)(nil)

func (k *keyspaceKV) take(h *func()) func() {
	k.mu.Lock()
	defer k.mu.Unlock()
	hook := *h
	*h = nil
	return hook
}

func (k *keyspaceKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := k.memoryKVSvc.PutIfAbsent(ctx, key, value)
	if stored && strings.HasPrefix(key, collectionMetadataPrefix) {
		if hook := k.take(&k.afterMetaClaim); hook != nil {
			hook()
		}
	}
	return stored, err
}

func (k *keyspaceKV) Delete(ctx context.Context, key string) error {
	if strings.HasPrefix(key, collectionDataPrefix) {
		if hook := k.take(&k.beforeDocDelete); hook != nil {
			hook()
		}
	}
	return k.memoryKVSvc.Delete(ctx, key)
}

func (k *keyspaceKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if strings.HasPrefix(key, collectionDataPrefix) {
		if hook := k.take(&k.beforeDocDelete); hook != nil {
			hook()
		}
	}
	return k.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

func (k *keyspaceKV) Get(ctx context.Context, key string) ([]byte, error) {
	out, err := k.memoryKVSvc.Get(ctx, key)
	if strings.HasPrefix(key, collectionMetadataPrefix) {
		if hook := k.take(&k.afterMetaGet); hook != nil {
			hook()
		}
	}
	return out, err
}

func keyspaceHarness(t *testing.T, strategy, fieldHash string) (*keyspaceKV, *CollectionService, *SequenceService) {
	t.Helper()
	kv := &keyspaceKV{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	seq := NewSequenceService(seqStore, seqStore)
	svc := NewCollectionService(kv).WithSequenceService(seq)
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: strategy, FieldHash: fieldHash})
	require.NoError(t, err)
	return kv, svc, seq
}

// dropAndRecreate drops c to completion, creates it again with the same
// strategy and writes the given document into the new incarnation.
func dropAndRecreate(t *testing.T, svc *CollectionService, strategy, fieldHash string, doc map[string]interface{}) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: strategy, FieldHash: fieldHash})
	require.NoError(t, err)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
	require.NoError(t, err)
}

func liveDoc(t *testing.T, svc *CollectionService, id uint64) map[string]interface{} {
	t.Helper()
	got, err := svc.GetDocument(context.Background(), &GetDocumentRequest{Database: "db", Collection: "c", ID: id})
	require.NoError(t, err, "the new incarnation's document %d must survive", id)
	return got.Document
}

// TestKeyspace_StaleUpdateCannotTouchTheNewIncarnation: an update decided
// against incarnation 1 lands after the name was dropped and created again.
// With a shared keyspace it overwrote incarnation 2's document 1 and its
// fence's retraction then deleted it.
func TestKeyspace_StaleUpdateCannotTouchTheNewIncarnation(t *testing.T) {
	kv, svc, _ := keyspaceHarness(t, IDStrategyIncrement, "")
	_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 1.0, "k": "old"}})
	require.NoError(t, err)
	kv.afterMetaGet = func() {
		dropAndRecreate(t, svc, IDStrategyIncrement, "", map[string]interface{}{"_id": 1.0, "k": "live"})
	}

	_, err = svc.UpdateDocument(context.Background(), &UpdateDocumentRequest{Database: "db", Collection: "c", ID: 1, Document: map[string]interface{}{"k": "stale"}})
	require.Error(t, err, "a write decided against a dead incarnation is refused")
	assert.Equal(t, "live", liveDoc(t, svc, 1)["k"])
}

// TestKeyspace_StaleUpsertCannotTouchTheNewIncarnation is the same for the
// guarded upsert.
func TestKeyspace_StaleUpsertCannotTouchTheNewIncarnation(t *testing.T) {
	kv, svc, _ := keyspaceHarness(t, IDStrategyIncrement, "")
	kv.afterMetaGet = func() {
		dropAndRecreate(t, svc, IDStrategyIncrement, "", map[string]interface{}{"_id": 1.0, "k": "live"})
	}

	_, err := svc.UpsertDocument(context.Background(), &UpsertDocumentRequest{Database: "db", Collection: "c", ID: 1, Document: map[string]interface{}{"k": "stale"}})
	require.Error(t, err)
	assert.Equal(t, "live", liveDoc(t, svc, 1)["k"])
}

// TestKeyspace_StaleFieldHashInsertCannotTouchTheNewIncarnation: a
// field_hash insert is an overwrite of the natural key's document, and a
// stale one used to overwrite -- then retract -- the new incarnation's.
func TestKeyspace_StaleFieldHashInsertCannotTouchTheNewIncarnation(t *testing.T) {
	kv, svc, _ := keyspaceHarness(t, IDStrategyFieldHash, "email")
	doc := map[string]interface{}{"email": "a@example.com", "k": "live"}
	kv.afterMetaGet = func() { dropAndRecreate(t, svc, IDStrategyFieldHash, "email", doc) }

	resp, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"email": "a@example.com", "k": "stale"}})
	require.Error(t, err)
	_ = resp
	list, err := svc.ListDocuments(context.Background(), &ListDocumentsRequest{Database: "db", Collection: "c"})
	require.NoError(t, err)
	require.Len(t, list.Documents, 1, "the new incarnation's document must survive")
	assert.Equal(t, "live", list.Documents[0].Document["k"])
}

// TestKeyspace_StaleCreateCannotTouchTheNewIncarnation: a create whose name
// is dropped and created again -- and written to -- just after it claimed the
// name. The stale create used to purge the prefix both incarnations shared.
func TestKeyspace_StaleCreateCannotTouchTheNewIncarnation(t *testing.T) {
	kv := &keyspaceKV{memoryKVSvc: newResolvedKVSvc()}
	svc := NewCollectionService(kv)
	ctx := context.Background()
	kv.afterMetaClaim = func() {
		require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "c"}))
		_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
		require.NoError(t, err)
		_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"_id": 5.0, "k": "live"}})
		require.NoError(t, err)
	}
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c"})
	require.Error(t, err, "the stale create loses its activation")
	assert.Equal(t, "live", liveDoc(t, svc, 5)["k"])
}

// TestKeyspace_ResumedTeardownCannotTouchTheNewIncarnation is N1: a teardown
// paused between its last check and its next document delete while the name
// is dropped, created again and written with a byte-identical document. A
// shared keyspace let the compare-and-delete match the new document's bytes.
func TestKeyspace_ResumedTeardownCannotTouchTheNewIncarnation(t *testing.T) {
	kv, svc, seq := keyspaceHarness(t, IDStrategyIncrement, "")
	ctx := context.Background()
	same := map[string]interface{}{"_id": 1.0, "k": "v"}
	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: same})
	require.NoError(t, err)
	staleDropping(t, kv, "db", "c")
	kv.beforeDocDelete = func() {
		info, raw, lerr := svc.loadCollectionRecord(ctx, "db", "c")
		require.NoError(t, lerr)
		// Finish the drop out from under the sweep, then create the name
		// again with the byte-identical document and one generated one.
		require.NoError(t, deleteMetadataForTest(ctx, kv, info, raw))
		_, cerr := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "db", Name: "c", IDStrategy: IDStrategyIncrement})
		require.NoError(t, cerr)
		_, ierr := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: same})
		require.NoError(t, ierr)
		_, ierr = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "gen"}})
		require.NoError(t, ierr)
	}

	_, _ = svc.SweepStuckCollections(ctx, "db", time.Minute)
	assert.Equal(t, "v", liveDoc(t, svc, 1)["k"])
	assert.Equal(t, "gen", liveDoc(t, svc, 2)["k"])
	info, err := svc.GetCollectionInfo(ctx, "db", "c")
	require.NoError(t, err)
	assert.Equal(t, CollectionStateActive, info.State)
	next, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "next"}})
	require.NoError(t, err)
	assert.Equal(t, uint64(3), next.ID, "the new incarnation's counter must not be reset")
	_ = seq
}

// deleteMetadataForTest removes a collection's metadata record, the last
// step of a drop some other actor finished.
func deleteMetadataForTest(ctx context.Context, kv kvService, info *CollectionInfo, raw []byte) error {
	_, err := kv.CompareAndDelete(ctx, collectionMetadataKey(info.Database, info.Name), raw)
	return err
}

// TestKeyspace_LegacyTeardownDropsIndexesAsTheExplicitOwner is N3: metadata
// written before ownership names indexes that were created ownerless; its
// teardown drops them claiming the explicit owner, so an index a collection
// now owns under the same name survives.
func TestKeyspace_LegacyTeardownDropsIndexesAsTheExplicitOwner(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idx := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idx)
	putMetadata(t, kv, &CollectionInfo{
		Name: "old", Database: "db", IDStrategy: IDStrategyUnixNano,
		Indexes: []IndexDefinition{{FieldName: "a"}, {FieldName: "b"}},
	})
	require.NoError(t, idx.CreateIndex(ctx, "db.old.a", "a", index.IndexConfig{}))
	owner := index.CollectionOwner("db", "old", "newer")
	require.NoError(t, idx.CreateIndex(ctx, "db.old.b", "b", index.IndexConfig{Owner: owner}))

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "db", Name: "old"}))
	_, exists := idx.ownerOf("db.old.a")
	assert.False(t, exists, "the legacy collection's own ownerless index is dropped")
	got, exists := idx.ownerOf("db.old.b")
	require.True(t, exists, "an index a collection owns under the legacy name survives")
	assert.Equal(t, owner, got)
}

// TestKeyspace_SweeperRefusesAnInconsistentRecord is N5: a DROPPING record
// whose index owner does not derive from its own (database, name,
// incarnation) is not torn down on the sweeper's authority.
func TestKeyspace_SweeperRefusesAnInconsistentRecord(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idx := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idx)
	foreign := index.CollectionOwner("db", "other", "x")
	require.NoError(t, idx.CreateIndex(ctx, "db.c.f", "f", index.IndexConfig{Owner: foreign}))
	putMetadata(t, kv, &CollectionInfo{
		Name: "c", Database: "db", State: CollectionStateDropping, StateSince: time.Now().Add(-time.Hour),
		Incarnation: "mine", IndexOwner: foreign, Indexes: []IndexDefinition{{FieldName: "f"}},
	})
	_, err := svc.SweepStuckCollections(ctx, "db", time.Minute)
	require.Error(t, err, "an inconsistent record is reported, not torn down")
	_, exists := idx.ownerOf("db.c.f")
	assert.True(t, exists)
	_, gerr := svc.GetCollectionInfo(ctx, "db", "c")
	assert.NoError(t, gerr, "the record is left for an operator")
}

// TestKeyspace_SweeperRefusesAnInconsistentLedgerEntry is N5 for the index
// ledger: an entry whose owner or index names do not derive from its own
// (database, name, incarnation) drops nothing.
func TestKeyspace_SweeperRefusesAnInconsistentLedgerEntry(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	idx := newMemoryIndexSvc()
	svc := NewCollectionServiceWithIndex(kv, idx)
	victimOwner := index.CollectionOwner("db", "victim", "live")
	require.NoError(t, idx.CreateIndex(ctx, "db.victim.f", "f", index.IndexConfig{Owner: victimOwner}))
	entry, err := json.Marshal(&collectionIndexLedger{
		Database: "db", Name: "gone", Incarnation: "dead", Owner: victimOwner,
		Indexes: []string{"db.victim.f"}, CreatedAt: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	require.NoError(t, kv.Put(ctx, collectionIndexLedgerKey("db", "dead"), entry))

	_, err = svc.SweepStuckCollections(ctx, "db", time.Minute)
	require.Error(t, err)
	_, exists := idx.ownerOf("db.victim.f")
	assert.True(t, exists, "an index the entry does not derive may not be dropped on its word")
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

// A stored document is a flat object whose "id" key is the document's own
// identity, and an object whose only other key is a "fields" object is read as
// the legacy {"id", "fields"} wrapper. A document field named "id", or a lone
// object-valued "fields", would therefore be stored and read back as something
// else -- the "id" silently dropped, the "fields" object unwrapped into the
// document -- while the caller was told the write succeeded and charged for
// what it sent. Each such document is refused before anything is stored.

// reservedFieldCases are documents whose fields the storage layout cannot
// hold as sent.
var reservedFieldCases = map[string]map[string]interface{}{
	"id field":          {"id": "shadow", "k": "v"},
	"numeric id field":  {"id": 7.0},
	"lone fields map":   {"fields": map[string]interface{}{"a": 1.0}},
	"lone fields empty": {"fields": map[string]interface{}{}},
}

// TestInsertDocument_RefusesAFieldTheLayoutCannotHold covers every document
// verb that stores a body.
func TestInsertDocument_RefusesAFieldTheLayoutCannotHold(t *testing.T) {
	for name, doc := range reservedFieldCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := newResolvedKVSvc()
			svc := NewCollectionService(kv)
			createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
			ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: map[string]interface{}{"k": "v"}})
			require.NoError(t, err)
			prefix := docPrefixForTest(t, svc, "db", "c")

			_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
			assertReservedField(t, err)
			_, err = svc.UpdateDocument(ctx, &UpdateDocumentRequest{Database: "db", Collection: "c", ID: ins.ID, Document: doc})
			assertReservedField(t, err)
			_, err = svc.UpsertDocument(ctx, &UpsertDocumentRequest{Database: "db", Collection: "c", ID: ins.ID + 1, Document: doc})
			assertReservedField(t, err)

			assert.Len(t, kv.listAll(prefix), 1, "a refused document stores nothing")
			got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "c", ID: ins.ID})
			require.NoError(t, err)
			assert.Equal(t, map[string]interface{}{"k": "v"}, got.Document, "a refused update changes nothing")
		})
	}
}

// TestInsertDocument_StoresWhatTheLayoutCanHold: "fields" beside other
// fields, or holding a non-object, round-trips unchanged, and so does "_id",
// which names the identity rather than a field.
func TestInsertDocument_StoresWhatTheLayoutCanHold(t *testing.T) {
	ctx := context.Background()
	svc := NewCollectionService(newResolvedKVSvc())
	createCollection(t, svc, "db", "c", IDStrategyIncrement, "")
	for _, doc := range []map[string]interface{}{
		{"fields": map[string]interface{}{"a": 1.0}, "other": "x"},
		{"fields": "text"},
		{"identity": "x", "ID": "upper"},
	} {
		ins, err := svc.InsertDocument(ctx, &InsertDocumentRequest{Database: "db", Collection: "c", Document: doc})
		require.NoError(t, err)
		got, err := svc.GetDocument(ctx, &GetDocumentRequest{Database: "db", Collection: "c", ID: ins.ID})
		require.NoError(t, err)
		assert.Equal(t, doc, got.Document)
	}
}

func assertReservedField(t *testing.T, err error) {
	t.Helper()
	var reserved *CollectionReservedFieldError
	require.ErrorAs(t, err, &reserved)
	assert.NotEmpty(t, reserved.Field)
	assert.Contains(t, reserved.Error(), reserved.Field)
}
