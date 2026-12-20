// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// pageKeysOrRefusal answers a page of name read by lookup: its keys and
// values, or nil and the refusal, which must be *index.PageUnsupportedError.
func pageKeysOrRefusal(t *testing.T, lookup func(context.Context, interface{}) (interface{}, error), name string) (keys, values []string, refused bool) {
	t.Helper()
	got, err := lookup(context.Background(), index.IndexPageRequest{IndexName: name, Limit: 10})
	if err != nil {
		var ue *index.PageUnsupportedError
		if !errors.As(err, &ue) {
			t.Fatalf("page of %q: err = %v, want a page or *index.PageUnsupportedError", name, err)
		}
		return nil, nil, true
	}
	page := got.(*index.Page)
	if page.More {
		t.Fatalf("page of %q holds more than 10 entries", name)
	}
	for _, e := range page.Entries {
		keys = append(keys, string(e.Key))
		values = append(values, e.Value)
	}
	return keys, values, false
}

// TestIndexPage_KVCompoundRollbackMarksSingleFieldIndex: a compound index
// and a single-field index of one name keep their entries under one key
// range, so the clear a compound registration runs -- before it builds, and
// as it rolls back -- removes the single-field index's entries. A unique
// compound registration that fails its backfill and rolls back leaves no
// compound index to refuse the page beside, so the single-field index must
// page every entry or be refused, never return a short page reported whole
// (#2625, Codex P1 kv_engine.go:1918).
func TestIndexPage_KVCompoundRollbackMarksSingleFieldIndex(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	const name = "sessions.UserID_DeviceID"
	apply := func(entry uint64, what string, cmd []byte) {
		t.Helper()
		if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	apply(1, "create", mustEncode(protocol.EncodeIndexCreateOpts(name, "user_id", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
	apply(2, "put sessions/1", kvPutEntry(0, "sessions/1", `{"user_id":"u","device_id":"d"}`).Cmd)
	apply(3, "put sessions/2", kvPutEntry(0, "sessions/2", `{"user_id":"u","device_id":"d"}`).Cmd)

	keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, name)
	if refused || !slices.Equal(keys, []string{"sessions/1", "sessions/2"}) {
		t.Fatalf("page before the registration = %q (refused %v), want [sessions/1 sessions/2]", keys, refused)
	}

	// Two records give the unique compound index one tuple: its backfill
	// fails, and the registration clears its range and rolls back.
	err := eng.RegisterEntityType("sessions", []EntityIndex{
		{FieldNames: []string{"UserID", "DeviceID"}, JSONFieldNames: []string{"user_id", "device_id"}, Unique: true},
	})
	if err == nil {
		t.Fatal("RegisterEntityType of a unique compound index over a duplicate tuple succeeded, want its backfill to fail")
	}
	if _, ok := eng.compoundIndexes[name]; ok {
		t.Fatalf("compound index %q kept after its registration failed", name)
	}

	keys, _, refused = pageKeysOrRefusal(t, eng.Lookup, name)
	if !refused && !slices.Equal(keys, []string{"sessions/1", "sessions/2"}) {
		t.Fatalf("page after the rolled-back compound registration = %q, want [sessions/1 sessions/2] or a refusal", keys)
	}

	// A create of the name rebuilds it from the records, and it pages again.
	apply(4, "drop", mustEncode(protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{Catalog: true})))
	apply(5, "create again", mustEncode(protocol.EncodeIndexCreateOpts(name, "user_id", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})))
	keys, _, refused = pageKeysOrRefusal(t, eng.Lookup, name)
	if refused || !slices.Equal(keys, []string{"sessions/1", "sessions/2"}) {
		t.Fatalf("page after the create again = %q (refused %v), want [sessions/1 sessions/2]", keys, refused)
	}
}

// TestIndexPage_MVCCLifecycleBetweenCheckAndRead: a standalone node reads
// live storage (Lookup) while Update commits. An index drop, or a drop and
// a create of the name over another field, committed after a page checked
// the index's definition and before it read its entries must not change
// what the page reads: it reads the entries of the definition it checked,
// one commit's, or is refused -- never the cleared range as a complete
// empty page, nor the rebuilt entries under the old definition (#2625,
// Codex P1 mvcc_engine.go:935).
func TestIndexPage_MVCCLifecycleBetweenCheckAndRead(t *testing.T) {
	cases := map[string]struct {
		rebuild  bool
		wantNext []string
	}{
		"drop":            {},
		"drop and create": {rebuild: true, wantNext: []string{"q", "r"}},
	}
	for caseName, c := range cases {
		t.Run(caseName, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng, err := NewMVCCEngine(stg)
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			t.Cleanup(func() { _ = eng.Close(context.Background()) })
			entry := uint64(0)
			apply := func(what string, e sm.Entry) {
				t.Helper()
				entry++
				e.Index = entry
				if err := eng.Update(context.Background(), []sm.Entry{e}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
			}
			create := func(field string) {
				t.Helper()
				apply("create a on "+field, sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", field, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
			}
			create("n")
			apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x","m":"r"}`), 0))
			apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"n":"y","m":"q"}`), 0))

			hooked := false
			pageReadHook = func(e *MVCCEngine, name string) {
				if e != eng || name != "a" || hooked {
					return
				}
				hooked = true
				apply("drop a", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))})
				if c.rebuild {
					create("m")
				}
			}
			t.Cleanup(func() { pageReadHook = nil })

			keys, values, refused := pageKeysOrRefusal(t, eng.Lookup, "a")
			if !hooked {
				t.Fatal("the page did not run the hook between its check and its read")
			}
			if !refused && (!slices.Equal(keys, []string{"doc-1", "doc-2"}) || !slices.Equal(values, []string{"x", "y"})) {
				t.Fatalf("page of a checked before the %s and read after it = keys %q values %q; want [doc-1 doc-2] by [x y], or a refusal", caseName, keys, values)
			}

			// The next page reads what the lifecycle change committed.
			if !c.rebuild {
				if _, err := eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "a", Limit: 10}); !errors.As(err, new(*index.NotFoundError)) {
					t.Fatalf("page of the dropped a: err = %v, want *index.NotFoundError", err)
				}
				return
			}
			_, values, refused = pageKeysOrRefusal(t, eng.Lookup, "a")
			if refused || !slices.Equal(values, c.wantNext) {
				t.Fatalf("page of a created again on m = values %q (refused %v), want %q", values, refused, c.wantNext)
			}
		})
	}
}

// TestIndexPage_MVCCNonJSONOverwriteRefused: a plain put that overwrites an
// indexed JSON object with a value that is not JSON keeps the object's
// entries (updateIndexesBatch), as the release before applies it. A page of
// the MVCC engine must not return such an entry as the index's own -- a
// value the record no longer holds -- before a reopen or after it, where
// the restored index holds the same entries: it pages the entries the
// records give it, or is refused until a create rebuilds it (#2625, Codex P1
// mvcc_engine.go:971).
func TestIndexPage_MVCCNonJSONOverwriteRefused(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	entry := uint64(0)
	apply := func(e *MVCCEngine, what string, se sm.Entry) {
		t.Helper()
		entry++
		se.Index = entry
		if err := e.Update(context.Background(), []sm.Entry{se}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))
	apply(eng, "create a", sm.Entry{Cmd: createCmd})
	apply(eng, "put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"x"}`), 0))
	apply(eng, "put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"n":"y"}`), 0))
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, []string{"doc-1", "doc-2"}) {
		t.Fatalf("page of a = %q (refused %v), want [doc-1 doc-2]", keys, refused)
	}

	apply(eng, "overwrite doc-2 with a value that is not JSON", mvccPutEntry(0, []byte("doc-2"), []byte("plain"), 0))
	held := func(e *MVCCEngine, when string) {
		t.Helper()
		keys, values, refused := pageKeysOrRefusal(t, e.Lookup, "a")
		if !refused && (!slices.Equal(keys, []string{"doc-1"}) || !slices.Equal(values, []string{"x"})) {
			t.Fatalf("page of a %s = keys %q values %q; want [doc-1] by [x], or a refusal", when, keys, values)
		}
	}
	held(eng, "after the overwrite")

	reopened, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	held(reopened, "reopened after the overwrite")

	// A create rebuilds a from the records, and it pages them again.
	apply(reopened, "drop a", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))})
	apply(reopened, "create a again", sm.Entry{Cmd: createCmd})
	if keys, _, refused := pageKeysOrRefusal(t, reopened.Lookup, "a"); refused || !slices.Equal(keys, []string{"doc-1"}) {
		t.Fatalf("page of a created again = %q (refused %v), want [doc-1]", keys, refused)
	}
}

// TestIndexPage_MVCCDirectCreateRefusesSibling: a create applied without
// the index-catalog feature or Rescope clears and backfills committed
// storage directly, before the batch that publishes it commits, and its
// clear takes the entries an index sharing its key range holds there. A
// page of that index read while those writes stand, and after them, must
// page every entry its records give it or be refused -- never the part
// cleared range as a complete page (#2625, Codex P1 mvcc_engine.go:3829).
func TestIndexPage_MVCCDirectCreateRefusesSibling(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	entry := uint64(0)
	apply := func(what string, se sm.Entry) {
		t.Helper()
		entry++
		se.Index = entry
		if err := eng.Update(context.Background(), []sm.Entry{se}, make([]sm.Result, 1)); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	apply("create a", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))})
	// The entry of a for "b:z" lies in the key range of a:b.
	apply("put doc-1", mvccPutEntry(0, []byte("doc-1"), []byte(`{"n":"b:z","m":"q"}`), 0))
	apply("put doc-2", mvccPutEntry(0, []byte("doc-2"), []byte(`{"n":"x"}`), 0))
	want := []string{"doc-1", "doc-2"}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, want) {
		t.Fatalf("page of a = %q (refused %v), want %q", keys, refused, want)
	}

	hooked := false
	directCreateHook = func(e *MVCCEngine, name string) {
		if e != eng || name != "a:b" {
			return
		}
		hooked = true
		if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); !refused && !slices.Equal(keys, want) {
			t.Errorf("page of a during the direct create of a:b = %q, want %q or a refusal", keys, want)
		}
	}
	t.Cleanup(func() { directCreateHook = nil })
	apply("create a:b without the catalog", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a:b", "m", protocol.IndexCreateOptions{KeyOrder: true}))})
	if !hooked {
		t.Fatal("the create of a:b did not write committed storage directly")
	}

	// Dropped again, a:b leaves a without the entry its create cleared.
	apply("drop a:b", sm.Entry{Cmd: mustEncode(protocol.EncodeIndexDrop("a:b"))})
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); !refused && !slices.Equal(keys, want) {
		t.Fatalf("page of a after a:b is dropped = %q, want %q or a refusal", keys, want)
	}
}

// TestIndexPage_MVCCFailedLeaseRevokeNeverShort: a lease revoke deletes its
// records in the apply batch and removes their index entries from committed
// storage directly, as the merge base does. A revoke whose batch fails to
// commit leaves the records stored without their entries, so a page must be
// refused or return every entry -- never a page that omits a record the
// store holds -- until a create rebuilds the index, and a revoke that
// commits removes the entries (#2625, Codex P1 mvcc_engine.go:978).
func TestIndexPage_MVCCFailedLeaseRevokeNeverShort(t *testing.T) {
	stg := boundedCommitFailingStorage{&commitFailingStorage{Storage: memory.NewStorage()}}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))}})
	granted := applyMVCCEntries(t, eng, []sm.Entry{{Index: 2, Cmd: mustEncode(protocol.EncodeLeaseGrant(60))}})
	leaseID := int64(granted[0].Value)
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(3, []byte("doc-1"), []byte(`{"n":"x"}`), leaseID),
		mvccPutEntry(4, []byte("doc-2"), []byte(`{"n":"y"}`), 0),
	})
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, []string{"doc-1", "doc-2"}) {
		t.Fatalf("page before the revoke = %q (refused %v), want [doc-1 doc-2]", keys, refused)
	}

	stg.fail.Store(true)
	err = eng.Update(context.Background(), []sm.Entry{{Index: 5, Cmd: mustEncode(protocol.EncodeLeaseRevoke(leaseID))}}, make([]sm.Result, 1))
	if !errors.Is(err, errCommitRefused) {
		t.Fatalf("revoke: err = %v, want the commit fault", err)
	}
	stg.fail.Store(false)
	keys, values, refused := pageKeysOrRefusal(t, eng.Lookup, "a")
	if !refused && (!slices.Equal(keys, []string{"doc-1", "doc-2"}) || !slices.Equal(values, []string{"x", "y"})) {
		t.Fatalf("page after the failed revoke = keys %q values %q, want [doc-1 doc-2] by [x y] or a refusal", keys, values)
	}

	// A create of the name rebuilds the index from the records.
	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 6, Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))},
		{Index: 7, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))},
	})
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, []string{"doc-1", "doc-2"}) {
		t.Fatalf("page after the rebuild = %q (refused %v), want [doc-1 doc-2]", keys, refused)
	}

	applyMVCCEntries(t, eng, []sm.Entry{{Index: 8, Cmd: mustEncode(protocol.EncodeLeaseRevoke(leaseID))}})
	keys, _, refused = pageKeysOrRefusal(t, eng.Lookup, "a")
	if refused || !slices.Equal(keys, []string{"doc-2"}) {
		t.Fatalf("page after the revoke = %q (refused %v), want [doc-2]", keys, refused)
	}
}

// TestIndexPage_MVCCLeaseRevokeKeepsMergeBaseWrites: a lease revoke applied
// in the Update that puts a record under the lease writes what the merge
// base writes, so replicas of adjacent releases store the same keys: the
// merge base removes the record's index entries from committed storage, not
// from the batch, so the entry the put staged in the batch is still written
// (#2625, Codex P0 mvcc_engine.go:3551).
func TestIndexPage_MVCCLeaseRevokeKeepsMergeBaseWrites(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))}})
	granted := applyMVCCEntries(t, eng, []sm.Entry{{Index: 2, Cmd: mustEncode(protocol.EncodeLeaseGrant(60))}})
	leaseID := int64(granted[0].Value)
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(3, []byte("doc-1"), []byte(`{"n":"x"}`), leaseID),
		{Index: 4, Cmd: mustEncode(protocol.EncodeLeaseRevoke(leaseID))},
	})
	keys, err := eng.indexes["a"].Get([]byte("x"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(keys) != 1 || string(keys[0]) != "doc-1" {
		t.Fatalf("stored entries of a for x = %q, want [doc-1], the entry the merge base keeps", keys)
	}
}

// TestIndexPage_MVCCFailedDirectDropRefused: a drop applied without the
// index-catalog feature clears its index's entries in committed storage
// directly, before the batch that deletes its catalog record commits. A
// batch that fails to commit leaves the record, and the index restored from
// it must page every entry its records give it or be refused -- never the
// cleared range as a complete empty page (#2625, Codex P1
// mvcc_engine.go:4243). A create rebuilds it, and it pages again.
// firstBatchFailingStorage refuses the commit of the first batch it hands
// out once armed -- the apply batch of the next Update -- and commits every
// other, such as the one an index's direct Clear writes through.
type firstBatchFailingStorage struct {
	storage.Storage
	arm atomic.Bool
}

func (s *firstBatchFailingStorage) Batch() storage.Batch {
	fail := new(atomic.Bool)
	fail.Store(s.arm.CompareAndSwap(true, false))
	return &commitFailingBatch{Batch: s.Storage.Batch(), fail: fail}
}

func (s *firstBatchFailingStorage) IteratesBounded() bool {
	return storage.IteratesBounded(s.Storage)
}

func TestIndexPage_MVCCFailedDirectDropRefused(t *testing.T) {
	stg := &firstBatchFailingStorage{Storage: memory.NewStorage()}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))
	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 1, Cmd: createCmd},
		mvccPutEntry(2, []byte("doc-1"), []byte(`{"n":"x"}`), 0),
		mvccPutEntry(3, []byte("doc-2"), []byte(`{"n":"y"}`), 0),
	})
	want := []string{"doc-1", "doc-2"}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, want) {
		t.Fatalf("page of a = %q (refused %v), want %q", keys, refused, want)
	}

	stg.arm.Store(true)
	err = eng.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: mustEncode(protocol.EncodeIndexDrop("a"))}}, make([]sm.Result, 1))
	if !errors.Is(err, errCommitRefused) {
		t.Fatalf("drop: err = %v, want the commit fault", err)
	}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); !refused && !slices.Equal(keys, want) {
		t.Fatalf("page of a after its failed drop = %q, want %q or a refusal", keys, want)
	}

	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 5, Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))},
		{Index: 6, Cmd: createCmd},
	})
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, want) {
		t.Fatalf("page of a created again = %q (refused %v), want %q", keys, refused, want)
	}
}

// TestIndexPage_IncompleteBackfillRefused: the backfill of a create other
// than the strict one logs and skips an entry it cannot write -- here the
// second record of a unique index's duplicate value -- so the index it
// leaves is incomplete. Its pages must be refused until a create rebuilds
// it whole, never answered short and reported complete (#2625, Codex P1
// kv_engine.go:1247), on the KV engine and on both MVCC create paths. A
// create without the catalog pages nothing anyway, so for it the test reads
// the mark that refuses its pages (clearedByDrop) itself.
func TestIndexPage_IncompleteBackfillRefused(t *testing.T) {
	const name = "users.Email"
	unique := map[string]protocol.IndexCreateOptions{
		"kv":            {KeyOrder: true, Catalog: true, Unique: true},
		"mvcc in batch": {KeyOrder: true, Catalog: true, Unique: true},
		"mvcc direct":   {KeyOrder: true, Unique: true},
	}
	for caseName, opts := range unique {
		t.Run(caseName, func(t *testing.T) {
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			var (
				apply  func(entry uint64, what string, cmd []byte)
				lookup func(context.Context, interface{}) (interface{}, error)
				// marked reports the mark of an incomplete backfill on
				// the live index of name.
				marked func() bool
			)
			if caseName == "kv" {
				eng := NewKVEngine(stg)
				apply = func(entry uint64, what string, cmd []byte) {
					t.Helper()
					if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}
				lookup = eng.Lookup
				marked = func() bool {
					eng.indexMu.RLock()
					defer eng.indexMu.RUnlock()
					c, ok := eng.clearedIndexes[name]
					return ok && c.idx == eng.indexes[name] && c.why == incompleteBackfill
				}
				apply(1, "put users/1", kvPutEntry(0, "users/1", `{"email":"u"}`).Cmd)
				apply(2, "put users/2", kvPutEntry(0, "users/2", `{"email":"u"}`).Cmd)
			} else {
				eng, err := NewMVCCEngine(stg)
				if err != nil {
					t.Fatalf("NewMVCCEngine: %v", err)
				}
				t.Cleanup(func() { _ = eng.Close(context.Background()) })
				apply = func(entry uint64, what string, cmd []byte) {
					t.Helper()
					if err := eng.Update(context.Background(), []sm.Entry{{Index: entry, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}
				lookup = eng.Lookup
				marked = func() bool {
					eng.indexMu.RLock()
					defer eng.indexMu.RUnlock()
					c, ok := eng.clearedByDrop[name]
					return ok && c.idx == eng.indexes[name] && c.why == incompleteBackfill
				}
				applyMVCCEntries(t, eng, []sm.Entry{
					mvccPutEntry(1, []byte("users/1"), []byte(`{"email":"u"}`), 0),
					mvccPutEntry(2, []byte("users/2"), []byte(`{"email":"u"}`), 0),
				})
			}

			apply(3, "unique create", mustEncode(protocol.EncodeIndexCreateOpts(name, "email", opts)))
			if !marked() {
				t.Fatal("the unique index its backfill could not complete is not marked incomplete")
			}
			if keys, _, refused := pageKeysOrRefusal(t, lookup, name); !refused {
				t.Fatalf("page of the unique index its backfill could not complete = %q, want a refusal", keys)
			}

			// A create the records give every entry rebuilds it, and it pages.
			rebuilt := opts
			rebuilt.Unique = false
			apply(4, "drop", mustEncode(protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{Catalog: opts.Catalog})))
			apply(5, "create again", mustEncode(protocol.EncodeIndexCreateOpts(name, "email", rebuilt)))
			if marked() {
				t.Fatal("the rebuilt index is still marked incomplete")
			}
			if !opts.Catalog {
				return
			}
			if keys, _, refused := pageKeysOrRefusal(t, lookup, name); refused || !slices.Equal(keys, []string{"users/1", "users/2"}) {
				t.Fatalf("page after the rebuild = %q (refused %v), want [users/1 users/2]", keys, refused)
			}
		})
	}
}

// TestIndexPage_MVCCFailedDirectRebuildRefused: a create without the index
// catalog rebuilds a catalog-recorded text index as numeric, clearing its
// committed entries directly, and its batch -- which would delete the
// catalog record -- fails to commit. The text definition is restored over
// the cleared range, so its page must be refused or return every record,
// never an empty page reported complete, until a create rebuilds it
// (#2625, Codex P1 mvcc_engine.go:3950).
func TestIndexPage_MVCCFailedDirectRebuildRefused(t *testing.T) {
	stg := &firstBatchFailingStorage{Storage: memory.NewStorage()}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))
	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 1, Cmd: createCmd},
		mvccPutEntry(2, []byte("doc-1"), []byte(`{"n":"x"}`), 0),
		mvccPutEntry(3, []byte("doc-2"), []byte(`{"n":"y"}`), 0),
	})
	want := []string{"doc-1", "doc-2"}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, want) {
		t.Fatalf("page of a = %q (refused %v), want %q", keys, refused, want)
	}

	stg.arm.Store(true)
	rebuild := mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Numeric: true}))
	err = eng.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: rebuild}}, make([]sm.Result, 1))
	if !errors.Is(err, errCommitRefused) {
		t.Fatalf("rebuild: err = %v, want the commit fault", err)
	}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); !refused && !slices.Equal(keys, want) {
		t.Fatalf("page of a after its failed rebuild = %q, want %q or a refusal", keys, want)
	}

	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 5, Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))},
		{Index: 6, Cmd: createCmd},
	})
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); refused || !slices.Equal(keys, want) {
		t.Fatalf("page of a created again = %q (refused %v), want %q", keys, refused, want)
	}
}

// errSyncAfterApply is the fault appliedFailingStorage reports: the batch
// was written, and its commit still failed, as a sync failing after the
// write does.
var errSyncAfterApply = errors.New("test: sync failed after the batch applied")

// appliedFailingStorage applies the commit of the first batch it hands out
// once armed and then reports it failed (errSyncAfterApply); every other
// batch commits normally.
type appliedFailingStorage struct {
	storage.Storage
	arm atomic.Bool
}

func (s *appliedFailingStorage) Batch() storage.Batch {
	return &appliedFailingBatch{Batch: s.Storage.Batch(), fail: s.arm.CompareAndSwap(true, false)}
}

func (s *appliedFailingStorage) IteratesBounded() bool {
	return storage.IteratesBounded(s.Storage)
}

type appliedFailingBatch struct {
	storage.Batch
	fail bool
}

func (b *appliedFailingBatch) Commit() error {
	if err := b.Batch.Commit(); err != nil {
		return err
	}
	if b.fail {
		return errSyncAfterApply
	}
	return nil
}

// TestIndexPage_MVCCUncertainDropCommitRefused: a catalog drop whose batch
// storage applies and then reports failed leaves the reader index set
// describing the dropped index over its cleared entries until resyncIndexes
// rebuilds the set. A page read in between -- a standalone Lookup beside
// Update -- must be refused, never an empty page reported complete; once the
// set is rebuilt the index is gone (#2625, Codex P1 mvcc_engine.go:393).
func TestIndexPage_MVCCUncertainDropCommitRefused(t *testing.T) {
	stg := &appliedFailingStorage{Storage: memory.NewStorage()}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("a", "n", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}))},
		mvccPutEntry(2, []byte("doc-1"), []byte(`{"n":"x"}`), 0),
		mvccPutEntry(3, []byte("doc-2"), []byte(`{"n":"y"}`), 0),
	})

	// update is Update before its resync: the page below reads where a
	// Lookup beside Update can, after the commit and before the resync.
	stg.arm.Store(true)
	applyErr := eng.update([]sm.Entry{{Index: 4, Cmd: mustEncode(protocol.EncodeIndexDropOpts("a", protocol.IndexDropOptions{Catalog: true}))}}, make([]sm.Result, 1))
	if !errors.Is(applyErr, errSyncAfterApply) {
		t.Fatalf("drop: err = %v, want the sync fault", applyErr)
	}
	if keys, _, refused := pageKeysOrRefusal(t, eng.Lookup, "a"); !refused {
		t.Fatalf("page of a between the uncertain drop and the resync = %q, want a refusal", keys)
	}

	if err := eng.resyncIndexes(applyErr); !errors.Is(err, errSyncAfterApply) {
		t.Fatalf("resync: err = %v, want the sync fault", err)
	}
	_, err = eng.Lookup(context.Background(), index.IndexPageRequest{IndexName: "a", Limit: 10})
	var nf *index.NotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("page of a after the resync: err = %v, want *index.NotFoundError (the drop applied)", err)
	}
}
