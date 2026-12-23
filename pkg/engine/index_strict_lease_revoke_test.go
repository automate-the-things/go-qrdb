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

package engine

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestMVCCEngine_LeaseRevokeAfterStrictRebuildRetractsEntries: the first
// strict create over a lenient unique build rebuilds the index through the
// apply batch, so a lease revoke later in the same Update retracts the
// deleted record's entry from that batch: after the commit the index holds
// no entry for the record and a later write of its unique value succeeds,
// exactly as when the create and the revoke apply in separate Updates.
func TestMVCCEngine_LeaseRevokeAfterStrictRebuildRetractsEntries(t *testing.T) {
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			t.Cleanup(func() { backfillStrictPutHook = nil })
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			t.Cleanup(func() { _ = eng.Close(context.Background()) })

			id := int64(applyLeaseCmd(t, eng, 1, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
			if err := eng.Update(context.Background(), []sm.Entry{
				mvccPutEntry(2, []byte("user/1"), []byte(`{"email":"a@example.com"}`), id),
				mvccPutEntry(3, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
			}, make([]sm.Result, 2)); err != nil {
				t.Fatalf("puts: %v", err)
			}

			// A lenient unique build that skipped user/2: unmarked, so the
			// strict create below rebuilds it.
			backfillStrictPutHook = func(key []byte) error {
				if string(key) == "user/2" {
					return qrdberrors.Newf(qrdberrors.ErrConflict, "index.StoragePebbleIndex.checkUniqueConstraint",
						"unique constraint violation: field value already exists")
				}
				return nil
			}
			lenient := catalogCreate(t, 4, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
			if err := eng.Update(context.Background(), []sm.Entry{lenient}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("lenient create: %v", err)
			}
			backfillStrictPutHook = nil
			wantEmailKeys(t, eng, "a@example.com", "user/1")

			strict := catalogCreate(t, 5, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
			revoke := sm.Entry{Index: 6, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))}
			batches := [][]sm.Entry{{strict}, {revoke}}
			if grouping == "shared" {
				batches = [][]sm.Entry{{strict, revoke}}
			}
			for _, entries := range batches {
				results := make([]sm.Result, len(entries))
				if err := eng.Update(context.Background(), entries, results); err != nil {
					t.Fatalf("Update: %v", err)
				}
				for i, r := range results {
					if msg, refused := protocol.DecodeAppError(r.Data); refused {
						t.Fatalf("entry %d refused: %s", entries[i].Index, msg)
					}
				}
			}
			wantEmailKeys(t, eng, "a@example.com")
			wantEmailKeys(t, eng, "b@example.com", "user/2")

			results := make([]sm.Result, 1)
			if err := eng.Update(context.Background(), []sm.Entry{
				mvccPutEntry(7, []byte("user/3"), []byte(`{"email":"a@example.com"}`), 0),
			}, results); err != nil {
				t.Fatalf("put of the revoked record's value: %v", err)
			}
			if len(results[0].Data) != 0 {
				t.Fatalf("put of the revoked record's value = %+v, want success", results[0])
			}
			wantEmailKeys(t, eng, "a@example.com", "user/3")
		})
	}
}

// leaseRevokeGroupings are the ways a test groups the index create, the
// leased put and the revoke of its lease into Updates.
var leaseRevokeGroupings = []string{"create-then-put-revoke", "all-in-one", "each-alone"}

// leaseRevokeBatches groups create, put and revoke into Updates as grouping
// names; a nil revoke is left out.
func leaseRevokeBatches(grouping string, create, put sm.Entry, revoke *sm.Entry) [][]sm.Entry {
	tail := func(entries ...sm.Entry) []sm.Entry {
		if revoke != nil {
			entries = append(entries, *revoke)
		}
		return entries
	}
	switch grouping {
	case "create-then-put-revoke":
		return [][]sm.Entry{{create}, tail(put)}
	case "all-in-one":
		return [][]sm.Entry{tail(create, put)}
	default:
		batches := [][]sm.Entry{{create}, {put}}
		if revoke != nil {
			batches = append(batches, []sm.Entry{*revoke})
		}
		return batches
	}
}

// applyUnrefused applies each batch as one Update, failing the test on an
// apply fault or a refusal.
func applyUnrefused(t *testing.T, eng *MVCCEngine, batches [][]sm.Entry) {
	t.Helper()
	for _, entries := range batches {
		results := make([]sm.Result, len(entries))
		if err := eng.Update(context.Background(), entries, results); err != nil {
			t.Fatalf("Update: %v", err)
		}
		for i, r := range results {
			if msg, refused := protocol.DecodeAppError(r.Data); refused {
				t.Fatalf("entry %d refused: %s", entries[i].Index, msg)
			}
		}
	}
}

// indexState is every secondary-index entry and index-catalog record stg
// holds, key and value, in key order: the committed index state a replica
// hash covers.
func indexState(t *testing.T, stg storage.Storage) []string {
	t.Helper()
	it := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	var state []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if k := it.Key(); bytes.HasPrefix(k, []byte("idx:")) || index.IsCatalogKey(k) {
			state = append(state, string(k)+"="+string(it.Value()))
		}
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterate the storage: %v", err)
	}
	return state
}

// runLeaseRevokeLog applies, from an empty engine, a lease grant, a put of
// user/2, create, a put of user/1 under the lease and -- when withRevoke --
// the revoke of the lease, the last three grouped into Updates as grouping
// names. It returns the engine and the committed index state.
func runLeaseRevokeLog(t *testing.T, create func(t *testing.T, entry uint64) sm.Entry, grouping string, withRevoke bool) (*MVCCEngine, []string) {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	id := int64(applyLeaseCmd(t, eng, 1, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
	applyUnrefused(t, eng, [][]sm.Entry{{mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0)}})
	put := mvccPutEntry(4, []byte("user/1"), []byte(`{"email":"a@example.com"}`), id)
	var revoke *sm.Entry
	if withRevoke {
		revoke = &sm.Entry{Index: 5, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))}
	}
	applyUnrefused(t, eng, leaseRevokeBatches(grouping, create(t, 3), put, revoke))
	return eng, indexState(t, stg)
}

// strictUniqueCreate is a unique create carrying UniqueStrict, which marks
// the index it builds (indexUniqueStrict).
func strictUniqueCreate(t *testing.T, entry uint64) sm.Entry {
	t.Helper()
	return catalogCreate(t, entry, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
}

// legacyUniqueCreates are unique creates without UniqueStrict: one proposed
// before the index catalog, and a revised create of the release before the
// flag, which backfills through the apply batch.
var legacyUniqueCreates = map[string]func(t *testing.T, entry uint64) sm.Entry{
	"plain": func(t *testing.T, entry uint64) sm.Entry {
		return uncataloguedCreate(t, entry, protocol.IndexCreateOptions{Unique: true})
	},
	"lenient": func(t *testing.T, entry uint64) sm.Entry {
		return catalogCreate(t, entry, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	},
}

// wantLaterPut applies a put of user/3 holding the revoked record's unique
// value and checks the verdict: accepted, or refused with a conflict.
func wantLaterPut(t *testing.T, eng *MVCCEngine, accepted bool) {
	t.Helper()
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{
		mvccPutEntry(6, []byte("user/3"), []byte(`{"email":"a@example.com"}`), 0),
	}, results); err != nil {
		t.Fatalf("put of the revoked record's value: %v", err)
	}
	if _, refused := protocol.DecodeAppError(results[0].Data); refused == accepted {
		t.Fatalf("put of the revoked record's value = %+v, want accepted %v", results[0], accepted)
	}
}

// TestMVCCEngine_LeaseRevokeRetractsEntriesStagedEarlierInItsUpdate: a
// leased put stages its index entries through the apply batch, so a revoke
// of its lease later in the same Update retracts them from that batch, for
// an index a strict create built in an earlier Update or in this one:
// however the create, the put and the revoke are grouped into Updates, the
// index ends byte for byte as when each applies in an Update of its own,
// with no entry for the deleted record, and a later write of its unique
// value succeeds.
func TestMVCCEngine_LeaseRevokeRetractsEntriesStagedEarlierInItsUpdate(t *testing.T) {
	_, alone := runLeaseRevokeLog(t, strictUniqueCreate, "each-alone", true)
	for _, grouping := range leaseRevokeGroupings {
		t.Run(grouping, func(t *testing.T) {
			eng, state := runLeaseRevokeLog(t, strictUniqueCreate, grouping, true)
			if !slices.Equal(state, alone) {
				t.Fatalf("index state %q, want %q as with each command in an Update of its own", state, alone)
			}
			wantEmailKeys(t, eng, "a@example.com")
			wantEmailKeys(t, eng, "b@example.com", "user/2")
			wantLaterPut(t, eng, true)
			wantEmailKeys(t, eng, "a@example.com", "user/3")
		})
	}
}

// TestMVCCEngine_LeaseRevokeOnLegacyIndexKeepsReleaseState: an index no
// strict create built is retracted from committed storage by a revoke, as
// the release before the strict create does, so a member running that
// release and an upgraded one commit the same index state. A leased put's
// entry staged earlier in the revoke's Update is out of that delete's
// reach: the index ends byte for byte as if the revoke had not applied,
// holding the deleted record's entry, and a later write of its unique value
// is refused on every member alike. A revoke in an Update of its own
// retracts the committed entry.
func TestMVCCEngine_LeaseRevokeOnLegacyIndexKeepsReleaseState(t *testing.T) {
	for kind, create := range legacyUniqueCreates {
		for _, grouping := range leaseRevokeGroupings {
			t.Run(kind+"/"+grouping, func(t *testing.T) {
				eng, state := runLeaseRevokeLog(t, create, grouping, true)
				wantEmailKeys(t, eng, "b@example.com", "user/2")
				if grouping == "each-alone" {
					wantEmailKeys(t, eng, "a@example.com")
					wantLaterPut(t, eng, true)
					return
				}
				_, unrevoked := runLeaseRevokeLog(t, create, grouping, false)
				if !slices.Equal(state, unrevoked) {
					t.Fatalf("index state %q, want %q: the release's revoke cannot reach an entry staged in its Update", state, unrevoked)
				}
				wantEmailKeys(t, eng, "a@example.com", "user/1")
				wantLaterPut(t, eng, false)
			})
		}
	}
}

// TestMVCCEngine_LeaseRevokeStagesOnlyForStrictIndexes: with a strict index
// and a legacy one over the same field, a leased put and its revoke in one
// Update retract the strict index's staged entry and leave the legacy
// index's, so the strict path changes nothing for an index it does not mark.
func TestMVCCEngine_LeaseRevokeStagesOnlyForStrictIndexes(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	const legacyIdx = "by_email_legacy"
	id := int64(applyLeaseCmd(t, eng, 1, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
	legacy := sm.Entry{Index: 3, Cmd: mustEncode(protocol.EncodeIndexCreateOpts(legacyIdx, "email",
		protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true, Catalog: true}))}
	applyUnrefused(t, eng, [][]sm.Entry{{strictUniqueCreate(t, 2), legacy}})
	if !eng.uniqueStrictMarked(catalogIdx) || eng.uniqueStrictMarked(legacyIdx) {
		t.Fatalf("strict marks %s=%v %s=%v, want %s alone", catalogIdx, eng.uniqueStrictMarked(catalogIdx), legacyIdx, eng.uniqueStrictMarked(legacyIdx), catalogIdx)
	}
	applyUnrefused(t, eng, [][]sm.Entry{{
		mvccPutEntry(4, []byte("user/1"), []byte(`{"email":"a@example.com"}`), id),
		{Index: 5, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))},
	}})

	wantEmailKeys(t, eng, "a@example.com")
	got, err := eng.Lookup(context.Background(), service.IndexQueryRequest{IndexName: legacyIdx, Value: []byte("a@example.com")})
	if err != nil {
		t.Fatalf("lookup the legacy index: %v", err)
	}
	if keys := got.([][]byte); len(keys) != 1 || string(keys[0]) != "user/1" {
		t.Fatalf("legacy index holds %q, want the release's [user/1]", keys)
	}
}

// TestMVCCEngine_LeaseRevokeReplayGivesEqualIndexState: the same log applied
// from an empty engine twice commits the same index state, and so does a
// member that restarts after the create and restores the index -- its strict
// mark included -- from the catalog record before it applies the leased put
// and its revoke in one Update.
func TestMVCCEngine_LeaseRevokeReplayGivesEqualIndexState(t *testing.T) {
	creates := map[string]func(t *testing.T, entry uint64) sm.Entry{"strict": strictUniqueCreate}
	for kind, create := range legacyUniqueCreates {
		creates[kind] = create
	}
	for kind, create := range creates {
		t.Run(kind, func(t *testing.T) {
			_, first := runLeaseRevokeLog(t, create, "all-in-one", true)
			_, second := runLeaseRevokeLog(t, create, "all-in-one", true)
			if !slices.Equal(first, second) {
				t.Fatalf("replay index state %q, want %q", second, first)
			}
			if kind == "plain" {
				// No catalog record: a restarted member restores no index.
				return
			}

			// run applies the log; restart reopens the engine after the create.
			run := func(restart bool) []string {
				stg := memory.NewStorage()
				t.Cleanup(func() { _ = stg.Close() })
				open := func() *MVCCEngine {
					eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
					if err != nil {
						t.Fatalf("NewMVCCEngine: %v", err)
					}
					t.Cleanup(func() { _ = eng.Close(context.Background()) })
					return eng
				}
				eng := open()
				applyUnrefused(t, eng, [][]sm.Entry{{mvccPutEntry(1, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0)}})
				applyUnrefused(t, eng, [][]sm.Entry{{create(t, 2)}})
				if restart {
					if err := eng.Close(context.Background()); err != nil {
						t.Fatalf("Close: %v", err)
					}
					eng = open()
				}
				id := int64(applyLeaseCmd(t, eng, 3, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
				applyUnrefused(t, eng, [][]sm.Entry{{
					mvccPutEntry(4, []byte("user/1"), []byte(`{"email":"a@example.com"}`), id),
					{Index: 5, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))},
				}})
				return append(indexState(t, stg), fmt.Sprintf("lease=%d", id))
			}
			live, restarted := run(false), run(true)
			if !slices.Equal(live, restarted) {
				t.Fatalf("restarted member's index state %q, want %q", restarted, live)
			}
		})
	}
}
