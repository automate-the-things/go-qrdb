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
	"context"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	qrdberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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

// TestMVCCEngine_LeaseRevokeRetractsEntriesStagedEarlierInItsUpdate: a
// leased put stages its index entries through the apply batch, so a revoke
// of its lease later in the same Update retracts them from that batch, for
// an index a strict create built in an earlier Update or in this one, and
// for an index built without the flag: however the create, the put and the
// revoke are grouped into Updates, the index ends with no entry for the
// deleted record and a later write of its unique value succeeds.
func TestMVCCEngine_LeaseRevokeRetractsEntriesStagedEarlierInItsUpdate(t *testing.T) {
	creates := map[string]func(t *testing.T, entry uint64) sm.Entry{
		"strict": func(t *testing.T, entry uint64) sm.Entry {
			return catalogCreate(t, entry, protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true, Unique: true})
		},
		"plain": func(t *testing.T, entry uint64) sm.Entry {
			return uncataloguedCreate(t, entry, protocol.IndexCreateOptions{Unique: true})
		},
	}
	for kind, create := range creates {
		for _, grouping := range []string{"create-then-put-revoke", "all-in-one", "each-alone"} {
			t.Run(kind+"/"+grouping, func(t *testing.T) {
				stg := memory.NewStorage()
				t.Cleanup(func() { _ = stg.Close() })
				eng, err := NewMVCCEngine(stg, WithMVCCLessor(lease.NewLessor()))
				if err != nil {
					t.Fatalf("NewMVCCEngine: %v", err)
				}
				t.Cleanup(func() { _ = eng.Close(context.Background()) })

				id := int64(applyLeaseCmd(t, eng, 1, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
				if err := eng.Update(context.Background(), []sm.Entry{
					mvccPutEntry(2, []byte("user/2"), []byte(`{"email":"b@example.com"}`), 0),
				}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("put: %v", err)
				}

				idx := create(t, 3)
				put := mvccPutEntry(4, []byte("user/1"), []byte(`{"email":"a@example.com"}`), id)
				revoke := sm.Entry{Index: 5, Cmd: mustEncode(protocol.EncodeLeaseRevoke(id))}
				batches := map[string][][]sm.Entry{
					"create-then-put-revoke": {{idx}, {put, revoke}},
					"all-in-one":             {{idx, put, revoke}},
					"each-alone":             {{idx}, {put}, {revoke}},
				}[grouping]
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
					mvccPutEntry(6, []byte("user/3"), []byte(`{"email":"a@example.com"}`), 0),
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
}
