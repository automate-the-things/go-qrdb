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

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/internal/indexdef"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// strictReviewStore is a Pebble state machine with a lessor over a directory
// it can be reopened from.
type strictReviewStore struct {
	t   *testing.T
	dir string
	s   *PebbleStateMachine
}

// newStrictReviewStore opens a Pebble state machine with a lessor in a fresh
// directory.
func newStrictReviewStore(t *testing.T) *strictReviewStore {
	t.Helper()
	r := &strictReviewStore{t: t, dir: filepath.Join(t.TempDir(), "db")}
	r.open()
	t.Cleanup(r.close)
	return r
}

// open opens the state machine over the store's directory.
func (r *strictReviewStore) open() {
	r.t.Helper()
	s := NewPebbleStateMachine(nil)
	s.SetLessor(lease.NewLessor())
	if _, err := s.Open(context.Background(), r.dir, nil); err != nil {
		r.t.Fatalf("Open: %v", err)
	}
	r.s = s
}

// close closes the state machine if it is open.
func (r *strictReviewStore) close() {
	if r.s == nil {
		return
	}
	if err := r.s.Close(context.Background()); err != nil {
		r.t.Errorf("Close: %v", err)
	}
	r.s = nil
}

// reopen closes the state machine and opens the same directory again.
func (r *strictReviewStore) reopen() {
	r.t.Helper()
	r.close()
	r.open()
}

// slotNotWritten is the payload each result slot holds before an Update. No
// command answers with it.
var slotNotWritten = []byte("this slot was not written")

// updateEverySlot returns the results update writes for entries, and an error
// if it leaves a slot as it was.
func updateEverySlot(entries []sm.Entry, update func([]sm.Entry, []sm.Result) error) ([]sm.Result, error) {
	results := make([]sm.Result, len(entries))
	for i := range results {
		results[i].Data = slotNotWritten
	}
	if err := update(entries, results); err != nil {
		return nil, err
	}
	for i, res := range results {
		if bytes.Equal(res.Data, slotNotWritten) {
			return nil, fmt.Errorf("no result for entry %d of %d", i+1, len(entries))
		}
	}
	return results, nil
}

// An Update that answers fewer commands than it was given is an error that
// names the first command without a result.
func TestUpdateEverySlot_MissingResult(t *testing.T) {
	r := newStrictReviewStore(t)
	entries := []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"), keyOrderPut(t, 3, 2, "c")}
	_, err := updateEverySlot(entries, func(entries []sm.Entry, results []sm.Result) error {
		return r.s.Update(context.Background(), entries[:2], results[:2])
	})
	if err == nil || err.Error() != "no result for entry 3 of 3" {
		t.Fatalf("Update of two of three entries: err = %v, want the third without a result", err)
	}
}

// apply commits entries in one Update and fails the test on an Update error,
// a command without a result or a refused command.
func (r *strictReviewStore) apply(entries ...sm.Entry) []sm.Result {
	r.t.Helper()
	results, err := updateEverySlot(entries, func(entries []sm.Entry, results []sm.Result) error {
		return r.s.Update(context.Background(), entries, results)
	})
	if err != nil {
		r.t.Fatalf("Update: %v", err)
	}
	for i, res := range results {
		if msg, refused := protocol.DecodeAppError(res.Data); refused {
			r.t.Fatalf("entry %d of %d refused: %s", i+1, len(entries), msg)
		}
		if bytes.Equal(res.Data, indexdef.UniqueConflict("by_n")) {
			r.t.Fatalf("entry %d of %d refused with the unique conflict", i+1, len(entries))
		}
	}
	return results
}

// strictMarked reports the strict mark of by_n and the UniqueStrict flag of
// its committed catalog record.
func (r *strictReviewStore) strictMarked() (mark, record bool) {
	r.t.Helper()
	raw := catalogRecord(r.t, r.s)
	if raw == nil {
		r.t.Fatal("by_n has no catalog record")
	}
	_, _, opts, err := protocol.DecodeIndexCreateOpts(raw)
	if err != nil {
		r.t.Fatalf("decode catalog record: %v", err)
	}
	return r.s.uniqueStrictMarked("by_n"), opts.UniqueStrict
}

// wantStrict fails the test unless by_n's mark and catalog flag are both want.
func (r *strictReviewStore) wantStrict(when string, want bool) {
	r.t.Helper()
	if mark, record := r.strictMarked(); mark != want || record != want {
		r.t.Fatalf("%s: strict mark %v, catalog UniqueStrict %v; want both %v", when, mark, record, want)
	}
}

// strictCreate is a strict unique key-order create of by_n over field n,
// scoped to prefix ("" for unscoped).
func strictCreate(entry uint64, prefix string) sm.Entry {
	return keyOrderCreate(entry, "n", protocol.IndexCreateOptions{
		KeyOrder: true, KeyOrderRecord: true, Unique: true, UniqueStrict: true,
		Rescope: prefix != "", KeyPrefix: prefix,
	})
}

// recordOf is a JSON record holding v in field n.
func recordOf(t *testing.T, v string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]string{"n": v})
	if err != nil {
		t.Fatalf("marshal %q: %v", v, err)
	}
	return body
}

// mvccEntry encodes an MVCC command as entry.
func mvccEntry(t *testing.T, entry uint64, cmd []byte, err error) sm.Entry {
	t.Helper()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return sm.Entry{Index: entry, Cmd: cmd}
}

// A write that changes a key in a strict index's scope without maintaining
// secondary indexes -- an MVCC put, put-if-absent or delete, or a lease
// revoke deleting the lease's keys -- clears the index's strict mark and
// rewrites its catalog record without UniqueStrict, so a reopened store
// restores it unmarked too.
func TestPebbleStateMachine_WriteWithoutIndexMaintenanceClearsStrictMark(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, r *strictReviewStore, leaseID int64) sm.Entry
	}{
		{name: "mvcc put", write: func(t *testing.T, _ *strictReviewStore, _ int64) sm.Entry {
			cmd, err := protocol.EncodeMVCCPut([]byte("doc/5"), recordOf(t, "x"), 0)
			return mvccEntry(t, 20, cmd, err)
		}},
		{name: "mvcc put if absent", write: func(t *testing.T, _ *strictReviewStore, _ int64) sm.Entry {
			cmd, err := protocol.EncodeMVCCPutIfAbsent([]byte("doc/5"), recordOf(t, "x"), 0)
			return mvccEntry(t, 20, cmd, err)
		}},
		{name: "mvcc delete", write: func(t *testing.T, _ *strictReviewStore, _ int64) sm.Entry {
			cmd, err := protocol.EncodeMVCCDelete([]byte("doc/0"))
			return mvccEntry(t, 20, cmd, err)
		}},
		{name: "lease revoke", write: func(t *testing.T, _ *strictReviewStore, leaseID int64) sm.Entry {
			cmd, err := protocol.EncodeLeaseRevoke(leaseID)
			return mvccEntry(t, 20, cmd, err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newStrictReviewStore(t)
			grant, err := protocol.EncodeLeaseGrant(60)
			leaseID := int64(r.apply(mvccEntry(t, 1, grant, err))[0].Value)
			leased, err := protocol.EncodeMVCCPut([]byte("doc/9"), recordOf(t, "l"), leaseID)
			r.apply(mvccEntry(t, 2, leased, err), keyOrderPut(t, 3, 0, "a"), keyOrderPut(t, 4, 1, "b"))
			r.apply(strictCreate(10, ""))
			r.wantStrict("after the strict create", true)

			r.apply(tc.write(t, r, leaseID))
			r.wantStrict("after the write", false)
			r.reopen()
			r.wantStrict("after a reopen", false)
		})
	}
}

// A failed Update whose write cleared a strict mark leaves the mark and the
// catalog record's flag as they were: the batch never committed, so the next
// strict create may still trust the index.
func TestPebbleStateMachine_FailedUpdateRestoresStrictMark(t *testing.T) {
	r := newStrictReviewStore(t)
	r.apply(keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"))
	r.apply(strictCreate(10, ""))
	r.wantStrict("after the strict create", true)

	cmd, err := protocol.EncodeMVCCPut([]byte("doc/5"), recordOf(t, "x"), 0)
	put := mvccEntry(t, 11, cmd, err)
	commitFailed := errors.New("commit failed")
	orig := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
	err = r.s.Update(context.Background(), []sm.Entry{put}, make([]sm.Result, 1))
	commitPebbleBatch = orig
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failing commit = %v, want %v", err, commitFailed)
	}
	r.wantStrict("after the failed Update", true)

	r.apply(put)
	r.wantStrict("after the same write commits", false)
}

// TestPebbleStateMachine_FailedUpdateRestoresRevokedLease pins that a lease
// revoke whose Update fails -- after the lessor dropped the lease in memory
// and the strict mark of an index over its key was cleared -- leaves the
// lease to a retry on the same open store, which deletes its key and clears
// the mark (Codex round 11, PR #2711).
func TestPebbleStateMachine_FailedUpdateRestoresRevokedLease(t *testing.T) {
	r := newStrictReviewStore(t)
	grant, err := protocol.EncodeLeaseGrant(60)
	leaseID := int64(r.apply(mvccEntry(t, 1, grant, err))[0].Value)
	leased, err := protocol.EncodeMVCCPut([]byte("doc/9"), recordOf(t, "l"), leaseID)
	r.apply(mvccEntry(t, 2, leased, err), keyOrderPut(t, 3, 0, "a"))
	r.apply(strictCreate(10, ""))
	r.wantStrict("after the strict create", true)

	cmd, err := protocol.EncodeLeaseRevoke(leaseID)
	revoke := mvccEntry(t, 11, cmd, err)
	commitFailed := errors.New("commit failed")
	orig := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
	err = r.s.Update(context.Background(), []sm.Entry{revoke}, make([]sm.Result, 1))
	commitPebbleBatch = orig
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failing commit = %v, want %v", err, commitFailed)
	}
	if !r.s.lessor.Has(leaseID) {
		t.Fatal("the failed revoke left the lease out of the lessor")
	}
	if got := r.s.lessor.LeaseOf([]byte("doc/9")); got != leaseID {
		t.Fatalf("binding of doc/9 after the failed revoke = %d, want %d", got, leaseID)
	}
	r.wantStrict("after the failed Update", true)

	if got := r.apply(revoke)[0].Value; got != 1 {
		t.Fatalf("retried revoke deleted %d keys, want 1", got)
	}
	if r.s.lessor.Has(leaseID) {
		t.Fatal("the retried revoke left the lease")
	}
	r.wantStrict("after the retried revoke", false)
}

// A write that does not maintain indexes leaves a strict index alone when
// the key is outside the index's scope.
func TestPebbleStateMachine_WriteOutsideScopeKeepsStrictMark(t *testing.T) {
	r := newStrictReviewStore(t)
	r.apply(keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"))
	r.apply(strictCreate(10, "doc/"))
	r.wantStrict("after the strict create", true)

	put, err := protocol.EncodeMVCCPut([]byte("other/1"), recordOf(t, "x"), 0)
	del, derr := protocol.EncodeMVCCDelete([]byte("other/1"))
	r.apply(mvccEntry(t, 11, put, err))
	r.apply(mvccEntry(t, 12, del, derr))
	r.wantStrict("after writes outside the scope", true)
}

// A rescope proposed before index-unique-strict was enabled -- no
// UniqueStrict -- that commits after a strict create keeps the index strict,
// in either batch grouping: the mark stays and the catalog record carries the
// new scope with the flag, and both survive a reopen.
func TestPebbleStateMachine_DelayedRescopeKeepsStrictMark(t *testing.T) {
	for _, grouping := range []string{"separate", "shared"} {
		t.Run(grouping, func(t *testing.T) {
			r := newStrictReviewStore(t)
			r.apply(keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "b"), keyOrderPut(t, 3, 12, "c"))
			strict := strictCreate(10, "doc/")
			rescope := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true, Rescope: true, KeyPrefix: "doc/1"})
			if grouping == "separate" {
				r.apply(strict)
				r.wantStrict("after the strict create", true)
				r.apply(rescope)
			} else {
				r.apply(strict, rescope)
			}
			r.wantStrict("after the delayed rescope", true)
			if _, _, opts, err := protocol.DecodeIndexCreateOpts(catalogRecord(t, r.s)); err != nil || opts.KeyPrefix != "doc/1" {
				t.Fatalf("catalog record after the rescope = %+v (%v), want scope doc/1", opts, err)
			}
			if keys, want := uniqueStrictKeys(t, r.s), []string{"doc/1", "doc/12"}; !slices.Equal(keys, want) {
				t.Fatalf("indexed keys after the rescope = %v, want %v", keys, want)
			}
			r.reopen()
			r.wantStrict("after a reopen", true)
		})
	}
}

// putRaw is a plain KV put of record under key.
func putRaw(t *testing.T, entry uint64, key string, v string) sm.Entry {
	t.Helper()
	return sm.Entry{Index: entry, Cmd: mustEncode(kv.EncodePut([]byte(key), recordOf(t, v)))}
}

// The strict rebuild of an unscoped unique index reads the whole keyspace:
// a record whose key begins with 0xFF, indexed by its ordinary put after a
// lenient build, keeps its entry through the first strict create, which
// clears the index and backfills it again.
func TestPebbleStateMachine_StrictRebuildKeepsKeysFromByteFF(t *testing.T) {
	r := newStrictReviewStore(t)
	high := "\xffdoc/9"
	r.apply(keyOrderPut(t, 1, 0, "a"))
	r.apply(keyOrderCreate(2, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true}))
	r.apply(putRaw(t, 3, high, "z"))
	if keys, want := uniqueStrictKeys(t, r.s), []string{"doc/0", high}; !slices.Equal(keys, want) {
		t.Fatalf("indexed keys of the lenient build = %v, want %v", keys, want)
	}

	r.apply(strictCreate(4, ""))
	r.wantStrict("after the strict rebuild", true)
	if keys, want := uniqueStrictKeys(t, r.s), []string{"doc/0", high}; !slices.Equal(keys, want) {
		t.Fatalf("indexed keys after the strict rebuild = %v, want %v", keys, want)
	}
}

// The duplicate check of a strict create reads the keys that begin with 0xFF
// too: a value held by a 0xFF-led record and by another record refuses the
// create, and the index is left unmarked.
func TestPebbleStateMachine_StrictCreateChecksKeysFromByteFF(t *testing.T) {
	r := newStrictReviewStore(t)
	r.apply(putRaw(t, 1, "doc/0", "a"), putRaw(t, 2, "\xffdoc/9", "a"))
	got := applyExtEntries(t, r.s, []sm.Entry{strictCreate(3, "")})[0]
	if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, want) {
		t.Fatalf("strict create over a duplicate under a 0xFF key = %+v, want the conflict refusal %q", got, want)
	}
	if r.s.uniqueStrictMarked("by_n") {
		t.Fatal("the refused create marked the index strict")
	}
}

// TestPebbleStateMachine_StrictCreateChecksTheEmptyKey pins that an unscoped
// strict create reads the record stored under the zero-length key: a
// duplicate of its value is refused, and without one the strict build holds
// its value (Codex round 11, PR #2711).
func TestPebbleStateMachine_StrictCreateChecksTheEmptyKey(t *testing.T) {
	r := newStrictReviewStore(t)
	r.apply(putRaw(t, 1, "doc/0", "a"), putRaw(t, 2, "", "a"))
	got := applyExtEntries(t, r.s, []sm.Entry{strictCreate(3, "")})[0]
	if want := indexdef.UniqueConflict("by_n"); !bytes.Equal(got.Data, want) {
		t.Fatalf("strict create over a duplicate under the empty key = %+v, want the conflict refusal %q", got, want)
	}
	if r.s.uniqueStrictMarked("by_n") {
		t.Fatal("the refused create marked the index strict")
	}

	r2 := newStrictReviewStore(t)
	r2.apply(putRaw(t, 1, "", "e"))
	if got := applyExtEntries(t, r2.s, []sm.Entry{strictCreate(2, "")})[0]; len(got.Data) != 0 {
		t.Fatalf("strict create without a duplicate = %+v, want success", got)
	}
	r2.wantStrict("strict create over the empty key", true)
	if keys, want := uniqueStrictKeys(t, r2.s), []string{""}; !slices.Equal(keys, want) {
		t.Fatalf("indexed keys of the strict build = %v, want %v", keys, want)
	}
}
