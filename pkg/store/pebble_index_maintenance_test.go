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
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// indexQueryKeys runs an IndexQueryRequest and returns the matching entity
// keys as strings, for assertions that read better than a [][]byte compare.
func indexQueryKeys(t *testing.T, s *PebbleStateMachine, indexName, value string) []string {
	t.Helper()
	result, err := s.Lookup(context.Background(), index.IndexQueryRequest{
		IndexName: indexName,
		Value:     []byte(value),
	})
	if err != nil {
		t.Fatalf("Lookup IndexQueryRequest(%s, %s): %v", indexName, value, err)
	}
	raw := result.([][]byte)
	keys := make([]string, len(raw))
	for i, k := range raw {
		keys[i] = string(k)
	}
	return keys
}

func containsKey(keys []string, want string) bool {
	for _, k := range keys {
		if k == want {
			return true
		}
	}
	return false
}

// TestPebbleStateMachine_Put_PopulatesIndex pins that an ordinary `kv put`
// through the real apply path -- not a test manually calling idx.Put --
// populates a registered index. Before this fix, pebbleHandlePut never
// touched s.indexes at all: IndexCreate succeeded and the index existed, but
// every subsequent write was invisible to it, so IndexQuery always answered
// an empty, nil-error result regardless of what was written.
func TestPebbleStateMachine_Put_PopulatesIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))
	put2 := mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"status":"active"}`)))
	put3 := mustEncode(kv.EncodePut([]byte("user/3"), []byte(`{"status":"inactive"}`)))
	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: put1},
		{Index: 3, Cmd: put2},
		{Index: 4, Cmd: put3},
	})

	active := indexQueryKeys(t, s, "by_status", "active")
	if len(active) != 2 || !containsKey(active, "user/1") || !containsKey(active, "user/2") {
		t.Fatalf("IndexQuery(by_status, active) = %v, want [user/1 user/2]", active)
	}
	inactive := indexQueryKeys(t, s, "by_status", "inactive")
	if len(inactive) != 1 || !containsKey(inactive, "user/3") {
		t.Fatalf("IndexQuery(by_status, inactive) = %v, want [user/3]", inactive)
	}
}

// TestPebbleStateMachine_Put_ChangingIndexedFieldMovesEntry pins that
// re-Putting a key under a DIFFERENT field value removes the OLD index
// entry, not just adds the new one -- otherwise a key would accumulate
// stale entries under every value it was ever stored with.
func TestPebbleStateMachine_Put_ChangingIndexedFieldMovesEntry(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: put1}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 {
		t.Fatalf("IndexQuery(by_status, active) before update = %v, want [user/1]", got)
	}

	putUpdate := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"retired"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: putUpdate}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 0 {
		t.Fatalf("IndexQuery(by_status, active) after status changed away = %v, want []", got)
	}
	if got := indexQueryKeys(t, s, "by_status", "retired"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_status, retired) after update = %v, want [user/1]", got)
	}
}

// TestPebbleStateMachine_Put_EnforcesUniqueIndex pins that a unique index
// actually REFUSES a conflicting write through the real apply path, the
// same enforcement index_cli_test.go already proves for the "mvcc" sm type
// (go-qrdb's CLI integration suite) but which the "pebble" sm type -- the
// DEFAULT -- never exercised through anything but a direct idx.Put call.
//
// The refusal MUST be a non-fatal application result (sm.Result.Data, nil
// error), not a Go error from Update: a Go error from the apply path is
// go-quicraft's signal that the state machine itself is faulty, and an
// ordinary, client-correctable unique-constraint rejection tripped its SM
// circuit breaker the first time this was wired as a plain error -- the
// whole shard then refused every later request, not just this one write.
func TestPebbleStateMachine_Put_EnforcesUniqueIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"email":"a@example.com"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: put1}})

	put2 := mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"email":"a@example.com"}`)))
	results := make([]sm.Result, 1)
	err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: put2}}, results)
	if err != nil {
		t.Fatalf("Update returned a Go error for an ordinary unique-constraint conflict: %v "+
			"(this must be a non-fatal application result, or it trips go-quicraft's SM circuit breaker)", err)
	}
	msg, ok := protocol.DecodeAppError(results[0].Data)
	if !ok {
		t.Fatalf("results[0].Data = %v, want an encoded AppErrorConflict for the unique-constraint refusal", results[0].Data)
	}
	if !strings.Contains(msg, "by_email") {
		t.Errorf("conflict message %q does not name the violated index by_email", msg)
	}

	// The apply loop must still be healthy: a later, unrelated write and
	// query succeed exactly as if the conflict had never happened.
	put3 := mustEncode(kv.EncodePut([]byte("user/3"), []byte(`{"email":"b@example.com"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: put3}})

	keys := indexQueryKeys(t, s, "by_email", "a@example.com")
	if len(keys) != 1 || !containsKey(keys, "user/1") {
		t.Fatalf("IndexQuery(by_email, a@example.com) after the refused write = %v, want exactly [user/1]", keys)
	}
	keys = indexQueryKeys(t, s, "by_email", "b@example.com")
	if len(keys) != 1 || !containsKey(keys, "user/3") {
		t.Fatalf("IndexQuery(by_email, b@example.com) after the conflict = %v, want exactly [user/3] "+
			"(the apply loop must still be healthy)", keys)
	}
}

// TestPebbleStateMachine_Delete_RemovesIndexEntry pins that deleting a key
// removes its entry from every index it was indexed under.
func TestPebbleStateMachine_Delete_RemovesIndexEntry(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: put1}})
	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 {
		t.Fatalf("IndexQuery(by_status, active) before delete = %v, want [user/1]", got)
	}

	delCmd := mustEncode(kv.EncodeDelete([]byte("user/1")))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: delCmd}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 0 {
		t.Fatalf("IndexQuery(by_status, active) after delete = %v, want []", got)
	}
}

// TestPebbleStateMachine_CompareAndSwap_MaintainsIndex pins that the guarded
// CompareAndSwap write path -- DAO's CompareAndSwap, SaveWithCondition's
// backing primitive -- maintains indexes exactly like a plain Put.
func TestPebbleStateMachine_CompareAndSwap_MaintainsIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: put1}})

	casCmd := mustEncode(protocol.EncodeCompareAndSwap(
		[]byte("user/1"), []byte(`{"status":"active"}`), []byte(`{"status":"retired"}`)))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: casCmd}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 0 {
		t.Fatalf("IndexQuery(by_status, active) after CompareAndSwap away from it = %v, want []", got)
	}
	if got := indexQueryKeys(t, s, "by_status", "retired"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_status, retired) after CompareAndSwap = %v, want [user/1]", got)
	}
}

// TestPebbleStateMachine_IndexCreate_BackfillsExistingData pins that
// creating an index over data written BEFORE the index existed backfills
// it, rather than only indexing writes from that point forward. Before this
// fix pebbleHandleIndexCreate never backfilled at all.
func TestPebbleStateMachine_IndexCreate_BackfillsExistingData(t *testing.T) {
	s := openExtendedStore(t)

	put1 := mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))
	put2 := mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"status":"inactive"}`)))
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: put1},
		{Index: 2, Cmd: put2},
	})

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: createCmd}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_status, active) after backfill = %v, want [user/1]", got)
	}
	if got := indexQueryKeys(t, s, "by_status", "inactive"); len(got) != 1 || !containsKey(got, "user/2") {
		t.Fatalf("IndexQuery(by_status, inactive) after backfill = %v, want [user/2]", got)
	}
}

// TestPebbleStateMachine_IndexCreate_KeyPrefixChangeRebuilds pins that a
// same-owner re-create declaring a different key scope rebuilds the index
// over the new scope: an index an earlier client created database-wide stops
// holding other entities' keys once it is re-created scoped to member/
// (Codex round 2 P1 2 on #1706).
func TestPebbleStateMachine_IndexCreate_KeyPrefixChangeRebuilds(t *testing.T) {
	s := openExtendedStore(t)
	create := func(entry uint64, opts protocol.IndexCreateOptions) []sm.Result {
		t.Helper()
		opts.Unique = true
		cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", opts))
		return applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: cmd}})
	}
	put := func(entry uint64, key, value string) []sm.Result {
		t.Helper()
		return applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: mustEncode(kv.EncodePut([]byte(key), []byte(value)))}})
	}
	want := func(step, value string, keys ...string) {
		t.Helper()
		got := indexQueryKeys(t, s, "by_email", value)
		if len(got) != len(keys) {
			t.Fatalf("%s: %s matched %v, want %v", step, value, got, keys)
		}
		for _, k := range keys {
			if !containsKey(got, k) {
				t.Fatalf("%s: %s matched %v, want %v", step, value, got, keys)
			}
		}
	}

	create(1, protocol.IndexCreateOptions{})
	put(2, "member/1", `{"email":"a@x"}`)
	put(3, "txmember/1", `{"email":"b@x"}`)
	want("unscoped index", "b@x", "txmember/1")

	create(4, protocol.IndexCreateOptions{KeyPrefix: "member/", Rescope: true})
	want("scoped re-create", "b@x")
	want("scoped re-create", "a@x", "member/1")

	res := put(5, "member/2", `{"email":"b@x"}`)
	if msg, ok := protocol.DecodeAppError(res[0].Data); ok {
		t.Fatalf("put member/2 refused: %s (txmember/1 must not hold b@x)", msg)
	}
	want("after put", "b@x", "member/2")

	// The same scoped create again is a no-op.
	create(6, protocol.IndexCreateOptions{KeyPrefix: "member/", Rescope: true})
	want("repeated create", "b@x", "member/2")
	want("repeated create", "a@x", "member/1")

	// A txmember write under the scoped index is not indexed.
	put(7, "txmember/2", `{"email":"c@x"}`)
	want("scoped index", "c@x")

	// Back to database-wide: txmember keys are indexed again once the wider
	// scope holds no duplicate value.
	put(8, "txmember/1", `{"email":"d@x"}`)
	create(9, protocol.IndexCreateOptions{Rescope: true})
	want("unscoped re-create", "d@x", "txmember/1")
	want("unscoped re-create", "c@x", "txmember/2")
	want("unscoped re-create", "a@x", "member/1")
}

func TestPebbleStateMachine_IndexCreate_RescopeOverDuplicatesIsRefused(t *testing.T) {
	s := openExtendedStore(t)
	create := func(entry uint64, opts protocol.IndexCreateOptions) []sm.Result {
		t.Helper()
		opts.Unique = true
		cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", opts))
		return applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: cmd}})
	}
	put := func(entry uint64, key, value string) []sm.Result {
		t.Helper()
		return applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: mustEncode(kv.EncodePut([]byte(key), []byte(value)))}})
	}
	want := func(step, value string, keys ...string) {
		t.Helper()
		got := indexQueryKeys(t, s, "by_email", value)
		if len(got) != len(keys) {
			t.Fatalf("%s: %s matched %v, want %v", step, value, got, keys)
		}
		for _, k := range keys {
			if !containsKey(got, k) {
				t.Fatalf("%s: %s matched %v, want %v", step, value, got, keys)
			}
		}
	}

	create(1, protocol.IndexCreateOptions{KeyPrefix: "member/"})
	put(2, "member/1", `{"email":"a@x"}`)
	put(3, "txmember/1", `{"email":"a@x"}`)

	res := create(4, protocol.IndexCreateOptions{Rescope: true})
	if _, kind, ok := protocol.DecodeAppErrorKind(res[0].Data); !ok || kind != protocol.AppErrorConflict {
		t.Fatalf("rescope over duplicates: result %q, want an AppErrorConflict", res[0].Data)
	}
	want("after refused rescope", "a@x", "member/1")

	res = put(5, "member/2", `{"email":"a@x"}`)
	if _, ok := protocol.DecodeAppError(res[0].Data); !ok {
		t.Fatalf("put member/2 accepted; want a unique conflict against member/1")
	}

	// A wider scope without a duplicate value rescopes and indexes both keys.
	put(6, "txmember/1", `{"email":"b@x"}`)
	res = create(7, protocol.IndexCreateOptions{Rescope: true})
	if msg, ok := protocol.DecodeAppError(res[0].Data); ok {
		t.Fatalf("rescope without duplicates refused: %s", msg)
	}
	want("after rescope", "a@x", "member/1")
	want("after rescope", "b@x", "txmember/1")
}

// TestPebbleStateMachine_IndexCreate_TypeAndScopeChangeOverDuplicates checks
// a unique numeric create that changes both the value type and the scope of
// an index, over two records of the new scope holding one number: the
// revised form is refused and leaves the index as it was, also when the
// second record is staged earlier in the same Update, and the form without
// KeyOrderRecord still rebuilds the index without the second record.
func TestPebbleStateMachine_IndexCreate_TypeAndScopeChangeOverDuplicates(t *testing.T) {
	revised := protocol.IndexCreateOptions{Unique: true, Numeric: true, KeyPrefix: "new/", Catalog: true, KeyOrder: true, KeyOrderRecord: true, KeyOrderUnique: true}
	old := protocol.IndexCreateOptions{Unique: true, Numeric: true, KeyPrefix: "new/"}
	for name, tc := range map[string]struct {
		opts             protocol.IndexCreateOptions
		sameUpdate, fail bool
	}{
		"revised":                 {opts: revised, fail: true},
		"revised, one Update":     {opts: revised, sameUpdate: true, fail: true},
		"without the record form": {opts: old},
	} {
		t.Run(name, func(t *testing.T) {
			s := openExtendedStore(t)
			if _, err := applyAll(t, s, 1,
				createCmd("by_n", "n", protocol.IndexCreateOptions{KeyPrefix: "old/"}),
				putCmd("old/1", `{"n":"7"}`), putCmd("new/1", `{"n":"5"}`)); err != nil {
				t.Fatalf("setup: %v", err)
			}
			dup, create := putCmd("new/2", `{"n":"5.0"}`), createCmd("by_n", "n", tc.opts)
			var res []sm.Result
			var err error
			if tc.sameUpdate {
				res, err = applyAll(t, s, 10, dup, create)
			} else {
				if _, err = applyAll(t, s, 10, dup); err == nil {
					res, err = applyAll(t, s, 11, create)
				}
			}
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			_, kind, refused := protocol.DecodeAppErrorKind(res[len(res)-1].Data)
			if refused != tc.fail || (refused && kind != protocol.AppErrorConflict) {
				t.Fatalf("create = %q; want a conflict: %v", res[len(res)-1].Data, tc.fail)
			}
			wantOld, wantNew := 0, 1
			if tc.fail {
				wantOld, wantNew = 1, 0
			}
			if got := indexKeys(t, s.indexes["by_n"], "7"); len(got) != wantOld {
				t.Errorf("entries of the old scope = %q; want %d", got, wantOld)
			}
			if got := indexKeys(t, s.indexes["by_n"], "5"); len(got) != wantNew || (wantNew == 1 && got[0] != "new/1") {
				t.Errorf("entries of the new scope = %q; want %d", got, wantNew)
			}
			if numeric := s.indexValueTypes["by_n"] == index.IndexValueTypeNumeric; numeric == tc.fail {
				t.Errorf("index is numeric: %v; want %v", numeric, !tc.fail)
			}
		})
	}
}

// A scoped re-create without the rescope flag keeps the existing index and
// its original scope, as the merge base does: an older proposer or a
// historical log replays the same on every replica.
func TestPebbleStateMachine_IndexCreate_KeyPrefixChangeWithoutRescopeKeepsTheIndex(t *testing.T) {
	s := openExtendedStore(t)
	create := func(entry uint64, opts protocol.IndexCreateOptions) []sm.Result {
		t.Helper()
		opts.Unique = true
		cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", opts))
		return applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: cmd}})
	}
	create(1, protocol.IndexCreateOptions{})
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("txmember/1"), []byte(`{"email":"b@x"}`)))}})

	res := create(3, protocol.IndexCreateOptions{KeyPrefix: "member/"})
	if res[0].Value != 1 {
		t.Fatalf("re-create without Rescope: result %+v, want idempotent success", res[0])
	}
	if got := indexQueryKeys(t, s, "by_email", "b@x"); len(got) != 1 || !containsKey(got, "txmember/1") {
		t.Fatalf("b@x matched %v, want [txmember/1] (the unscoped index is kept)", got)
	}
}

// TestPebbleStateMachine_IndexCreate_KeyPrefixChangeKeepsOwnership pins that
// a create by a different owner declaring a new key scope is refused and
// leaves the index's scope unchanged.
func TestPebbleStateMachine_IndexCreate_KeyPrefixChangeKeepsOwnership(t *testing.T) {
	s := openExtendedStore(t)
	createA := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true, Owner: "collection:a"}))
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: createA},
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("member/1"), []byte(`{"email":"a@x"}`)))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("txmember/1"), []byte(`{"email":"b@x"}`)))},
	})

	createB := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true, Owner: "collection:b", KeyPrefix: "member/", Rescope: true}))
	res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: createB}})
	if _, _, ok := protocol.DecodeIndexOwnershipError(res[0].Data); !ok {
		t.Fatalf("a create by another owner was not refused: result %+v", res[0])
	}
	if got := indexQueryKeys(t, s, "by_email", "b@x"); len(got) != 1 || !containsKey(got, "txmember/1") {
		t.Fatalf("a refused create changed the index: b@x matched %v, want [txmember/1]", got)
	}
}

// TestPebbleStateMachine_IndexCreate_ValueTypeChangeRebuilds holds the third
// index-applying state machine to the rule the engines keep: a same-owner
// re-create asking for a different value type rebuilds the index at that
// type, and the same definition again stays an idempotent no-op. A field
// indexed as a string and later declared numeric would otherwise keep string
// terms, under which `n >= 2` drops the record holding 10.
func TestPebbleStateMachine_IndexCreate_ValueTypeChangeRebuilds(t *testing.T) {
	s := openExtendedStore(t)

	create := func(entry uint64, numeric bool) {
		cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_n", "n", protocol.IndexCreateOptions{Numeric: numeric}))
		results := applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: cmd}})
		if _, _, refused := protocol.DecodeIndexOwnershipError(results[0].Data); refused {
			t.Fatalf("create at entry %d was refused", entry)
		}
	}
	fromTwo := func() map[string][][]byte {
		t.Helper()
		got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n", Start: []byte("2")})
		if err != nil {
			t.Fatalf("index scan: %v", err)
		}
		return got.(map[string][][]byte)
	}

	create(1, false)
	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("doc/2"), []byte(`{"n":2}`)))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("doc/10"), []byte(`{"n":10}`)))},
	})
	if got := fromTwo(); len(got) != 1 {
		t.Fatalf("string index: n >= 2 matched %v, want only 2 (byte order)", got)
	}

	for entry := uint64(4); entry <= 5; entry++ {
		create(entry, true)
		got := fromTwo()
		if len(got) != 2 || len(got["2"]) != 1 || len(got["10"]) != 1 {
			t.Fatalf("numeric create at entry %d: n >= 2 matched %v, want 2 and 10", entry, got)
		}
	}

	create(6, false)
	if got := fromTwo(); len(got) != 1 {
		t.Fatalf("string re-create: n >= 2 matched %v, want only 2", got)
	}
}

// requireIndexConflict fails the test unless the single result is the
// non-fatal unique-constraint refusal naming indexName.
func requireIndexConflict(t *testing.T, res sm.Result, indexName string) {
	t.Helper()
	msg, ok := protocol.DecodeAppError(res.Data)
	if !ok {
		t.Fatalf("result Data = %v, want an encoded AppErrorConflict for index %s", res.Data, indexName)
	}
	if !strings.Contains(msg, indexName) {
		t.Errorf("conflict message %q does not name the violated index %s", msg, indexName)
	}
}

// TestPebbleStateMachine_PutIfAbsent_EnforcesUniqueIndex pins that the
// PutIfAbsent write path populates a unique index and refuses a second key
// carrying the same value as a non-fatal application result, leaving the
// refused key unwritten.
func TestPebbleStateMachine_PutIfAbsent_EnforcesUniqueIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	first := mustEncode(kv.EncodePutIfAbsent([]byte("user/1"), []byte(`{"email":"a@example.com"}`)))
	res := applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: first}})
	if res[0].Value != kv.ResultStored {
		t.Fatalf("first PutIfAbsent Value = %d, want ResultStored", res[0].Value)
	}

	second := mustEncode(kv.EncodePutIfAbsent([]byte("user/2"), []byte(`{"email":"a@example.com"}`)))
	res = applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: second}})
	requireIndexConflict(t, res[0], "by_email")

	if got := indexQueryKeys(t, s, "by_email", "a@example.com"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_email, a@example.com) = %v, want exactly [user/1]", got)
	}
	if _, err := s.Lookup(context.Background(), []byte("user/2")); err == nil {
		t.Fatal("user/2 was readable after its PutIfAbsent was refused")
	}
}

// TestPebbleStateMachine_CompareAndSwap_EnforcesUniqueIndex pins that a swap
// onto a value another key already holds in a unique index is refused as a
// non-fatal application result and leaves both the key and the index as they
// were.
func TestPebbleStateMachine_CompareAndSwap_EnforcesUniqueIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})
	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"email":"a@example.com"}`)))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"email":"b@example.com"}`)))},
	})

	casCmd := mustEncode(protocol.EncodeCompareAndSwap(
		[]byte("user/2"), []byte(`{"email":"b@example.com"}`), []byte(`{"email":"a@example.com"}`)))
	res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: casCmd}})
	requireIndexConflict(t, res[0], "by_email")

	if got := indexQueryKeys(t, s, "by_email", "a@example.com"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_email, a@example.com) = %v, want exactly [user/1]", got)
	}
	if got := indexQueryKeys(t, s, "by_email", "b@example.com"); len(got) != 1 || !containsKey(got, "user/2") {
		t.Fatalf("IndexQuery(by_email, b@example.com) = %v, want exactly [user/2]", got)
	}
}

// TestPebbleStateMachine_CompareAndDelete_RemovesIndexEntry pins that the
// guarded delete removes the key's index entry, while a delete whose expected
// value does not match leaves both the key and its entry in place.
func TestPebbleStateMachine_CompareAndDelete_RemovesIndexEntry(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})
	applyExtEntries(t, s, []sm.Entry{{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))}})

	mismatch := mustEncode(protocol.EncodeCompareAndDelete([]byte("user/1"), []byte(`{"status":"other"}`)))
	res := applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: mismatch}})
	if res[0].Value != protocol.ResultNotDeleted {
		t.Fatalf("mismatched CompareAndDelete Value = %d, want ResultNotDeleted", res[0].Value)
	}
	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 {
		t.Fatalf("IndexQuery(by_status, active) after a refused delete = %v, want [user/1]", got)
	}

	match := mustEncode(protocol.EncodeCompareAndDelete([]byte("user/1"), []byte(`{"status":"active"}`)))
	res = applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: match}})
	if res[0].Value != protocol.ResultDeleted {
		t.Fatalf("CompareAndDelete Value = %d, want ResultDeleted", res[0].Value)
	}
	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 0 {
		t.Fatalf("IndexQuery(by_status, active) after CompareAndDelete = %v, want []", got)
	}
}

// TestPebbleStateMachine_Batch_MaintainsIndex pins that the ops of a Batch
// maintain registered indexes exactly as single writes do: a put adds its
// entry, a put over an existing key moves it, and a delete removes it.
func TestPebbleStateMachine_Batch_MaintainsIndex(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})
	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"status":"active"}`)))},
	})

	batch := mustEncode(protocol.EncodeBatch([][]byte{
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("user/1"), []byte(`{"status":"retired"}`), nil, 0)),
		mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("user/2"), nil, nil, 0)),
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("user/3"), []byte(`{"status":"active"}`), nil, 0)),
	}))
	res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: batch}})
	if res[0].Value != 3 {
		t.Fatalf("batch Value = %d, want 3 ops applied", res[0].Value)
	}

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 || !containsKey(got, "user/3") {
		t.Fatalf("IndexQuery(by_status, active) after batch = %v, want [user/3]", got)
	}
	if got := indexQueryKeys(t, s, "by_status", "retired"); len(got) != 1 || !containsKey(got, "user/1") {
		t.Fatalf("IndexQuery(by_status, retired) after batch = %v, want [user/1]", got)
	}
}

// openUniqueOpsStore opens a store with a unique by_email index created with
// opts, holding user/1 with a@example.com and user/2 with b@example.com.
func openUniqueOpsStore(t *testing.T, opts protocol.IndexCreateOptions) *PebbleStateMachine {
	t.Helper()
	s := openExtendedStore(t)
	opts.Unique = true
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", opts))},
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"email":"a@example.com"}`)))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"email":"b@example.com"}`)))},
	})
	return s
}

// putOp encodes a put op of a batch or a transaction branch.
func putOp(key, value string) []byte {
	return mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte(key), []byte(value), nil, 0))
}

// deleteOp encodes a delete op of a batch or a transaction branch.
func deleteOp(key string) []byte {
	return mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte(key), nil, nil, 0))
}

// opSetCommands encodes ops as every command that carries an op set: a batch,
// and a transaction on whose success and failure branch they are. The other
// branch writes user/other, which no test expects. The commands carry the flag
// that makes the state machine check the set in op order.
func opSetCommands(ops ...[]byte) map[string][]byte {
	return opSetCommandsFlagged(protocol.CmdFlagOrderedUnique|protocol.CmdFlagPebbleOrderedUnique, ops...)
}

// legacyOpSetFlags are the flag trailers of the commands a log may hold from
// before the op-order check on this state machine: none, and the one binaries
// that ignore it here already propose.
var legacyOpSetFlags = map[string]byte{"unflagged": 0, "ordered-unique-check alone": protocol.CmdFlagOrderedUnique}

// opSetCommandsFlagged is opSetCommands with the given flag trailer.
func opSetCommandsFlagged(flags byte, ops ...[]byte) map[string][]byte {
	compare := func(want string) [][]byte {
		return [][]byte{mustEncode(protocol.EncodeCompare([]byte("user/1"),
			byte(service.CompareValue), byte(service.CompareEqual), []byte(want), 0, 0, 0))}
	}
	other := [][]byte{putOp("user/other", `{"email":"other@example.com"}`)}
	return map[string][]byte{
		"batch":          mustEncode(protocol.EncodeBatchFlags(ops, flags)),
		"success branch": mustEncode(protocol.EncodeTransactionFlags(compare(`{"email":"a@example.com"}`), ops, other, flags)),
		"failure branch": mustEncode(protocol.EncodeTransactionFlags(compare("no such value"), other, ops, flags)),
	}
}

// requireOpSetConflict fails the test unless res is the unique-constraint
// refusal of by_email as a conflict, the kind every transport maps to its own
// conflict status.
func requireOpSetConflict(t *testing.T, res sm.Result) {
	t.Helper()
	requireIndexConflict(t, res, "by_email")
	if _, kind, _ := protocol.DecodeAppErrorKind(res.Data); kind != protocol.AppErrorConflict {
		t.Fatalf("refusal kind = %v, want AppErrorConflict", kind)
	}
}

// requireValue fails the test unless key holds want; an empty want means the
// key is absent.
func requireValue(t *testing.T, s *PebbleStateMachine, key, want string) {
	t.Helper()
	got, err := s.Lookup(context.Background(), []byte(key))
	if want == "" {
		if err == nil {
			t.Fatalf("%s = %q, want it absent", key, got)
		}
		return
	}
	if err != nil {
		t.Fatalf("Lookup %s: %v", key, err)
	}
	if val, ok := got.([]byte); !ok || string(val) != want {
		t.Fatalf("%s = %q, want %q", key, got, want)
	}
}

// requireHolder fails the test unless by_email lists exactly holder under
// email; an empty holder means no key does.
func requireHolder(t *testing.T, s *PebbleStateMachine, email, holder string) {
	t.Helper()
	got := indexQueryKeys(t, s, "by_email", email)
	if holder == "" {
		if len(got) != 0 {
			t.Fatalf("IndexQuery(by_email, %s) = %v, want none", email, got)
		}
		return
	}
	if len(got) != 1 || got[0] != holder {
		t.Fatalf("IndexQuery(by_email, %s) = %v, want exactly [%s]", email, got, holder)
	}
}

// uniqueConflictSets are op sets that give one value of by_email to two keys.
var uniqueConflictSets = map[string]struct {
	opts protocol.IndexCreateOptions
	ops  [][]byte
}{
	"value another key holds": {ops: [][]byte{putOp("user/3", `{"email":"a@example.com"}`)}},
	"one value twice in the set": {ops: [][]byte{
		putOp("user/3", `{"email":"c@example.com"}`),
		putOp("user/4", `{"email":"c@example.com"}`),
	}},
	"value released only by a later op": {ops: [][]byte{
		putOp("user/3", `{"email":"a@example.com"}`),
		deleteOp("user/1"),
	}},
	"one value twice in another case": {
		opts: protocol.IndexCreateOptions{CaseInsensitive: true},
		ops: [][]byte{
			putOp("user/3", `{"email":"c@example.com"}`),
			putOp("user/4", `{"email":"C@Example.com"}`),
		},
	},
}

// TestPebbleStateMachine_Batch_UniqueConflictIsAnsweredAsAConflict pins that a
// batch giving a value of a unique index to a second key is answered with a
// conflict, as MVCCEngine answers it, and is no apply fault: a fault stops the
// shard on every replica.
func TestPebbleStateMachine_Batch_UniqueConflictIsAnsweredAsAConflict(t *testing.T) {
	for name, tc := range uniqueConflictSets {
		t.Run(name, func(t *testing.T) {
			s := openUniqueOpsStore(t, tc.opts)
			res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: opSetCommands(tc.ops...)["batch"]}})
			requireOpSetConflict(t, res[0])
			requireHolder(t, s, "a@example.com", "user/1")
			requireValue(t, s, "user/3", "")
		})
	}
}

// TestPebbleStateMachine_Transaction_UniqueConflictIsAnsweredAsAConflict pins
// the same answer for the branch a transaction runs, whichever it is.
func TestPebbleStateMachine_Transaction_UniqueConflictIsAnsweredAsAConflict(t *testing.T) {
	for _, branch := range []string{"success branch", "failure branch"} {
		for name, tc := range uniqueConflictSets {
			t.Run(branch+"/"+name, func(t *testing.T) {
				s := openUniqueOpsStore(t, tc.opts)
				res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: opSetCommands(tc.ops...)[branch]}})
				requireOpSetConflict(t, res[0])
				requireHolder(t, s, "a@example.com", "user/1")
				requireValue(t, s, "user/3", "")
				requireValue(t, s, "user/other", "")
			})
		}
	}
}

// TestPebbleStateMachine_Batch_ReleasedValueTakenLater pins that a value an
// earlier op of the set releases may be taken by a later one, and that the
// apply removes the entry the check counted as released: the value then names
// its new holder alone.
func TestPebbleStateMachine_Batch_ReleasedValueTakenLater(t *testing.T) {
	const taken = `{"email":"a@example.com"}`
	cases := map[string]struct {
		opts    protocol.IndexCreateOptions
		release []byte
		first   string // the value user/1 holds afterwards
	}{
		"by a delete":                    {release: deleteOp("user/1")},
		"by an overwrite":                {release: putOp("user/1", `{"email":"c@example.com"}`), first: `{"email":"c@example.com"}`},
		"by an overwrite without it":     {release: putOp("user/1", `{"name":"x"}`), first: `{"name":"x"}`},
		"by an overwrite that is no doc": {release: putOp("user/1", "not json"), first: "not json"},
		"in another case": {
			opts:    protocol.IndexCreateOptions{CaseInsensitive: true},
			release: deleteOp("user/1"),
		},
	}
	for name, tc := range cases {
		value := taken
		if tc.opts.CaseInsensitive {
			value = `{"email":"A@Example.com"}`
		}
		for command, cmd := range opSetCommands(tc.release, putOp("user/3", value)) {
			t.Run(name+"/"+command, func(t *testing.T) {
				s := openUniqueOpsStore(t, tc.opts)
				res := applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: cmd}})
				if msg, _, refused := protocol.DecodeAppErrorKind(res[0].Data); refused {
					t.Fatalf("op set refused: %s", msg)
				}
				requireHolder(t, s, "a@example.com", "user/3")
				requireValue(t, s, "user/1", tc.first)
				requireValue(t, s, "user/3", value)
			})
		}
	}
}

// TestPebbleStateMachine_Batch_NonJSONOverwriteReleasesValue pins that a set
// overwriting a record with a value that is not a JSON object removes the
// record's entries, of a unique index and of another, as MVCCEngine does: a
// later command may give the value to another key.
func TestPebbleStateMachine_Batch_NonJSONOverwriteReleasesValue(t *testing.T) {
	for command, cmd := range opSetCommands(putOp("user/1", "not json"), putOp("user/3", `{"email":"c@example.com"}`)) {
		t.Run(command, func(t *testing.T) {
			s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
			applyExtEntries(t, s, []sm.Entry{
				{Index: 4, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_email_any", "email", protocol.IndexCreateOptions{}))},
				{Index: 5, Cmd: cmd},
			})
			requireValue(t, s, "user/1", "not json")
			requireHolder(t, s, "a@example.com", "")
			if got := indexQueryKeys(t, s, "by_email_any", "a@example.com"); len(got) != 0 {
				t.Fatalf("IndexQuery(by_email_any, a@example.com) = %v, want none", got)
			}

			res := applyExtEntries(t, s, []sm.Entry{{Index: 6, Cmd: opSetCommands(putOp("user/4", `{"email":"a@example.com"}`))["batch"]}})
			if msg, _, refused := protocol.DecodeAppErrorKind(res[0].Data); refused {
				t.Fatalf("a later batch taking the released value was refused: %s", msg)
			}
			requireHolder(t, s, "a@example.com", "user/4")
		})
	}
}

// TestPebbleStateMachine_Batch_LegacyNonJSONOverwriteKeepsEntries pins that a
// command from before the op-order check keeps the entries of a record it
// overwrites with a value that is not a JSON object, as the binary that
// committed it did.
func TestPebbleStateMachine_Batch_LegacyNonJSONOverwriteKeepsEntries(t *testing.T) {
	for form, flags := range legacyOpSetFlags {
		for command, cmd := range opSetCommandsFlagged(flags, putOp("user/1", "not json")) {
			t.Run(form+"/"+command, func(t *testing.T) {
				s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
				applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: cmd}})
				requireValue(t, s, "user/1", "not json")
				requireHolder(t, s, "a@example.com", "user/1")
			})
		}
	}
}

// TestPebbleStateMachine_Batch_LegacyUniqueConflictIsAnApplyError pins that a
// command from before the op-order check that breaks a unique index fails the
// update, as the binary that proposed it does, and leaves store and index
// untouched: answering it with a conflict would let one replica go on where
// another stops.
func TestPebbleStateMachine_Batch_LegacyUniqueConflictIsAnApplyError(t *testing.T) {
	for form, flags := range legacyOpSetFlags {
		for command, cmd := range opSetCommandsFlagged(flags,
			putOp("user/3", `{"email":"c@example.com"}`),
			putOp("user/4", `{"email":"a@example.com"}`),
		) {
			t.Run(form+"/"+command, func(t *testing.T) {
				s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
				err := s.Update(context.Background(), []sm.Entry{{Index: 4, Cmd: cmd}}, make([]sm.Result, 1))
				var uce *engine.UniqueConstraintError
				if !errors.As(err, &uce) || uce.Index != "by_email" {
					t.Fatalf("Update = %v, want a *engine.UniqueConstraintError of by_email", err)
				}
				requireValue(t, s, "user/3", "")
				requireValue(t, s, "user/4", "")
				requireHolder(t, s, "a@example.com", "user/1")
				requireHolder(t, s, "c@example.com", "")
			})
		}
	}
}

// TestPebbleStateMachine_Batch_ColonExtendedValueIsAnotherValue pins that a
// set deleting the holder of "a:b" and giving "a" to another key applies in
// every form of the command: "a:b" extends "a" by the separator of the index
// keys, and an entry of the one must not count as held under the other.
func TestPebbleStateMachine_Batch_ColonExtendedValueIsAnotherValue(t *testing.T) {
	forms := map[string]byte{"op order": protocol.CmdFlagOrderedUnique | protocol.CmdFlagPebbleOrderedUnique}
	for form, flags := range legacyOpSetFlags {
		forms[form] = flags
	}
	for form, flags := range forms {
		for command, cmd := range opSetCommandsFlagged(flags, deleteOp("user/5"), putOp("user/3", `{"email":"a"}`)) {
			t.Run(form+"/"+command, func(t *testing.T) {
				s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
				res := applyExtEntries(t, s, []sm.Entry{
					{Index: 4, Cmd: mustEncode(kv.EncodePut([]byte("user/5"), []byte(`{"email":"a:b"}`)))},
					{Index: 5, Cmd: cmd},
				})
				if msg, _, refused := protocol.DecodeAppErrorKind(res[1].Data); refused {
					t.Fatalf("op set refused: %s", msg)
				}
				requireValue(t, s, "user/5", "")
				requireHolder(t, s, "a", "user/3")
				requireHolder(t, s, "a:b", "")
			})
		}
	}
}

// TestPebbleStateMachine_Batch_ConflictStagesNothing pins that a refused set
// writes nothing: the ops before the violating one leave neither a record nor
// an index entry nor a removed one, while the entries around the set in the
// same update, which share its storage batch, land.
func TestPebbleStateMachine_Batch_ConflictStagesNothing(t *testing.T) {
	for command, cmd := range opSetCommands(
		putOp("user/3", `{"email":"c@example.com"}`),
		deleteOp("user/2"),
		putOp("user/4", `{"email":"a@example.com"}`),
		putOp("user/5", `{"email":"e@example.com"}`),
	) {
		t.Run(command, func(t *testing.T) {
			s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
			res := applyExtEntries(t, s, []sm.Entry{
				{Index: 4, Cmd: mustEncode(kv.EncodePut([]byte("user/6"), []byte(`{"email":"f@example.com"}`)))},
				{Index: 5, Cmd: cmd},
				{Index: 6, Cmd: mustEncode(kv.EncodePut([]byte("user/7"), []byte(`{"email":"g@example.com"}`)))},
			})
			requireOpSetConflict(t, res[1])

			for _, key := range []string{"user/3", "user/4", "user/5", "user/other"} {
				requireValue(t, s, key, "")
			}
			requireValue(t, s, "user/2", `{"email":"b@example.com"}`)
			for email, holder := range map[string]string{
				"a@example.com": "user/1",
				"b@example.com": "user/2",
				"c@example.com": "",
				"e@example.com": "",
				"f@example.com": "user/6",
				"g@example.com": "user/7",
			} {
				requireHolder(t, s, email, holder)
			}
		})
	}
}

// TestPebbleStateMachine_Batch_NextCommandApplies pins that the commands after
// a refused set apply: a batch that takes the value the refused one left free,
// and a set that sees the writes of the entry before it in the same update.
func TestPebbleStateMachine_Batch_NextCommandApplies(t *testing.T) {
	for command, cmd := range opSetCommands(
		putOp("user/3", `{"email":"c@example.com"}`),
		putOp("user/4", `{"email":"a@example.com"}`),
	) {
		t.Run(command, func(t *testing.T) {
			s := openUniqueOpsStore(t, protocol.IndexCreateOptions{})
			requireOpSetConflict(t, applyExtEntries(t, s, []sm.Entry{{Index: 4, Cmd: cmd}})[0])

			res := applyExtEntries(t, s, []sm.Entry{
				{Index: 5, Cmd: opSetCommands(putOp("user/4", `{"email":"c@example.com"}`))["batch"]},
				{Index: 6, Cmd: cmd},
			})
			if msg, _, refused := protocol.DecodeAppErrorKind(res[0].Data); refused {
				t.Fatalf("the batch after the refused set was refused: %s", msg)
			}
			requireOpSetConflict(t, res[1])
			requireHolder(t, s, "c@example.com", "user/4")
			requireValue(t, s, "user/3", "")
		})
	}
}

// openDocumentIndexedStore opens a store with a unique email index scoped to
// the db.users collection documents ("__col:db:users/").
func openDocumentIndexedStore(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := openExtendedStore(t)
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("db.users.email", "email",
		protocol.IndexCreateOptions{Unique: true, KeyPrefix: "__col:db:users/"}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})
	return s
}

// assertNonJSONDocumentApplied checks an op set holding a non-JSON value
// under a document-scoped index applied as committed: no application error,
// both documents readable, the JSON one indexed, and the shard still applies
// the next write.
func assertNonJSONDocumentApplied(t *testing.T, s *PebbleStateMachine, res sm.Result, next uint64) {
	t.Helper()
	if _, _, ok := protocol.DecodeAppErrorKind(res.Data); ok {
		t.Fatalf("committed op set was declined on apply: %q", res.Data)
	}
	for _, k := range []string{"__col:db:users/1", "__col:db:users/2"} {
		if _, err := s.Lookup(context.Background(), []byte(k)); err != nil {
			t.Fatalf("%s not readable after its committed op set applied: %v", k, err)
		}
	}
	if got := indexQueryKeys(t, s, "db.users.email", "a@example.com"); len(got) != 1 || !containsKey(got, "__col:db:users/1") {
		t.Fatalf("IndexQuery(db.users.email, a@example.com) = %v, want [__col:db:users/1]", got)
	}
	applyExtEntries(t, s, []sm.Entry{{Index: next, Cmd: mustEncode(kv.EncodePut([]byte("__col:db:users/3"), []byte(`{"email":"c@example.com"}`)))}})
	if got := indexQueryKeys(t, s, "db.users.email", "c@example.com"); len(got) != 1 || !containsKey(got, "__col:db:users/3") {
		t.Fatalf("IndexQuery(db.users.email, c@example.com) after the follow-up put = %v, want [__col:db:users/3]", got)
	}
}

// TestPebbleStateMachine_Batch_ReplayIndexedNonJSONDocumentApplies is a
// replay regression: a committed batch holding a non-JSON collection
// document under a document-scoped index applies exactly as it did when it
// was committed (value stored, not indexed). Apply semantics of an existing
// command never change; the refusal lives before propose.
func TestPebbleStateMachine_Batch_ReplayIndexedNonJSONDocumentApplies(t *testing.T) {
	s := openDocumentIndexedStore(t)
	batch := mustEncode(protocol.EncodeBatch([][]byte{
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("__col:db:users/1"), []byte(`{"email":"a@example.com"}`), nil, 0)),
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("__col:db:users/2"), []byte("not json"), nil, 0)),
	}))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: batch}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	assertNonJSONDocumentApplied(t, s, results[0], 3)
}

// TestPebbleStateMachine_Transaction_ReplayIndexedNonJSONDocumentApplies
// pins the same replay semantics for the op set a transaction selects (here
// the failure branch: txn-key is absent, so the value compare fails).
func TestPebbleStateMachine_Transaction_ReplayIndexedNonJSONDocumentApplies(t *testing.T) {
	s := openDocumentIndexedStore(t)
	cmp := mustEncode(protocol.EncodeCompare(
		[]byte("txn-key"),
		byte(service.CompareValue),
		byte(service.CompareEqual),
		[]byte("expected"),
		0, 0, 0,
	))
	successOp := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("__col:db:users/9"), []byte(`{"email":"b@example.com"}`), nil, 0))
	failureOps := [][]byte{
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("__col:db:users/1"), []byte(`{"email":"a@example.com"}`), nil, 0)),
		mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("__col:db:users/2"), []byte("not json"), nil, 0)),
	}
	txnCmd := mustEncode(protocol.EncodeTransaction([][]byte{cmp}, [][]byte{successOp}, failureOps))
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: txnCmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	assertNonJSONDocumentApplied(t, s, results[0], 3)
}

// TestPebbleStateMachine_ScopedIndex_IgnoresKeysOutsideScope pins that an
// index declared for one key prefix is maintained -- on write, on delete and
// by the creation backfill -- only for keys under that prefix.
func TestPebbleStateMachine_ScopedIndex_IgnoresKeysOutsideScope(t *testing.T) {
	s := openExtendedStore(t)

	// Written before the index exists, so the backfill has to apply the scope.
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(kv.EncodePut([]byte("orders/1"), []byte(`{"status":"active"}`)))},
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("users/1"), []byte(`{"status":"active"}`)))},
	})
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{KeyPrefix: "orders/"}))
	applyExtEntries(t, s, []sm.Entry{{Index: 3, Cmd: createCmd}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 || !containsKey(got, "orders/1") {
		t.Fatalf("IndexQuery(by_status, active) after scoped backfill = %v, want [orders/1]", got)
	}

	applyExtEntries(t, s, []sm.Entry{
		{Index: 4, Cmd: mustEncode(kv.EncodePut([]byte("orders/2"), []byte(`{"status":"active"}`)))},
		{Index: 5, Cmd: mustEncode(kv.EncodePut([]byte("users/2"), []byte(`{"status":"active"}`)))},
	})
	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 2 || containsKey(got, "users/2") {
		t.Fatalf("IndexQuery(by_status, active) after writes = %v, want [orders/1 orders/2]", got)
	}

	applyExtEntries(t, s, []sm.Entry{
		{Index: 6, Cmd: mustEncode(kv.EncodeDelete([]byte("users/1")))},
		{Index: 7, Cmd: mustEncode(kv.EncodeDelete([]byte("orders/1")))},
	})
	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 || !containsKey(got, "orders/2") {
		t.Fatalf("IndexQuery(by_status, active) after deletes = %v, want [orders/2]", got)
	}
}

// TestPebbleStateMachine_IndexCreate_BackfillSkipsUnindexableValues pins that
// the creation backfill passes over values it cannot index -- not JSON, empty,
// or lacking the indexed field -- and still indexes the rest.
func TestPebbleStateMachine_IndexCreate_BackfillSkipsUnindexableValues(t *testing.T) {
	s := openExtendedStore(t)

	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(kv.EncodePut([]byte("doc/plain"), []byte("not json")))},
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("doc/empty"), []byte{}))},
		{Index: 3, Cmd: mustEncode(kv.EncodePut([]byte("doc/other"), []byte(`{"name":"x"}`)))},
		{Index: 4, Cmd: mustEncode(kv.EncodePut([]byte("doc/ok"), []byte(`{"status":"active"}`)))},
	})
	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 5, Cmd: createCmd}})

	if got := indexQueryKeys(t, s, "by_status", "active"); len(got) != 1 || !containsKey(got, "doc/ok") {
		t.Fatalf("IndexQuery(by_status, active) = %v, want [doc/ok]", got)
	}
}

// TestPebbleStateMachine_NonJSONValues_BypassIndexMaintenance pins that
// writing and deleting a value that is not a JSON object succeeds while an
// index is registered: such a value has nothing to index and must not fail
// the apply.
func TestPebbleStateMachine_NonJSONValues_BypassIndexMaintenance(t *testing.T) {
	s := openExtendedStore(t)

	createCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))
	applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: createCmd}})

	applyExtEntries(t, s, []sm.Entry{
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("blob/1"), []byte("not json")))},
		{Index: 3, Cmd: mustEncode(kv.EncodeDelete([]byte("blob/1")))},
	})
	if got := indexQueryKeys(t, s, "by_status", "not json"); len(got) != 0 {
		t.Fatalf("IndexQuery(by_status, \"not json\") = %v, want []", got)
	}
}

// TestPebbleBackfillRange pins the scan bounds the backfill uses: the whole
// user keyspace for an empty scope, the prefix range for a normal scope, and
// an open-ended 0xFF bound when the scope has no finite upper bound.
func TestPebbleBackfillRange(t *testing.T) {
	tests := []struct {
		name      string
		scope     []byte
		wantStart []byte
		wantEnd   []byte
	}{
		{"empty scope spans the keyspace", nil, []byte{0x00}, []byte{0xFF}},
		{"prefix scope ends at its successor", []byte("orders/"), []byte("orders/"), []byte("orders0")},
		{"all-0xFF scope has no successor", []byte{0xFF, 0xFF}, []byte{0xFF, 0xFF}, []byte{0xFF}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start, end := pebbleBackfillRange(tt.scope)
			if !bytes.Equal(start, tt.wantStart) || !bytes.Equal(end, tt.wantEnd) {
				t.Fatalf("pebbleBackfillRange(%q) = (%q, %q), want (%q, %q)",
					tt.scope, start, end, tt.wantStart, tt.wantEnd)
			}
		})
	}
}
