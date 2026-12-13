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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMVCC_TxnCountOnlyReadsNoValue pins that a count-only read and the
// count of a limited read come from the keys' metadata: with every value
// read failing, a count-only read over a and b still answers 2.
func TestMVCC_TxnCountOnlyReadsNoValue(t *testing.T) {
	stg := &mvccReadFaultStorage{Storage: newMemoryBacked(t)}
	eng := newTxnFaultEngine(t, stg)
	stg.armed = true
	res, err := runExtTxnRaw(t, eng, 10, nil, [][]byte{shapedOp(protocol.OpMVCCRange, "a", "c", protocol.ReadOptions{CountOnly: true})}, nil)
	stg.armed = false
	if err != nil {
		t.Fatalf("count-only read with value reads failing: %v", err)
	}
	r, derr := protocol.DecodeTxnResult(res.Data)
	if derr != nil {
		t.Fatalf("decode transaction result: %v", derr)
	}
	wantKeys(t, "count-only [a, c)", r.Ops[0], 2)
}

// TestMVCC_TxnStagedDeleteHidesKeysFromLimitedRead pins that a read after a
// delete of the same transaction neither answers nor counts what the delete
// removed, a single-key and a ranged delete alike, and that its limit takes
// the first keys still present.
func TestMVCC_TxnStagedDeleteHidesKeysFromLimitedRead(t *testing.T) {
	eng := newReadOptionsEngine(t) // b, c, aa, ab
	_, r := applyExtTxn(t, eng, 10, nil, [][]byte{
		extOp(t, protocol.OpMVCCDelete, "aa", "", "", 0),
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{Limit: 1}),
		extOp(t, protocol.OpMVCCDelete, "ab", "", "c", 0),
		shapedOp(protocol.OpMVCCRange, "a", "z", protocol.ReadOptions{Limit: 1}),
	}, nil)
	wantKeys(t, "limit 1 after deleting aa", r.Ops[1], 3, "ab")
	wantKeys(t, "limit 1 after deleting [ab, c)", r.Ops[3], 1, "c")
}

// TestMVCC_TxnRangedDeleteExcludesSQLiteAndCountsBytes pins that a ranged
// delete carrying the SQLite exclusion leaves every key a SQLite database
// owns in place and removes the rest of its range, a key under "sqlite/"
// no database owns included, and that its answer's Count is the value bytes
// it removed.
func TestMVCC_TxnRangedDeleteExcludesSQLiteAndCountsBytes(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	t.Cleanup(func() { _ = stg.Close() })
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("sqlite/db1/page/1"), []byte("pppp"), 0),
		mvccPutEntry(2, []byte("sqlite/foo"), []byte("ff"), 0),
		mvccPutEntry(3, []byte("s1"), []byte("x"), 0),
		mvccPutEntry(4, []byte("u"), []byte(strings.Repeat("u", 9)), 0),
	})
	_, r := applyExtTxn(t, eng, 10, nil, [][]byte{
		shapedOp(protocol.OpMVCCDelete, "s", "t", protocol.ReadOptions{ExcludeSQLite: true}),
	}, nil)
	if got := r.Ops[0]; got.Count != 3 {
		t.Fatalf("ranged delete answered Count %d, want 3 (the bytes of sqlite/foo and s1)", got.Count)
	}
	for key, want := range map[string]bool{"sqlite/db1/page/1": true, "sqlite/foo": false, "s1": false, "u": true} {
		_, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(key)})
		if (err == nil) != want {
			t.Fatalf("%s present = %v after the delete, want %v", key, err == nil, want)
		}
	}
}


// TestMVCC_TxnRangedDeleteExcludesNamespacedSQLite pins that on a namespaced
// store, whose SQLite keys carry the database namespace, a ranged delete
// excluding SQLite in that namespace leaves the database's pages and meta
// record in place and removes its ordinary keys.
func TestMVCC_TxnRangedDeleteExcludesNamespacedSQLite(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	t.Cleanup(func() { _ = stg.Close() })
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("t1/db/sqlite/app/meta"), []byte("m"), 0),
		mvccPutEntry(2, []byte("t1/db/sqlite/app/page/1"), []byte("pppp"), 0),
		mvccPutEntry(3, []byte("t1/db/k"), []byte("x"), 0),
	})
	_, r := applyExtTxn(t, eng, 10, nil, [][]byte{
		shapedOp(protocol.OpMVCCDelete, "t1/db/", "t1/db0", protocol.ReadOptions{ExcludeSQLite: true, SQLiteNamespace: "t1/db/"}),
	}, nil)
	if got := r.Ops[0]; got.Deleted != 1 {
		t.Fatalf("namespaced ranged delete removed %d keys, want 1 (t1/db/k)", got.Deleted)
	}
	for key, want := range map[string]bool{"t1/db/sqlite/app/meta": true, "t1/db/sqlite/app/page/1": true, "t1/db/k": false} {
		_, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(key)})
		if (err == nil) != want {
			t.Fatalf("%s present = %v after the delete, want %v", key, err == nil, want)
		}
	}
}
