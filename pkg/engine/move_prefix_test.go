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
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// movePrefixEntry encodes an OpMVCCMovePrefix entry; extra holds the extra
// ops as key/value pairs, an empty value meaning a delete.
func movePrefixEntry(t *testing.T, idx uint64, src, dst string, expected int64, compares [][]byte, extra ...[2]string) sm.Entry {
	t.Helper()
	ops := make([][]byte, 0, len(extra))
	for _, kv := range extra {
		var op []byte
		var err error
		if kv[1] == "" {
			op, err = protocol.EncodeOp(protocol.OpMVCCDelete, []byte(kv[0]), nil, nil, 0)
		} else {
			op, err = protocol.EncodeOp(protocol.OpMVCCPut, []byte(kv[0]), []byte(kv[1]), nil, 0)
		}
		if err != nil {
			t.Fatalf("EncodeOp: %v", err)
		}
		ops = append(ops, op)
	}
	cmd, err := protocol.EncodeMVCCMovePrefix([]byte(src), []byte(dst), expected, ops, compares)
	if err != nil {
		t.Fatalf("EncodeMVCCMovePrefix: %v", err)
	}
	return sm.Entry{Index: idx, Cmd: cmd}
}

// modRevisionCompare encodes a ModRevision compare on key.
func modRevisionCompare(t *testing.T, key string, result byte, rev int64) []byte {
	t.Helper()
	cmp, err := protocol.EncodeCompare([]byte(key), protocol.CompareTargetModRevision, result, nil, 0, 0, rev)
	if err != nil {
		t.Fatalf("EncodeCompare: %v", err)
	}
	return cmp
}

func mvccValue(t *testing.T, eng *MVCCEngine, key string) (string, int64) {
	t.Helper()
	kv, err := eng.Store().Get([]byte(key))
	if err != nil || kv == nil {
		return "", 0
	}
	return string(kv.Value), kv.ModRevision
}

func TestMVCCEngine_MovePrefix_PublishesAtOneRevision(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "db/s/1/a", "db/s/1/b", "db/s/1/cc", "db/p/a", "db/p/z", "db/meta", "db/s/2/x")
	before := eng.Store().CurrentRevision()

	results := applyMVCCEntries(t, eng, []sm.Entry{
		movePrefixEntry(t, 20, "db/s/1/", "db/p/", 3, nil, [2]string{"db/meta", "m2"}, [2]string{"db/p/z", ""}),
	})
	if _, refused := protocol.DecodeAppError(results[0].Data); refused {
		t.Fatalf("move refused: %+v", results[0])
	}
	rev := before + 1
	if got := eng.Store().CurrentRevision(); got != rev {
		t.Fatalf("revision = %d, want %d: a move is one revision", got, rev)
	}
	if results[0].Value != uint64(rev) {
		t.Fatalf("result Value = %d, want the revision %d", results[0].Value, rev)
	}
	for _, k := range []string{"db/s/1/a", "db/s/1/b", "db/s/1/cc", "db/p/z"} {
		if mvccLive(t, eng, k) {
			t.Errorf("key %q survived the move", k)
		}
	}
	// db/p/a already existed: the move overwrites it.
	for _, suffix := range []string{"a", "b", "cc"} {
		v, mod := mvccValue(t, eng, "db/p/"+suffix)
		if v != "v-db/s/1/"+suffix || mod != rev {
			t.Errorf("db/p/%s = %q at %d, want the staged value at %d", suffix, v, mod, rev)
		}
	}
	if v, mod := mvccValue(t, eng, "db/meta"); v != "m2" || mod != rev {
		t.Errorf("meta = %q at %d, want m2 at %d", v, mod, rev)
	}
	if !mvccLive(t, eng, "db/s/2/x") {
		t.Error("a key under another stage was moved")
	}
}

// TestMVCCEngine_MovePrefix_UniqueIndexedRecordMoves: a record under a
// unique index moves to the destination prefix. The source frees its
// indexed value before the destination takes it, so the apply neither
// fails fatally nor refuses, and the index names only the destination. An
// extra op that takes the moved value from another key is judged in order
// and refuses the whole move with an app error, writing nothing.
func TestMVCCEngine_MovePrefix_UniqueIndexedRecordMoves(t *testing.T) {
	const (
		idxName = "tenant-a/sales/users.email"
		oldKey  = "tenant-a/sales/records/old/1"
		newKey  = "tenant-a/sales/records/new/1"
		value   = `{"email":"a@x"}`
	)
	t.Run("moves", func(t *testing.T) {
		eng := newScopedEngine(t)
		applyOne(t, eng, 1, mustEncode(protocol.EncodeIndexCreateOpts(idxName, "email", protocol.IndexCreateOptions{Unique: true})))
		applyMVCCPut(t, eng, 2, oldKey, value)

		res := applyOne(t, eng, 3, movePrefixEntry(t, 3, "tenant-a/sales/records/old/", "tenant-a/sales/records/new/", 1, nil).Cmd)
		if _, refused := protocol.DecodeAppError(res.Data); refused {
			t.Fatalf("move refused: %s", res.Data)
		}
		if v, _ := mvccValue(t, eng, newKey); v != value {
			t.Fatalf("%s = %q, want %q", newKey, v, value)
		}
		if mvccLive(t, eng, oldKey) {
			t.Fatalf("%s survived the move", oldKey)
		}
		assertIndexed(t, eng, idxName, newKey)
	})
	t.Run("extra op taking the value refuses", func(t *testing.T) {
		eng := newScopedEngine(t)
		applyOne(t, eng, 1, mustEncode(protocol.EncodeIndexCreateOpts(idxName, "email", protocol.IndexCreateOptions{Unique: true})))
		applyMVCCPut(t, eng, 2, oldKey, value)
		before := eng.Store().CurrentRevision()

		res := applyOne(t, eng, 3, movePrefixEntry(t, 3, "tenant-a/sales/records/old/", "tenant-a/sales/records/new/", 1, nil,
			[2]string{"tenant-a/sales/other/2", value}).Cmd)
		if _, refused := protocol.DecodeAppError(res.Data); !refused {
			t.Fatalf("move with a conflicting extra op was not refused: %+v", res)
		}
		if got := eng.Store().CurrentRevision(); got != before {
			t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
		}
		if !mvccLive(t, eng, oldKey) || mvccLive(t, eng, newKey) || mvccLive(t, eng, "tenant-a/sales/other/2") {
			t.Fatal("a refused move changed a key")
		}
		assertIndexed(t, eng, idxName, oldKey)
	})
}

func TestMVCCEngine_MovePrefix_CountMismatchWritesNothing(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b", "meta")
	before := eng.Store().CurrentRevision()

	results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 20, "s/", "p/", 3, nil, [2]string{"meta", "m2"})})
	msg, refused := protocol.DecodeAppError(results[0].Data)
	if !refused || !strings.Contains(msg, "expected 3") {
		t.Fatalf("result = %+v, want the conflict refusal", results[0])
	}
	if !strings.HasPrefix(string(results[0].Data), string(protocol.EncodeAppError(protocol.AppErrorConflict, ""))) {
		t.Fatalf("refusal kind is not AppErrorConflict: %q", results[0].Data)
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "s/a") || mvccLive(t, eng, "p/a") {
		t.Fatal("a refused move moved a key")
	}
	if v, _ := mvccValue(t, eng, "meta"); v != "v-meta" {
		t.Fatalf("meta = %q: a refused move applied an extra op", v)
	}
}

// TestMVCCEngine_MovePrefix_RefusesAnUnboundedSource covers a source whose
// every byte is 0xff: it has no exclusive end key, so a scan of it would
// read the one key 0xff and miss its descendants. With 0xff and 0xff61
// live, a move naming one source key is refused outright: nothing moves,
// both keys stay and the extra op is not applied.
func TestMVCCEngine_MovePrefix_RefusesAnUnboundedSource(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "\xff", "\xffa", "meta")
	before := eng.Store().CurrentRevision()

	for i, src := range []string{"\xff", "\xff\xff"} {
		results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, uint64(20+i), src, "p/", 1, nil, [2]string{"meta", "m2"})})
		msg, refused := protocol.DecodeAppError(results[0].Data)
		if !refused || !strings.Contains(msg, "no upper bound") {
			t.Fatalf("source %q: result = %+v, want the unbounded-source refusal", src, results[0])
		}
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "\xff") || !mvccLive(t, eng, "\xffa") || mvccLive(t, eng, "p/") || mvccLive(t, eng, "p/a") {
		t.Fatal("a refused move moved a key")
	}
	if v, _ := mvccValue(t, eng, "meta"); v != "v-meta" {
		t.Fatalf("meta = %q: a refused move applied an extra op", v)
	}
}

// TestMVCCEngine_MovePrefix_RefusesDestinationKeyOverLimit moves a key of
// the maximum client length under a 1-byte source to a 2-byte destination:
// the generated key is one byte over the limit, so the whole move is
// refused as invalid and neither the source nor the destination changes.
func TestMVCCEngine_MovePrefix_RefusesDestinationKeyOverLimit(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	long := "s" + strings.Repeat("k", protocol.MaxClientKeyLength-1)
	seedMVCC(t, eng, long)
	before := eng.Store().CurrentRevision()

	results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 20, "s", "pp", 1, nil)})
	msg, refused := protocol.DecodeAppError(results[0].Data)
	if !refused || !strings.Contains(msg, strconv.Itoa(protocol.MaxClientKeyLength+1)) {
		t.Fatalf("result = %+v, want the key-length refusal naming the length", results[0])
	}
	if !strings.HasPrefix(string(results[0].Data), string(protocol.EncodeAppError(protocol.AppErrorInvalid, ""))) {
		t.Fatalf("refusal kind is not AppErrorInvalid: %q", results[0].Data)
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, long) {
		t.Fatal("a refused move removed the source key")
	}
	if mvccLive(t, eng, "pp"+long[1:]) {
		t.Fatal("a refused move wrote the destination key")
	}
}

// TestMVCCEngine_MovePrefix_FailedCompareWritesNothing: a read-set compare
// on a key changed after its read revision refuses the whole move with a
// guard refusal naming that key, and nothing is written.
func TestMVCCEngine_MovePrefix_FailedCompareWritesNothing(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b", "meta", "p/1")
	_, readRev := mvccValue(t, eng, "p/1")
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(10, []byte("p/1"), []byte("changed"), 0)})
	before := eng.Store().CurrentRevision()

	cmps := [][]byte{
		modRevisionCompare(t, "never", protocol.CompareResultEqual, 0),
		modRevisionCompare(t, "p/1", protocol.CompareResultEqual, readRev),
	}
	results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 20, "s/", "p/", 2, cmps, [2]string{"meta", "m2"})})
	key, refused := protocol.DecodeGuardRefusal(results[0].Data)
	if !refused || string(key) != "p/1" {
		t.Fatalf("result = %+v, want the guard refusal naming p/1", results[0])
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "s/a") || !mvccLive(t, eng, "s/b") || mvccLive(t, eng, "p/a") || mvccLive(t, eng, "p/b") {
		t.Fatal("a refused move moved a key")
	}
	if v, _ := mvccValue(t, eng, "meta"); v != "v-meta" {
		t.Fatalf("meta = %q: a refused move applied an extra op", v)
	}
	if v, _ := mvccValue(t, eng, "p/1"); v != "changed" {
		t.Fatalf("p/1 = %q, want the newer write", v)
	}
}

// leasedMoveEntry is a move of src to dst whose one extra op puts key=value
// bound to leaseID.
func leasedMoveEntry(t *testing.T, idx uint64, src, dst string, expected int64, key, value string, leaseID int64) sm.Entry {
	t.Helper()
	op, err := protocol.EncodeOp(protocol.OpMVCCPut, []byte(key), []byte(value), nil, leaseID)
	if err != nil {
		t.Fatalf("EncodeOp: %v", err)
	}
	cmd, err := protocol.EncodeMVCCMovePrefix([]byte(src), []byte(dst), expected, [][]byte{op}, nil)
	if err != nil {
		t.Fatalf("EncodeMVCCMovePrefix: %v", err)
	}
	return sm.Entry{Index: idx, Cmd: cmd}
}

// An extra put naming a granted lease binds its key to the lease: revoking
// the lease deletes it, as for a plain put with that lease.
func TestMVCCEngine_MovePrefix_ExtraPutKeepsItsLease(t *testing.T) {
	lr := lease.NewLessor()
	eng, stg := newMVCCEngine(t, WithMVCCLessor(lr))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a")
	id := int64(applyLeaseCmd(t, eng, 10, mustEncode(protocol.EncodeLeaseGrant(60))).Value)

	applyLeaseCmd(t, eng, 11, leasedMoveEntry(t, 11, "s/", "p/", 1, "meta", "m2", id).Cmd)
	if !mvccLive(t, eng, "p/a") || mvccLive(t, eng, "s/a") {
		t.Fatal("the move did not move s/a to p/a")
	}
	if got := lr.LeaseOf([]byte("meta")); got != id {
		t.Fatalf("meta bound to lease %d, want %d", got, id)
	}
	applyLeaseCmd(t, eng, 12, mustEncode(protocol.EncodeLeaseRevoke(id)))
	if mvccLive(t, eng, "meta") {
		t.Fatal("revoking the lease left the key the move bound to it")
	}
	if !mvccLive(t, eng, "p/a") {
		t.Fatal("revoking the lease deleted a moved key it never held")
	}
}

// An extra put naming a lease that does not exist refuses the whole move:
// nothing is written, the source stays and the destination stays empty.
func TestMVCCEngine_MovePrefix_UnknownLeaseWritesNothing(t *testing.T) {
	eng, stg := newMVCCEngine(t, WithMVCCLessor(lease.NewLessor()))
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b")
	before := eng.Store().CurrentRevision()

	results := applyMVCCEntries(t, eng, []sm.Entry{leasedMoveEntry(t, 10, "s/", "p/", 2, "meta", "m2", 4242)})
	if _, refused := protocol.DecodeAppError(results[0].Data); !refused {
		t.Fatalf("result = %+v, want a refusal for an unknown lease", results[0])
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
	}
	if !mvccLive(t, eng, "s/a") || !mvccLive(t, eng, "s/b") || mvccLive(t, eng, "p/a") || mvccLive(t, eng, "p/b") {
		t.Fatal("a refused move moved a key")
	}
	if mvccLive(t, eng, "meta") {
		t.Fatal("a refused move applied its extra op")
	}
}

// TestMVCCEngine_MovePrefix_AbsentCompareHolds: ModRevision equal 0 on a key
// never written holds, so the move publishes.
func TestMVCCEngine_MovePrefix_AbsentCompareHolds(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b")
	before := eng.Store().CurrentRevision()

	cmps := [][]byte{modRevisionCompare(t, "p/never", protocol.CompareResultEqual, 0)}
	results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 20, "s/", "p/", 2, cmps)})
	if _, refused := protocol.DecodeAppError(results[0].Data); refused {
		t.Fatalf("result = %+v, want the move published", results[0])
	}
	if got := eng.Store().CurrentRevision(); got != before+1 {
		t.Fatalf("revision = %d, want %d", got, before+1)
	}
	if mvccLive(t, eng, "s/a") || !mvccLive(t, eng, "p/a") || !mvccLive(t, eng, "p/b") {
		t.Fatal("the move did not publish")
	}
}

func TestMVCCEngine_MovePrefix_SkipsKeysDeletedInHistory(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b")
	applyMVCCEntries(t, eng, []sm.Entry{mvccDeleteEntry(10, []byte("s/b"))})

	results := applyMVCCEntries(t, eng, []sm.Entry{movePrefixEntry(t, 20, "s/", "p/", 1, nil)})
	if _, refused := protocol.DecodeAppError(results[0].Data); refused {
		t.Fatalf("move refused: %+v", results[0])
	}
	if !mvccLive(t, eng, "p/a") || mvccLive(t, eng, "p/b") {
		t.Fatal("the move did not move exactly the live key")
	}
}

func TestMVCCEngine_MovePrefix_RefusesReservedAndOverlap(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	seedMVCC(t, eng, "s/a", "s/b/c")
	before := eng.Store().CurrentRevision()

	entries := []sm.Entry{
		movePrefixEntry(t, 20, "\x00r/", "p/", 1, nil),
		movePrefixEntry(t, 21, "s/", "\x00r/", 2, nil),
		movePrefixEntry(t, 22, "s/", "p/", 2, nil, [2]string{"\x00meta", "m"}),
		movePrefixEntry(t, 23, "s/", "s/b/", 2, nil),
		movePrefixEntry(t, 24, "s/b/", "s/", 1, nil),
		movePrefixEntry(t, 25, "s/", "p/", 2, [][]byte{modRevisionCompare(t, "\x00meta", protocol.CompareResultEqual, 0)}),
	}
	for i, res := range applyMVCCEntries(t, eng, entries) {
		if _, refused := protocol.DecodeAppError(res.Data); !refused {
			t.Errorf("entry %d not refused: %+v", i, res)
		}
	}
	if got := eng.Store().CurrentRevision(); got != before {
		t.Fatalf("revision = %d, want %d: refused moves write nothing", got, before)
	}
	if !mvccLive(t, eng, "s/a") || !mvccLive(t, eng, "s/b/c") {
		t.Fatal("a refused move moved a key")
	}
}
