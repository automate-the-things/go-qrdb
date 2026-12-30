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

package engine

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// The documents the MVCC write-path fault tests index. user:1 holds
// faultDocA and user:2 holds faultDocB before every case runs; faultDocC is
// held by nobody.
const (
	faultDocA = `{"email":"a@example.com"}`
	faultDocB = `{"email":"b@example.com"}`
	faultDocC = `{"email":"c@example.com"}`
)

// mvccWriteCase is one write the MVCC engine applies through a distinct
// handler: each base-KV, MVCC, guarded, transactional and batched write.
type mvccWriteCase struct {
	name  string
	entry func(idx uint64, value string) sm.Entry
	// deletes marks a case that removes user:2 rather than writing value.
	deletes bool
}

func mvccOpsCmd(t *testing.T, op byte, key, value string) []byte {
	t.Helper()
	var v []byte
	if value != "" {
		v = []byte(value)
	}
	return mustEncode(protocol.EncodeOp(op, []byte(key), v, nil, 0))
}

func mvccWriteCases(t *testing.T) []mvccWriteCase {
	t.Helper()
	txn := func(op byte, key string) func(uint64, string) sm.Entry {
		return func(idx uint64, value string) sm.Entry {
			ops := [][]byte{mvccOpsCmd(t, op, key, value)}
			return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeTransaction(nil, ops, nil))}
		}
	}
	batch := func(op byte, key string) func(uint64, string) sm.Entry {
		return func(idx uint64, value string) sm.Entry {
			ops := [][]byte{mvccOpsCmd(t, op, key, value)}
			return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeBatch(ops))}
		}
	}
	return []mvccWriteCase{
		{name: "base put", entry: func(idx uint64, v string) sm.Entry { return kvPutEntry(idx, "user:3", v) }},
		{name: "base put-if-absent", entry: func(idx uint64, v string) sm.Entry { return baseKVPutIfAbsentEntry(idx, "user:3", v) }},
		{name: "mvcc put", entry: func(idx uint64, v string) sm.Entry { return mvccPutEntry(idx, []byte("user:3"), []byte(v), 0) }},
		{name: "mvcc put-if-absent", entry: func(idx uint64, v string) sm.Entry {
			return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeMVCCPutIfAbsent([]byte("user:3"), []byte(v), 0))}
		}},
		{name: "compare-and-swap", entry: func(idx uint64, v string) sm.Entry {
			return mvccCompareAndSwapEntry(idx, "user:2", faultDocB, v)
		}},
		{name: "transaction put", entry: txn(protocol.OpMVCCPut, "user:3")},
		{name: "batch put", entry: batch(protocol.OpMVCCPut, "user:3")},
		{name: "mvcc delete", deletes: true, entry: func(idx uint64, _ string) sm.Entry { return mvccDeleteEntry(idx, []byte("user:2")) }},
		{name: "base delete", deletes: true, entry: func(idx uint64, _ string) sm.Entry { return kvDeleteEntry(idx, "user:2") }},
		{name: "transaction delete", deletes: true, entry: txn(protocol.OpMVCCDelete, "user:2")},
		{name: "batch delete", deletes: true, entry: batch(protocol.OpMVCCDelete, "user:2")},
		{name: "transaction ranged delete", deletes: true, entry: func(idx uint64, _ string) sm.Entry {
			ops := [][]byte{extOp(t, protocol.OpMVCCDelete, "user:2", "", "user:3", 0)}
			return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeTransactionFlags(nil, ops, nil, protocol.CmdFlagTxnExtended))}
		}},
	}
}

// newIndexedFaultEngine opens an MVCC engine over stg and, when indexed is
// set, creates a unique index on "email" before seeding user:1 and user:2.
func newIndexedFaultEngine(t *testing.T, stg storage.Storage, indexed bool) *MVCCEngine {
	t.Helper()
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	var entries []sm.Entry
	if indexed {
		entries = append(entries, sm.Entry{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts(
			"by_email", "email", protocol.IndexCreateOptions{Unique: true}))})
	}
	entries = append(entries,
		baseKVPutIfAbsentEntry(2, "user:1", faultDocA),
		baseKVPutIfAbsentEntry(3, "user:2", faultDocB))
	applyMVCCEntries(t, eng, entries)
	return eng
}

func newMemoryBacked(t *testing.T) *memory.MemoryStorage {
	t.Helper()
	inner := memory.NewStorage()
	t.Cleanup(func() { _ = inner.Close() })
	return inner
}

// A write that would give a second record the unique value another record
// holds is refused as a CONFLICT application error on every write path, and
// changes nothing: it is not a fatal apply error, which would stall the group.
func TestMVCCEngine_UniqueConflictIsAnAppErrorOnEveryWritePath(t *testing.T) {
	for _, tc := range mvccWriteCases(t) {
		if tc.deletes {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			before := eng.Store().CurrentRevision()

			results := applyMVCCEntries(t, eng, []sm.Entry{tc.entry(10, faultDocA)})

			_, kind, ok := protocol.DecodeAppErrorKind(results[0].Data)
			if !ok || kind != protocol.AppErrorConflict {
				t.Fatalf("result data = %q, want a conflict application error", results[0].Data)
			}
			if after := eng.Store().CurrentRevision(); after != before {
				t.Fatalf("revision %d -> %d: a refused write must change nothing", before, after)
			}
			got, err := eng.Store().Get([]byte("user:2"))
			if err != nil || string(got.Value) != faultDocB {
				t.Fatalf("user:2 = %v, %v; want it untouched", got, err)
			}
		})
	}
}

// TestMVCCEngine_BatchMovesUniqueValueBetweenKeys: one transaction or batch
// that overwrites user:2 (holding b@example.com) with another value and then
// gives b@example.com to user:3 is applied, as ordered apply admits it; the
// reverse order, which claims the value before user:2 releases it, is a
// conflict application error that changes nothing.
// flaggedUniqueEncoders encode an op set as a transaction and as a batch that
// carry protocol.CmdFlagOrderedUnique, the commands proposed once the cluster
// feature ordered-unique-check is enabled.
func flaggedUniqueEncoders() map[string]func(ops [][]byte) []byte {
	return map[string]func(ops [][]byte) []byte{
		"transaction": func(ops [][]byte) []byte {
			return mustEncode(protocol.EncodeTransactionFlags(nil, ops, nil, protocol.CmdFlagOrderedUnique))
		},
		"batch": func(ops [][]byte) []byte {
			return mustEncode(protocol.EncodeBatchFlags(ops, protocol.CmdFlagOrderedUnique))
		},
	}
}

// TestMVCCEngine_LegacyCommandKeepsUnorderedUniqueCheck pins the replay
// contract: a transaction or batch without the ordered-unique flag (every
// command an older binary proposed) keeps the delete-only unique check, so
// moving a unique value from one key to another by overwrite is refused and
// writes nothing, exactly as it was when the entry was first applied. The
// same ops carrying the flag commit.
func TestMVCCEngine_LegacyCommandKeepsUnorderedUniqueCheck(t *testing.T) {
	legacy := map[string]func(ops [][]byte) []byte{
		"transaction": func(ops [][]byte) []byte { return mustEncode(protocol.EncodeTransaction(nil, ops, nil)) },
		"batch":       func(ops [][]byte) []byte { return mustEncode(protocol.EncodeBatch(ops)) },
	}
	flagged := flaggedUniqueEncoders()
	moveOps := func(t *testing.T) [][]byte {
		return [][]byte{
			mvccOpsCmd(t, protocol.OpMVCCPut, "user:2", faultDocC),
			mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocB),
		}
	}
	for name, encode := range legacy {
		t.Run(name+" legacy refused", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			before := eng.Store().CurrentRevision()
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: encode(moveOps(t))}})
			_, kind, ok := protocol.DecodeAppErrorKind(results[0].Data)
			if !ok || kind != protocol.AppErrorConflict {
				t.Fatalf("result data = %q, want a conflict application error", results[0].Data)
			}
			if after := eng.Store().CurrentRevision(); after != before {
				t.Fatalf("revision %d -> %d: a refused write must change nothing", before, after)
			}
			got, err := eng.Store().Get([]byte("user:2"))
			if err != nil || string(got.Value) != faultDocB {
				t.Fatalf("user:2 = %v, %v; want %s", got, err, faultDocB)
			}
			if got, err := eng.Store().Get([]byte("user:3")); err == nil && got != nil {
				t.Fatalf("user:3 = %q, want absent", got.Value)
			}
		})
		t.Run(name+" flagged commits", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: flagged[name](moveOps(t))}})
			if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); ok {
				t.Fatalf("result data = %q (kind %v), want the move applied", results[0].Data, kind)
			}
			got, err := eng.Store().Get([]byte("user:3"))
			if err != nil || string(got.Value) != faultDocB {
				t.Fatalf("user:3 = %v, %v; want %s", got, err, faultDocB)
			}
		})
	}
}

// TestMVCCEngine_LegacyNonJSONOverwriteReplay pins the replay of an existing,
// unflagged log: a plain non-JSON overwrite of user:1 keeps its unique entry,
// so a later unflagged transaction or batch claiming user:1's old value is
// refused as the committing binary refused it. A command proposed with
// ordered-unique-check that overwrites user:1 with non-JSON bytes itself
// releases the value for a later write of the same set.
func TestMVCCEngine_LegacyNonJSONOverwriteReplay(t *testing.T) {
	legacy := map[string]func(ops [][]byte) []byte{
		"transaction": func(ops [][]byte) []byte { return mustEncode(protocol.EncodeTransaction(nil, ops, nil)) },
		"batch":       func(ops [][]byte) []byte { return mustEncode(protocol.EncodeBatch(ops)) },
	}
	flagged := flaggedUniqueEncoders()
	for name, encode := range legacy {
		t.Run(name+" legacy refused", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			overwrite := mustEncode(protocol.EncodeMVCCPut([]byte("user:1"), []byte("not-json"), 0))
			claim := encode([][]byte{mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocA)})
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: overwrite}, {Index: 11, Cmd: claim}})
			if got, err := eng.Store().Get([]byte("user:1")); err != nil || string(got.Value) != "not-json" {
				t.Fatalf("user:1 = %v, %v; want the non-JSON overwrite", got, err)
			}
			_, kind, ok := protocol.DecodeAppErrorKind(results[1].Data)
			if !ok || kind != protocol.AppErrorConflict {
				t.Fatalf("result data = %q, want a conflict application error", results[1].Data)
			}
			if got, err := eng.Store().Get([]byte("user:3")); err == nil && got != nil {
				t.Fatalf("user:3 = %q, want absent", got.Value)
			}
		})
		t.Run(name+" flagged commits", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			ops := [][]byte{
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:1", "not-json"),
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocA),
			}
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: flagged[name](ops)}})
			if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); ok {
				t.Fatalf("result data = %q (kind %v), want the set applied", results[0].Data, kind)
			}
			got, err := eng.Store().Get([]byte("user:3"))
			if err != nil || string(got.Value) != faultDocA {
				t.Fatalf("user:3 = %v, %v; want %s", got, err, faultDocA)
			}
		})
	}
}

// TestMVCCEngine_OrderedTransactionAfterLegacyNonJSONOverwrite: after a legacy
// plain non-JSON overwrite keeps user:1's stale faultDocA entry, a flagged set
// that moves user:1 to faultDocC and gives faultDocA to user:3 is refused as
// a conflict: the value user:1 holds carries no email, so apply could not
// retract the stale entry and the earlier write must not release it.
func TestMVCCEngine_OrderedTransactionAfterLegacyNonJSONOverwrite(t *testing.T) {
	for name, encode := range flaggedUniqueEncoders() {
		t.Run(name, func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			overwrite := mustEncode(protocol.EncodeMVCCPut([]byte("user:1"), []byte("not-json"), 0))
			set := encode([][]byte{
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:1", faultDocC),
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocA),
			})
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: overwrite}, {Index: 11, Cmd: set}})
			_, kind, ok := protocol.DecodeAppErrorKind(results[1].Data)
			if !ok || kind != protocol.AppErrorConflict {
				t.Fatalf("result data = %q, want a conflict application error", results[1].Data)
			}
			if got, err := eng.Store().Get([]byte("user:1")); err != nil || string(got.Value) != "not-json" {
				t.Fatalf("user:1 = %v, %v; want the non-JSON overwrite", got, err)
			}
			if got, err := eng.Store().Get([]byte("user:3")); err == nil && got != nil {
				t.Fatalf("user:3 = %q, want absent", got.Value)
			}
		})
	}
}

func TestMVCCEngine_BatchMovesUniqueValueBetweenKeys(t *testing.T) {
	encoders := flaggedUniqueEncoders()
	for name, encode := range encoders {
		t.Run(name+" release then claim", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			ops := [][]byte{
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:2", faultDocC),
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocB),
			}
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: encode(ops)}})
			if _, kind, ok := protocol.DecodeAppErrorKind(results[0].Data); ok {
				t.Fatalf("result data = %q (kind %v), want the move applied", results[0].Data, kind)
			}
			got, err := eng.Store().Get([]byte("user:3"))
			if err != nil || string(got.Value) != faultDocB {
				t.Fatalf("user:3 = %v, %v; want %s", got, err, faultDocB)
			}
			res, err := eng.Lookup(context.Background(), service.IndexQueryRequest{IndexName: "by_email", Value: []byte("b@example.com")})
			if err != nil {
				t.Fatalf("lookup b@example.com: %v", err)
			}
			keys, ok := res.([][]byte)
			if !ok || len(keys) != 1 || string(keys[0]) != "user:3" {
				t.Fatalf("lookup b@example.com = %#v, want only user:3", res)
			}
		})
		t.Run(name+" claim before release", func(t *testing.T) {
			eng := newIndexedFaultEngine(t, newMemoryBacked(t), true)
			before := eng.Store().CurrentRevision()
			ops := [][]byte{
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:3", faultDocB),
				mvccOpsCmd(t, protocol.OpMVCCPut, "user:2", faultDocC),
			}
			results := applyMVCCEntries(t, eng, []sm.Entry{{Index: 10, Cmd: encode(ops)}})
			_, kind, ok := protocol.DecodeAppErrorKind(results[0].Data)
			if !ok || kind != protocol.AppErrorConflict {
				t.Fatalf("result data = %q, want a conflict application error", results[0].Data)
			}
			if after := eng.Store().CurrentRevision(); after != before {
				t.Fatalf("revision %d -> %d: a refused write must change nothing", before, after)
			}
		})
	}
}

// A storage fault while staging a write is fatal on every write path: the
// error reaches the caller of Update, typed as the injected fault, rather than
// being folded into a result. Run with and without a secondary index, so the
// fault lands in the index update as well as in the record write.
func TestMVCCEngine_BatchWriteFaultIsFatalOnEveryWritePath(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		for _, tc := range mvccWriteCases(t) {
			name := tc.name
			if indexed {
				name += " indexed"
			}
			t.Run(name, func(t *testing.T) {
				stg := &failingStorage{Storage: newMemoryBacked(t)}
				eng := newIndexedFaultEngine(t, stg, indexed)

				stg.failBatchSet = true
				err := eng.Update(context.Background(), []sm.Entry{tc.entry(10, faultDocC)}, make([]sm.Result, 1))
				stg.failBatchSet = false

				var injected *injectedError
				if !errors.As(err, &injected) {
					t.Fatalf("Update = %v, want the injected batch fault", err)
				}
			})
		}
	}
}

// A read of the key's current value that fails is fatal on every write path,
// unconditional ones included. A guard that took the fault for "absent" would
// overwrite the holder; an unconditional put or delete that took it for "no
// previous value" would leave the previous value's index entries behind on
// this replica alone, while peers that read it retract them.
func TestMVCCEngine_ReadFaultIsFatalOnEveryWritePath(t *testing.T) {
	for _, tc := range mvccWriteCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			stg := &mvccReadFaultStorage{Storage: newMemoryBacked(t)}
			eng := newIndexedFaultEngine(t, stg, true)
			before := eng.Store().CurrentRevision()

			stg.armed = true
			err := eng.Update(context.Background(), []sm.Entry{tc.entry(10, faultDocC)}, make([]sm.Result, 1))
			stg.armed = false

			if !errors.Is(err, errMVCCReadFault) {
				t.Fatalf("Update = %v, want the read fault propagated", err)
			}
			if after := eng.Store().CurrentRevision(); after != before {
				t.Fatalf("revision %d -> %d: a write that faulted must change nothing", before, after)
			}
		})
	}
}

// A transaction whose compare cannot be read is fatal before either branch is
// chosen: deciding the failure branch on a read fault would run writes the
// proposer never asked for.
// A prefix scan leaves out a deleted key and nothing else: a key it could not
// read ends the scan with that error, whether its metadata or its value failed.
func TestMVCCEngine_PrefixQueryReturnsAReadError(t *testing.T) {
	stg := &readFaultStorage{Storage: newMemoryBacked(t)}
	eng := newIndexedFaultEngine(t, stg, false)
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(4, []byte("user:3"), []byte(faultDocC), 0),
		mvccDeleteEntry(5, []byte("user:2")),
	})
	query := &statemachine.PrefixQuery{Prefix: []byte("user:")}
	want := map[string][]byte{"user:1": []byte(faultDocA), "user:3": []byte(faultDocC)}
	scan := func(t *testing.T) {
		t.Helper()
		got, err := eng.Lookup(context.Background(), query)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("Lookup = %q, %v, want %q", got, err, want)
		}
	}
	scan(t)

	kv, err := eng.Store().Get([]byte("user:3"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	for name, key := range map[string][]byte{
		"metadata": mvcc.EncodeMetaKey([]byte("user:3")),
		"value":    mvcc.EncodeDataKey([]byte("user:3"), kv.ModRevision),
	} {
		t.Run(name, func(t *testing.T) {
			stg.failKey = string(key)
			got, err := eng.Lookup(context.Background(), query)
			stg.failKey = ""
			if !errors.Is(err, errReadFault) {
				t.Fatalf("Lookup = %q, %v, want the read fault", got, err)
			}
			scan(t)
		})
	}
}

func TestMVCCEngine_TransactionCompareReadFaultIsFatal(t *testing.T) {
	stg := &mvccReadFaultStorage{Storage: newMemoryBacked(t)}
	eng := newIndexedFaultEngine(t, stg, false)

	compares := [][]byte{mustEncode(protocol.EncodeCompare(
		[]byte("user:2"), byte(service.CompareValue), byte(service.CompareEqual), []byte(faultDocB), 0, 0, 0))}
	failure := [][]byte{mvccOpsCmd(t, protocol.OpMVCCPut, "user:9", faultDocC)}
	entry := sm.Entry{Index: 10, Cmd: mustEncode(protocol.EncodeTransaction(compares, nil, failure))}

	stg.armed = true
	err := eng.Update(context.Background(), []sm.Entry{entry}, make([]sm.Result, 1))
	stg.armed = false

	if !errors.Is(err, errMVCCReadFault) {
		t.Fatalf("Update = %v, want the read fault propagated", err)
	}
	if _, gerr := eng.Store().Get([]byte("user:9")); gerr == nil {
		t.Fatal("the failure branch ran on a compare read fault")
	}
}
