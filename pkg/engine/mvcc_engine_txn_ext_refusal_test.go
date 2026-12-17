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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// runExtTxnRaw applies one extended transaction and returns its result and
// Update's error, without requiring the result to be a TxnResult.
func runExtTxnRaw(t *testing.T, eng *MVCCEngine, index uint64, compares, success, failure [][]byte) (sm.Result, error) {
	t.Helper()
	cmd := mustEncode(protocol.EncodeTransactionFlags(compares, success, failure, protocol.CmdFlagTxnExtended))
	results := make([]sm.Result, 1)
	err := eng.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
	return results[0], err
}

// wantExtTxnRefused applies an extended transaction that must be refused:
// Update fails or answers an application error, nothing is written and the
// revision stays where it was.
func wantExtTxnRefused(t *testing.T, eng *MVCCEngine, index uint64, compares, success, failure [][]byte) {
	t.Helper()
	before := mvccRevision(t, eng)
	res, err := runExtTxnRaw(t, eng, index, compares, success, failure)
	if err == nil {
		if _, ok := protocol.DecodeAppError(res.Data); !ok {
			t.Fatalf("result %x is neither an error nor an application error", res.Data)
		}
	}
	if got := mvccRevision(t, eng); got != before {
		t.Fatalf("revision = %d after a refused transaction, want %d", got, before)
	}
	if _, lerr := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("written")}); lerr == nil {
		t.Fatal("a refused transaction wrote its put")
	}
}

func TestMVCC_TxnExtendedRefusals(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("a"), []byte("va"), 0)})
	put := extOp(t, protocol.OpMVCCPut, "written", "v", "", 0)
	index := uint64(2)
	next := func() uint64 { index++; return index }

	cases := map[string]struct {
		compares, success, failure [][]byte
	}{
		"reserved op key": {
			success: [][]byte{put, extOp(t, protocol.OpMVCCPut, "\x00sys", "v", "", 0)},
		},
		"reserved key in a nested transaction": {
			success: [][]byte{put, mustEncode(protocol.EncodeNestedTxn(nil, nil,
				[][]byte{extOp(t, protocol.OpMVCCDelete, "\x00sys", "", "", 0)}))},
		},
		"reserved compare key": {
			compares: [][]byte{extCompare(t, "\x00sys", "", extTargetVersion, extResultEqual, "", 0, 0)},
			success:  [][]byte{put},
		},
		"forged vector compare key": {
			compares: [][]byte{extCompare(t, "__vec:x", "", extTargetVersion, extResultEqual, "", 0, 0)},
			success:  [][]byte{put},
		},
		"forged vector op key": {
			success: [][]byte{put, extOp(t, protocol.OpMVCCPut, "__vec:x", "v", "", 0)},
		},
		"forged vector key in the chosen nested branch": {
			success: [][]byte{put, mustEncode(protocol.EncodeNestedTxn(nil,
				[][]byte{extOp(t, protocol.OpMVCCPut, "__vec:y", "v", "", 0)}, nil))},
		},
		"unknown op type": {
			success: [][]byte{put, extOp(t, 0xEE, "k", "v", "", 0)},
		},
		"put under a lease that does not exist": {
			success: [][]byte{put, protocol.EncodeOpExt(mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("l"), []byte("v"), nil, 999)), 0)},
		},
		"nested transaction op without a transaction": {
			success: [][]byte{put, extOp(t, protocol.OpMVCCTxn, "k", "", "", 0)},
		},
		"failure branch refused when a compare fails": {
			compares: [][]byte{extCompare(t, "a", "", extTargetValue, extResultEqual, "other", 0, 0)},
			success:  [][]byte{put},
			failure:  [][]byte{put, extOp(t, protocol.OpMVCCPut, "\x00sys", "v", "", 0)},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			wantExtTxnRefused(t, eng, next(), c.compares, c.success, c.failure)
		})
	}

	// A refusal leaves the engine usable: the same put alone applies.
	if _, r := applyExtTxn(t, eng, next(), nil, [][]byte{put}, nil); !r.Succeeded {
		t.Fatalf("put after the refusals = %+v", r)
	}
}

// TestMVCC_TxnExtendedZeroRangeEndIsLiteral: a range end of one 0x00 byte
// in an extended entry is applied as the literal bound it is, never widened
// to every key from the op's key on. Entries already in the log apply
// exactly as an older replica applies them; the etcd adapter, not the
// engine, turns etcd's open range end into an explicit bound before the
// entry is proposed.
func TestMVCC_TxnExtendedZeroRangeEndIsLiteral(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("b"), []byte("vb"), 0),
		mvccPutEntry(2, []byte("c"), []byte("vc"), 0),
	})

	// A version compare over [b, "\x00") matches no key, so its version is 0.
	_, r := applyExtTxn(t, eng, 3,
		[][]byte{extCompare(t, "b", "\x00", extTargetVersion, extResultEqual, "", 0, 0)},
		[][]byte{extOp(t, protocol.OpMVCCDelete, "b", "", "\x00", protocol.OpFlagPrevKV)},
		nil)
	if !r.Succeeded {
		t.Fatalf("compare over the literal range [b, 0x00) failed: %+v", r)
	}
	for _, k := range []string{"b", "c"} {
		if _, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(k)}); err != nil {
			t.Fatalf("key %q gone after a delete over the literal range [b, 0x00): %v", k, err)
		}
	}
}

// TestMVCC_TxnExtendedOverlay deletes keys an earlier op in the same
// transaction put or deleted: the plan sees the transaction's own writes.
func TestMVCC_TxnExtendedOverlay(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("va"), 0),
		mvccPutEntry(2, []byte("b"), []byte("vb"), 0),
	})
	before := mvccRevision(t, eng)

	res, r := applyExtTxn(t, eng, 3, nil,
		[][]byte{
			// A key put earlier in the transaction is deleted.
			extOp(t, protocol.OpMVCCPut, "p", "vp", "", 0),
			extOp(t, protocol.OpMVCCDelete, "p", "", "", protocol.OpFlagPrevKV),
			// A key deleted earlier in the transaction deletes nothing.
			extOp(t, protocol.OpMVCCDelete, "p", "", "", 0),
			extOp(t, protocol.OpMVCCDelete, "a", "", "", 0),
			extOp(t, protocol.OpMVCCDelete, "a", "", "", 0),
			// A delete-range sees the transaction's own puts and deletes:
			// q put here, a deleted above, b stored.
			extOp(t, protocol.OpMVCCPut, "q", "vq", "", 0),
			extOp(t, protocol.OpMVCCDelete, "a", "", "z", protocol.OpFlagPrevKV),
			extOp(t, protocol.OpMVCCRange, "a", "", "z", 0),
		},
		nil,
	)
	if !r.Succeeded || len(r.Ops) != 8 {
		t.Fatalf("result = %+v, want the success branch answering 8 ops", r)
	}
	if got := r.Ops[1]; got.Deleted != 1 {
		t.Fatalf("delete of a key put in the transaction = %+v, want 1 deleted", got)
	}
	for _, i := range []int{2, 4} {
		if got := r.Ops[i]; got.Deleted != 0 {
			t.Fatalf("op %d: delete of a key already deleted = %+v, want none", i, got)
		}
	}
	if got := r.Ops[3]; got.Deleted != 1 {
		t.Fatalf("delete of a stored key = %+v, want 1 deleted", got)
	}
	rng := r.Ops[6]
	if rng.Deleted != 2 || len(rng.PrevKvs) != 2 || string(rng.PrevKvs[0].Key) != "b" || string(rng.PrevKvs[1].Key) != "q" || !bytes.Equal(rng.PrevKvs[1].Value, []byte("vq")) {
		t.Fatalf("delete-range = %+v, want b and q deleted", rng)
	}
	if got := r.Ops[7]; got.Count != 0 {
		t.Fatalf("range after the deletes = %+v, want empty", got)
	}
	if want := before + 1; int64(res.Value) != want || mvccRevision(t, eng) != want {
		t.Fatalf("revision = %d (store %d), want %d", res.Value, mvccRevision(t, eng), want)
	}
}

// TestMVCC_TxnExtendedReadBudget refuses a transaction whose reads cross the
// reply bound before anything in it is staged.
func TestMVCC_TxnExtendedReadBudget(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	big := bytes.Repeat([]byte("x"), 1<<20)
	entries := make([]sm.Entry, 0, 5)
	for i := 0; i < 5; i++ {
		entries = append(entries, mvccPutEntry(uint64(i+1), []byte{'k', byte('0' + i)}, big, 0))
	}
	applyMVCCEntries(t, eng, entries)
	before := mvccRevision(t, eng)

	res, err := runExtTxnRaw(t, eng, 6, nil,
		[][]byte{
			extOp(t, protocol.OpMVCCPut, "written", "v", "", 0),
			extOp(t, protocol.OpMVCCRange, "k", "", "l", 0),
		},
		nil,
	)
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	if limit, _, ok := protocol.DecodeTxnReadRefusal(res.Data); !ok || limit != service.MaxReplyBytes {
		t.Fatalf("result %q, want a read refusal at %d", res.Data, service.MaxReplyBytes)
	}
	if got := mvccRevision(t, eng); got != before {
		t.Fatalf("revision = %d, want %d", got, before)
	}
	if _, lerr := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("written")}); lerr == nil {
		t.Fatal("a refused transaction wrote its put")
	}
}

// TestMVCC_TxnExtendedUniqueIndex refuses a transaction whose chosen branch
// would break a unique index, as an application error that writes nothing.
func TestMVCC_TxnExtendedUniqueIndex(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	idxCmd := mustEncode(protocol.EncodeIndexCreateOpts("by_email", "email", protocol.IndexCreateOptions{Unique: true}))
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: idxCmd}}, results); err != nil {
		t.Fatalf("index create: %v", err)
	}
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(2, []byte("user:1"), []byte(`{"email":"a@example.com"}`), 0),
	})

	before := mvccRevision(t, eng)
	res, err := runExtTxnRaw(t, eng, 3, nil,
		[][]byte{
			extOp(t, protocol.OpMVCCPut, "written", "v", "", 0),
			extOp(t, protocol.OpMVCCPut, "user:2", `{"email":"a@example.com"}`, "", 0),
		},
		nil,
	)
	if err != nil {
		t.Fatalf("a unique violation must not fail Update: %v", err)
	}
	if _, ok := protocol.DecodeAppError(res.Data); !ok {
		t.Fatalf("result %x, want an application error", res.Data)
	}
	if got := mvccRevision(t, eng); got != before {
		t.Fatalf("revision = %d, want %d", got, before)
	}
	for _, k := range []string{"written", "user:2"} {
		if _, lerr := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(k)}); lerr == nil {
			t.Fatalf("%s written by a refused transaction", k)
		}
	}
}

// TestMVCC_TxnExtendedRangeSkipsVectorRecords compares and reads a range
// spanning the reserved vector namespace: its records are neither compared
// nor answered.
func TestMVCC_TxnExtendedRangeSkipsVectorRecords(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	results := make([]sm.Result, 1)
	create := mustEncodeVector(protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{Name: "ns", Dimension: 1}))
	if err := eng.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: create}}, results); err != nil {
		t.Fatalf("vector namespace create: %v", err)
	}
	if msg, ok := protocol.DecodeAppError(results[0].Data); ok {
		t.Fatalf("vector namespace create refused: %s", msg)
	}
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(2, []byte("_a"), []byte("v"), 0)})

	_, r := applyExtTxn(t, eng, 3,
		[][]byte{extCompare(t, "_", "a", extTargetValue, extResultEqual, "v", 0, 0)},
		[][]byte{extOp(t, protocol.OpMVCCRange, "_", "", "a", 0)},
		nil,
	)
	if !r.Succeeded || len(r.Ops) != 1 || r.Ops[0].Count != 1 || string(r.Ops[0].Kvs[0].Key) != "_a" {
		t.Fatalf("result = %+v, want the success branch reading _a alone", r)
	}
}

// newTxnFaultEngine opens an MVCC engine over stg holding a and b.
func newTxnFaultEngine(t *testing.T, stg storage.Storage) *MVCCEngine {
	t.Helper()
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("va"), 0),
		mvccPutEntry(2, []byte("b"), []byte("vb"), 0),
	})
	return eng
}

// TestMVCC_TxnExtendedWriteFaultIsFatal fails Update when the storage
// refuses a write the chosen branch stages, at any depth.
func TestMVCC_TxnExtendedWriteFaultIsFatal(t *testing.T) {
	for name, success := range map[string][][]byte{
		"put":            {extOp(t, protocol.OpMVCCPut, "x", "vx", "", 0)},
		"delete":         {extOp(t, protocol.OpMVCCDelete, "a", "", "", 0)},
		"delete-range":   {extOp(t, protocol.OpMVCCDelete, "a", "", "c", protocol.OpFlagPrevKV)},
		"nested put":     {mustEncode(protocol.EncodeNestedTxn(nil, [][]byte{extOp(t, protocol.OpMVCCPut, "x", "vx", "", 0)}, nil))},
		"put after read": {extOp(t, protocol.OpMVCCRange, "a", "", "c", 0), extOp(t, protocol.OpMVCCPut, "x", "vx", "", 0)},
	} {
		t.Run(name, func(t *testing.T) {
			stg := &failingStorage{Storage: newMemoryBacked(t)}
			eng := newTxnFaultEngine(t, stg)
			before := mvccRevision(t, eng)

			stg.failBatchSet, stg.failBatchDelete = true, true
			_, err := runExtTxnRaw(t, eng, 10, nil, success, nil)
			stg.failBatchSet, stg.failBatchDelete = false, false

			var injected *injectedError
			if !errors.As(err, &injected) {
				t.Fatalf("Update = %v, want the injected write fault", err)
			}
			if got := mvccRevision(t, eng); got != before {
				t.Fatalf("revision = %d after a write fault, want %d", got, before)
			}
		})
	}
}

// TestMVCC_TxnExtendedReadFaultIsFatal fails Update when a read the
// transaction's plan depends on fails, before anything is staged.
func TestMVCC_TxnExtendedReadFaultIsFatal(t *testing.T) {
	cases := map[string]struct {
		compares, success [][]byte
	}{
		"compare": {
			compares: [][]byte{extCompare(t, "a", "", extTargetValue, extResultEqual, "va", 0, 0)},
		},
		"range compare": {
			compares: [][]byte{extCompare(t, "a", "c", extTargetVersion, extResultGreater, "", 0, 0)},
		},
		"nested compare": {
			success: [][]byte{mustEncode(protocol.EncodeNestedTxn(
				[][]byte{extCompare(t, "a", "", extTargetValue, extResultEqual, "va", 0, 0)}, nil, nil))},
		},
		"delete": {
			success: [][]byte{extOp(t, protocol.OpMVCCDelete, "a", "", "", 0)},
		},
		"delete-range": {
			success: [][]byte{extOp(t, protocol.OpMVCCDelete, "a", "", "c", 0)},
		},
		"range": {
			success: [][]byte{extOp(t, protocol.OpMVCCRange, "a", "", "c", 0)},
		},
		"prev_kv put": {
			success: [][]byte{extOp(t, protocol.OpMVCCPut, "a", "va2", "", protocol.OpFlagPrevKV)},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			stg := &mvccReadFaultStorage{Storage: newMemoryBacked(t)}
			eng := newTxnFaultEngine(t, stg)

			stg.armed = true
			_, err := runExtTxnRaw(t, eng, 10, c.compares, c.success, nil)
			stg.armed = false

			if !errors.Is(err, errMVCCReadFault) {
				t.Fatalf("Update = %v, want the read fault propagated", err)
			}
		})
	}
}

// TestMVCC_LegacyTxnRefusals refuses a legacy transaction naming a reserved
// compare key, an op this engine cannot run or a lease that does not exist,
// writing nothing.
func TestMVCC_LegacyTxnRefusals(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("a"), []byte("va"), 0)})

	put := mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("written"), []byte("v"), nil, 0))
	cases := map[string]struct {
		compares, success [][]byte
	}{
		"reserved compare key": {
			compares: [][]byte{mustEncode(protocol.EncodeCompare([]byte("\x00sys"), byte(service.CompareVersion), byte(service.CompareEqual), nil, 0, 0, 0))},
			success:  [][]byte{put},
		},
		"reserved op key": {
			success: [][]byte{put, mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("\x00sys"), []byte("v"), nil, 0))},
		},
		"unknown op type": {
			success: [][]byte{put, mustEncode(protocol.EncodeOp(0xEE, []byte("k"), []byte("v"), nil, 0))},
		},
		"put under a lease that does not exist": {
			success: [][]byte{put, mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("l"), []byte("v"), nil, 999))},
		},
	}
	index := uint64(1)
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			index++
			before := mvccRevision(t, eng)
			results := make([]sm.Result, 1)
			cmd := mustEncode(protocol.EncodeTransaction(c.compares, c.success, nil))
			err := eng.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results)
			if err == nil {
				if _, ok := protocol.DecodeAppError(results[0].Data); !ok {
					t.Fatalf("result %x is neither an error nor an application error", results[0].Data)
				}
			}
			if got := mvccRevision(t, eng); got != before {
				t.Fatalf("revision = %d, want %d", got, before)
			}
			if _, lerr := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("written")}); lerr == nil {
				t.Fatal("a refused transaction wrote its put")
			}
		})
	}
}
