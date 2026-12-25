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

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Compare targets and operators of the transaction compare encoding
// (lock.CompareTarget, lock.CompareResult).
const (
	extTargetVersion byte = 0
	extTargetValue   byte = 3
	extResultEqual   byte = 0
	extResultGreater byte = 1
)

func extCompare(t *testing.T, key, rangeEnd string, target, result byte, value string, version, lease int64) []byte {
	t.Helper()
	var end []byte
	if rangeEnd != "" {
		end = []byte(rangeEnd)
	}
	return mustEncode(protocol.EncodeCompareExt([]byte(key), target, result, []byte(value), version, 0, 0, end, lease))
}

func extOp(t *testing.T, op byte, key, value, rangeEnd string, flags byte) []byte {
	t.Helper()
	var end []byte
	if rangeEnd != "" {
		end = []byte(rangeEnd)
	}
	return protocol.EncodeOpExt(mustEncode(protocol.EncodeOp(op, []byte(key), []byte(value), end, 0)), flags)
}

func applyExtTxn(t *testing.T, eng *MVCCEngine, index uint64, compares, success, failure [][]byte) (sm.Result, *protocol.TxnResult) {
	t.Helper()
	cmd := mustEncode(protocol.EncodeTransactionFlags(compares, success, failure, protocol.CmdFlagTxnExtended))
	results := make([]sm.Result, 1)
	if err := eng.Update(context.Background(), []sm.Entry{{Index: index, Cmd: cmd}}, results); err != nil {
		t.Fatalf("transaction: %v", err)
	}
	r, err := protocol.DecodeTxnResult(results[0].Data)
	if err != nil {
		t.Fatalf("decode transaction result %x: %v", results[0].Data, err)
	}
	return results[0], r
}

// TestMVCC_TxnOneRevision applies one extended entry that decides a range
// compare, runs a nested transaction with a prev_kv delete-range and a put,
// then reads the range: every write lands at one revision, the store
// advances by exactly one, and each op is answered.
func TestMVCC_TxnOneRevision(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(1, []byte("a"), []byte("va"), 0),
		mvccPutEntry(2, []byte("b"), []byte("vb"), 0),
		mvccPutEntry(3, []byte("c"), []byte("vc"), 0),
	})
	before := mvccRevision(t, eng)

	nested := mustEncode(protocol.EncodeNestedTxn(
		[][]byte{extCompare(t, "b", "", extTargetValue, extResultEqual, "vb", 0, 0)},
		[][]byte{
			extOp(t, protocol.OpMVCCDelete, "b", "", "d", protocol.OpFlagPrevKV),
			extOp(t, protocol.OpMVCCPut, "x", "vx", "", 0),
		},
		nil,
	))
	res, r := applyExtTxn(t, eng, 4,
		[][]byte{
			// Every key in [a, d) has a version above 0.
			extCompare(t, "a", "d", extTargetVersion, extResultGreater, "", 0, 0),
			// No key in [a, d) is attached to a lease.
			extCompare(t, "a", "d", protocol.CompareTargetLease, extResultEqual, "", 0, 0),
		},
		[][]byte{
			nested,
			extOp(t, protocol.OpMVCCPut, "a", "va2", "", protocol.OpFlagPrevKV),
			extOp(t, protocol.OpMVCCRange, "a", "", "z", 0),
		},
		nil,
	)

	if !r.Succeeded || len(r.Ops) != 3 {
		t.Fatalf("result = %+v, want the success branch answering 3 ops", r)
	}
	want := before + 1
	if int64(res.Value) != want || mvccRevision(t, eng) != want {
		t.Fatalf("revision = %d (store %d), want one revision %d", res.Value, mvccRevision(t, eng), want)
	}
	inner := r.Ops[0].Txn
	if inner == nil || !inner.Succeeded || len(inner.Ops) != 2 {
		t.Fatalf("nested result = %+v, want its success branch answering 2 ops", inner)
	}
	del := inner.Ops[0]
	if del.Deleted != 2 || len(del.PrevKvs) != 2 || string(del.PrevKvs[0].Key) != "b" || string(del.PrevKvs[1].Key) != "c" || string(del.PrevKvs[1].Value) != "vc" {
		t.Fatalf("delete-range answer = %+v, want b and c deleted with their previous values", del)
	}
	put := r.Ops[1]
	if len(put.PrevKvs) != 1 || string(put.PrevKvs[0].Value) != "va" {
		t.Fatalf("put answer = %+v, want the previous value va", put)
	}
	read := r.Ops[2]
	if read.Count != 2 || len(read.Kvs) != 2 || string(read.Kvs[0].Key) != "a" || string(read.Kvs[1].Key) != "x" {
		t.Fatalf("range answer = %+v, want a and x", read)
	}
	for _, kv := range read.Kvs {
		if kv.ModRevision != want {
			t.Fatalf("%s mod revision = %d, want %d", kv.Key, kv.ModRevision, want)
		}
	}
	if _, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("b")}); err == nil {
		t.Fatal("b still readable after the delete-range")
	}

	// An absent key deletes nothing and leaves the revision where it was.
	res, r = applyExtTxn(t, eng, 5, nil, [][]byte{extOp(t, protocol.OpMVCCDelete, "absent", "", "", protocol.OpFlagPrevKV)}, nil)
	if r.Ops[0].Deleted != 0 || len(r.Ops[0].PrevKvs) != 0 || int64(res.Value) != want || mvccRevision(t, eng) != want {
		t.Fatalf("absent delete = %+v at %d, want nothing deleted at %d", r.Ops[0], res.Value, want)
	}

	// The failure branch runs when a range compare fails on one key, and an
	// empty range compares as one absent key.
	_, r = applyExtTxn(t, eng, 6,
		[][]byte{extCompare(t, "a", "z", extTargetValue, extResultEqual, "va2", 0, 0)},
		nil,
		[][]byte{extOp(t, protocol.OpMVCCRange, "m", "", "n", 0)},
	)
	if r.Succeeded || len(r.Ops) != 1 || r.Ops[0].Count != 0 {
		t.Fatalf("result = %+v, want the failure branch with an empty read", r)
	}
	_, r = applyExtTxn(t, eng, 7,
		[][]byte{extCompare(t, "m", "n", extTargetVersion, extResultEqual, "", 0, 0)},
		nil, nil,
	)
	if !r.Succeeded {
		t.Fatal("an empty range did not compare as an absent key")
	}
}
