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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestMVCC_TxnExtendedCountOnlyReadIsNotChargedItsValues proves a read
// carrying count-only read options (protocol.OpFlagReadOptions) answers the count of a range whose values pass the
// reply bound, without refusing the transaction or returning an entry, and
// that the same read without the flag is refused.
func TestMVCC_TxnExtendedCountOnlyReadIsNotChargedItsValues(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	big := bytes.Repeat([]byte("x"), 1<<20)
	entries := make([]sm.Entry, 0, 5)
	for i := 0; i < 5; i++ {
		entries = append(entries, mvccPutEntry(uint64(i+1), []byte{'k', byte('0' + i)}, big, 0))
	}
	applyMVCCEntries(t, eng, entries)

	res, result := applyExtTxn(t, eng, 6, nil,
		[][]byte{
			extOp(t, protocol.OpMVCCPut, "written", "v", "", 0),
			extOp(t, protocol.OpMVCCRange, "k", countOnlyReadOptions(), "l", protocol.OpFlagReadOptions),
		},
		nil,
	)
	if _, _, refused := protocol.DecodeTxnReadRefusal(res.Data); refused {
		t.Fatalf("count-only read refused: %q", res.Data)
	}
	if result == nil || len(result.Ops) != 2 {
		t.Fatalf("result = %+v, want two answers", result)
	}
	if got := result.Ops[1]; got.Count != 5 || len(got.Kvs) != 0 {
		t.Fatalf("count-only answer = count %d, %d kvs; want count 5, no kvs", got.Count, len(got.Kvs))
	}
	if _, err := eng.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte("written")}); err != nil {
		t.Fatalf("the transaction's put was not written: %v", err)
	}

	full, err := runExtTxnRaw(t, eng, 7, nil,
		[][]byte{extOp(t, protocol.OpMVCCRange, "k", "", "l", 0)},
		nil,
	)
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	if _, _, refused := protocol.DecodeTxnReadRefusal(full.Data); !refused {
		t.Fatalf("result %q, want the unflagged read refused at the reply bound", full.Data)
	}
}

// TestMVCC_TxnExtendedCountOnlyGetCountsOneKey proves a count-only read of a
// single key counts it and answers no entry.
func TestMVCC_TxnExtendedCountOnlyGetCountsOneKey(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("a"), []byte("va"), 0)})
	_, result := applyExtTxn(t, eng, 2, nil,
		[][]byte{
			extOp(t, protocol.OpMVCCRange, "a", countOnlyReadOptions(), "", protocol.OpFlagReadOptions),
			extOp(t, protocol.OpMVCCRange, "absent", countOnlyReadOptions(), "", protocol.OpFlagReadOptions),
		},
		nil,
	)
	if result == nil || len(result.Ops) != 2 {
		t.Fatalf("result = %+v, want two answers", result)
	}
	if got := result.Ops[0]; got.Count != 1 || len(got.Kvs) != 0 {
		t.Fatalf("present key = count %d, %d kvs; want count 1, no kvs", got.Count, len(got.Kvs))
	}
	if got := result.Ops[1]; got.Count != 0 || len(got.Kvs) != 0 {
		t.Fatalf("absent key = count %d, %d kvs; want count 0, no kvs", got.Count, len(got.Kvs))
	}
}

// countOnlyReadOptions is the op value of a count-only read.
func countOnlyReadOptions() string {
	return string(protocol.EncodeReadOptions(protocol.ReadOptions{CountOnly: true}))
}
