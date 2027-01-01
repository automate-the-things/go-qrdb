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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// txnLimitValueSize makes a put of a one-byte key and its value an eighth of
// service.MaxTxnStoredBytes.
const txnLimitValueSize = int(service.MaxTxnStoredBytes/8) - 1

// newTxnLimitEngine is an engine holding a to h, each with a value of
// txnLimitValueSize bytes.
func newTxnLimitEngine(t *testing.T) *MVCCEngine {
	t.Helper()
	eng := newTxnFaultEngine(t, newMemoryBacked(t))
	for i := range 8 {
		applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(uint64(100+i), []byte{byte('a' + i)}, make([]byte, txnLimitValueSize), 0)})
	}
	return eng
}

// keeps is a put of each key that keeps its value.
func keeps(t *testing.T, keys ...string) [][]byte {
	t.Helper()
	ops := make([][]byte, len(keys))
	for i, key := range keys {
		ops[i] = extOp(t, protocol.OpMVCCPut, key, "", "", protocol.OpFlagKeepValue)
	}
	return ops
}

// wantTxnLimit fails the test unless the transaction is refused, as a result
// and not a halt, for crossing which, with nothing written.
func wantTxnLimit(t *testing.T, eng *MVCCEngine, index uint64, ops [][]byte, which protocol.TxnLimit, limit, need int64) {
	t.Helper()
	before := mvccRevision(t, eng)
	ops = append([][]byte{extOp(t, protocol.OpMVCCPut, "written", "", "", 0)}, ops...)
	res, err := runExtTxnRaw(t, eng, index, nil, ops, nil)
	if err != nil {
		t.Fatalf("Update halted on a transaction it must refuse: %v", err)
	}
	gotWhich, gotLimit, gotNeed, ok := protocol.DecodeTxnLimitRefusal(res.Data)
	if !ok {
		t.Fatalf("result of %d bytes (%q...) is not a limit refusal", len(res.Data), res.Data[:min(len(res.Data), 32)])
	}
	if gotWhich != which || gotLimit != limit || gotNeed != need {
		t.Fatalf("refused for %v: %d past %d, want %v: %d past %d", gotWhich, gotNeed, gotLimit, which, need, limit)
	}
	if after := mvccRevision(t, eng); after != before {
		t.Fatalf("revision moved from %d to %d on a refused transaction", before, after)
	}
	assertNotWritten(t, eng, "written")
}

// TestMVCC_TxnKeptValuesAreBounded: the key and value bytes the puts of a
// branch store are bounded once one keeps its value, whether the value kept is
// stored, staged by the same entry or named in a nested transaction. The
// branch that does not run stores nothing and counts nothing.
func TestMVCC_TxnKeptValuesAreBounded(t *testing.T) {
	eng := newTxnLimitEngine(t)
	limit := service.MaxTxnStoredBytes
	all := keeps(t, "a", "b", "c", "d", "e", "f", "g", "h")
	staged := append([][]byte{extOp(t, protocol.OpMVCCPut, "s", string(make([]byte, txnLimitValueSize)), "", 0)},
		keeps(t, "s", "s", "s", "s", "s", "s", "s")...)
	nest := func(success, failure [][]byte) [][]byte {
		return [][]byte{mustEncode(protocol.EncodeNestedTxn(nil, success, failure))}
	}

	index := uint64(200)
	for name, ops := range map[string][][]byte{
		"stored":        all,
		"staged":        staged,
		"nested":        nest(all, nil),
		"across levels": append(keeps(t, "a", "b", "c", "d"), nest(keeps(t, "e", "f", "g", "h"), nil)...),
	} {
		// The put of "written" is its seven key bytes past the limit.
		index++
		wantTxnLimit(t, eng, index, ops, protocol.TxnLimitStoredBytes, limit, limit+int64(len("written")))
		index++
		_, r := applyExtTxn(t, eng, index, nil, ops, nil)
		if !r.Succeeded {
			t.Fatalf("%s: puts of exactly the limit did not run", name)
		}
	}

	index++
	_, r := applyExtTxn(t, eng, index, nil, nest(keeps(t, "a"), append(all, all...)), nil)
	if got := r.Ops[0].Txn.Ops[0].KeptBytes; got != int64(txnLimitValueSize) {
		t.Fatalf("kept bytes = %d, want %d", got, txnLimitValueSize)
	}
	// The refusals halted nothing: the next entry applies.
	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(index+1, []byte("next"), []byte("n"), 0)})
	if _, err := eng.Store().Get([]byte("next")); err != nil {
		t.Fatalf("the entry after the refusals was not applied: %v", err)
	}
}

// TestMVCC_TxnOrderedReadsShareAWorkBound: the keys the sorted reads of one
// entry visit, and the value bytes they read to sort by, are bounded together
// however small the answer each gives.
func TestMVCC_TxnOrderedReadsShareAWorkBound(t *testing.T) {
	repeat := func(op []byte, n int64) [][]byte {
		ops := make([][]byte, n)
		for i := range ops {
			ops[i] = op
		}
		return ops
	}
	first := func(target byte) protocol.ReadOptions {
		return protocol.ReadOptions{SortTarget: target, Descend: true, Limit: 1, KeysOnly: true}
	}

	t.Run("visited keys", func(t *testing.T) {
		const keys = 1024
		eng := newTxnFaultEngine(t, newMemoryBacked(t))
		puts := make([]sm.Entry, keys)
		for i := range puts {
			puts[i] = mvccPutEntry(uint64(100+i), fmt.Appendf(nil, "k%04d", i), []byte("v"), 0)
		}
		applyMVCCEntries(t, eng, puts)
		limit := service.MaxTxnVisitedKeys
		reads := repeat(shapedOp(protocol.OpMVCCRange, "k", "l", first(protocol.ReadSortModRevision)), limit/keys)
		_, r := applyExtTxn(t, eng, 2000, nil, reads, nil)
		wantKeys(t, "the last read within the bound", r.Ops[len(reads)-1], keys, "k1023")
		one := shapedOp(protocol.OpMVCCRange, "k0000", "k0001", first(protocol.ReadSortModRevision))
		wantTxnLimit(t, eng, 2001, append(reads, one), protocol.TxnLimitVisitedKeys, limit, limit+1)
	})

	t.Run("read bytes", func(t *testing.T) {
		eng := newTxnFaultEngine(t, newMemoryBacked(t))
		const size = 1 << 20
		applyMVCCEntries(t, eng, []sm.Entry{
			mvccPutEntry(100, []byte("big"), make([]byte, size), 0),
			mvccPutEntry(101, []byte("tiny"), []byte("v"), 0),
		})
		limit := service.MaxTxnReadBytes
		read := func(target byte) []byte { return shapedOp(protocol.OpMVCCRange, "big", "bih", first(target)) }
		// A value that fills the prefix a sort holds counts twice.
		reads := repeat(read(protocol.ReadSortValue), limit/(2*size))
		_, r := applyExtTxn(t, eng, 200, nil, append(reads, read(protocol.ReadSortVersion)), nil)
		wantKeys(t, "a sort by version, which reads no value", r.Ops[len(reads)], 1, "big")
		tiny := shapedOp(protocol.OpMVCCRange, "tiny", "tinz", first(protocol.ReadSortValue))
		wantTxnLimit(t, eng, 201, append(reads, tiny), protocol.TxnLimitReadBytes, limit, limit+1)
		wantTxnLimit(t, eng, 202, append(reads, keeps(t, "tiny")...), protocol.TxnLimitReadBytes, limit, limit+1)
	})
}
