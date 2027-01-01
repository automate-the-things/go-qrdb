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

package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// decodeExtTxn encodes an extended transaction and decodes it again.
func decodeExtTxn(t *testing.T, compares, success, failure [][]byte) (DecodedTransaction, error) {
	t.Helper()
	cmd, err := EncodeTransactionFlags(compares, success, failure, CmdFlagTxnExtended)
	if err != nil {
		t.Fatalf("EncodeTransactionFlags: %v", err)
	}
	return DecodeTransaction(cmd[1:])
}

// wantInvalid fails unless err is an InvalidCommandError whose reason
// contains want.
func wantInvalid(t *testing.T, err error, want string) {
	t.Helper()
	var ice *InvalidCommandError
	if !errors.As(err, &ice) {
		t.Fatalf("error = %v, want InvalidCommandError %q", err, want)
	}
	if !strings.Contains(ice.Reason, want) {
		t.Fatalf("reason = %q, want it to contain %q", ice.Reason, want)
	}
}

func TestTxnExt_RoundTripCompareOpAndNestedExtensions(t *testing.T) {
	ranged := mustEncode(EncodeCompareExt([]byte("a"), CompareTargetVersion, 0, nil, 3, 0, 0, []byte("b"), 0))
	leased := mustEncode(EncodeCompareExt([]byte("k"), CompareTargetLease, 0, nil, 0, 0, 0, nil, 42))
	plain := mustEncode(EncodeCompareExt([]byte("p"), CompareTargetValue, 0, []byte("v"), 0, 0, 0, nil, 0))
	if !bytes.Equal(plain, mustEncode(EncodeCompare([]byte("p"), CompareTargetValue, 0, []byte("v"), 0, 0, 0))) {
		t.Fatal("EncodeCompareExt without extension differs from EncodeCompare")
	}

	put := mustEncode(EncodeOp(OpMVCCPut, []byte("k"), []byte("v"), nil, 0))
	if got := EncodeOpExt(put, 0); !bytes.Equal(got, put) {
		t.Fatal("EncodeOpExt with no flags changed the op")
	}
	prevPut := EncodeOpExt(append([]byte(nil), put...), OpFlagPrevKV)
	del := EncodeOpExt(mustEncode(EncodeOp(OpMVCCDelete, []byte("a"), nil, []byte("z"), 0)), OpFlagPrevKV)
	nestedCmp := mustEncode(EncodeCompareExt([]byte("n"), CompareTargetVersion, 0, nil, 0, 0, 0, []byte("o"), 0))
	nested := mustEncode(EncodeNestedTxn([][]byte{nestedCmp}, [][]byte{prevPut}, [][]byte{put}))

	dt, err := decodeExtTxn(t, [][]byte{ranged, leased, plain}, [][]byte{prevPut, nested}, [][]byte{del})
	if err != nil {
		t.Fatalf("DecodeTransaction: %v", err)
	}
	if dt.Flags&CmdFlagTxnExtended == 0 {
		t.Fatalf("flags = %#x, want extended", dt.Flags)
	}
	if string(dt.Compares[0].RangeEnd) != "b" || dt.Compares[0].Lease != 0 {
		t.Fatalf("ranged compare = %+v", dt.Compares[0])
	}
	if dt.Compares[1].RangeEnd != nil || dt.Compares[1].Lease != 42 || dt.Compares[1].Target != CompareTargetLease {
		t.Fatalf("lease compare = %+v", dt.Compares[1])
	}
	if dt.Compares[2].RangeEnd != nil || dt.Compares[2].Lease != 0 {
		t.Fatalf("plain compare = %+v", dt.Compares[2])
	}
	if dt.SuccessOps[0].Flags != OpFlagPrevKV || dt.SuccessOps[0].Txn != nil {
		t.Fatalf("success op 0 = %+v", dt.SuccessOps[0])
	}
	n := dt.SuccessOps[1]
	if n.Type != OpMVCCTxn || n.Txn == nil {
		t.Fatalf("success op 1 = %+v, want a nested transaction", n)
	}
	if n.Txn.Flags != dt.Flags {
		t.Fatalf("nested flags = %#x, want the entry's %#x", n.Txn.Flags, dt.Flags)
	}
	if string(n.Txn.Compares[0].RangeEnd) != "o" {
		t.Fatalf("nested compare = %+v", n.Txn.Compares[0])
	}
	if n.Txn.SuccessOps[0].Flags != OpFlagPrevKV || n.Txn.FailureOps[0].Flags != 0 {
		t.Fatalf("nested ops = %+v / %+v", n.Txn.SuccessOps[0], n.Txn.FailureOps[0])
	}
	if dt.FailureOps[0].Flags != OpFlagPrevKV || string(dt.FailureOps[0].RangeEnd) != "z" {
		t.Fatalf("failure op = %+v", dt.FailureOps[0])
	}
}

func TestEncodeCompareExt_KeyOverTheCapRefused(t *testing.T) {
	key := make([]byte, MaxClientKeyLength+1)
	_, err := EncodeCompareExt(key, CompareTargetVersion, 0, nil, 0, 0, 0, []byte("z"), 0)
	var ktl *KeyTooLongError
	if !errors.As(err, &ktl) {
		t.Fatalf("want *KeyTooLongError, got %T: %v", err, err)
	}
}

func TestTxnExt_LegacyTransactionIgnoresExtensions(t *testing.T) {
	put := EncodeOpExt(mustEncode(EncodeOp(OpMVCCPut, []byte("k"), []byte("v"), nil, 0)), 0x7f)
	cmp := mustEncode(EncodeCompareExt([]byte("k"), CompareTargetVersion, 0, nil, 0, 0, 0, []byte("z"), 9))
	cmd, err := EncodeTransactionFlags([][]byte{cmp}, [][]byte{put}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	dt, err := DecodeTransaction(cmd[1:])
	if err != nil {
		t.Fatalf("legacy transaction with trailing frame bytes: %v", err)
	}
	if dt.SuccessOps[0].Flags != 0 || dt.Compares[0].RangeEnd != nil || dt.Compares[0].Lease != 0 {
		t.Fatalf("legacy transaction read extensions: %+v %+v", dt.SuccessOps[0], dt.Compares[0])
	}
}

func TestTxnExt_DecodeRefusesMalformedOpExtension(t *testing.T) {
	put := mustEncode(EncodeOp(OpMVCCPut, []byte("k"), []byte("v"), nil, 0))
	for _, tc := range []struct {
		name string
		ext  []byte
		want string
	}{
		{"unknown flag", []byte{0x10}, "unknown op flags"},
		{"a value on a put that keeps it", []byte{OpFlagKeepValue}, "a value on a put that keeps its value"},
		{"read options on a put", []byte{OpFlagReadOptions}, "read options on a write"},
		{"two bytes", []byte{OpFlagPrevKV, 0}, "trailing bytes after op"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := append(append([]byte(nil), put...), tc.ext...)
			_, err := decodeExtTxn(t, nil, [][]byte{op}, nil)
			wantInvalid(t, err, tc.want)
			_, err = decodeExtTxn(t, nil, nil, [][]byte{op})
			wantInvalid(t, err, tc.want)
		})
	}
}

func TestTxnExt_DecodeRefusesMalformedCompareExtension(t *testing.T) {
	base := mustEncode(EncodeCompare([]byte("k"), CompareTargetVersion, 0, nil, 0, 0, 0))
	u32 := func(n uint32) []byte { return binary.LittleEndian.AppendUint32(nil, n) }
	for _, tc := range []struct {
		name string
		ext  []byte
		want string
	}{
		{"truncated length", []byte{1, 2}, "truncated range end length"},
		{"range end exceeds data", u32(100), "range end exceeds data"},
		{"short lease", append(u32(1), 'z', 0, 0, 0, 0), "malformed lease operand"},
		{"no lease", u32(0), "malformed lease operand"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmp := append(append([]byte(nil), base...), tc.ext...)
			_, err := decodeExtTxn(t, [][]byte{cmp}, nil, nil)
			wantInvalid(t, err, tc.want)
		})
	}
}

// nestTxn wraps an empty transaction in levels nested transaction ops.
func nestTxn(t *testing.T, levels int) []byte {
	t.Helper()
	op := mustEncode(EncodeNestedTxn(nil, nil, nil))
	for i := 1; i < levels; i++ {
		op = mustEncode(EncodeNestedTxn(nil, [][]byte{op}, nil))
	}
	return op
}

func TestTxnExt_NestingDepthBound(t *testing.T) {
	dt, err := decodeExtTxn(t, nil, [][]byte{nestTxn(t, MaxTxnDepth)}, nil)
	if err != nil {
		t.Fatalf("%d levels: %v", MaxTxnDepth, err)
	}
	depth := 0
	for cur := &dt; len(cur.SuccessOps) > 0; cur = cur.SuccessOps[0].Txn {
		depth++
	}
	if depth != MaxTxnDepth {
		t.Fatalf("decoded depth = %d, want %d", depth, MaxTxnDepth)
	}
	_, err = decodeExtTxn(t, nil, nil, [][]byte{nestTxn(t, MaxTxnDepth+1)})
	wantInvalid(t, err, "nested too deep")
}

func TestTxnExt_DecodeRefusesMalformedNestedTxn(t *testing.T) {
	empty, err := EncodeTransactionFlags(nil, nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	trailing := mustEncode(EncodeOp(OpMVCCTxn, nil, append(append([]byte(nil), empty[1:]...), 0xEE), nil, 0))
	_, err = decodeExtTxn(t, nil, [][]byte{trailing}, nil)
	wantInvalid(t, err, "trailing bytes after nested transaction")

	truncated := mustEncode(EncodeOp(OpMVCCTxn, nil, []byte{1}, nil, 0))
	_, err = decodeExtTxn(t, nil, [][]byte{truncated}, nil)
	wantInvalid(t, err, "txn:")
}

func testTxnResult() *TxnResult {
	kvA := &kv.KeyValue{Key: []byte("a"), Value: []byte("1"), CreateRevision: 2, ModRevision: 3, Version: 2, LeaseID: 7}
	kvB := &kv.KeyValue{Key: []byte("b"), Value: nil, CreateRevision: 4, ModRevision: 4, Version: 1}
	return &TxnResult{
		Succeeded: true,
		Ops: []TxnOpResult{
			{Kvs: []*kv.KeyValue{kvA, kvB}, Count: 2},
			{Deleted: 1, PrevKvs: []*kv.KeyValue{kvA}},
			{Txn: &TxnResult{Succeeded: false, Ops: []TxnOpResult{{PrevKvs: []*kv.KeyValue{kvB}}}}},
		},
	}
}

func TestTxnResult_RoundTrip(t *testing.T) {
	want := testTxnResult()
	data, err := EncodeTxnResult(want)
	if err != nil {
		t.Fatal(err)
	}
	if !IsTxnResult(data) {
		t.Fatal("IsTxnResult = false for EncodeTxnResult output")
	}
	got, err := DecodeTxnResult(data)
	if err != nil {
		t.Fatalf("DecodeTxnResult: %v", err)
	}
	if !got.Succeeded || len(got.Ops) != 3 {
		t.Fatalf("result = %+v", got)
	}
	if got.Ops[0].Count != 2 || len(got.Ops[0].Kvs) != 2 || got.Ops[0].PrevKvs != nil || got.Ops[0].Txn != nil {
		t.Fatalf("op 0 = %+v", got.Ops[0])
	}
	a := got.Ops[0].Kvs[0]
	if string(a.Key) != "a" || string(a.Value) != "1" || a.CreateRevision != 2 || a.ModRevision != 3 || a.Version != 2 || a.LeaseID != 7 {
		t.Fatalf("kv a = %+v", a)
	}
	if got.Ops[1].Deleted != 1 || len(got.Ops[1].PrevKvs) != 1 || got.Ops[1].Kvs != nil {
		t.Fatalf("op 1 = %+v", got.Ops[1])
	}
	nested := got.Ops[2].Txn
	if nested == nil || nested.Succeeded || len(nested.Ops) != 1 || string(nested.Ops[0].PrevKvs[0].Key) != "b" {
		t.Fatalf("op 2 nested = %+v", nested)
	}

	empty, err := EncodeTxnResult(&TxnResult{})
	if err != nil {
		t.Fatal(err)
	}
	if r, err := DecodeTxnResult(empty); err != nil || r.Succeeded || len(r.Ops) != 0 {
		t.Fatalf("empty result = %+v, %v", r, err)
	}
}

// A put's kept bytes and a bounded read's matched count travel in fields of
// their own, together or alone, and never appear as a count of keys read or
// deleted.
func TestTxnResult_RoundTripsKeptBytesAndMatched(t *testing.T) {
	want := []TxnOpResult{
		{KeptBytes: 1 << 40},
		{Count: 9, Matched: 4},
		{Count: 1, Deleted: 2, KeptBytes: 3, Matched: 5, Txn: &TxnResult{Ops: []TxnOpResult{{KeptBytes: 6}}}},
		{Count: 7, Deleted: 8},
	}
	data, err := EncodeTxnResult(&TxnResult{Ops: want})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeTxnResult(data)
	if err != nil {
		t.Fatalf("DecodeTxnResult: %v", err)
	}
	for i, w := range want {
		g := got.Ops[i]
		if g.Count != w.Count || g.Deleted != w.Deleted || g.KeptBytes != w.KeptBytes || g.Matched != w.Matched {
			t.Errorf("op %d = %+v, want %+v", i, g, w)
		}
	}
	if n := got.Ops[2].Txn; n == nil || n.Ops[0].KeptBytes != 6 {
		t.Errorf("nested answer = %+v, want its put to keep 6 bytes", n)
	}
}

func TestIsTxnResult_LegacyAndEmpty(t *testing.T) {
	if IsTxnResult(nil) {
		t.Fatal("IsTxnResult(nil) = true")
	}
	legacy, err := EncodeTransactionResult(true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if IsTxnResult(legacy) {
		t.Fatal("IsTxnResult = true for a legacy transaction result")
	}
}

func TestDecodeTxnResult_RefusesMalformed(t *testing.T) {
	valid, err := EncodeTxnResult(&TxnResult{Ops: []TxnOpResult{{}}})
	if err != nil {
		t.Fatal(err)
	}
	u32 := func(n uint32) []byte { return binary.LittleEndian.AppendUint32(nil, n) }
	u64 := make([]byte, 8)
	header := append([]byte{txnResultExtMarker}, u32(1)...)
	opHead := append(append(append([]byte(nil), header...), 0), u64...)
	badNested := append([]byte(nil), valid...)
	badNested[5] = 8
	nestedMissing := append([]byte(nil), valid...)
	nestedMissing[5] = 1

	deep := &TxnResult{}
	for i := 0; i <= MaxTxnDepth; i++ {
		deep = &TxnResult{Ops: []TxnOpResult{{Txn: deep}}}
	}
	deepData, err := EncodeTxnResult(deep)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		{"empty", nil, "missing header"},
		{"no marker", []byte{1, 0, 0, 0, 0}, "missing header"},
		{"op count exceeds data", append([]byte{txnResultExtMarker}, u32(1<<30)...), "txn result: op"},
		{"truncated op", append(append([]byte(nil), header...), 0, 0, 0, 0, 0), "truncated op"},
		{"missing kvs", opHead, "missing key-value count"},
		{"kv count exceeds data", append(append([]byte(nil), opHead...), u32(1<<30)...), "txn result: key-value"},
		{"bad kv", append(append(append([]byte(nil), opHead...), u32(1)...), 0xff), ""},
		{"truncated deleted", append(append([]byte(nil), opHead...), u32(0)...), "truncated deleted count"},
		{"missing prev kvs", append(append(append([]byte(nil), opHead...), u32(0)...), u64...), "missing key-value count"},
		{"bad nested marker", badNested, "bad nested marker"},
		{"truncated kept bytes", append(append([]byte(nil), header...), 2, 0, 0, 0, 0, 0, 0, 0, 0, 1), "txn result:"},
		{"truncated matched count", append(append([]byte(nil), header...), 4, 0, 0, 0, 0, 0, 0, 0, 0, 1), "txn result:"},
		{"nested missing", nestedMissing, "missing header"},
		{"trailing bytes", append(append([]byte(nil), valid...), 0), "trailing bytes"},
		{"nested too deep", deepData, "nested too deep"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := DecodeTxnResult(tc.data)
			if err == nil {
				t.Fatalf("decoded %+v, want an error", r)
			}
			if tc.want != "" {
				wantInvalid(t, err, tc.want)
			}
		})
	}
}

// TestTxnExt_ReadOptions round-trips a read's options through an extended
// entry and pins the payloads the decoder refuses.
func TestTxnExt_ReadOptions(t *testing.T) {
	ro := ReadOptions{Limit: 7, KeysOnly: true, CountOnly: true, OpenEnd: true}
	rng := EncodeOpExt(mustEncode(EncodeOp(OpMVCCRange, []byte("a"), EncodeReadOptions(ro), []byte{0}, 0)), OpFlagReadOptions)
	del := EncodeOpExt(mustEncode(EncodeOp(OpMVCCDelete, []byte("b"), EncodeReadOptions(ReadOptions{OpenEnd: true}), []byte{0}, 0)), OpFlagReadOptions|OpFlagPrevKV)
	dt, err := decodeExtTxn(t, nil, [][]byte{rng}, [][]byte{del})
	if err != nil {
		t.Fatalf("DecodeTransaction: %v", err)
	}
	if got := dt.SuccessOps[0]; got.Read != ro || got.Value != nil || got.Flags != OpFlagReadOptions {
		t.Fatalf("range = %+v, want read options %+v and no value", got, ro)
	}
	if got := dt.FailureOps[0]; got.Read != (ReadOptions{OpenEnd: true}) || got.Flags != OpFlagReadOptions|OpFlagPrevKV {
		t.Fatalf("delete = %+v, want an open end with prev_kv", got)
	}

	negative := binary.LittleEndian.AppendUint64([]byte{0}, ^uint64(0))
	for _, tc := range []struct {
		name string
		typ  byte
		val  []byte
		want string
	}{
		{"short payload", OpMVCCRange, []byte{1}, "read options length"},
		{"unknown option", OpMVCCRange, binary.LittleEndian.AppendUint64([]byte{0x20}, 0), "unknown read options"},
		{"negative limit", OpMVCCRange, negative, "negative read limit"},
		{"limit on a delete", OpMVCCDelete, EncodeReadOptions(ReadOptions{Limit: 1}), "read options on a delete"},
		{"keys only on a delete", OpMVCCDelete, EncodeReadOptions(ReadOptions{KeysOnly: true}), "read options on a delete"},
		{"options on a put", OpMVCCPut, EncodeReadOptions(ReadOptions{}), "read options on a write"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := EncodeOpExt(mustEncode(EncodeOp(tc.typ, []byte("k"), tc.val, nil, 0)), OpFlagReadOptions)
			_, err := decodeExtTxn(t, nil, [][]byte{op}, nil)
			wantInvalid(t, err, tc.want)
		})
	}
}

// TestReadOptions_Ordered round-trips a read's sort and revision bounds, pins
// that options without them encode as before, and the payloads the decoder
// refuses.
func TestReadOptions_Ordered(t *testing.T) {
	for _, want := range []ReadOptions{
		{Descend: true},
		{SortTarget: ReadSortValue, Limit: 3, KeysOnly: true, OpenEnd: true},
		{MinModRevision: 1, MaxModRevision: 2, MinCreateRevision: 3, MaxCreateRevision: 4},
		{SortTarget: ReadSortVersion, Descend: true, MaxCreateRevision: 9},
	} {
		enc := EncodeReadOptions(want)
		got, err := DecodeReadOptions(enc)
		if err != nil || got != want || !got.Ordered() {
			t.Fatalf("round trip = %+v, %v; want %+v", got, err, want)
		}
		if len(enc) != readOptionsLen+readOrderLen {
			t.Fatalf("%+v takes %d bytes, want %d", want, len(enc), readOptionsLen+readOrderLen)
		}
	}
	if plain := (ReadOptions{Limit: 3, KeysOnly: true}); plain.Ordered() || len(EncodeReadOptions(plain)) != readOptionsLen {
		t.Fatal("options without a sort or bounds are encoded as ordered")
	}

	valid := EncodeReadOptions(ReadOptions{SortTarget: ReadSortValue, Descend: true})
	with := func(i int, b byte) []byte {
		v := append([]byte(nil), valid...)
		v[i] = b
		return v
	}
	for name, tc := range map[string]struct {
		val  []byte
		want string
	}{
		"short":          {valid[:len(valid)-1], "sorted read options length"},
		"long":           {append(append([]byte(nil), valid...), 0), "sorted read options length"},
		"unknown target": {with(readOptionsLen, ReadSortValue+1), "unknown read sort"},
		"bad direction":  {with(readOptionsLen+1, 2), "unknown read sort"},
		"negative limit": {with(readOptionsLen-1, 0x80), "negative read limit"},
		"with SQLite":    {with(0, valid[0]|readOptExcludeSQLite), "sorted read options with ExcludeSQLite"},
	} {
		_, err := DecodeReadOptions(tc.val)
		if err == nil {
			t.Fatalf("%s: decoded", name)
		}
		wantInvalid(t, err, tc.want)
	}
	del := EncodeOpExt(mustEncode(EncodeOp(OpMVCCDelete, []byte("k"), valid, []byte("z"), 0)), OpFlagReadOptions)
	_, err := decodeExtTxn(t, nil, [][]byte{del}, nil)
	wantInvalid(t, err, "read options on a delete")
}

// TestReadOptions_Holds pins the revision bounds as inclusive, zero as unset.
func TestReadOptions_Holds(t *testing.T) {
	for _, tc := range []struct {
		ro          ReadOptions
		mod, create int64
		want        bool
	}{
		{ReadOptions{}, 5, 3, true},
		{ReadOptions{MinModRevision: 5, MaxModRevision: 5, MinCreateRevision: 3, MaxCreateRevision: 3}, 5, 3, true},
		{ReadOptions{MinModRevision: 6}, 5, 3, false},
		{ReadOptions{MaxModRevision: 4}, 5, 3, false},
		{ReadOptions{MinCreateRevision: 4}, 5, 3, false},
		{ReadOptions{MaxCreateRevision: 2}, 5, 3, false},
	} {
		if got := tc.ro.Holds(tc.mod, tc.create); got != tc.want {
			t.Errorf("%+v holds mod %d create %d = %v, want %v", tc.ro, tc.mod, tc.create, got, tc.want)
		}
	}
}

// TestReadOptions_SQLiteNamespace round-trips a delete's SQLite namespace and
// pins that a namespace without ExcludeSQLite is refused.
func TestReadOptions_SQLiteNamespace(t *testing.T) {
	want := ReadOptions{ExcludeSQLite: true, SQLiteNamespace: "t1/db/"}
	got, err := DecodeReadOptions(EncodeReadOptions(want))
	if err != nil || got != want {
		t.Fatalf("round trip = %+v, %v; want %+v", got, err, want)
	}
	bad := append(EncodeReadOptions(ReadOptions{OpenEnd: true}), "t1/db/"...)
	_, err = DecodeReadOptions(bad)
	wantInvalid(t, err, "SQLite namespace without ExcludeSQLite")
}
