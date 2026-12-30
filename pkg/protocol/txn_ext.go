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
	"encoding/binary"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// The extended transaction format (SPEC row etcd-txn).
//
// An OpTransaction command whose flag trailer carries CmdFlagTxnExtended is
// the one transaction entry an etcd Txn maps to. It is the same command, with
// the same framing, as every other transaction; the flag says that:
//
//   - an op frame may carry one byte after its lease ID, the op's flags
//     (OpFlagPrevKV);
//   - a compare frame may carry a range end and a lease operand after its
//     mod revision (EncodeCompareExt), so a compare covers [key, range end)
//     and may target the key's lease (CompareTargetLease);
//   - an op of type OpMVCCTxn is a nested transaction, its value the
//     compares and branches of that transaction (EncodeNestedTxn);
//   - an OpMVCCDelete with a range end deletes every live key in
//     [key, range end), and a delete of an absent key deletes nothing;
//   - the apply result is EncodeTxnResult's, one answer per op of the
//     executed branch, nested answers included.
//
// Under the later etcd-txn-read-options gate an op may also carry
// OpFlagReadOptions: its value is then EncodeReadOptions' payload, the read
// options (limit, keys-only, count-only) of an OpMVCCRange and the open
// upper bound of an OpMVCCRange or a ranged OpMVCCDelete. A replica built
// before the flag refuses the op as unknown, so the proposer sets it only
// once that gate is active. The sort and the revision bounds among those
// options (ReadOptions.Ordered) came later still, under etcd-txn-read-sort,
// and are refused the same way by a replica built before them.
//
// The whole entry, nested branches included, takes one revision. A replica
// built before the format would read the trailers as noise, so the proposer
// sets the flag only once the cluster feature gate activated etcd-txn.

// CmdFlagTxnExtended marks an OpTransaction in the extended format above.
const CmdFlagTxnExtended byte = 0x02

// OpMVCCTxn is a nested transaction inside a transaction branch. Its value is
// EncodeNestedTxn's payload; its key, range end and lease ID are empty.
const OpMVCCTxn byte = 13

// OpFlagPrevKV asks a put or delete in an extended transaction to answer with
// the key-values it replaced or removed.
const OpFlagPrevKV byte = 0x01

// OpFlagReadOptions says an OpMVCCRange or OpMVCCDelete op's value is its
// ReadOptions (EncodeReadOptions).
const OpFlagReadOptions byte = 0x02

// OpFlagKeepValue makes an OpMVCCPut keep the value its key holds when the
// put runs, and OpFlagKeepLease the lease: the value at the entry, or the one
// an earlier op of the entry gave the key. The op itself carries no value, or
// no lease. Only a put in the branch that runs is resolved, and one whose key
// is absent then refuses the whole transaction (EncodeTxnKeepRefusal). The
// answer's KeptBytes of a put keeping its value is the bytes it kept. A replica
// built before the flags refuses the op as unknown, so the proposer sets
// them only under the etcd-txn-keep gate.
const (
	OpFlagKeepValue byte = 0x04
	OpFlagKeepLease byte = 0x08
)

// opFlagsKnown is every op flag this build applies.
const opFlagsKnown = OpFlagPrevKV | OpFlagReadOptions | OpFlagKeepValue | OpFlagKeepLease

// ReadOptions are an op's OpFlagReadOptions value. Limit, KeysOnly and
// CountOnly shape an OpMVCCRange's answer: Limit keeps the first Limit keys
// in the read's order, while the answer's count still counts every match.
// SortTarget (a ReadSort constant) and Descend are that order, ascending
// byte order of the keys by default, and keys equal on the target follow in
// ascending order of length and then bytes, either way. The four revision
// bounds, each unset at 0, drop the keys outside them before the limit.
// OpenEnd
// makes a range, or a ranged delete, run from the op's key through the end
// of the keyspace, whatever its range end says. ExcludeSQLite makes a
// ranged delete leave every key a SQLite database owns in place.
// SQLiteNamespace is the database namespace a namespaced store's keys carry
// ("<tenant>/<db>/"), set by the proposer's namespace wrapper and never by
// a client: a key is a SQLite database's when, less that prefix, it is one
// sqlitevfs.DatabaseOfKey owns. It rides only with ExcludeSQLite.
type ReadOptions struct {
	Limit           int64
	KeysOnly        bool
	CountOnly       bool
	OpenEnd         bool
	ExcludeSQLite   bool
	SQLiteNamespace string

	SortTarget        byte
	Descend           bool
	MinModRevision    int64
	MaxModRevision    int64
	MinCreateRevision int64
	MaxCreateRevision int64
}

// The targets a read sorts its keys by (ReadOptions.SortTarget).
const (
	ReadSortKey byte = iota
	ReadSortVersion
	ReadSortCreateRevision
	ReadSortModRevision
	ReadSortValue
)

// Ordered reports whether o carries a sort other than ascending key order,
// or a revision bound: what the etcd-txn-read-sort gate covers.
func (o ReadOptions) Ordered() bool {
	return o.SortTarget != ReadSortKey || o.Descend ||
		o.MinModRevision != 0 || o.MaxModRevision != 0 ||
		o.MinCreateRevision != 0 || o.MaxCreateRevision != 0
}

// Holds reports whether a key with these mod and create revisions lies
// within o's revision bounds.
func (o ReadOptions) Holds(modRevision, createRevision int64) bool {
	return (o.MinModRevision == 0 || modRevision >= o.MinModRevision) &&
		(o.MaxModRevision == 0 || modRevision <= o.MaxModRevision) &&
		(o.MinCreateRevision == 0 || createRevision >= o.MinCreateRevision) &&
		(o.MaxCreateRevision == 0 || createRevision <= o.MaxCreateRevision)
}

// The bits of a ReadOptions payload's first byte.
const (
	readOptKeysOnly      byte = 0x01
	readOptCountOnly     byte = 0x02
	readOptOpenEnd       byte = 0x04
	readOptExcludeSQLite byte = 0x08
	readOptOrdered       byte = 0x10
	readOptsKnown             = readOptKeysOnly | readOptCountOnly | readOptOpenEnd | readOptExcludeSQLite | readOptOrdered
)

// readOptionsLen is a ReadOptions payload's fixed length: the bits and the
// limit. The SQLite namespace, when there is one, follows them.
const readOptionsLen = 1 + 8

// readOrderLen is the length of the sort and bounds that follow the fixed
// part of an ordered read (readOptOrdered): the target, 1 for descending,
// and the four bounds.
const readOrderLen = 1 + 1 + 4*8

// EncodeReadOptions encodes o as an op value: one byte of bits, the limit
// as a little-endian int64, then an ordered read's target, direction and
// revision bounds (mod min and max, create min and max, as the limit is), or
// the SQLite namespace's bytes.
func EncodeReadOptions(o ReadOptions) []byte {
	var bits byte
	if o.KeysOnly {
		bits |= readOptKeysOnly
	}
	if o.CountOnly {
		bits |= readOptCountOnly
	}
	if o.OpenEnd {
		bits |= readOptOpenEnd
	}
	if o.ExcludeSQLite {
		bits |= readOptExcludeSQLite
	}
	if o.Ordered() {
		bits |= readOptOrdered
	}
	out := binary.LittleEndian.AppendUint64([]byte{bits}, uint64(o.Limit))
	if o.Ordered() {
		var descend byte
		if o.Descend {
			descend = 1
		}
		out = append(out, o.SortTarget, descend)
		for _, bound := range []int64{o.MinModRevision, o.MaxModRevision, o.MinCreateRevision, o.MaxCreateRevision} {
			out = binary.LittleEndian.AppendUint64(out, uint64(bound))
		}
	}
	return append(out, o.SQLiteNamespace...)
}

// DecodeReadOptions decodes EncodeReadOptions' payload.
func DecodeReadOptions(v []byte) (ReadOptions, error) {
	if len(v) < readOptionsLen {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: read options length"}
	}
	if v[0]&^readOptsKnown != 0 {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: unknown read options"}
	}
	if v[0]&readOptOrdered != 0 {
		return decodeOrderedReadOptions(v)
	}
	if len(v) > readOptionsLen && v[0]&readOptExcludeSQLite == 0 {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: SQLite namespace without ExcludeSQLite"}
	}
	limit := int64(binary.LittleEndian.Uint64(v[1:]))
	if limit < 0 {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: negative read limit"}
	}
	return ReadOptions{
		Limit:           limit,
		KeysOnly:        v[0]&readOptKeysOnly != 0,
		CountOnly:       v[0]&readOptCountOnly != 0,
		OpenEnd:         v[0]&readOptOpenEnd != 0,
		ExcludeSQLite:   v[0]&readOptExcludeSQLite != 0,
		SQLiteNamespace: string(v[readOptionsLen:]),
	}, nil
}

// decodeOrderedReadOptions decodes the payload of a read that sorts or
// bounds its keys (readOptOrdered), which is never a delete's and so never
// carries the SQLite exclusion.
func decodeOrderedReadOptions(v []byte) (ReadOptions, error) {
	if v[0]&readOptExcludeSQLite != 0 {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: sorted read options with ExcludeSQLite"}
	}
	if len(v) != readOptionsLen+readOrderLen {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: sorted read options length"}
	}
	order := v[readOptionsLen:]
	if order[0] > ReadSortValue || order[1] > 1 {
		return ReadOptions{}, &InvalidCommandError{Reason: "txn: unknown read sort"}
	}
	bits := v[0] &^ readOptOrdered
	ro, err := DecodeReadOptions(append([]byte{bits}, v[1:readOptionsLen]...))
	if err != nil {
		return ReadOptions{}, err
	}
	ro.SortTarget, ro.Descend = order[0], order[1] == 1
	for i, bound := range []*int64{&ro.MinModRevision, &ro.MaxModRevision, &ro.MinCreateRevision, &ro.MaxCreateRevision} {
		*bound = int64(binary.LittleEndian.Uint64(order[2+8*i:]))
	}
	return ro, nil
}

// CompareTargetLease is the compare target naming a key's lease ID, the
// operand carried in the compare's extension (EncodeCompareExt).
const CompareTargetLease byte = 4

// MaxTxnDepth bounds how deep transactions nest in one entry. The decoder and
// the apply path recurse once per level, so a bound keeps a hostile entry from
// costing every replica an unbounded stack.
const MaxTxnDepth = 32

// txnResultExtMarker is set in the first byte of an extended apply result;
// the legacy result's first byte is 0 or 1.
const txnResultExtMarker byte = 0x80

// EncodeOpExt appends the op flags to an encoded op (EncodeOp). Flags of 0
// leave the op as it was.
func EncodeOpExt(op []byte, flags byte) []byte {
	if flags == 0 {
		return op
	}
	return append(op, flags)
}

// EncodeCompareExt encodes a compare (EncodeCompare) with its extension: the
// range end, empty for a single key, and the lease operand of a
// CompareTargetLease compare.
func EncodeCompareExt(key []byte, target, result byte, value []byte, version, createRevision, modRevision int64, rangeEnd []byte, lease int64) ([]byte, error) {
	buf, err := EncodeCompare(key, target, result, value, version, createRevision, modRevision)
	if err != nil {
		return nil, err
	}
	if len(rangeEnd) == 0 && lease == 0 {
		return buf, nil
	}
	if err := CheckUint32Len(len(rangeEnd), "compare range end"); err != nil {
		return nil, err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(rangeEnd)))
	buf = append(buf, rangeEnd...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(lease))
	return buf, nil
}

// EncodeNestedTxn encodes a nested transaction op: an OpMVCCTxn whose value
// holds the nested compares and branches, framed as an OpTransaction's are,
// without the opcode and flag trailer (the nested transaction is applied
// under its entry's flags).
func EncodeNestedTxn(compares, successOps, failureOps [][]byte) ([]byte, error) {
	cmd, err := EncodeTransactionFlags(compares, successOps, failureOps, 0)
	if err != nil {
		return nil, err
	}
	return EncodeOp(OpMVCCTxn, nil, cmd[1:], nil, 0)
}

// decodeOpExt reads an op frame's extension (the bytes DecodeOp left).
func decodeOpExt(rest []byte) (byte, error) {
	switch len(rest) {
	case 0:
		return 0, nil
	case 1:
		if rest[0]&^opFlagsKnown != 0 {
			return 0, &InvalidCommandError{Reason: "txn: unknown op flags"}
		}
		return rest[0], nil
	default:
		return 0, &InvalidCommandError{Reason: "txn: trailing bytes after op"}
	}
}

// decodeCompareExt reads a compare frame's extension (the bytes
// DecodeCompare left) into dc.
func decodeCompareExt(rest []byte, dc *DecodedCompare) error {
	if len(rest) == 0 {
		return nil
	}
	if len(rest) < frameSize {
		return &InvalidCommandError{Reason: "compare: truncated range end length"}
	}
	n, err := decodeLen(binary.LittleEndian.Uint32(rest), len(rest)-frameSize, "compare: range end exceeds data")
	if err != nil {
		return err
	}
	off := frameSize
	end := rest[off : off+n]
	off += n
	if len(rest)-off != 8 {
		return &InvalidCommandError{Reason: "compare: malformed lease operand"}
	}
	if n > 0 {
		dc.RangeEnd = end
	}
	dc.Lease = int64(binary.LittleEndian.Uint64(rest[off:]))
	return nil
}

// applyTxnExt reads the extensions of a decoded extended transaction: the
// compare and op trailers DecodeTransaction collected, and every nested
// transaction, at depth.
func applyTxnExt(dt *DecodedTransaction, compareRests, successRests, failureRests [][]byte, depth int) error {
	for i := range dt.Compares {
		if err := decodeCompareExt(compareRests[i], &dt.Compares[i]); err != nil {
			return err
		}
	}
	for _, branch := range []struct {
		ops   []DecodedOp
		rests [][]byte
	}{{dt.SuccessOps, successRests}, {dt.FailureOps, failureRests}} {
		for i := range branch.ops {
			op := &branch.ops[i]
			flags, err := decodeOpExt(branch.rests[i])
			if err != nil {
				return err
			}
			op.Flags = flags
			if err := checkKeepFlags(op); err != nil {
				return err
			}
			if flags&OpFlagReadOptions != 0 {
				if err := applyReadOptions(op); err != nil {
					return err
				}
			}
			if op.Type != OpMVCCTxn {
				continue
			}
			if depth+1 > MaxTxnDepth {
				return &InvalidCommandError{Reason: "txn: nested too deep"}
			}
			nested, err := decodeTransaction(op.Value, dt.Flags, depth+1)
			if err != nil {
				return err
			}
			op.Txn = &nested
		}
	}
	return nil
}

// checkKeepFlags refuses a keep flag on an op that is not a put, and one
// beside the value or lease it replaces.
func checkKeepFlags(op *DecodedOp) error {
	switch {
	case op.Flags&(OpFlagKeepValue|OpFlagKeepLease) == 0:
		return nil
	case op.Type != OpMVCCPut:
		return &InvalidCommandError{Reason: "txn: keep flag on an op that is not a put"}
	case op.Flags&OpFlagKeepValue != 0 && len(op.Value) != 0:
		return &InvalidCommandError{Reason: "txn: a value on a put that keeps its value"}
	case op.Flags&OpFlagKeepLease != 0 && op.LeaseID != 0:
		return &InvalidCommandError{Reason: "txn: a lease on a put that keeps its lease"}
	}
	return nil
}

// applyReadOptions decodes the ReadOptions value of an op flagged
// OpFlagReadOptions into op.Read. Only a range, or a delete of a range end,
// carries them, and only a range reads a limit, keys-only, count-only, a sort
// or revision bounds.
func applyReadOptions(op *DecodedOp) error {
	switch op.Type {
	case OpMVCCRange, OpMVCCDelete:
	default:
		return &InvalidCommandError{Reason: "txn: read options on a write"}
	}
	ro, err := DecodeReadOptions(op.Value)
	if err != nil {
		return err
	}
	if op.Type == OpMVCCDelete && (ro.Limit != 0 || ro.KeysOnly || ro.CountOnly || ro.Ordered()) {
		return &InvalidCommandError{Reason: "txn: read options on a delete"}
	}
	op.Read = ro
	op.Value = nil
	return nil
}

// TxnResult is an extended transaction's apply result: whether its compares
// held, and one answer per op of the branch that ran.
type TxnResult struct {
	Succeeded bool
	Ops       []TxnOpResult
}

// TxnOpResult is the answer to one op of an extended transaction.
type TxnOpResult struct {
	// Kvs and Count answer a read. A delete's Count is the value bytes it
	// removed.
	Kvs   []*kv.KeyValue
	Count int64
	// KeptBytes is the value bytes a put kept (OpFlagKeepValue).
	KeptBytes int64
	// Matched is the number of keys within the bounds of a read that sorts
	// or bounds its keys (ReadOptions.Ordered), before its limit.
	Matched int64
	// Deleted is the number of keys a delete removed.
	Deleted int64
	// PrevKvs are the key-values a put or delete flagged OpFlagPrevKV
	// replaced or removed.
	PrevKvs []*kv.KeyValue
	// Txn answers a nested transaction.
	Txn *TxnResult
}

// The bits of the byte an op's answer begins with: whether a nested
// transaction's answer follows it, and whether its kept bytes and its matched
// count, each left out when 0, do. Only an op under the etcd-txn-keep or
// etcd-txn-read-sort gate has either count, so every replica that answers or
// reads one knows the bits.
const (
	txnAnswerNested  byte = 0x01
	txnAnswerKept    byte = 0x02
	txnAnswerMatched byte = 0x04
	txnAnswerKnown        = txnAnswerNested | txnAnswerKept | txnAnswerMatched
)

// IsTxnResult reports whether an apply result is EncodeTxnResult's rather
// than EncodeTransactionResult's.
func IsTxnResult(data []byte) bool {
	return len(data) > 0 && data[0]&txnResultExtMarker != 0
}

// EncodeTxnResult encodes an extended transaction's apply result Data.
func EncodeTxnResult(r *TxnResult) ([]byte, error) {
	return appendTxnResult(nil, r)
}

func appendTxnResult(buf []byte, r *TxnResult) ([]byte, error) {
	flag := txnResultExtMarker
	if r.Succeeded {
		flag |= 1
	}
	if err := CheckUint32Len(len(r.Ops), "transaction results"); err != nil {
		return nil, err
	}
	buf = append(buf, flag)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(r.Ops)))
	var err error
	for i := range r.Ops {
		op := &r.Ops[i]
		var has byte
		if op.Txn != nil {
			has |= txnAnswerNested
		}
		if op.KeptBytes != 0 {
			has |= txnAnswerKept
		}
		if op.Matched != 0 {
			has |= txnAnswerMatched
		}
		buf = append(buf, has)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(op.Count))
		if op.KeptBytes != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(op.KeptBytes))
		}
		if op.Matched != 0 {
			buf = binary.LittleEndian.AppendUint64(buf, uint64(op.Matched))
		}
		if buf, err = appendTxnKVs(buf, op.Kvs); err != nil {
			return nil, err
		}
		buf = binary.LittleEndian.AppendUint64(buf, uint64(op.Deleted))
		if buf, err = appendTxnKVs(buf, op.PrevKvs); err != nil {
			return nil, err
		}
		if op.Txn != nil {
			if buf, err = appendTxnResult(buf, op.Txn); err != nil {
				return nil, err
			}
		}
	}
	return buf, nil
}

func appendTxnKVs(buf []byte, kvs []*kv.KeyValue) ([]byte, error) {
	if err := CheckUint32Len(len(kvs), "transaction key-values"); err != nil {
		return nil, err
	}
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(kvs)))
	for _, e := range kvs {
		if err := CheckUint32Len(len(e.Key), "transaction key"); err != nil {
			return nil, err
		}
		if err := CheckUint32Len(len(e.Value), "transaction value"); err != nil {
			return nil, err
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.Key)))
		buf = append(buf, e.Key...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.Value)))
		buf = append(buf, e.Value...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.CreateRevision))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.ModRevision))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.Version))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.LeaseID))
	}
	return buf, nil
}

// DecodeTxnResult decodes the Data EncodeTxnResult produced.
func DecodeTxnResult(data []byte) (*TxnResult, error) {
	r, n, err := decodeTxnResult(data, 0)
	if err != nil {
		return nil, err
	}
	if n != len(data) {
		return nil, &InvalidCommandError{Reason: "txn result: trailing bytes"}
	}
	return r, nil
}

func decodeTxnResult(data []byte, depth int) (*TxnResult, int, error) {
	if depth > MaxTxnDepth {
		return nil, 0, &InvalidCommandError{Reason: "txn result: nested too deep"}
	}
	if len(data) < 1+frameSize || data[0]&txnResultExtMarker == 0 {
		return nil, 0, &InvalidCommandError{Reason: "txn result: missing header"}
	}
	r := &TxnResult{Succeeded: data[0]&1 == 1}
	off := 1
	count, err := decodeCount(binary.LittleEndian.Uint32(data[off:]), len(data)-off-frameSize, "txn result: op")
	if err != nil {
		return nil, 0, err
	}
	off += frameSize
	r.Ops = make([]TxnOpResult, 0, preallocSize(count))
	for i := 0; i < count; i++ {
		if off+1+8 > len(data) {
			return nil, 0, &InvalidCommandError{Reason: "txn result: truncated op"}
		}
		has := data[off]
		if has&^txnAnswerKnown != 0 {
			return nil, 0, &InvalidCommandError{Reason: "txn result: bad nested marker"}
		}
		off++
		op := TxnOpResult{Count: int64(binary.LittleEndian.Uint64(data[off:]))}
		off += 8
		for _, extra := range []struct {
			bit   byte
			count *int64
		}{{txnAnswerKept, &op.KeptBytes}, {txnAnswerMatched, &op.Matched}} {
			if has&extra.bit == 0 {
				continue
			}
			if off+8 > len(data) {
				return nil, 0, &InvalidCommandError{Reason: "txn result: truncated op"}
			}
			*extra.count = int64(binary.LittleEndian.Uint64(data[off:]))
			off += 8
		}
		var n int
		if op.Kvs, n, err = decodeTxnKVs(data[off:]); err != nil {
			return nil, 0, err
		}
		off += n
		if off+8 > len(data) {
			return nil, 0, &InvalidCommandError{Reason: "txn result: truncated deleted count"}
		}
		op.Deleted = int64(binary.LittleEndian.Uint64(data[off:]))
		off += 8
		if op.PrevKvs, n, err = decodeTxnKVs(data[off:]); err != nil {
			return nil, 0, err
		}
		off += n
		if has&txnAnswerNested != 0 {
			if op.Txn, n, err = decodeTxnResult(data[off:], depth+1); err != nil {
				return nil, 0, err
			}
			off += n
		}
		r.Ops = append(r.Ops, op)
	}
	return r, off, nil
}

func decodeTxnKVs(data []byte) ([]*kv.KeyValue, int, error) {
	if len(data) < frameSize {
		return nil, 0, &InvalidCommandError{Reason: "txn result: missing key-value count"}
	}
	count, err := decodeCount(binary.LittleEndian.Uint32(data), len(data)-frameSize, "txn result: key-value")
	if err != nil {
		return nil, 0, err
	}
	off := frameSize
	if count == 0 {
		return nil, off, nil
	}
	kvs := make([]*kv.KeyValue, 0, preallocSize(count))
	for j := 0; j < count; j++ {
		e, n, kerr := decodeTxnReadKV(data[off:])
		if kerr != nil {
			return nil, 0, kerr
		}
		kvs = append(kvs, e)
		off += n
	}
	return kvs, off, nil
}
