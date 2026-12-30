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

package service

// MaxTransactionCommandBytes is the largest transaction command proposed: the
// size of one Raft log entry (go-quicraft's proto.MaxEntrySize).
const MaxTransactionCommandBytes = 8 << 20

// The fixed bounds of applying one transaction entry, nested transactions
// included. Every replica decides them alike from the entry and the state, so
// they are constants, as MaxReplyBytes is: a replica with another value would
// diverge.
const (
	// MaxTxnStoredBytes bounds the key and value bytes the puts of the
	// branch that runs store once one of them keeps its value: a put that
	// keeps a value carries none in the entry, so the entry's size does not
	// bound what it stores again. It is also the most a transaction's kept
	// values can take a tenant past its storage quota.
	MaxTxnStoredBytes int64 = 8 << 20
	// MaxTxnVisitedKeys bounds the keys the sorted and bounded reads and
	// the keeping puts of an entry visit together.
	MaxTxnVisitedKeys int64 = 1 << 18
	// MaxTxnReadBytes bounds the value bytes those visits read. A value a
	// sort may have to read twice counts twice.
	MaxTxnReadBytes int64 = 64 << 20
)

// The bytes the encoded command spends on each compare and op beyond its key,
// range end and value: the frame length, then the fixed fields
// protocol.EncodeCompare and protocol.EncodeOp always write.
const (
	txnCompareFixedBytes = 4 + 34
	txnOpFixedBytes      = 4 + 21
)

// TransactionExceedsEntry reports whether the command of a transaction cannot
// fit in one log entry (MaxTransactionCommandBytes), without encoding it. It
// counts the key, range end and value bytes and the fixed bytes of every
// compare and op, those of nested transactions included, against one budget.
// The encoding carries every byte counted, so a transaction that fits is
// never refused; the few bytes it adds on top (read options, flags) are
// left to the proposal's own check. It stops once the budget is spent, so no
// sum overflows however many ops share one long range end in memory.
func TransactionExceedsEntry(compares []Compare, branches ...[]Op) bool {
	budget := MaxTransactionCommandBytes
	return !spendTransaction(&budget, compares, branches...)
}

// spendTransaction takes a transaction's bytes from budget and reports
// whether they fit.
func spendTransaction(budget *int, compares []Compare, branches ...[]Op) bool {
	spend := func(fixed int, parts ...[]byte) bool {
		*budget -= fixed
		for _, p := range parts {
			if len(p) > *budget {
				return false
			}
			*budget -= len(p)
		}
		return *budget >= 0
	}
	for _, c := range compares {
		if !spend(txnCompareFixedBytes, c.Key, c.RangeEnd, c.Value) {
			return false
		}
	}
	for _, ops := range branches {
		for _, op := range ops {
			value := op.Value
			if op.Type == OpGet || op.Type == OpRange {
				value = nil // A read is encoded without it.
			}
			if !spend(txnOpFixedBytes, op.Key, op.RangeEnd, value) {
				return false
			}
			if op.Txn != nil && !spendTransaction(budget, op.Txn.Compares, op.Txn.Success, op.Txn.Failure) {
				return false
			}
		}
	}
	return true
}
