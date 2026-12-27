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

package statemachine

import (
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// ---------------------------------------------------------------------------
// MVCC write handlers (called after Raft consensus via Update)
// ---------------------------------------------------------------------------

// handleMVCCPut decodes an MVCC Put command and delegates to the configured
// MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key][leaseID:8 LE][value].
func (f *FastStateMachine) handleMVCCPut(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCPut(f.mvccStore, payload, revision)
}

// handleMVCCDelete decodes an MVCC Delete command and delegates to the
// configured MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key].
func (f *FastStateMachine) handleMVCCDelete(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCDelete(f.mvccStore, payload, revision)
}

// handleMVCCRange decodes an MVCC Range command and delegates to the
// configured MVCCStore. The actual range results are served through Lookup;
// the Update path ensures linearizability. Returns the Raft revision as the
// result value.
//
// Payload format: [startLen:2 LE][start][endLen:2 LE][end][revision:8 LE][limit:8 LE][flags:1].
func (f *FastStateMachine) handleMVCCRange(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCRange(f.mvccStore, payload, revision)
}

// handleTransaction decodes a Transaction command, converts the decoded
// wire types to statemachine-level types, and delegates to the configured
// MVCCStore. Returns the transaction revision as the result value and
// encodes the succeeded flag into Result.Data.
//
// Payload format: [compareCount:2 LE][compares...][successCount:2 LE][successOps...][failureCount:2 LE][failureOps...].
func (f *FastStateMachine) handleTransaction(payload []byte, _ uint64) (sm.Result, error) {
	if f.mvccStore == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "transaction: " + err.Error()}
	}

	// Convert decoded compares to statemachine MVCCCompare.
	compares := make([]MVCCCompare, len(txn.Compares))
	for i, c := range txn.Compares {
		compares[i] = MVCCCompare{
			Key:            c.Key,
			Target:         c.Target,
			Result:         c.Result,
			Value:          c.Value,
			Version:        c.Version,
			CreateRevision: c.CreateRevision,
			ModRevision:    c.ModRevision,
		}
	}

	// Convert decoded success operations to statemachine MVCCOp.
	successOps := make([]MVCCOp, len(txn.SuccessOps))
	for i, op := range txn.SuccessOps {
		successOps[i] = MVCCOp{
			Type:     op.Type,
			Key:      op.Key,
			Value:    op.Value,
			RangeEnd: op.RangeEnd,
			LeaseID:  op.LeaseID,
		}
	}

	// Convert decoded failure operations to statemachine MVCCOp.
	failureOps := make([]MVCCOp, len(txn.FailureOps))
	for i, op := range txn.FailureOps {
		failureOps[i] = MVCCOp{
			Type:     op.Type,
			Key:      op.Key,
			Value:    op.Value,
			RangeEnd: op.RangeEnd,
			LeaseID:  op.LeaseID,
		}
	}

	succeeded, txnRevision, _, txnErr := f.mvccStore.Transaction(compares, successOps, failureOps)
	if txnErr != nil {
		return sm.Result{}, &StorageError{Op: "transaction", Inner: txnErr}
	}

	// Encode succeeded flag into Result.Data so callers can distinguish
	// success vs failure branch execution.
	var data []byte
	if succeeded {
		data = []byte{1}
	} else {
		data = []byte{0}
	}

	return sm.Result{Value: uint64(txnRevision), Data: data}, nil
}
