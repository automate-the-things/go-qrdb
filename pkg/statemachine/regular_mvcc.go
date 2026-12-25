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
func (r *RegularStateMachine) handleMVCCPut(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCPut(r.mvccStore, payload, revision)
}

// handleMVCCDelete decodes an MVCC Delete command and delegates to the
// configured MVCCStore. Returns the Raft revision as the result value.
func (r *RegularStateMachine) handleMVCCDelete(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCDelete(r.mvccStore, payload, revision)
}

// handleMVCCRange decodes an MVCC Range command and delegates to the
// configured MVCCStore. Returns the Raft revision as the result value.
func (r *RegularStateMachine) handleMVCCRange(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCRange(r.mvccStore, payload, revision)
}

// handleTransaction decodes a Transaction command, converts the decoded
// wire types to statemachine-level types, and delegates to the configured
// MVCCStore. Returns the transaction revision as the result value and
// encodes the succeeded flag into Result.Data.
//
// Without an MVCCStore it runs on the NATIVE plane against the map itself,
// with the same compare semantics as the default pebble state machine; see
// native_txn.go.
func (r *RegularStateMachine) handleTransaction(payload []byte, revision uint64) (sm.Result, error) {
	if r.mvccStore == nil {
		out, err := applyNativeTransaction(regularKeyspace{r}, payload)
		if err != nil {
			return sm.Result{}, err
		}
		notifyMutations(r.watchManager, out.applied, revision)
		return transactionResult(out, revision), nil
	}

	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "transaction: " + err.Error()}
	}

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

	succeeded, txnRevision, _, txnErr := r.mvccStore.Transaction(compares, successOps, failureOps)
	if txnErr != nil {
		return sm.Result{}, &StorageError{Op: "transaction", Inner: txnErr}
	}

	var data []byte
	if succeeded {
		data = []byte{1}
	} else {
		data = []byte{0}
	}

	return sm.Result{Value: uint64(txnRevision), Data: data}, nil
}
