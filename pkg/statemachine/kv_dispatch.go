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
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// ---------------------------------------------------------------------------
// MVCC write handlers
// ---------------------------------------------------------------------------

// handleMVCCPut decodes an MVCC Put command and delegates to the
// configured MVCCStore. Without one it is the native lease-bearing put
// (handleNativeMVCCPut).
func (k *KVStateMachine) handleMVCCPut(payload []byte, revision uint64) (sm.Result, error) {
	if k.mvccStore == nil {
		return k.handleNativeMVCCPut(payload, revision)
	}
	return applyMVCCPut(k.mvccStore, payload, revision)
}

// handleMVCCDelete decodes an MVCC Delete command and delegates to the
// configured MVCCStore. Without one it is the native delete
// (handleNativeMVCCDelete).
func (k *KVStateMachine) handleMVCCDelete(payload []byte, revision uint64) (sm.Result, error) {
	if k.mvccStore == nil {
		return k.handleNativeMVCCDelete(payload, revision)
	}
	return applyMVCCDelete(k.mvccStore, payload, revision)
}

// handleMVCCRange decodes an MVCC Range command and delegates to the
// configured MVCCStore.
func (k *KVStateMachine) handleMVCCRange(payload []byte, revision uint64) (sm.Result, error) {
	return applyMVCCRange(k.mvccStore, payload, revision)
}

// handleTransaction applies a Transaction command.
//
// With an MVCCStore injected, the store evaluates it. Without one — every
// state machine the registry builds — it runs on the NATIVE plane against the
// backend's own keyspace, with the same compare semantics as the default
// pebble state machine; see native_txn.go.
func (k *KVStateMachine) handleTransaction(payload []byte, revision uint64) (sm.Result, error) {
	if k.mvccStore == nil {
		out, err := applyNativeTransaction(leasedKeyspace{k}, payload)
		var refused *leaseRefusedError
		if errors.As(err, &refused) {
			return sm.Result{Data: protocol.EncodeLeaseNotFoundError(refused.ID)}, nil
		}
		if err != nil {
			return sm.Result{}, err
		}
		notifyMutations(k.watchManager, out.applied, revision)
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

	succeeded, txnRevision, _, txnErr := k.mvccStore.Transaction(compares, successOps, failureOps)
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

// ---------------------------------------------------------------------------
// Index write handlers
// ---------------------------------------------------------------------------

// handleIndexCreate decodes an IndexCreate command and delegates to the
// configured IndexManager.
func (k *KVStateMachine) handleIndexCreate(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexCreate(k.indexManager, payload, revision)
}

// handleIndexDrop decodes an IndexDrop command and delegates to the
// configured IndexManager.
func (k *KVStateMachine) handleIndexDrop(payload []byte, revision uint64) (sm.Result, error) {
	return applyIndexDrop(k.indexManager, payload, revision)
}

// ---------------------------------------------------------------------------
// Time-series write handlers
// ---------------------------------------------------------------------------

// handleTSWrite decodes a Time-Series Write command and delegates to
// the configured TimeSeriesStore.
func (k *KVStateMachine) handleTSWrite(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWrite(k.tsStore, payload, revision)
}

// handleTSWriteBatch decodes a Time-Series WriteBatch command and
// delegates to the configured TimeSeriesStore.
func (k *KVStateMachine) handleTSWriteBatch(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWriteBatch(k.tsStore, payload, revision)
}

// handleTSWritePoint decodes a Time-Series WritePoint command and
// delegates to the configured TimeSeriesStore.
func (k *KVStateMachine) handleTSWritePoint(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSWritePoint(k.tsStore, payload, revision)
}

// handleTSDeleteSeries decodes a Time-Series DeleteSeries command and
// delegates to the configured TimeSeriesStore.
func (k *KVStateMachine) handleTSDeleteSeries(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSDeleteSeries(k.tsStore, payload, revision)
}

// handleTSSetRetention decodes a Time-Series SetRetention command and
// delegates to the configured TimeSeriesStore.
func (k *KVStateMachine) handleTSSetRetention(payload []byte, revision uint64) (sm.Result, error) {
	return applyTSSetRetention(k.tsStore, payload, revision)
}
