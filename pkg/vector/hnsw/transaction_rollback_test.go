//go:build qrdb_vector

// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package hnsw

import (
	"errors"
	"slices"
	"testing"
)

// ---------------------------------------------------------------------------
// Error types — DimensionMismatchError, BatchError
// ---------------------------------------------------------------------------

// TestDimensionMismatchError_ErrorMethod verifies the Error() string format.
func TestDimensionMismatchError_ErrorMethod(t *testing.T) {
	err := &DimensionMismatchError{Index: 2, Got: 3, Expected: 4}
	msg := err.Error()
	if want := "dimension mismatch at index 2: got 3, expected 4"; msg != want {
		t.Fatalf("Error() = %q, want %q", msg, want)
	}
	// Verify Unwrap returns sentinel.
	if !errors.Is(err, ErrDimensionMismatch) {
		t.Errorf("expected errors.Is(err, ErrDimensionMismatch), got %v", err)
	}
}

// TestBatchError_ErrorMethod verifies BatchError.Error() format.
func TestBatchError_ErrorMethod(t *testing.T) {
	inner := errors.New("inner error")
	err := &BatchError{Op: "compute", Err: inner}
	msg := err.Error()
	if want := "batch.compute: inner error"; msg != want {
		t.Fatalf("Error() = %q, want %q", msg, want)
	}
	if !errors.Is(err, inner) {
		t.Errorf("expected errors.Is(err, inner), got %v", err)
	}
}

// ---------------------------------------------------------------------------
// TransactionalIndex — Begin on already-existing txn
// ---------------------------------------------------------------------------

// TestTransactionalIndex_Begin_Duplicate verifies Begin returns error for duplicate txnID.
func TestTransactionalIndex_Begin_Duplicate(t *testing.T) {
	txnIdx, _ := createTestTransactionalIndex(t)
	txnID := "dup-txn"

	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("first Begin: %v", err)
	}

	err := txnIdx.Begin(txnID)
	if !errors.Is(err, ErrTxnAlreadyExists) {
		t.Fatalf("expected ErrTxnAlreadyExists, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// IndexTransactionLog.BeginTransaction — LoadOrStore concurrent path
// ---------------------------------------------------------------------------

// TestIndexTransactionLog_BeginTransaction_DuplicateConcurrent verifies
// the LoadOrStore path returns ErrTxnAlreadyExists when the txn already exists.
func TestIndexTransactionLog_BeginTransaction_DuplicateConcurrent(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	const txnID = "concurrent-txn"
	if err := log.BeginTransaction(txnID); err != nil {
		t.Fatalf("first BeginTransaction: %v", err)
	}

	// Second call with same ID must fail.
	if err := log.BeginTransaction(txnID); !errors.Is(err, ErrTxnAlreadyExists) {
		t.Fatalf("expected ErrTxnAlreadyExists, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// IndexTransactionLog.LogOperation — on non-active (committed) transaction
// ---------------------------------------------------------------------------

// TestIndexTransactionLog_LogOperation_CommittedTxn verifies LogOperation
// on a committed transaction returns ErrTxnNotFound: Commit removes it from the log.
func TestIndexTransactionLog_LogOperation_CommittedTxn(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	txnID := "committed-txn"
	if err := log.BeginTransaction(txnID); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := log.Commit(txnID); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Now try to log an operation on the committed (deleted) txn.
	entry := &IndexLogEntry{TxnID: txnID, Operation: OpInsert, VectorID: 1}
	err := log.LogOperation(entry)
	// After Commit, the transaction is deleted from the map, so ErrTxnNotFound.
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}
}

// TestIndexTransactionLog_LogOperation_CommittedState verifies LogOperation
// returns ErrTxnNotActive when the txn is in committed state but still in the map.
// This exercises the `data.state != TxnStatePending && data.state != TxnStatePrepared` branch.
func TestIndexTransactionLog_LogOperation_CommittedState(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	const txnID = "committed-state-txn"

	// Directly insert a txnData with committed state into the map.
	data := &txnData{
		ops:   make([]*IndexLogEntry, 0),
		state: TxnStateCommitted,
	}
	log.transactions.Store(txnID, data)

	entry := &IndexLogEntry{TxnID: txnID, Operation: OpInsert, VectorID: 1}
	err := log.LogOperation(entry)
	if !errors.Is(err, ErrTxnNotActive) {
		t.Fatalf("expected ErrTxnNotActive for committed state, got %v", err)
	}
}

// TestIndexTransactionLog_LogOperation_AbortedTxn verifies LogOperation
// on an aborted (rolled back) transaction returns ErrTxnNotFound.
func TestIndexTransactionLog_LogOperation_AbortedTxn(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	txnID := "aborted-txn"
	if err := log.BeginTransaction(txnID); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := log.Rollback(txnID); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// After Rollback, the transaction is deleted from the map.
	entry := &IndexLogEntry{TxnID: txnID, Operation: OpInsert, VectorID: 1}
	err := log.LogOperation(entry)
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// IndexTransactionLog.Prepare — on non-pending transaction
// ---------------------------------------------------------------------------

// TestIndexTransactionLog_Prepare_AlreadyPrepared verifies Prepare on an
// already-prepared transaction returns ErrTxnNotActive.
func TestIndexTransactionLog_Prepare_AlreadyPrepared(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	txnID := "prep-txn"
	if err := log.BeginTransaction(txnID); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := log.Prepare(txnID); err != nil {
		t.Fatalf("first Prepare: %v", err)
	}

	// Second Prepare should fail because state is now TxnStatePrepared.
	// The check is `data.state != TxnStatePending`.
	if err := log.Prepare(txnID); !errors.Is(err, ErrTxnNotActive) {
		t.Fatalf("expected ErrTxnNotActive, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// IndexTransactionLog.Rollback — on unknown transaction
// ---------------------------------------------------------------------------

// TestIndexTransactionLog_Rollback_UnknownTxn verifies Rollback on a
// non-existent transaction returns ErrTxnNotFound.
func TestIndexTransactionLog_Rollback_UnknownTxn(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")

	err := log.Rollback("no-such-txn")
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RollbackTransaction — with rollback errors (rollbackEntry fails)
// ---------------------------------------------------------------------------

// layerZeroConnections returns the sorted layer 0 neighbors of a node.
func layerZeroConnections(t *testing.T, idx *HNSWIndex, id uint64) []uint64 {
	t.Helper()
	node, err := idx.Get(id)
	if err != nil {
		t.Fatalf("Get %d: %v", id, err)
	}
	connections := node.GetConnections(0)
	slices.Sort(connections)
	return connections
}

// TestRollbackTransaction_WithConnections verifies RollbackInsert works
// when the inserted node has connections to other nodes.
func TestRollbackTransaction_WithConnections(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)
	txnID := "conn-txn"

	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Insert two vectors so they form connections.
	v1 := []float32{1, 0, 0, 0}
	v2 := []float32{0, 1, 0, 0}
	if err := idx.Insert(1, v1); err != nil {
		t.Fatalf("Insert 1: %v", err)
	}
	if err := idx.Insert(2, v2); err != nil {
		t.Fatalf("Insert 2: %v", err)
	}

	// Transactional insert of vector 3, with neighbors already present.
	v3 := []float32{0, 0, 1, 0}
	if err := txnIdx.Insert(txnID, 3, v3); err != nil {
		t.Fatalf("txn Insert: %v", err)
	}

	for _, id := range []uint64{1, 2} {
		if !slices.Contains(layerZeroConnections(t, idx, id), 3) {
			t.Fatalf("node %d is not connected to node 3 before the abort", id)
		}
	}

	// Abort the transaction: RollbackInsert removes the node and every
	// connection its neighbors hold to it.
	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	// Node 3 should no longer exist.
	if _, err := idx.Get(3); !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound after abort, got %v", err)
	}
	for id, want := range map[uint64][]uint64{1: {2}, 2: {1}} {
		if got := layerZeroConnections(t, idx, id); !slices.Equal(got, want) {
			t.Errorf("node %d connections after abort = %v, want %v", id, got, want)
		}
	}
}

// ---------------------------------------------------------------------------
// RollbackUpdate — layer changes and node-not-found path
// ---------------------------------------------------------------------------

// TestRollbackUpdate_LayerChange verifies RollbackUpdate puts back the node's
// vector and layer, and the index's max layer, when the update changed the layer.
func TestRollbackUpdate_LayerChange(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)
	txnID := "layer-change-txn"

	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	v1 := []float32{1, 0, 0, 0}
	if err := idx.Insert(10, v1); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Put the node on layer 2, so the rollback has a layer to go back to.
	node, err := idx.Get(10)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	node.Layer = 2
	idx.maxLayer.Store(2)

	// Perform a transactional update.
	newVec := []float32{0.5, 0.5, 0, 0}
	if err := txnIdx.Update(txnID, 10, newVec); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// The update draws a random layer; set it to 0 so the layer always differs.
	updated, err := idx.Get(10)
	if err != nil {
		t.Fatalf("Get after update: %v", err)
	}
	updated.Layer = 0
	idx.maxLayer.Store(0)

	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	// Node 10 should have been restored.
	restored, err := idx.Get(10)
	if err != nil {
		t.Fatalf("Get after abort: %v", err)
	}
	if !slices.Equal(restored.Vector, v1) {
		t.Errorf("vector after abort = %v, want %v", restored.Vector, v1)
	}
	if restored.Layer != 2 {
		t.Errorf("layer after abort = %d, want 2", restored.Layer)
	}
	if got := idx.maxLayer.Load(); got != 2 {
		t.Errorf("max layer after abort = %d, want 2", got)
	}
}

// ---------------------------------------------------------------------------
// RollbackDelete — with connections
// ---------------------------------------------------------------------------

// TestRollbackDelete_WithConnections verifies RollbackDelete restores
// bidirectional connections (the neighbor range loop).
func TestRollbackDelete_WithConnections(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Insert vectors so they form connections.
	for i := uint64(1); i <= 3; i++ {
		v := []float32{float32(i), 0, 0, 0}
		if err := idx.Insert(i, v); err != nil {
			t.Fatalf("Insert %d: %v", i, err)
		}
	}

	txnID := "del-conn-txn"
	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Delete vector 2 transactionally.
	if err := txnIdx.Delete(txnID, 2); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	// Abort: this exercises RollbackDelete, which restores the node
	// and iterates through entry.PreviousNeighbors to restore connections.
	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	// Vector 2 should be back.
	if _, err := idx.Get(2); err != nil {
		t.Errorf("expected vector 2 after abort, got %v", err)
	}
	for id, want := range map[uint64][]uint64{1: {2, 3}, 2: {1, 3}, 3: {1, 2}} {
		if got := layerZeroConnections(t, idx, id); !slices.Equal(got, want) {
			t.Errorf("node %d connections after abort = %v, want %v", id, got, want)
		}
	}
}

// ---------------------------------------------------------------------------
// rollbackEntry — nil entry
// ---------------------------------------------------------------------------

// TestRollbackEntry_NilEntry verifies rollbackEntry returns ErrInvalidLogEntry.
func TestRollbackEntry_NilEntry(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	err := rollback.rollbackEntry(nil)
	if !errors.Is(err, ErrInvalidLogEntry) {
		t.Fatalf("expected ErrInvalidLogEntry, got %v", err)
	}
}

// TestRollbackEntry_UnknownOperation verifies rollbackEntry returns error for unknown ops.
func TestRollbackEntry_UnknownOperation(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:     "test",
		Operation: IndexOperation(99), // unknown operation
		VectorID:  1,
	}
	err := rollback.rollbackEntry(entry)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RollbackInsert — node type assertion failure (node stored as wrong type)
// ---------------------------------------------------------------------------

// TestRollbackInsert_WrongOperation verifies RollbackInsert returns error
// when entry.Operation is not OpInsert.
func TestRollbackInsert_WrongOperation(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:     "test",
		Operation: OpDelete, // wrong operation for RollbackInsert
		VectorID:  1,
	}
	err := rollback.RollbackInsert(entry)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RollbackDelete — wrong operation and nil PreviousVector
// ---------------------------------------------------------------------------

// TestRollbackDelete_WrongOperation verifies RollbackDelete returns error
// when entry.Operation is not OpDelete.
func TestRollbackDelete_WrongOperation(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:     "test",
		Operation: OpInsert,
		VectorID:  1,
	}
	err := rollback.RollbackDelete(entry)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation, got %v", err)
	}
}

// TestRollbackDelete_NilPreviousVector verifies error for missing pre-image.
func TestRollbackDelete_NilPreviousVector(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:          "test",
		Operation:      OpDelete,
		VectorID:       1,
		PreviousVector: nil, // missing pre-image
	}
	err := rollback.RollbackDelete(entry)
	if !errors.Is(err, ErrInvalidLogEntry) {
		t.Fatalf("expected ErrInvalidLogEntry, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RollbackUpdate — wrong operation and nil PreviousVector
// ---------------------------------------------------------------------------

// TestRollbackUpdate_WrongOperation verifies RollbackUpdate returns error
// when entry.Operation is not OpUpdate.
func TestRollbackUpdate_WrongOperation(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:     "test",
		Operation: OpInsert,
		VectorID:  1,
	}
	err := rollback.RollbackUpdate(entry)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation, got %v", err)
	}
}

// TestRollbackUpdate_NilPreviousVector verifies error for missing pre-image.
func TestRollbackUpdate_NilPreviousVector(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	entry := &IndexLogEntry{
		TxnID:          "test",
		Operation:      OpUpdate,
		VectorID:       1,
		PreviousVector: nil,
	}
	err := rollback.RollbackUpdate(entry)
	if !errors.Is(err, ErrInvalidLogEntry) {
		t.Fatalf("expected ErrInvalidLogEntry, got %v", err)
	}
}

// TestRollbackUpdate_NodeNotExist verifies RollbackUpdate returns an error
// when the target node no longer exists (the node-not-found path
// calls RollbackDelete which fails because the entry.Operation is OpUpdate).
func TestRollbackUpdate_NodeNotExist(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	// Entry with PreviousVector set but no node in the index.
	entry := &IndexLogEntry{
		TxnID:             "test",
		Operation:         OpUpdate,
		VectorID:          999,
		PreviousVector:    []float32{1, 0, 0, 0},
		PreviousLayer:     0,
		PreviousNeighbors: map[int][]uint64{},
	}

	// Node 999 doesn't exist — RollbackUpdate calls r.RollbackDelete(entry)
	// which fails because entry.Operation is OpUpdate (not OpDelete).
	err := rollback.RollbackUpdate(entry)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("expected ErrInvalidOperation, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// TransactionalIndex.Insert/Delete/Update — LogOperation failure path
// ---------------------------------------------------------------------------

// TestTransactionalIndex_Insert_LogFails verifies Insert rolls back when LogOperation fails.
// Calling Insert with a txnID that was never Begin'd causes LogOperation to fail.
func TestTransactionalIndex_Insert_LogFails(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Use a txnID that doesn't exist in the log.
	v := []float32{1, 0, 0, 0}
	err := txnIdx.Insert("ghost-txn", 50, v)
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}

	// The insert should have been rolled back.
	if _, err2 := idx.Get(50); !errors.Is(err2, ErrNotFound) {
		t.Errorf("expected node 50 to be rolled back, got %v", err2)
	}
}

// TestTransactionalIndex_Delete_LogFails verifies Delete rolls back when LogOperation fails.
func TestTransactionalIndex_Delete_LogFails(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Insert node 51 directly.
	v := []float32{1, 0, 0, 0}
	if err := idx.Insert(51, v); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Delete with a non-existent txn — LogOperation will fail.
	err := txnIdx.Delete("ghost-txn", 51)
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}

	// Node 51 should have been re-inserted (restored).
	if _, err2 := idx.Get(51); err2 != nil {
		t.Errorf("expected node 51 to be restored after delete rollback, got %v", err2)
	}
}

// TestTransactionalIndex_Update_LogFails verifies Update rolls back when LogOperation fails.
func TestTransactionalIndex_Update_LogFails(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Insert node 52 directly.
	v := []float32{1, 0, 0, 0}
	if err := idx.Insert(52, v); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Update with a non-existent txn — LogOperation will fail after update.
	newVec := []float32{0, 1, 0, 0}
	err := txnIdx.Update("ghost-txn", 52, newVec)
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}

	// Node 52 should have been restored to original vector.
	node, err2 := idx.Get(52)
	if err2 != nil {
		t.Fatalf("Get after rollback: %v", err2)
	}
	if !slices.Equal(node.Vector, v) {
		t.Fatalf("vector after rollback = %v, want %v", node.Vector, v)
	}
}

// ---------------------------------------------------------------------------
// TransactionalIndex.Commit/Abort — on unknown txnID
// ---------------------------------------------------------------------------

// TestTransactionalIndex_Commit_UnknownTxn verifies Commit error propagation.
func TestTransactionalIndex_Commit_UnknownTxn(t *testing.T) {
	txnIdx, _ := createTestTransactionalIndex(t)
	err := txnIdx.Commit("no-such-txn")
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}
}

// TestTransactionalIndex_Abort_UnknownTxn verifies Abort error propagation.
func TestTransactionalIndex_Abort_UnknownTxn(t *testing.T) {
	txnIdx, _ := createTestTransactionalIndex(t)
	err := txnIdx.Abort("no-such-txn")
	if !errors.Is(err, ErrTxnNotFound) {
		t.Fatalf("expected ErrTxnNotFound, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// RecoverAndRollback — no pending transactions
// ---------------------------------------------------------------------------

// TestTransactionalIndex_RecoverAndRollback_NoPending verifies RecoverAndRollback
// returns nil when there are no pending transactions (the pendingCount == 0 path).
func TestTransactionalIndex_RecoverAndRollback_NoPending(t *testing.T) {
	txnIdx, _ := createTestTransactionalIndex(t)

	// No pending txns — RecoverAndRollback should return nil immediately.
	if err := txnIdx.RecoverAndRollback(); err != nil {
		t.Fatalf("RecoverAndRollback (no pending): %v", err)
	}
}

// ---------------------------------------------------------------------------
// NewTransactionalIndex — nil index and nil log guards
// ---------------------------------------------------------------------------

// TestNewTransactionalIndex_NilIndex verifies nil is returned for nil index.
func TestNewTransactionalIndex_NilIndex(t *testing.T) {
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	result := NewTransactionalIndex(nil, log)
	if result != nil {
		t.Error("expected nil for nil index")
	}
}

// TestNewTransactionalIndex_NilLog verifies nil is returned for nil log.
func TestNewTransactionalIndex_NilLog(t *testing.T) {
	idx := createTestIndex(t)
	result := NewTransactionalIndex(idx, nil)
	if result != nil {
		t.Error("expected nil for nil log")
	}
}

// ---------------------------------------------------------------------------
// TransactionalIndex.Abort — transaction without operations
// ---------------------------------------------------------------------------

// TestTransactionalIndex_Abort_NoOperations verifies that an update with the
// wrong dimension is refused, leaves the node as it was and logs no operation,
// so Abort succeeds with nothing to undo.
func TestTransactionalIndex_Abort_NoOperations(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)
	txnID := "update-fail-txn"

	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Insert with 4 dimensions.
	if err := idx.Insert(20, []float32{1, 2, 3, 4}); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Two dimensions do not fit the index; the node keeps its vector.
	if err := txnIdx.Update(txnID, 20, []float32{1, 2}); !errors.Is(err, ErrInvalidVector) {
		t.Fatalf("expected ErrInvalidVector, got %v", err)
	}
	node, err := idx.Get(20)
	if err != nil {
		t.Fatalf("Get after failed update: %v", err)
	}
	if want := []float32{1, 2, 3, 4}; !slices.Equal(node.Vector, want) {
		t.Errorf("vector after failed update = %v, want %v", node.Vector, want)
	}

	// The failed update logged nothing, so the abort has no operation to undo.
	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Rollback — entry point, neighbors and pending transactions
// ---------------------------------------------------------------------------

// TestRollbackInsert_EntryPointNode verifies RollbackInsert updates the entry
// point when the rolled-back node was the entry point.
func TestRollbackInsert_EntryPointNode(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)
	txnID := "ep-txn"

	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Node 1 stays; node 200 is made the entry point.
	if err := idx.insertAtLayer(1, []float32{0, 1, 0, 0}, 0); err != nil {
		t.Fatalf("Insert 1: %v", err)
	}
	v1 := []float32{1, 0, 0, 0}
	if err := txnIdx.Insert(txnID, 200, v1); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	idx.entryPoint.Store(200)

	// Abort — RollbackInsert should call updateEntryPoint() since node 200
	// was the entry point and we're removing it.
	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	if got := idx.nodeCount.Load(); got != 1 {
		t.Errorf("node count after abort = %d, want 1", got)
	}
	if got := idx.entryPoint.Load(); got != 1 {
		t.Errorf("entry point after abort = %d, want 1", got)
	}
}

// TestRollbackDelete_MissingNeighbor verifies RollbackDelete continues when
// a referenced neighbor doesn't exist in the index.
func TestRollbackDelete_MissingNeighbor(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	// Create a RollbackDelete entry that references a neighbor (ID=999) that
	// doesn't exist in the index.
	entry := &IndexLogEntry{
		TxnID:          "test",
		Operation:      OpDelete,
		VectorID:       300,
		PreviousVector: []float32{1, 0, 0, 0},
		PreviousLayer:  0,
		PreviousNeighbors: map[int][]uint64{
			0: {999}, // neighbor 999 doesn't exist
		},
	}

	// Insert node 1 so the index isn't completely empty (entry point exists).
	if err := idx.Insert(1, []float32{0, 1, 0, 0}); err != nil {
		t.Fatalf("Insert seed: %v", err)
	}

	// RollbackDelete should skip missing neighbor 999 and succeed.
	if err := rollback.RollbackDelete(entry); err != nil {
		t.Fatalf("RollbackDelete with missing neighbor: %v", err)
	}

	// Node 300 should now exist.
	if _, err := idx.Get(300); err != nil {
		t.Errorf("expected node 300 after RollbackDelete, got %v", err)
	}
}

// TestRollbackDelete_FirstNodeRestore verifies the `currentMaxLayer == -1` branch
// in RollbackDelete when restoring into a completely empty index.
func TestRollbackDelete_FirstNodeRestore(t *testing.T) {
	idx := createTestIndex(t)
	store := newMockStorage()
	log := NewIndexTransactionLog(store, "test")
	rollback := NewIndexRollback(idx, log)

	// Set maxLayer to -1 (empty index state).
	idx.maxLayer.Store(-1)

	entry := &IndexLogEntry{
		TxnID:             "test",
		Operation:         OpDelete,
		VectorID:          400,
		PreviousVector:    []float32{1, 0, 0, 0},
		PreviousLayer:     0,
		PreviousNeighbors: map[int][]uint64{},
	}

	// Restoring into empty index triggers the `currentMaxLayer == -1` branch.
	if err := rollback.RollbackDelete(entry); err != nil {
		t.Fatalf("RollbackDelete into empty index: %v", err)
	}

	// Node 400 should be the entry point.
	if idx.entryPoint.Load() != 400 {
		t.Errorf("entryPoint = %d, want 400", idx.entryPoint.Load())
	}
}

// TestRollbackUpdate_WithConnections verifies the abort of an update restores the
// node's previous vector and its connections.
func TestRollbackUpdate_WithConnections(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Insert two nodes so they form connections.
	if err := idx.Insert(50, []float32{1, 0, 0, 0}); err != nil {
		t.Fatalf("Insert 50: %v", err)
	}
	if err := idx.Insert(51, []float32{0, 1, 0, 0}); err != nil {
		t.Fatalf("Insert 51: %v", err)
	}

	txnID := "update-conn-txn"
	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}

	// Update node 50 — pre-image copy will include connections to node 51.
	if err := txnIdx.Update(txnID, 50, []float32{0.5, 0.5, 0, 0}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Drop the connections the update made, so only the rollback can restore them.
	updated, err := idx.Get(50)
	if err != nil {
		t.Fatalf("Get after update: %v", err)
	}
	updated.RemoveConnection(0, 51)

	// Abort restores the previous vector and connections.
	if err := txnIdx.Abort(txnID); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	restored, err := idx.Get(50)
	if err != nil {
		t.Fatalf("Get after abort: %v", err)
	}
	if want := []float32{1, 0, 0, 0}; !slices.Equal(restored.Vector, want) {
		t.Errorf("vector after abort = %v, want %v", restored.Vector, want)
	}
	if got := layerZeroConnections(t, idx, 50); !slices.Equal(got, []uint64{51}) {
		t.Errorf("connections after abort = %v, want [51]", got)
	}
}

// TestTransactionalIndex_RecoverAndRollback_WithPending verifies recovery
// and rollback of pending transactions.
func TestTransactionalIndex_RecoverAndRollback_WithPending(t *testing.T) {
	txnIdx, idx := createTestTransactionalIndex(t)

	// Insert a vector and begin a transaction without committing.
	if err := idx.Insert(100, []float32{1, 0, 0, 0}); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	txnID := "pending-txn"
	if err := txnIdx.Begin(txnID); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := txnIdx.Insert(txnID, 101, []float32{0, 1, 0, 0}); err != nil {
		t.Fatalf("txn Insert: %v", err)
	}

	// RecoverAndRollback should find the pending txn and roll it back.
	if err := txnIdx.RecoverAndRollback(); err != nil {
		t.Fatalf("RecoverAndRollback: %v", err)
	}

	// Node 101 should have been rolled back.
	if _, err := idx.Get(101); !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound for rolled-back node 101, got %v", err)
	}
}

// TestRecoveryError_Unwrap tests RecoveryError Unwrap method.
func TestRecoveryError_Unwrap(t *testing.T) {
	innerErr := errors.New("inner error")
	recErr := &RecoveryError{
		Op:  "test_op",
		Err: innerErr,
	}

	unwrapped := recErr.Unwrap()
	if unwrapped != innerErr {
		t.Errorf("expected inner error, got %v", unwrapped)
	}

	if !errors.Is(recErr, innerErr) {
		t.Error("expected errors.Is to return true for inner error")
	}
}

// TestRecoveryError_Error_Format tests RecoveryError Error method format.
func TestRecoveryError_Error_Format(t *testing.T) {
	innerErr := errors.New("inner error")
	recErr := &RecoveryError{
		Op:  "load",
		Err: innerErr,
	}

	errMsg := recErr.Error()
	if errMsg != "recovery.load: inner error" {
		t.Errorf("unexpected error message: %s", errMsg)
	}
}

// TestRollbackError_ErrorFormat tests RollbackError formatting.
func TestRollbackError_ErrorFormat(t *testing.T) {
	t.Run("with vector ID", func(t *testing.T) {
		err := &RollbackError{
			Op:       "delete",
			TxnID:    "txn-123",
			VectorID: 456,
			Err:      errors.New("not found"),
		}

		msg := err.Error()
		if msg != "rollback.delete [txn=txn-123, vector=456]: not found" {
			t.Errorf("unexpected error message: %s", msg)
		}
	})

	t.Run("without vector ID", func(t *testing.T) {
		err := &RollbackError{
			Op:    "start",
			TxnID: "txn-123",
			Err:   errors.New("failed"),
		}

		msg := err.Error()
		if msg != "rollback.start [txn=txn-123]: failed" {
			t.Errorf("unexpected error message: %s", msg)
		}
	})

	t.Run("unwrap", func(t *testing.T) {
		innerErr := errors.New("inner error")
		err := &RollbackError{
			Op:    "test",
			TxnID: "123",
			Err:   innerErr,
		}

		if err.Unwrap() != innerErr {
			t.Error("Unwrap did not return inner error")
		}
	})
}
