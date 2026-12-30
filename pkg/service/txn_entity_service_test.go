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

import (
	"bytes"
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// ExecuteEntity - success paths
// ---------------------------------------------------------------------------

func TestTransactionService_ExecuteEntity_Success(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			decoded, decErr := protocol.DecodeCommand(cmd)
			if decErr != nil {
				t.Fatalf("failed to decode command: %v", decErr)
			}
			if decoded.Op != protocol.OpTransaction {
				t.Fatalf("expected OpTransaction (%d), got %d", protocol.OpTransaction, decoded.Op)
			}
			txn, decErr := protocol.DecodeTransaction(decoded.Payload)
			if decErr != nil {
				t.Fatalf("failed to decode transaction: %v", decErr)
			}
			// Verify compare key is entity key.
			if len(txn.Compares) != 1 {
				t.Fatalf("expected 1 compare, got %d", len(txn.Compares))
			}
			if !bytes.Equal(txn.Compares[0].Key, []byte("user/u1")) {
				t.Fatalf("expected compare key 'user/u1', got %q", txn.Compares[0].Key)
			}
			// Verify success ops.
			if len(txn.SuccessOps) != 1 {
				t.Fatalf("expected 1 success op, got %d", len(txn.SuccessOps))
			}
			if !bytes.Equal(txn.SuccessOps[0].Key, []byte("user/u1")) {
				t.Fatalf("expected success op key 'user/u1', got %q", txn.SuccessOps[0].Key)
			}
			if txn.SuccessOps[0].Type != protocol.OpMVCCPut {
				t.Fatalf("expected success op type OpMVCCPut, got %d", txn.SuccessOps[0].Type)
			}
			// Verify failure ops.
			if len(txn.FailureOps) != 1 {
				t.Fatalf("expected 1 failure op, got %d", len(txn.FailureOps))
			}
			if !bytes.Equal(txn.FailureOps[0].Key, []byte("user/u1")) {
				t.Fatalf("expected failure op key 'user/u1', got %q", txn.FailureOps[0].Key)
			}
			if txn.FailureOps[0].Type != protocol.OpMVCCDelete {
				t.Fatalf("expected failure op type OpMVCCDelete, got %d", txn.FailureOps[0].Type)
			}
			return sm.Result{Value: 5, Data: []byte{1}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "user", ID: "u1", Target: CompareVersion, Result: CompareEqual, Value: []byte("1")},
		},
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte(`{"name":"alice-v2"}`)},
		},
		Failure: []TransactionEntityOp{
			{Type: "delete", EntityType: "user", ID: "u1"},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected Succeeded=true")
	}
	if len(resp.Responses) != 1 {
		t.Fatalf("expected 1 response (success branch), got %d", len(resp.Responses))
	}
}

func TestTransactionService_ExecuteEntity_Failed(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			// Data[0]=0 means compares failed.
			return sm.Result{Value: 3, Data: []byte{0}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "user", ID: "u1", Target: CompareVersion, Result: CompareEqual},
		},
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("new")},
		},
		Failure: []TransactionEntityOp{
			{Type: "delete", EntityType: "user", ID: "u1"},
			{Type: "put", EntityType: "user", ID: "u2", Data: []byte("fallback")},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp.Succeeded {
		t.Fatal("expected Succeeded=false")
	}
	if len(resp.Responses) != 2 {
		t.Fatalf("expected 2 responses (failure branch), got %d", len(resp.Responses))
	}
}

func TestTransactionService_ExecuteEntity_EmptyCompares(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			decoded, decErr := protocol.DecodeCommand(cmd)
			if decErr != nil {
				t.Fatalf("failed to decode command: %v", decErr)
			}
			txn, decErr := protocol.DecodeTransaction(decoded.Payload)
			if decErr != nil {
				t.Fatalf("failed to decode transaction: %v", decErr)
			}
			if len(txn.Compares) != 0 {
				t.Fatalf("expected 0 compares, got %d", len(txn.Compares))
			}
			if len(txn.SuccessOps) != 1 {
				t.Fatalf("expected 1 success op, got %d", len(txn.SuccessOps))
			}
			return sm.Result{Value: 10, Data: []byte{1}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "config", ID: "c1", Data: []byte("val")},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected Succeeded=true with empty compares")
	}
	if len(resp.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(resp.Responses))
	}
}

func TestTransactionService_ExecuteEntity_EmptyOpsInBothBranches(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 7, Data: []byte{1}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "user", ID: "u1", Target: CompareVersion, Result: CompareEqual},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected Succeeded=true")
	}
	if len(resp.Responses) != 0 {
		t.Fatalf("expected 0 responses, got %d", len(resp.Responses))
	}
}

func TestTransactionService_ExecuteEntity_CustomShardID(t *testing.T) {
	var capturedShardID uint64
	host := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, _ []byte) (sm.Result, error) {
			capturedShardID = shardID
			return sm.Result{Value: 1, Data: []byte{1}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
		ShardID: 99,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if capturedShardID != 99 {
		t.Fatalf("expected shardID 99, got %d", capturedShardID)
	}
}

// ---------------------------------------------------------------------------
// ExecuteEntity - error paths
// ---------------------------------------------------------------------------

func TestTransactionService_ExecuteEntity_NilRequest(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil request, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestTransactionService_ExecuteEntity_CompareEmptyEntityType(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "", ID: "u1", Target: CompareVersion, Result: CompareEqual},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty compare entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestTransactionService_ExecuteEntity_CompareEmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "user", ID: "", Target: CompareVersion, Result: CompareEqual},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty compare ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
	if emptyIDErr.EntityType != "user" {
		t.Fatalf("expected EntityType 'user', got %q", emptyIDErr.EntityType)
	}
}

func TestTransactionService_ExecuteEntity_SuccessOpEmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty success op entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestTransactionService_ExecuteEntity_SuccessOpEmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty success op ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
}

func TestTransactionService_ExecuteEntity_FailureOpInvalidType(t *testing.T) {
	host := &mockHost{}
	svc := NewTransactionService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Failure: []TransactionEntityOp{
			{Type: "merge", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for invalid failure op type, got nil")
	}

	var invalidOpErr *InvalidEntityOpTypeError
	if !errors.As(err, &invalidOpErr) {
		t.Fatalf("expected *InvalidEntityOpTypeError, got %T: %v", err, err)
	}
	if invalidOpErr.OpType != "merge" {
		t.Fatalf("expected OpType 'merge', got %q", invalidOpErr.OpType)
	}
}

func TestTransactionService_ExecuteEntity_ProposeError(t *testing.T) {
	sentinel := errors.New("disk full")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewTransactionService(host, 1)
	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel error, got %v", pe.Unwrap())
	}
}

// TestTransactionService_ExecuteEntity_AppError verifies that a
// state-machine-encoded application error (e.g. a unique-index violation
// rejected by handleTransaction without a fatal Update error) is surfaced
// to the caller instead of being misread as a Data[0] success/failure flag.
func TestTransactionService_ExecuteEntity_AppError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, "unique index violation: email")}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte(`{"email":"a@example.com"}`)},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if resp != nil {
		t.Fatalf("expected nil response on app error, got %+v", resp)
	}

	var smErr *CommandConflictError
	if !errors.As(err, &smErr) {
		t.Fatalf("expected *CommandConflictError, got %T: %v", err, err)
	}
	if smErr.Message != "unique index violation: email" {
		t.Fatalf("expected message %q, got %q", "unique index violation: email", smErr.Message)
	}
}

func TestTransactionService_ExecuteEntity_NotLeaderError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       42,
				LeaderID:      3,
				LeaderAddress: "10.0.0.3:9100",
			}
		},
	}

	svc := NewTransactionService(host, 42)
	_, err := svc.ExecuteEntity(context.Background(), &TransactionEntityRequest{
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 42 {
		t.Fatalf("expected ShardID 42, got %d", nle.ShardID)
	}
	if nle.LeaderID != 3 {
		t.Fatalf("expected LeaderID 3, got %d", nle.LeaderID)
	}
}

// ---------------------------------------------------------------------------
// encodeEntityOps
// ---------------------------------------------------------------------------

func TestEncodeEntityOps_EncodesCorrectly(t *testing.T) {
	ops := []TransactionEntityOp{
		{Type: "put", EntityType: "user", ID: "u1", Data: []byte("val1")},
		{Type: "delete", EntityType: "config", ID: "c1"},
	}

	encoded, err := encodeEntityOps(ops)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(encoded) != 2 {
		t.Fatalf("expected 2 encoded ops, got %d", len(encoded))
	}

	// Decode first op and verify.
	op0, _, decErr := protocol.DecodeOp(encoded[0])
	if decErr != nil {
		t.Fatalf("failed to decode op[0]: %v", decErr)
	}
	if op0.Type != protocol.OpMVCCPut {
		t.Fatalf("expected op[0] type OpMVCCPut, got %d", op0.Type)
	}
	if !bytes.Equal(op0.Key, []byte("user/u1")) {
		t.Fatalf("expected op[0] key 'user/u1', got %q", op0.Key)
	}
	if !bytes.Equal(op0.Value, []byte("val1")) {
		t.Fatalf("expected op[0] value 'val1', got %q", op0.Value)
	}

	// Decode second op and verify.
	op1, _, decErr := protocol.DecodeOp(encoded[1])
	if decErr != nil {
		t.Fatalf("failed to decode op[1]: %v", decErr)
	}
	if op1.Type != protocol.OpMVCCDelete {
		t.Fatalf("expected op[1] type OpMVCCDelete, got %d", op1.Type)
	}
	if !bytes.Equal(op1.Key, []byte("config/c1")) {
		t.Fatalf("expected op[1] key 'config/c1', got %q", op1.Key)
	}
}

func TestEncodeEntityOps_EmptySlice(t *testing.T) {
	encoded, err := encodeEntityOps(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(encoded) != 0 {
		t.Fatalf("expected 0 encoded ops, got %d", len(encoded))
	}
}

func TestEncodeEntityOps_EmptyEntityType(t *testing.T) {
	_, err := encodeEntityOps([]TransactionEntityOp{
		{Type: "put", EntityType: "", ID: "u1", Data: []byte("data")},
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestEncodeEntityOps_EmptyID(t *testing.T) {
	_, err := encodeEntityOps([]TransactionEntityOp{
		{Type: "put", EntityType: "user", ID: "", Data: []byte("data")},
	})
	if err == nil {
		t.Fatal("expected error for empty ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
}

func TestEncodeEntityOps_InvalidOpType(t *testing.T) {
	_, err := encodeEntityOps([]TransactionEntityOp{
		{Type: "patch", EntityType: "user", ID: "u1", Data: []byte("data")},
	})
	if err == nil {
		t.Fatal("expected error for invalid op type, got nil")
	}

	var invalidOpErr *InvalidEntityOpTypeError
	if !errors.As(err, &invalidOpErr) {
		t.Fatalf("expected *InvalidEntityOpTypeError, got %T: %v", err, err)
	}
}

func TestEntityCompare_FieldAssignment(t *testing.T) {
	c := EntityCompare{
		EntityType: "user",
		ID:         "u1",
		Target:     CompareVersion,
		Result:     CompareEqual,
		Value:      []byte("val"),
	}
	if c.EntityType != "user" {
		t.Fatalf("expected EntityType 'user', got %q", c.EntityType)
	}
	if c.ID != "u1" {
		t.Fatalf("expected ID 'u1', got %q", c.ID)
	}
	if c.Target != CompareVersion {
		t.Fatalf("expected Target CompareVersion, got %d", c.Target)
	}
	if c.Result != CompareEqual {
		t.Fatalf("expected Result CompareEqual, got %d", c.Result)
	}
	if string(c.Value) != "val" {
		t.Fatalf("expected Value 'val', got %q", c.Value)
	}
}

func TestEntityCompare_EmptyFields(t *testing.T) {
	c := EntityCompare{}
	if c.EntityType != "" {
		t.Fatalf("expected empty EntityType, got %q", c.EntityType)
	}
	if c.ID != "" {
		t.Fatalf("expected empty ID, got %q", c.ID)
	}
	if c.Value != nil {
		t.Fatalf("expected nil Value, got %v", c.Value)
	}
}

func TestTransactionEntityOp_PutFieldAssignment(t *testing.T) {
	op := TransactionEntityOp{
		Type:       "put",
		EntityType: "config",
		ID:         "c1",
		Data:       []byte("payload"),
	}
	if op.Type != "put" {
		t.Fatalf("expected Type 'put', got %q", op.Type)
	}
	if op.EntityType != "config" {
		t.Fatalf("expected EntityType 'config', got %q", op.EntityType)
	}
	if op.ID != "c1" {
		t.Fatalf("expected ID 'c1', got %q", op.ID)
	}
	if string(op.Data) != "payload" {
		t.Fatalf("expected Data 'payload', got %q", op.Data)
	}
}

func TestTransactionEntityOp_DeleteNoData(t *testing.T) {
	op := TransactionEntityOp{
		Type:       "delete",
		EntityType: "session",
		ID:         "s1",
	}
	if op.Data != nil {
		t.Fatalf("expected nil Data for delete, got %v", op.Data)
	}
}

func TestTransactionEntityRequest_FieldAssignment(t *testing.T) {
	req := TransactionEntityRequest{
		Compares: []EntityCompare{
			{EntityType: "user", ID: "u1", Target: CompareVersion, Result: CompareEqual},
		},
		Success: []TransactionEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("new")},
		},
		Failure: []TransactionEntityOp{
			{Type: "delete", EntityType: "user", ID: "u1"},
		},
		Consistency: consistency.Linearizable,
		ShardID:     7,
	}
	if len(req.Compares) != 1 {
		t.Fatalf("expected 1 compare, got %d", len(req.Compares))
	}
	if len(req.Success) != 1 {
		t.Fatalf("expected 1 success op, got %d", len(req.Success))
	}
	if len(req.Failure) != 1 {
		t.Fatalf("expected 1 failure op, got %d", len(req.Failure))
	}
	if req.Consistency != consistency.Linearizable {
		t.Fatalf("expected Linearizable consistency, got %v", req.Consistency)
	}
	if req.ShardID != 7 {
		t.Fatalf("expected ShardID 7, got %d", req.ShardID)
	}
}

func TestTransactionEntityRequest_EmptyFields(t *testing.T) {
	req := TransactionEntityRequest{}
	if len(req.Compares) != 0 {
		t.Fatalf("expected 0 compares, got %d", len(req.Compares))
	}
	if len(req.Success) != 0 {
		t.Fatalf("expected 0 success ops, got %d", len(req.Success))
	}
	if len(req.Failure) != 0 {
		t.Fatalf("expected 0 failure ops, got %d", len(req.Failure))
	}
}

func TestTransactionEntityResponse_Succeeded(t *testing.T) {
	resp := TransactionEntityResponse{
		Succeeded: true,
		Responses: [][]byte{[]byte("data")},
	}
	if !resp.Succeeded {
		t.Fatal("expected Succeeded=true")
	}
	if len(resp.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(resp.Responses))
	}
}

func TestTransactionEntityResponse_Failed(t *testing.T) {
	resp := TransactionEntityResponse{
		Succeeded: false,
		Responses: nil,
	}
	if resp.Succeeded {
		t.Fatal("expected Succeeded=false")
	}
	if resp.Responses != nil {
		t.Fatalf("expected nil Responses, got %v", resp.Responses)
	}
}

// ---------------------------------------------------------------------------
// ExecuteEntity - success paths
// ---------------------------------------------------------------------------

func TestBatchService_ExecuteEntity_Success(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			decoded, decErr := protocol.DecodeCommand(cmd)
			if decErr != nil {
				t.Fatalf("failed to decode command: %v", decErr)
			}
			if decoded.Op != protocol.OpBatch {
				t.Fatalf("expected OpBatch (%d), got %d", protocol.OpBatch, decoded.Op)
			}
			ops, decErr := protocol.DecodeBatch(decoded.Payload)
			if decErr != nil {
				t.Fatalf("failed to decode batch: %v", decErr)
			}
			if len(ops) != 2 {
				t.Fatalf("expected 2 ops, got %d", len(ops))
			}
			// Verify first op is a put with entity key "user/u1".
			if ops[0].Type != protocol.OpMVCCPut {
				t.Fatalf("expected OpMVCCPut for op[0], got %d", ops[0].Type)
			}
			if !bytes.Equal(ops[0].Key, []byte("user/u1")) {
				t.Fatalf("expected key 'user/u1', got %q", ops[0].Key)
			}
			if !bytes.Equal(ops[0].Value, []byte(`{"name":"alice"}`)) {
				t.Fatalf("expected value '{\"name\":\"alice\"}', got %q", ops[0].Value)
			}
			// Verify second op is a put with entity key "user/u2".
			if !bytes.Equal(ops[1].Key, []byte("user/u2")) {
				t.Fatalf("expected key 'user/u2', got %q", ops[1].Key)
			}
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewBatchService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte(`{"name":"alice"}`)},
			{Type: "put", EntityType: "user", ID: "u2", Data: []byte(`{"name":"bob"}`)},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	if len(resp.Results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(resp.Results))
	}
	for i, r := range resp.Results {
		if r.Index != i {
			t.Fatalf("expected result[%d].Index=%d, got %d", i, i, r.Index)
		}
		if r.Error != nil {
			t.Fatalf("expected nil error for result[%d], got %v", i, r.Error)
		}
	}
}

func TestBatchService_ExecuteEntity_MixedOps(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			decoded, decErr := protocol.DecodeCommand(cmd)
			if decErr != nil {
				t.Fatalf("failed to decode command: %v", decErr)
			}
			ops, decErr := protocol.DecodeBatch(decoded.Payload)
			if decErr != nil {
				t.Fatalf("failed to decode batch: %v", decErr)
			}
			if len(ops) != 3 {
				t.Fatalf("expected 3 ops, got %d", len(ops))
			}
			if ops[0].Type != protocol.OpMVCCPut {
				t.Fatalf("expected op[0] type OpMVCCPut, got %d", ops[0].Type)
			}
			if ops[1].Type != protocol.OpMVCCDelete {
				t.Fatalf("expected op[1] type OpMVCCDelete, got %d", ops[1].Type)
			}
			if ops[2].Type != protocol.OpMVCCPut {
				t.Fatalf("expected op[2] type OpMVCCPut, got %d", ops[2].Type)
			}
			// Verify entity key construction for delete.
			if !bytes.Equal(ops[1].Key, []byte("config/c1")) {
				t.Fatalf("expected delete key 'config/c1', got %q", ops[1].Key)
			}
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewBatchService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data1")},
			{Type: "delete", EntityType: "config", ID: "c1"},
			{Type: "put", EntityType: "user", ID: "u2", Data: []byte("data2")},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(resp.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(resp.Results))
	}
}

func TestBatchService_ExecuteEntity_CustomShardID(t *testing.T) {
	var capturedShardID uint64
	host := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, _ []byte) (sm.Result, error) {
			capturedShardID = shardID
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewBatchService(host, 1)
	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
		ShardID: 42,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if capturedShardID != 42 {
		t.Fatalf("expected shardID 42, got %d", capturedShardID)
	}
}

func TestBatchService_ExecuteEntity_DefaultShardID(t *testing.T) {
	var capturedShardID uint64
	host := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, _ []byte) (sm.Result, error) {
			capturedShardID = shardID
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewBatchService(host, 7)
	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if capturedShardID != 7 {
		t.Fatalf("expected default shardID 7, got %d", capturedShardID)
	}
}

// ---------------------------------------------------------------------------
// ExecuteEntity - error paths
// ---------------------------------------------------------------------------

func TestBatchService_ExecuteEntity_EmptyOps(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: nil,
	})
	if err == nil {
		t.Fatal("expected error for empty ops, got nil")
	}

	var emptyErr *BatchEntityEmptyOpsError
	if !errors.As(err, &emptyErr) {
		t.Fatalf("expected *BatchEntityEmptyOpsError, got %T: %v", err, err)
	}
}

func TestBatchService_ExecuteEntity_NilRequest(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil request, got nil")
	}

	var emptyErr *BatchEntityEmptyOpsError
	if !errors.As(err, &emptyErr) {
		t.Fatalf("expected *BatchEntityEmptyOpsError, got %T: %v", err, err)
	}
}

func TestBatchService_ExecuteEntity_EmptySliceOps(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{},
	})
	if err == nil {
		t.Fatal("expected error for empty ops slice, got nil")
	}

	var emptyErr *BatchEntityEmptyOpsError
	if !errors.As(err, &emptyErr) {
		t.Fatalf("expected *BatchEntityEmptyOpsError, got %T: %v", err, err)
	}
}

func TestBatchService_ExecuteEntity_InvalidEntityType(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty entity type, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

func TestBatchService_ExecuteEntity_EmptyID(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty ID, got nil")
	}

	var emptyIDErr *EntityEmptyIDError
	if !errors.As(err, &emptyIDErr) {
		t.Fatalf("expected *EntityEmptyIDError, got %T: %v", err, err)
	}
	if emptyIDErr.EntityType != "user" {
		t.Fatalf("expected EntityType 'user', got %q", emptyIDErr.EntityType)
	}
}

func TestBatchService_ExecuteEntity_InvalidOpType(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "update", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for invalid op type, got nil")
	}

	var invalidOpErr *InvalidEntityOpTypeError
	if !errors.As(err, &invalidOpErr) {
		t.Fatalf("expected *InvalidEntityOpTypeError, got %T: %v", err, err)
	}
	if invalidOpErr.OpType != "update" {
		t.Fatalf("expected OpType 'update', got %q", invalidOpErr.OpType)
	}
}

func TestBatchService_ExecuteEntity_ProposeError(t *testing.T) {
	sentinel := errors.New("raft timeout")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewBatchService(host, 1)
	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel error, got %v", pe.Unwrap())
	}
}

// TestBatchService_ExecuteEntity_AppError verifies that a state-machine-
// encoded application error (e.g. a unique-index violation rejected by
// handleBatch without a fatal Update error) is surfaced to the caller
// instead of being silently swallowed and reported as success.
func TestBatchService_ExecuteEntity_AppError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorConflict, "unique index violation: email")}, nil
		},
	}

	svc := NewBatchService(host, 1)
	resp, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte(`{"email":"a@example.com"}`)},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if resp != nil {
		t.Fatalf("expected nil response on app error, got %+v", resp)
	}

	var smErr *CommandConflictError
	if !errors.As(err, &smErr) {
		t.Fatalf("expected *CommandConflictError, got %T: %v", err, err)
	}
	if smErr.Message != "unique index violation: email" {
		t.Fatalf("expected message %q, got %q", "unique index violation: email", smErr.Message)
	}
}

func TestBatchService_ExecuteEntity_NotLeaderError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       10,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := NewBatchService(host, 10)
	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 10 {
		t.Fatalf("expected ShardID 10, got %d", nle.ShardID)
	}
	if nle.LeaderID != 2 {
		t.Fatalf("expected LeaderID 2, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "10.0.0.2:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.2:9100, got %s", nle.LeaderAddress)
	}
}

func TestBatchService_ExecuteEntity_SecondOpEmptyType(t *testing.T) {
	host := &mockHost{}
	svc := NewBatchService(host, 1)

	_, err := svc.ExecuteEntity(context.Background(), &BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
			{Type: "put", EntityType: "", ID: "u2", Data: []byte("data")},
		},
	})
	if err == nil {
		t.Fatal("expected error for empty entity type in second op, got nil")
	}

	var emptyTypeErr *EntityEmptyTypeError
	if !errors.As(err, &emptyTypeErr) {
		t.Fatalf("expected *EntityEmptyTypeError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// entityOpTypeHandlers map
// ---------------------------------------------------------------------------

func TestEntityOpTypeHandlers_ContainsExpectedEntries(t *testing.T) {
	if v, ok := entityOpTypeHandlers["put"]; !ok || v != protocol.OpMVCCPut {
		t.Fatalf("expected 'put' -> OpMVCCPut (%d), got %d (ok=%v)", protocol.OpMVCCPut, v, ok)
	}
	if v, ok := entityOpTypeHandlers["delete"]; !ok || v != protocol.OpMVCCDelete {
		t.Fatalf("expected 'delete' -> OpMVCCDelete (%d), got %d (ok=%v)", protocol.OpMVCCDelete, v, ok)
	}
}

func TestEntityOpTypeHandlers_DoesNotContainInvalid(t *testing.T) {
	for _, invalid := range []string{"update", "get", "range", "PUT", "DELETE", ""} {
		if _, ok := entityOpTypeHandlers[invalid]; ok {
			t.Fatalf("unexpected entry for %q in entityOpTypeHandlers", invalid)
		}
	}
}

func TestBatchEntityOp_FieldAssignment(t *testing.T) {
	op := BatchEntityOp{
		Type:       "put",
		EntityType: "user",
		ID:         "u1",
		Data:       []byte("data"),
	}
	if op.Type != "put" {
		t.Fatalf("expected Type 'put', got %q", op.Type)
	}
	if op.EntityType != "user" {
		t.Fatalf("expected EntityType 'user', got %q", op.EntityType)
	}
	if op.ID != "u1" {
		t.Fatalf("expected ID 'u1', got %q", op.ID)
	}
	if string(op.Data) != "data" {
		t.Fatalf("expected Data 'data', got %q", op.Data)
	}
}

func TestBatchEntityOp_DeleteHasNoData(t *testing.T) {
	op := BatchEntityOp{
		Type:       "delete",
		EntityType: "config",
		ID:         "c1",
	}
	if op.Data != nil {
		t.Fatalf("expected nil Data for delete, got %v", op.Data)
	}
}

func TestBatchEntityRequest_FieldAssignment(t *testing.T) {
	req := BatchEntityRequest{
		Ops: []BatchEntityOp{
			{Type: "put", EntityType: "user", ID: "u1", Data: []byte("data")},
		},
		Consistency: consistency.Strong,
		WriteMode:   writemode.Sync,
		ShardID:     42,
	}
	if len(req.Ops) != 1 {
		t.Fatalf("expected 1 op, got %d", len(req.Ops))
	}
	if req.Consistency != consistency.Strong {
		t.Fatalf("expected Strong consistency, got %v", req.Consistency)
	}
	if req.WriteMode != writemode.Sync {
		t.Fatalf("expected Sync write mode, got %v", req.WriteMode)
	}
	if req.ShardID != 42 {
		t.Fatalf("expected ShardID 42, got %d", req.ShardID)
	}
}

func TestBatchEntityRequest_EmptyOps(t *testing.T) {
	req := BatchEntityRequest{}
	if len(req.Ops) != 0 {
		t.Fatalf("expected 0 ops, got %d", len(req.Ops))
	}
}

func TestBatchEntityResponse_FieldAssignment(t *testing.T) {
	resp := BatchEntityResponse{
		Results: []BatchEntityOpResult{
			{Index: 0},
			{Index: 1},
		},
	}
	if len(resp.Results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(resp.Results))
	}
}

func TestBatchEntityResponse_EmptyResults(t *testing.T) {
	resp := BatchEntityResponse{}
	if len(resp.Results) != 0 {
		t.Fatalf("expected 0 results, got %d", len(resp.Results))
	}
}

func TestBatchEntityOpResult_FieldAssignment(t *testing.T) {
	result := BatchEntityOpResult{
		Index: 3,
		Error: nil,
	}
	if result.Index != 3 {
		t.Fatalf("expected Index 3, got %d", result.Index)
	}
	if result.Error != nil {
		t.Fatalf("expected nil Error, got %v", result.Error)
	}
}

func TestBatchEntityOpResult_WithError(t *testing.T) {
	err := &EntityEmptyTypeError{}
	result := BatchEntityOpResult{
		Index: 0,
		Error: err,
	}
	if result.Error == nil {
		t.Fatal("expected non-nil Error")
	}
}
