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
