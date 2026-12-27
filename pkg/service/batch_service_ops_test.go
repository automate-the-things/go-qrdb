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
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestBatchService_Execute_RangeWithConsistencyReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("range read error")
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpGet, Key: []byte("a"), RangeEnd: []byte("z")},
	}
	_, err := svc.Execute(context.Background(), ops)
	if err == nil {
		t.Fatal("expected error for range read failure, got nil")
	}
}

func TestBatchService_Execute_WriteOnly(t *testing.T) {
	// Execute with only write ops takes the write-only batch path.
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v1")},
		{Type: OpPut, Key: []byte("k2"), Value: []byte("v2")},
		{Type: OpDelete, Key: []byte("k3")},
	}
	result, err := svc.Execute(context.Background(), ops)
	if err != nil {
		t.Fatalf("Execute write-only: %v", err)
	}
	if len(result.Responses) != 3 {
		t.Fatalf("expected 3 responses, got %d", len(result.Responses))
	}
}

func TestBatchService_ExecuteWithMode_PutAndDelete(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 1}, nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v1")},
		{Type: OpDelete, Key: []byte("k2")},
	}
	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.WALDurable)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(result.Responses))
	}
	for i, r := range result.Responses {
		if !r.Succeeded {
			t.Fatalf("response[%d].Succeeded=false, want true", i)
		}
	}
	if capturedMode != writemode.WALDurable {
		t.Fatalf("expected WALDurable mode, got %v", capturedMode)
	}
}

func TestBatchService_ExecuteWithMode_ReadGet(t *testing.T) {
	// executeGet is called when batch includes an OpGet.
	// Mock returns a *KeyValue so the type assertion succeeds.
	kvEntry := &KeyValue{Key: []byte("k"), Value: []byte("v")}
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return kvEntry, nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpGet, Key: []byte("k")},
	}
	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(result.Responses))
	}
	if !result.Responses[0].Succeeded {
		t.Fatal("expected Succeeded=true")
	}
	if len(result.Responses[0].Kvs) != 1 {
		t.Fatalf("expected 1 kv, got %d", len(result.Responses[0].Kvs))
	}
}

func TestBatchService_ExecuteWithMode_ReadRange(t *testing.T) {
	// executeRange is called when batch includes an OpRange.
	rr := &MVCCRangeResult{
		KeyValues: []*KeyValue{
			{Key: []byte("a"), Value: []byte("1")},
			{Key: []byte("b"), Value: []byte("2")},
		},
	}
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return rr, nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
	}
	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(result.Responses))
	}
	if result.Responses[0].Count != 2 {
		t.Fatalf("expected Count=2, got %d", result.Responses[0].Count)
	}
}

// executeGet path: key-not-found returns succeeded with empty Kvs.
// We use mockKeyNotFoundError which satisfies the keyNotFoundErr interface
// (has both Error() and KeyNotFound() methods).
func TestBatchService_Execute_GetKeyNotFound(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &mockKeyNotFoundError{key: "missing"}
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpGet, Key: []byte("missing")},
	}
	result, err := svc.Execute(context.Background(), ops)
	if err != nil {
		t.Fatalf("unexpected error on key-not-found: %v", err)
	}
	if !result.Responses[0].Succeeded {
		t.Fatal("expected Succeeded=true for missing key")
	}
	if len(result.Responses[0].Kvs) != 0 {
		t.Fatalf("expected empty Kvs, got %d", len(result.Responses[0].Kvs))
	}
}

// executeGet path: read error (non-knf) propagates.
func TestBatchService_Execute_GetReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{{Type: OpGet, Key: []byte("k")}}
	_, err := svc.Execute(context.Background(), ops)
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

// executeGet with RangeEnd set dispatches to executeRange.
func TestBatchService_Execute_GetWithRangeEnd(t *testing.T) {
	rr := &MVCCRangeResult{
		KeyValues: []*KeyValue{{Key: []byte("a"), Value: []byte("1")}},
	}
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			return rr, nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{{Type: OpGet, Key: []byte("a"), RangeEnd: []byte("z")}}
	result, err := svc.Execute(context.Background(), ops)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.Responses[0].Count != 1 {
		t.Fatalf("expected Count=1, got %d", result.Responses[0].Count)
	}
}

// executeGet: unexpected result type returns ReadError.
func TestBatchService_Execute_GetUnexpectedType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "wrong", nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{{Type: OpGet, Key: []byte("k")}}
	_, err := svc.Execute(context.Background(), ops)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

// executeRange: read error propagates.
func TestBatchService_Execute_RangeReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("range fail")
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{{Type: OpRange, Key: []byte("a"), RangeEnd: []byte("z")}}
	_, err := svc.Execute(context.Background(), ops)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

// executeRange: unexpected result type returns ReadError.
func TestBatchService_Execute_RangeUnexpectedType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "notarangeresult", nil
		},
	}
	svc := NewBatchService(host, 1)
	ops := []Op{{Type: OpRange, Key: []byte("a"), RangeEnd: []byte("z")}}
	_, err := svc.Execute(context.Background(), ops)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

// translateReadError: NotLeaderError maps to service-layer NotLeaderError.
func TestBatchService_TranslateReadError_NotLeader(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 7, LeaderID: 3, LeaderAddress: "h:9"}
		},
	}
	svc := NewBatchService(host, 7)
	ops := []Op{{Type: OpRange, Key: []byte("a"), RangeEnd: []byte("z")}}
	_, err := svc.Execute(context.Background(), ops)
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 7 {
		t.Fatalf("expected ShardID 7, got %d", nle.ShardID)
	}
}
