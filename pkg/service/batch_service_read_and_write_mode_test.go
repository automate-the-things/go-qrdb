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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package service

import (
	"context"
	"errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestBatchService_ExecuteWithMode_WritePutOnly(t *testing.T) {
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
		{Type: OpPut, Key: []byte("k2"), Value: []byte("v2")},
	}

	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.WALDurable)
	if err != nil {
		t.Fatalf("ExecuteWithMode() unexpected error: %v", err)
	}
	if len(result.Responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(result.Responses))
	}
	for i, r := range result.Responses {
		if !r.Succeeded {
			t.Fatalf("response[%d].Succeeded = false, want true", i)
		}
	}
	if capturedMode != writemode.WALDurable {
		t.Fatalf("expected Relaxed mode, got %v", capturedMode)
	}
}

func TestBatchService_ExecuteWithMode_WriteDeleteOnly(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpDelete, Key: []byte("k1")},
	}

	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
	if err != nil {
		t.Fatalf("ExecuteWithMode() unexpected error: %v", err)
	}
	if len(result.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(result.Responses))
	}
	if !result.Responses[0].Succeeded {
		t.Fatal("response[0].Succeeded = false, want true")
	}
}

func TestBatchService_ExecuteWithMode_ReadOpGet(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			return &KeyValue{Key: []byte("k1"), Value: []byte("v1")}, nil
		},
	}

	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpGet, Key: []byte("k1")},
	}

	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.WALDurable)
	if err != nil {
		t.Fatalf("ExecuteWithMode() unexpected error: %v", err)
	}
	if len(result.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(result.Responses))
	}
	if !result.Responses[0].Succeeded {
		t.Fatal("response[0].Succeeded = false, want true")
	}
	if len(result.Responses[0].Kvs) != 1 {
		t.Fatalf("expected 1 kv, got %d", len(result.Responses[0].Kvs))
	}
}

func TestBatchService_ExecuteWithMode_ReadOpRange(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("k1"), Value: []byte("v1")},
					{Key: []byte("k2"), Value: []byte("v2")},
				},
			}, nil
		},
	}

	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpRange, Key: []byte("k"), RangeEnd: []byte("z")},
	}

	result, err := svc.ExecuteWithMode(context.Background(), ops, writemode.WALDurable)
	if err != nil {
		t.Fatalf("ExecuteWithMode() unexpected error: %v", err)
	}
	if len(result.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(result.Responses))
	}
	if result.Responses[0].Count != 2 {
		t.Fatalf("expected Count=2, got %d", result.Responses[0].Count)
	}
}

func TestBatchService_ExecuteWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft timeout")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpPut, Key: []byte("k"), Value: []byte("v")},
	}

	_, err := svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestBatchService_ExecuteWithMode_NotLeaderError(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       1,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := NewBatchService(host, 1)
	ops := []Op{
		{Type: OpPut, Key: []byte("k"), Value: []byte("v")},
	}

	_, err := svc.ExecuteWithMode(context.Background(), ops, writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderID != 2 {
		t.Fatalf("expected LeaderID 2, got %d", nle.LeaderID)
	}
}

func TestBatchService_ExecuteWithMode_NoWriteOps(t *testing.T) {
	var proposeCalled bool
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			proposeCalled = true
			return sm.Result{}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("v")}, nil
		},
	}

	svc := NewBatchService(host, 1)
	// Only GET ops - no writes should be proposed.
	ops := []Op{
		{Type: OpGet, Key: []byte("k")},
	}

	_, err := svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if proposeCalled {
		t.Fatal("ProposeWithMode should not be called when there are no write ops")
	}
}

func TestBatchService_executeGet_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &KeyValue{Key: []byte("mykey"), Value: []byte("myval")}, nil
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	resp, err := svc.executeGet(context.Background(), Op{Type: OpGet, Key: []byte("mykey")})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("Succeeded = false, want true")
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("expected 1 kv, got %d", len(resp.Kvs))
	}
}

func TestBatchService_executeGet_KeyNotFound(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &mockKeyNotFoundError{key: "absent"}
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	resp, err := svc.executeGet(context.Background(), Op{Type: OpGet, Key: []byte("absent")})
	if err != nil {
		t.Fatalf("key not found should return empty response, got error: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("Succeeded = false, want true (key not found is not an error for batch GET)")
	}
	if len(resp.Kvs) != 0 {
		t.Fatalf("expected 0 kvs for missing key, got %d", len(resp.Kvs))
	}
}

func TestBatchService_executeGet_WithRangeEnd_DelegatestoRange(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("ka"), Value: []byte("va")},
				},
			}, nil
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	// When RangeEnd is set on an OpGet, it should delegate to executeRange.
	resp, err := svc.executeGet(context.Background(), Op{
		Type:     OpGet,
		Key:      []byte("ka"),
		RangeEnd: []byte("kz"),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Count != 1 {
		t.Fatalf("expected Count=1, got %d", resp.Count)
	}
}

func TestBatchService_executeGet_ReadError(t *testing.T) {
	sentinel := errors.New("shard not ready")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	_, err := svc.executeGet(context.Background(), Op{Type: OpGet, Key: []byte("k")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestBatchService_executeGet_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not a kv", nil
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	_, err := svc.executeGet(context.Background(), Op{Type: OpGet, Key: []byte("k")})
	if err == nil {
		t.Fatal("expected error for unexpected result type, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestBatchService_executeRange_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("a"), Value: []byte("1")},
					{Key: []byte("b"), Value: []byte("2")},
				},
			}, nil
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	resp, err := svc.executeRange(context.Background(), Op{
		Type:     OpRange,
		Key:      []byte("a"),
		RangeEnd: []byte("z"),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Count != 2 {
		t.Fatalf("expected Count=2, got %d", resp.Count)
	}
	if !resp.Succeeded {
		t.Fatal("Succeeded = false, want true")
	}
}

func TestBatchService_executeRange_ReadError(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	_, err := svc.executeRange(context.Background(), Op{
		Type:     OpRange,
		Key:      []byte("a"),
		RangeEnd: []byte("z"),
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestBatchService_executeRange_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "wrong type", nil
		},
	}

	svc := &BatchService{host: host, shardID: 1}
	_, err := svc.executeRange(context.Background(), Op{
		Type:     OpRange,
		Key:      []byte("a"),
		RangeEnd: []byte("z"),
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestBatchService_translateReadError_NotLeader(t *testing.T) {
	svc := &BatchService{host: &mockHost{}, shardID: 1}
	err := svc.translateReadError(&quicraft.NotLeaderError{
		ShardID:       7,
		LeaderID:      3,
		LeaderAddress: "10.0.0.3:9100",
	})

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 7 {
		t.Fatalf("expected ShardID 7, got %d", nle.ShardID)
	}
}

func TestBatchService_translateReadError_Generic(t *testing.T) {
	svc := &BatchService{host: &mockHost{}, shardID: 1}
	sentinel := errors.New("disk I/O error")

	err := svc.translateReadError(sentinel)

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
	if !errors.Is(re.Unwrap(), sentinel) {
		t.Fatalf("expected inner sentinel, got %v", re.Unwrap())
	}
}
