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

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestMVCCKVService_GetStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("stale-val")}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	val, err := svc.GetStale(context.Background(), "k")
	if err != nil {
		t.Fatalf("GetStale() unexpected error: %v", err)
	}
	if string(val) != "stale-val" {
		t.Fatalf("expected 'stale-val', got %q", val)
	}
}

func TestMVCCKVService_GetStale_ReadError(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "wrong", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("user/1"), Value: []byte("v1")},
					{Key: []byte("user/2"), Value: []byte("v2")},
				},
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "user/")
	if err != nil {
		t.Fatalf("ListStale() unexpected error: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}
}

func TestMVCCKVService_ListStale_EmptyPrefix(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("a"), Value: []byte("1")},
				},
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "")
	if err != nil {
		t.Fatalf("ListStale() unexpected error: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("expected 1 key, got %d", len(keys))
	}
}

func TestMVCCKVService_ListStale_ReadError(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("stale read error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListStale(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "bad type", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListStale(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ScanStale_NilResult(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	data, err := svc.ScanStale(context.Background(), "prefix/")
	if err != nil {
		t.Fatalf("ScanStale() unexpected error: %v", err)
	}
	if data != nil {
		t.Fatalf("expected nil result, got %v", data)
	}
}

func TestMVCCKVService_ScanStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{
				"prefix/k1": []byte("v1"),
				"prefix/k2": []byte("v2"),
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	data, err := svc.ScanStale(context.Background(), "prefix/")
	if err != nil {
		t.Fatalf("ScanStale() unexpected error: %v", err)
	}
	if len(data) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(data))
	}
}

func TestMVCCKVService_ScanStale_ReadError(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("backend error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ScanStale(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ScanStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []string{"bad"}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ScanStale(context.Background(), "prefix/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutWithMode_Success(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "key", []byte("val"), writemode.WALDurable)
	if err != nil {
		t.Fatalf("PutWithMode() unexpected error: %v", err)
	}
	if capturedMode != writemode.WALDurable {
		t.Fatalf("expected Relaxed mode, got %v", capturedMode)
	}
}

func TestMVCCKVService_PutWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewMVCCKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "key", []byte("val"), writemode.Sync)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutWithMode_NotLeader(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		},
	}

	svc := NewMVCCKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "key", []byte("val"), writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_DeleteWithMode_Success(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "key", writemode.Sync)
	if err != nil {
		t.Fatalf("DeleteWithMode() unexpected error: %v", err)
	}
	if capturedMode != writemode.Sync {
		t.Fatalf("expected Strict mode, got %v", capturedMode)
	}
}

func TestMVCCKVService_DeleteWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft unavailable")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewMVCCKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "key", writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("v")}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	val, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("GetWithConsistency() unexpected error: %v", err)
	}
	if string(val) != "v" {
		t.Fatalf("expected 'v', got %q", val)
	}
}

func TestMVCCKVService_GetWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("consistency error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return "bad type", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("user/1"), Value: []byte("v1")},
					{Key: []byte("user/2"), Value: []byte("v2")},
				},
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	keys, err := svc.ListWithConsistency(context.Background(), "user/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("ListWithConsistency() unexpected error: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}
}

func TestMVCCKVService_ListWithConsistency_EmptyPrefix(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{{Key: []byte("a"), Value: []byte("1")}},
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	keys, err := svc.ListWithConsistency(context.Background(), "", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("ListWithConsistency() unexpected error: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("expected 1 key, got %d", len(keys))
	}
}

func TestMVCCKVService_ListWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("read error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return "not a range result", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ScanWithConsistency_NilResult(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	data, err := svc.ScanWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data != nil {
		t.Fatalf("expected nil, got %v", data)
	}
}

func TestMVCCKVService_ScanWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return map[string][]byte{
				"prefix/k1": []byte("v1"),
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	data, err := svc.ScanWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(data) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(data))
	}
}

func TestMVCCKVService_ScanWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("backend error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ScanWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ScanWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return []string{"bad"}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ScanWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ExistsWithConsistency_Found(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("v")}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatal("expected exists=true, got false")
	}
}

func TestMVCCKVService_ExistsWithConsistency_NotFound(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &mockKeyNotFoundError{key: "missing"}
		},
	}

	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "missing", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error for missing key: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for missing key")
	}
}

func TestMVCCKVService_ExistsWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("consistency failure")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutWithLeaseAndMode_Success(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 5}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &KeyValue{
				Key:         []byte("k"),
				Value:       []byte("v"),
				ModRevision: 5,
				LeaseID:     42,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	kv, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), 42, writemode.WALDurable)
	if err != nil {
		t.Fatalf("PutWithLeaseAndMode() unexpected error: %v", err)
	}
	if kv == nil {
		t.Fatal("expected non-nil KeyValue")
	}
	if kv.ModRevision != 5 {
		t.Fatalf("expected ModRevision=5, got %d", kv.ModRevision)
	}
	if kv.LeaseID != 42 {
		t.Fatalf("expected LeaseID=42, got %d", kv.LeaseID)
	}
	if capturedMode != writemode.WALDurable {
		t.Fatalf("expected WALDurable mode, got %v", capturedMode)
	}
}

func TestMVCCKVService_PutWithLeaseAndMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), 1, writemode.Sync)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_PutWithLeaseAndMode_ReadError(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{Value: 3}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("read after write failed")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), 1, writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetRevisionWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 7}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	kv, err := svc.GetRevisionWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if kv.ModRevision != 7 {
		t.Fatalf("expected ModRevision=7, got %d", kv.ModRevision)
	}
}

func TestMVCCKVService_GetRevisionWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("read error")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetRevisionWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetRevisionWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return "bad", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetRevisionWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetAtRevisionWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &KeyValue{Key: []byte("k"), Value: []byte("historical"), ModRevision: 3}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	kv, err := svc.GetAtRevisionWithConsistency(context.Background(), "k", 3, consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if kv.ModRevision != 3 {
		t.Fatalf("expected ModRevision=3, got %d", kv.ModRevision)
	}
	if string(kv.Value) != "historical" {
		t.Fatalf("expected 'historical', got %q", kv.Value)
	}
}

func TestMVCCKVService_GetAtRevisionWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("compacted")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetAtRevisionWithConsistency(context.Background(), "k", 1, consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetAtRevisionWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return 42, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetAtRevisionWithConsistency(context.Background(), "k", 1, consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_RangeWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return &MVCCRangeResult{
				KeyValues: []*KeyValue{
					{Key: []byte("a"), Value: []byte("1")},
					{Key: []byte("b"), Value: []byte("2")},
				},
				// Count and Revision are deliberately different values so
				// this test cannot pass by coincidence if
				// RangeWithConsistency regresses to returning the revision
				// in the count's place.
				Count:    2,
				Revision: 10,
			}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	kvs, count, revision, err := svc.RangeWithConsistency(context.Background(), []byte("a"), []byte("z"), consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(kvs) != 2 {
		t.Fatalf("expected 2 kvs, got %d", len(kvs))
	}
	// RangeWithConsistency's second return value is the match count, not
	// the MVCC revision (see MVCCKVServicer.Range's doc comment, which
	// RangeWithConsistency shares the contract of).
	if count != 2 {
		t.Fatalf("expected count 2, got %d", count)
	}
	// The third return value is the MVCC revision the read was performed
	// at, threaded through distinctly from the count.
	if revision != 10 {
		t.Fatalf("expected revision 10, got %d", revision)
	}
}

// TestMVCCKVService_RangeWithConsistency_ThreadsSortOptions verifies
// WithSort's SortOrder and SortTarget are copied onto the MVCCRangeQuery
// built by RangeWithConsistency: a query without them answers in the wrong
// order and reports no error.
func TestMVCCKVService_RangeWithConsistency_ThreadsSortOptions(t *testing.T) {
	var capturedQuery interface{}

	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, query interface{}, _ consistency.ReadOptions) (interface{}, error) {
			capturedQuery = query
			return &MVCCRangeResult{KeyValues: []*KeyValue{}}, nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, _, _, err := svc.RangeWithConsistency(context.Background(), []byte("a"), []byte("z"), consistency.ReadOptions{}, WithSort(SortAscend, SortByValue))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	rq, ok := capturedQuery.(MVCCRangeQuery)
	if !ok {
		t.Fatalf("expected MVCCRangeQuery, got %T", capturedQuery)
	}
	if rq.SortOrder != SortAscend {
		t.Fatalf("expected SortOrder=SortAscend, got %v", rq.SortOrder)
	}
	if rq.SortTarget != SortByValue {
		t.Fatalf("expected SortTarget=SortByValue, got %v", rq.SortTarget)
	}
}

func TestMVCCKVService_RangeWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("shard unavailable")
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, _, _, err := svc.RangeWithConsistency(context.Background(), []byte("a"), []byte("z"), consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_RangeWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return "nope", nil
		},
	}

	svc := NewMVCCKVService(host, 1)
	_, _, _, err := svc.RangeWithConsistency(context.Background(), []byte("a"), []byte("z"), consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}
