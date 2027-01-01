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

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestKVService_ListStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []string{"k1", "k2"}, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "prefix/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}
}

func TestKVService_ListStale_NilResult(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "prefix/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if keys != nil {
		t.Fatalf("expected nil keys, got %v", keys)
	}
}

func TestKVService_ListStale_ReadError(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("stale error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ListStale(context.Background(), "p/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ListStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return 42, nil
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ListStale(context.Background(), "p/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ScanStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][]byte{"p/k1": []byte("v1")}, nil
		},
	}

	svc := NewKVService(host, 1)
	data, err := svc.ScanStale(context.Background(), "p/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(data) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(data))
	}
}

func TestKVService_ScanStale_NilResult(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	data, err := svc.ScanStale(context.Background(), "p/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data != nil {
		t.Fatalf("expected nil, got %v", data)
	}
}

func TestKVService_ScanStale_ReadError(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("io error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ScanStale(context.Background(), "p/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ScanStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return 99, nil
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ScanStale(context.Background(), "p/")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_PutWithMode_Success(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "key", []byte("val"), writemode.WALDurable)
	if err != nil {
		t.Fatalf("PutWithMode() unexpected error: %v", err)
	}
	if capturedMode != writemode.WALDurable {
		t.Fatalf("expected Relaxed, got %v", capturedMode)
	}
}

func TestKVService_PutWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "k", []byte("v"), writemode.Sync)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestKVService_DeleteWithMode_Success(t *testing.T) {
	var capturedMode writemode.Mode
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, mode writemode.Mode) (sm.Result, error) {
			capturedMode = mode
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "key", writemode.Sync)
	if err != nil {
		t.Fatalf("DeleteWithMode() unexpected error: %v", err)
	}
	if capturedMode != writemode.Sync {
		t.Fatalf("expected Strict, got %v", capturedMode)
	}
}

func TestKVService_DeleteWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "k", writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestKVService_GetWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return []byte("consistent-val"), nil
		},
	}

	svc := NewKVService(host, 1)
	val, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(val) != "consistent-val" {
		t.Fatalf("expected 'consistent-val', got %q", val)
	}
}

func TestKVService_GetWithConsistency_NotFound(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "missing", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error for nil result")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_GetWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("consistency error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_GetWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return 42, nil
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ListWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return []string{"k1", "k2"}, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.ListWithConsistency(context.Background(), "prefix/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}
}

func TestKVService_ListWithConsistency_NilResult(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	keys, err := svc.ListWithConsistency(context.Background(), "p/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if keys != nil {
		t.Fatalf("expected nil, got %v", keys)
	}
}

func TestKVService_ListWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("read error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ListWithConsistency(context.Background(), "p/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ScanWithConsistency_Success(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return map[string][]byte{"p/k": []byte("v")}, nil
		},
	}

	svc := NewKVService(host, 1)
	data, err := svc.ScanWithConsistency(context.Background(), "p/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(data) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(data))
	}
}

func TestKVService_ScanWithConsistency_NilResult(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	data, err := svc.ScanWithConsistency(context.Background(), "p/", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data != nil {
		t.Fatalf("expected nil, got %v", data)
	}
}

func TestKVService_ScanWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ScanWithConsistency(context.Background(), "p/", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ExistsWithConsistency_Found(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return []byte("val"), nil
		},
	}

	svc := NewKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatal("expected exists=true")
	}
}

func TestKVService_ExistsWithConsistency_NotFound_KVKeyNotFoundError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &KeyNotFoundError{Key: "k"}
		},
	}

	svc := NewKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for not found key")
	}
}

func TestKVService_ExistsWithConsistency_ReadError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("read error")
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_GetStale_NilResult(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	svc := NewKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	if err == nil {
		t.Fatal("expected error for nil result")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestFilterSystemKeys_WithSystemKey(t *testing.T) {
	keys := []string{"user/1", "__sys:meta", "user/2"}
	result := FilterInternalKeys(keys, "user/")
	if len(result) != 2 {
		t.Fatalf("expected 2 user keys, got %d: %v", len(result), result)
	}
	for _, k := range result {
		if k == "__sys:meta" {
			t.Fatal("system key should be filtered")
		}
	}
}

func TestFilterSystemKeys_SystemPrefix_NoFilter(t *testing.T) {
	keys := []string{"__sys:meta", "__sys:config"}
	result := FilterInternalKeys(keys, "__sys:")
	if len(result) != 2 {
		t.Fatalf("expected 2 keys (no filtering for system prefix), got %d", len(result))
	}
}

func TestFilterSystemMap_WithSystemKey(t *testing.T) {
	data := map[string][]byte{
		"user/1":     []byte("v1"),
		"__sys:meta": []byte("system"),
	}
	result := FilterInternalMap(data, "user/")
	if len(result) != 1 {
		t.Fatalf("expected 1 entry after filtering, got %d", len(result))
	}
	if _, ok := result["user/1"]; !ok {
		t.Fatal("expected 'user/1' to be present")
	}
}

func TestFilterSystemMap_SystemPrefix_NoFilter(t *testing.T) {
	data := map[string][]byte{
		"__sys:a": []byte("1"),
		"__sys:b": []byte("2"),
	}
	result := FilterInternalMap(data, "__sys:")
	if len(result) != 2 {
		t.Fatalf("expected 2 entries (no filtering for system prefix), got %d", len(result))
	}
}
