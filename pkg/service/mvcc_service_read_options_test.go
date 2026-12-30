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

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestMVCCKVService_ExistsWithConsistency_KeyNotFoundInterface(t *testing.T) {
	// keyNotFoundErr interface: has KeyNotFound() string method.
	// Use mockKeyNotFoundError from mvcc_service_test.go.
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &mockKeyNotFoundError{key: "k"}
		},
	}
	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for KeyNotFoundError")
	}
}

func TestMVCCKVService_GetRevisionWithConsistency_HostError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("consistency read error")
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetRevisionWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestMVCCKVService_GetAtRevisionWithConsistency_HostError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("at-revision read error")
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetAtRevisionWithConsistency(context.Background(), "k", 1, consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestMVCCKVService_RangeWithConsistency_HostError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("range consistency error")
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, _, _, err := svc.RangeWithConsistency(context.Background(), []byte("a"), []byte("z"), consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestMVCCKVService_PutWithLeaseAndMode_ReadUnexpectedType(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not-a-keyvalue", nil
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), int64(1), writemode.Sync)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ListStale_WithPrefix(t *testing.T) {
	rr := &MVCCRangeResult{
		KeyValues: []*KeyValue{
			{Key: []byte("user:alice"), Value: []byte("1")},
		},
	}
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return rr, nil
		},
	}
	svc := NewMVCCKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "user:")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(keys) != 1 {
		t.Fatalf("expected 1 key, got %d", len(keys))
	}
}

func TestMVCCKVService_ListStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("stale read failed")
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.ListStale(context.Background(), "")
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ScanStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("stale failure")
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.ScanStale(context.Background(), "pfx")
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_DeleteWithMode_Error(t *testing.T) {
	sentinel := errors.New("IO error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}
	svc := NewMVCCKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "k", writemode.WALDurable)
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_GetWithConsistency_Error(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestMVCCKVService_ExistsWithConsistency_Exists(t *testing.T) {
	kv := &KeyValue{Key: []byte("k"), Value: []byte("v")}
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return kv, nil
		},
	}
	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatal("expected exists=true")
	}
}

func TestMVCCKVService_ExistsWithConsistency_NoErrorIsTrue(t *testing.T) {
	// MVCCKVService.ExistsWithConsistency returns true whenever ReadWithConsistency
	// succeeds (no error), regardless of the result value.
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}
	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !exists {
		t.Fatal("expected exists=true when read succeeds")
	}
}

func TestMVCCKVService_ExistsWithConsistency_KeyNotFound(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &mockKeyNotFoundError{key: "k"}
		},
	}
	svc := NewMVCCKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for key-not-found")
	}
}

func TestMVCCKVService_PutWithLeaseAndMode_Error(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewMVCCKVService(host, 1)
	_, err := svc.PutWithLeaseAndMode(context.Background(), "k", []byte("v"), int64(0), writemode.Sync)
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}
