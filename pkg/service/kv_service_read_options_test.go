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
	qcsmkv "github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestFilterSystemKeys_SystemPrefix_RetainsAll(t *testing.T) {
	keys := []string{"__sys:config", "__sys:version", "user:alice"}
	result := FilterInternalKeys(keys, "__sys:")
	// When prefix is system, all keys pass through unchanged.
	if len(result) != 3 {
		t.Fatalf("expected 3 keys with sys prefix, got %d", len(result))
	}
}

func TestFilterSystemKeys_UserPrefix_FiltersSystem(t *testing.T) {
	keys := []string{"user:alice", "__sys:config", "user:bob"}
	result := FilterInternalKeys(keys, "user:")
	if len(result) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(result))
	}
}

func TestKVService_ExistsWithConsistency_KVKeyNotFoundReturnsFalse(t *testing.T) {
	// ExistsWithConsistency checks both *KeyNotFoundError and *kv.KeyNotFoundError.
	// Import kv to get the real error type.
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &qcsmkv.KeyNotFoundError{Key: "k"}
		},
	}
	svc := NewKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for kv.KeyNotFoundError")
	}
}

func TestKVService_ListStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewKVService(host, 1)
	keys, err := svc.ListStale(context.Background(), "pfx")
	if keys != nil {
		t.Fatal("expected nil keys on error")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestKVService_ScanStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, errors.New("stale read failure")
		},
	}
	svc := NewKVService(host, 1)
	result, err := svc.ScanStale(context.Background(), "pfx")
	if result != nil {
		t.Fatal("expected nil result on error")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_PutWithMode_NotLeaderError(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		},
	}
	svc := NewKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "k", []byte("v"), writemode.Sync)
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestKVService_PutWithMode_GenericError(t *testing.T) {
	sentinel := errors.New("write stall")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}
	svc := NewKVService(host, 1)
	err := svc.PutWithMode(context.Background(), "k", []byte("v"), writemode.Sync)
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestKVService_DeleteWithMode_GenericError(t *testing.T) {
	sentinel := errors.New("disk io error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}
	svc := NewKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "k", writemode.WALDurable)
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected sentinel cause, got %v", pe.Unwrap())
	}
}

func TestKVService_DeleteWithMode_NotLeader(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 5}
		},
	}
	svc := NewKVService(host, 1)
	err := svc.DeleteWithMode(context.Background(), "k", writemode.Sync)
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderID != 5 {
		t.Fatalf("expected LeaderID 5, got %d", nle.LeaderID)
	}
}

func TestKVService_GetWithConsistency_Nil(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}
	svc := NewKVService(host, 1)
	val, err := svc.GetWithConsistency(context.Background(), "missing", consistency.ReadOptions{})
	if val != nil {
		t.Fatalf("expected nil val, got %v", val)
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_GetWithConsistency_Error(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 2}
		},
	}
	svc := NewKVService(host, 2)
	_, err := svc.GetWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}

func TestKVService_ListWithConsistency_Error(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("timeout")
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.ListWithConsistency(context.Background(), "", consistency.ReadOptions{})
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ListWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return map[string]string{}, nil
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.ListWithConsistency(context.Background(), "", consistency.ReadOptions{})
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ScanWithConsistency_Error(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("network error")
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.ScanWithConsistency(context.Background(), "", consistency.ReadOptions{})
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ScanWithConsistency_UnexpectedType(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return "notamap", nil
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.ScanWithConsistency(context.Background(), "", consistency.ReadOptions{})
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestKVService_ExistsWithConsistency_Exists(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return []byte("v"), nil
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

func TestKVService_ExistsWithConsistency_NilResultIsFalse(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, nil
		},
	}
	svc := NewKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exists {
		t.Fatal("expected exists=false for nil result")
	}
}

func TestKVService_ExistsWithConsistency_KeyNotFoundReturnsFalse(t *testing.T) {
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
		t.Fatal("expected exists=false for KeyNotFoundError")
	}
}

func TestKVService_ExistsWithConsistency_OtherError(t *testing.T) {
	host := &mockHost{
		readWithConsistencyFn: func(_ context.Context, _ uint64, _ interface{}, _ consistency.ReadOptions) (interface{}, error) {
			return nil, errors.New("network timeout")
		},
	}
	svc := NewKVService(host, 1)
	exists, err := svc.ExistsWithConsistency(context.Background(), "k", consistency.ReadOptions{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if exists {
		t.Fatal("expected exists=false on error")
	}
}

// FilterInternalMap – verify internal keys are stripped from user prefixes
// but retained when targeting the system namespace.
func TestFilterSystemMap_StripsSysKeys(t *testing.T) {
	data := map[string][]byte{
		"user:alice":    {1},
		"__sys:config":  {2},
		"__sys:version": {3},
	}
	result := FilterInternalMap(data, "user:")
	if _, ok := result["user:alice"]; !ok {
		t.Fatal("expected user:alice to be retained")
	}
	if _, ok := result["__sys:config"]; ok {
		t.Fatal("expected __sys:config to be removed")
	}
}

func TestFilterSystemMap_RetainsSysKeysWhenSysPrefix(t *testing.T) {
	data := map[string][]byte{
		"__sys:config":  {1},
		"__sys:version": {2},
	}
	result := FilterInternalMap(data, "__sys:")
	if len(result) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(result))
	}
}

func TestFilterSystemMap_EmptyMap(t *testing.T) {
	result := FilterInternalMap(map[string][]byte{}, "pfx")
	if len(result) != 0 {
		t.Fatalf("expected empty result, got %d entries", len(result))
	}
}

func TestNewKVService_WithOptions(t *testing.T) {
	var optApplied bool
	opt := KVServiceOption(func(s *KVService) { optApplied = true })
	svc := NewKVService(&mockHost{}, 1, opt)
	if svc == nil {
		t.Fatal("expected non-nil KVService")
	}
	if !optApplied {
		t.Fatal("expected option to be applied")
	}
}

func TestKVService_GetStale_Success(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []byte("stale-val"), nil
		},
	}
	svc := NewKVService(host, 1)
	val, err := svc.GetStale(context.Background(), "k")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(val) != "stale-val" {
		t.Fatalf("expected stale-val, got %s", string(val))
	}
}

func TestKVService_GetStale_UnexpectedType(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return 999, nil
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T", err)
	}
}

func TestKVService_GetStale_Error(t *testing.T) {
	host := &mockHost{
		staleReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1}
		},
	}
	svc := NewKVService(host, 1)
	_, err := svc.GetStale(context.Background(), "k")
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T", err)
	}
}
