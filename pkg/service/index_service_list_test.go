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
)

func TestIndexService_ListIndexes_Success(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []string{"idx_name", "idx_email"}, nil
		},
	}

	svc := NewIndexService(host, 1)
	names, err := svc.ListIndexes(context.Background())
	if err != nil {
		t.Fatalf("ListIndexes() unexpected error: %v", err)
	}
	if len(names) != 2 {
		t.Fatalf("expected 2 names, got %d", len(names))
	}
	if names[0] != "idx_name" {
		t.Fatalf("expected idx_name, got %q", names[0])
	}
}

func TestIndexService_ListIndexes_Empty(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []string{}, nil
		},
	}

	svc := NewIndexService(host, 1)
	names, err := svc.ListIndexes(context.Background())
	if err != nil {
		t.Fatalf("ListIndexes() unexpected error: %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("expected 0 names, got %d", len(names))
	}
}

func TestIndexService_ListIndexes_ReadError(t *testing.T) {
	sentinel := errors.New("shard error")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.ListIndexes(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
}

func TestIndexService_ListIndexes_UnexpectedType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not a string slice", nil
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.ListIndexes(context.Background())
	if err == nil {
		t.Fatal("expected error for unexpected type, got nil")
	}
	var urt *unexpectedResultTypeError
	if !errors.As(err, &urt) {
		t.Fatalf("expected *unexpectedResultTypeError, got %T: %v", err, err)
	}
}

func TestIndexService_ListIndexes_NotLeader(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.ListIndexes(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
}
