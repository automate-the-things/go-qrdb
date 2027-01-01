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

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestTransactionService_ExecuteWithMode_Success(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
			decoded, err := protocol.DecodeCommand(cmd)
			if err != nil {
				return sm.Result{}, err
			}
			if decoded.Op != protocol.OpTransaction {
				return sm.Result{}, errors.New("expected OpTransaction")
			}
			return sm.Result{Value: 10, Data: []byte{1}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	compares := []Compare{
		{Key: []byte("k"), Target: CompareVersion, Result: CompareEqual, Version: 1},
	}
	successOps := []Op{{Type: OpPut, Key: []byte("k"), Value: []byte("v")}}

	resp, err := svc.ExecuteWithMode(context.Background(), compares, successOps, nil, writemode.WALDurable)
	if err != nil {
		t.Fatalf("ExecuteWithMode() unexpected error: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("Succeeded = false, want true")
	}
	if resp.Revision != 10 {
		t.Fatalf("expected Revision=10, got %d", resp.Revision)
	}
	if len(resp.Responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(resp.Responses))
	}
}

func TestTransactionService_ExecuteWithMode_ProposeError(t *testing.T) {
	sentinel := errors.New("raft unavailable")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewTransactionService(host, 1)
	_, err := svc.ExecuteWithMode(context.Background(), nil, nil, nil, writemode.WALDurable)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
}

func TestTransactionService_ExecuteWithMode_NotLeader(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       1,
				LeaderID:      3,
				LeaderAddress: "10.0.0.3:9100",
			}
		},
	}

	svc := NewTransactionService(host, 1)
	_, err := svc.ExecuteWithMode(context.Background(), nil, nil, nil, writemode.Sync)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.LeaderID != 3 {
		t.Fatalf("expected LeaderID 3, got %d", nle.LeaderID)
	}
}

func TestTransactionService_ExecuteWithMode_FailureBranch(t *testing.T) {
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			// Data[0] = 0 means compares failed → failure branch.
			return sm.Result{Value: 7, Data: []byte{0}}, nil
		},
	}

	svc := NewTransactionService(host, 1)
	failureOps := []Op{
		{Type: OpDelete, Key: []byte("stale")},
		{Type: OpDelete, Key: []byte("old")},
	}

	resp, err := svc.ExecuteWithMode(context.Background(), nil, nil, failureOps, writemode.WALDurable)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.Succeeded {
		t.Fatal("Succeeded = true, want false (failure branch)")
	}
	if len(resp.Responses) != 2 {
		t.Fatalf("expected 2 responses for failure ops, got %d", len(resp.Responses))
	}
}
