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

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestTransactionService_ExecuteWithMode_GenericProposeError(t *testing.T) {
	sentinel := errors.New("mode error")
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}
	svc := NewTransactionService(host, 1)
	_, err := svc.ExecuteWithMode(context.Background(), nil, nil, nil, writemode.Sync)
	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected sentinel cause, got %v", pe.Unwrap())
	}
}

func TestTransactionService_ExecuteWithMode_SuccessOps(t *testing.T) {
	// Verify that successOps are reflected in the response.
	host := &mockHost{
		proposeWithModeFn: func(_ context.Context, _ uint64, _ []byte, _ writemode.Mode) (sm.Result, error) {
			// Data[0] = 1 means compares passed → success ops applied.
			return sm.Result{Value: 1, Data: []byte{1}}, nil
		},
	}
	svc := NewTransactionService(host, 1)
	successOps := []Op{
		{Type: OpPut, Key: []byte("sk"), Value: []byte("sv")},
	}
	resp, err := svc.ExecuteWithMode(context.Background(), nil, successOps, nil, writemode.Sync)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected Succeeded=true")
	}
}
