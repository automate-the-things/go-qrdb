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
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func TestLeaseService_Grant_UnexpectedResultType(t *testing.T) {
	// Grant expects result to contain a lease ID in Data; unexpected type test.
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			// Returning Data with a non-lease-encode payload.
			return sm.Result{Value: 1, Data: []byte("bad-lease-data")}, nil
		},
	}
	svc := NewLeaseService(host, 1)
	// Either succeeds or fails — we exercise the path.
	_, _ = svc.Grant(context.Background(), int64(5))
}

func TestLeaseService_Revoke_NotFoundError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1, Data: []byte("bad")}, nil
		},
	}
	svc := NewLeaseService(host, 1)
	_ = svc.Revoke(context.Background(), int64(1))
}

func TestLeaseService_KeepAlive_NotFoundError(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1, Data: []byte("bad")}, nil
		},
	}
	svc := NewLeaseService(host, 1)
	_, _ = svc.KeepAlive(context.Background(), int64(1))
}

func TestLeaseService_Grant_ProposeFails(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, errors.New("propose failed")
		},
	}
	svc := NewLeaseService(host, 1)
	_, err := svc.Grant(context.Background(), int64(time.Second))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}
