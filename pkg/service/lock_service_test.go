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
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

func TestLockService_NewLockService_NilTxSvc(t *testing.T) {
	_, err := NewLockService(nil, nil, nil, nil, nil)
	if err == nil {
		t.Fatal("expected error for nil txSvc, got nil")
	}
}

func TestLockService_NewLockService_NilLeaseSvc(t *testing.T) {
	txSvc := NewTransactionService(&mockHost{}, 1)
	_, err := NewLockService(txSvc, nil, nil, nil, nil)
	if err == nil {
		t.Fatal("expected error for nil leaseSvc, got nil")
	}
}

// lockMockWatchHub implements WatchHub for testing.
type lockMockWatchHub struct{}

func (m *lockMockWatchHub) Watch(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
	return nil, errors.New("watch not supported")
}

func (m *lockMockWatchHub) WatchPrefix(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
	return nil, errors.New("watch prefix not supported")
}

func newTestLockService(t *testing.T) LockServicer {
	t.Helper()
	return newTestLockServiceReadErr(t, &mockKeyNotFoundError{key: "k"})
}

// newTestLockServiceReadErr builds a LockService over a real MVCCKVService
// whose every read fails with readErr, as the Raft host returned it.
func newTestLockServiceReadErr(t *testing.T, readErr error) LockServicer {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	svc, err := NewLockService(
		NewTransactionService(&mockHost{
			syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
				return sm.Result{Value: 1, Data: []byte{1}}, nil
			},
		}, 1),
		NewLeaseService(&mockHost{
			syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
				return sm.Result{Value: 1}, nil
			},
		}, 1),
		NewWatchService(&lockMockWatchHub{}),
		NewMVCCKVService(&mockHost{
			syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
				return nil, readErr
			},
		}, 1),
		logger,
	)
	if err != nil {
		t.Fatalf("NewLockService: %v", err)
	}
	return svc
}

func TestLockService_NewLockService_Success(t *testing.T) {
	svc := newTestLockService(t)
	if svc == nil {
		t.Fatal("expected non-nil LockService")
	}
}

func TestLockService_Unlock_KeyNotLocked(t *testing.T) {
	svc := newTestLockService(t)
	ctx := context.Background()

	err := svc.Unlock(ctx, "no-such-key", 42)
	var notFound *lock.LockNotFoundError
	if !errors.As(err, &notFound) || notFound.Key != "no-such-key" {
		t.Fatalf("Unlock error = %v, want LockNotFoundError{Key: no-such-key}", err)
	}
}

// TestLockService_Unlock_ReadErrorKeepsItsClass pins that a failed read is
// not reported as a missing lock: the caller sees the service's ReadError.
func TestLockService_Unlock_ReadErrorKeepsItsClass(t *testing.T) {
	svc := newTestLockServiceReadErr(t, errors.New("raft: read timed out"))

	err := svc.Unlock(context.Background(), "k", 42)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("Unlock error = %v, want *ReadError", err)
	}
	var notFound *lock.LockNotFoundError
	if errors.As(err, &notFound) {
		t.Fatalf("Unlock reported a read failure as LockNotFoundError: %v", err)
	}
}

func TestLockService_Extend_KeyNotLocked(t *testing.T) {
	svc := newTestLockService(t)
	ctx := context.Background()

	_, err := svc.Extend(ctx, "no-such-key", 42)
	var notFound *lock.LockNotFoundError
	if !errors.As(err, &notFound) || notFound.Key != "no-such-key" {
		t.Fatalf("Extend error = %v, want LockNotFoundError{Key: no-such-key}", err)
	}
}

// TestLockService_Extend_ReadErrorKeepsItsClass pins that a failed read is
// not reported as a missing lock: the caller sees the service's ReadError.
func TestLockService_Extend_ReadErrorKeepsItsClass(t *testing.T) {
	svc := newTestLockServiceReadErr(t, errors.New("raft: read timed out"))

	_, err := svc.Extend(context.Background(), "k", 42)
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("Extend error = %v, want *ReadError", err)
	}
}

func TestLockService_Status_NotLocked(t *testing.T) {
	svc := newTestLockService(t)
	ctx := context.Background()

	lk, err := svc.Status(ctx, "no-such-key")
	if err != nil || lk != nil {
		t.Fatalf("Status = (%+v, %v), want (nil, nil) for a key that is not locked", lk, err)
	}
}

// TestLockService_Status_ReadErrorKeepsItsClass pins that a failed read is
// returned as the service's ReadError, not reported as "not locked".
func TestLockService_Status_ReadErrorKeepsItsClass(t *testing.T) {
	svc := newTestLockServiceReadErr(t, errors.New("raft: read timed out"))

	lk, err := svc.Status(context.Background(), "k")
	if lk != nil {
		t.Fatalf("Status returned a lock on a failed read: %+v", lk)
	}
	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("Status error = %v, want *ReadError", err)
	}
}
