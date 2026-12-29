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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
)

// LockServicer defines the distributed lock management interface exposed
// to API handlers. It provides blocking and non-blocking lock acquisition
// with fencing tokens for safe distributed coordination.
type LockServicer interface {
	// Lock acquires a distributed lock, blocking until acquired or the
	// context is cancelled.
	Lock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error)

	// TryLock attempts to acquire a lock immediately. Returns a
	// *lock.LockHeldError if the lock is held by another owner.
	TryLock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error)

	// Unlock releases a held lock. The fencing token must match the
	// current lock state to prevent stale unlocks.
	Unlock(ctx context.Context, key string, fencingToken int64) error

	// Extend refreshes the TTL on a held lock without releasing it.
	// The fencing token must match the current lock state.
	Extend(ctx context.Context, key string, fencingToken int64) (*lock.Lock, error)

	// Status returns the current lock state for a key, or nil if the
	// key is not locked.
	Status(ctx context.Context, key string) (*lock.Lock, error)

	// List returns all active locks, optionally filtered by key prefix.
	List(ctx context.Context, prefix string) ([]*lock.Lock, error)
}

// LockService wraps a lock.Locker to implement LockServicer for use
// by protocol API handlers.
type LockService struct {
	locker lock.Locker
}

// Compile-time interface check.
var _ LockServicer = (*LockService)(nil)

// NewLockService creates a new LockServicer backed by the given services.
// All four service parameters must be non-nil.
func NewLockService(
	txSvc TransactionServicer,
	leaseSvc LeaseServicer,
	watchSvc WatchServicer,
	kvSvc MVCCKVServicer,
	logger *slog.Logger,
) (LockServicer, error) {
	opts := []lock.Option{lock.WithRetryable(lockWriteRetryable)}
	if tx, ok := baseTransactionService(txSvc); ok {
		opts = append(opts, lock.WithTokenFieldRetired(func() bool {
			return lockTokenFieldRetired(tx.host, tx.shardID)
		}))
	}
	locker, err := lock.NewLocker(txSvc, leaseSvc, watchSvc, kvSvc, logger, opts...)
	if err != nil {
		return nil, err
	}
	return &LockService{locker: locker}, nil
}

// TransactionUnwrapper is a TransactionServicer that decorates another one,
// such as a tenant's quota or a database's key namespace. Unwrap returns the
// decorated service.
type TransactionUnwrapper interface {
	Unwrap() TransactionServicer
}

// baseTransactionService follows txSvc's TransactionUnwrapper chain to the
// TransactionService under it, whose host and shard decide the lock token
// gate. A decorated service must reach it: a lock served through a tenant's
// or a database's wrapper would otherwise drop the fencing_token field while
// an older replica still reads it (go-qrdb#1088).
func baseTransactionService(txSvc TransactionServicer) (*TransactionService, bool) {
	for {
		switch tx := txSvc.(type) {
		case *TransactionService:
			return tx, tx != nil
		case TransactionUnwrapper:
			txSvc = tx.Unwrap()
		default:
			return nil, false
		}
	}
}

// lockTokenFieldRetired reports whether every replica of shardID's group
// reads a lock's fencing token from the key's create revision
// (featuregate.LockCreateRevisionToken), so the lock record may stop storing
// the field an older binary reads. A host that gates nothing runs one binary.
// lockWriteRetryable reports whether a lock-record write that failed with err
// may land if it is sent again: a NotLeaderError refused it while the shard's
// leadership moved, and an ErrOutcomeUnknown failure may or may not have
// committed. Any other error is proven final. The lock package's writes are
// compare-and-swaps, so a retry of one that did commit loses its compare and
// writes nothing.
func lockWriteRetryable(err error) bool {
	if _, ok := errors.AsType[*NotLeaderError](err); ok {
		return true
	}
	return errors.Is(err, ErrOutcomeUnknown)
}

func lockTokenFieldRetired(host Host, shardID uint64) bool {
	gated, ok := host.(FeatureGatedHost)
	return !ok || gated.FeatureEnabled(shardID, featuregate.LockCreateRevisionToken)
}

// Lock acquires a distributed lock, blocking until acquired or cancelled.
func (s *LockService) Lock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error) {
	return s.locker.Lock(ctx, lock.LockOptions{
		Key:       key,
		HolderID:  holderID,
		TTL:       ttl,
		Reentrant: reentrant,
	})
}

// TryLock attempts to acquire a lock immediately without blocking.
func (s *LockService) TryLock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error) {
	return s.locker.TryLock(ctx, lock.LockOptions{
		Key:       key,
		HolderID:  holderID,
		TTL:       ttl,
		Reentrant: reentrant,
	})
}

// Unlock releases a held lock validated by fencing token.
func (s *LockService) Unlock(ctx context.Context, key string, fencingToken int64) error {
	return s.locker.Unlock(ctx, key, fencingToken)
}

// Extend refreshes the TTL on a held lock.
func (s *LockService) Extend(ctx context.Context, key string, fencingToken int64) (*lock.Lock, error) {
	return s.locker.Extend(ctx, key, fencingToken)
}

// Status returns the current lock state for a key.
func (s *LockService) Status(ctx context.Context, key string) (*lock.Lock, error) {
	return s.locker.Status(ctx, key)
}

// List returns all active locks, optionally filtered by prefix.
func (s *LockService) List(ctx context.Context, prefix string) ([]*lock.Lock, error) {
	return s.locker.List(ctx, prefix)
}
