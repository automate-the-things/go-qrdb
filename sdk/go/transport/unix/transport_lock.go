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

package unix

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.LockClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// LockClient implementation
// ---------------------------------------------------------------------------

// LockAcquire acquires a distributed lock, blocking until acquired or the
// context is cancelled, through the Unix (gRPC-over-UDS) transport.
func (t *Transport) LockAcquire(ctx context.Context, req *transport.LockAcquireRequest) (*transport.LockInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LockAcquire(ctx, &pb.LockAcquireRequest{
		Key:       req.Key,
		HolderId:  req.HolderID,
		Ttl:       req.TTL,
		Reentrant: req.Reentrant,
	})
	if err != nil {
		return nil, mapGRPCError("LockAcquire", err)
	}

	return protoToLockInfo(resp.GetLock()), nil
}

// LockTryLock attempts to acquire the lock without blocking through the
// Unix transport. Returns an error if the lock is already held.
func (t *Transport) LockTryLock(ctx context.Context, req *transport.LockAcquireRequest) (*transport.LockInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LockTryLock(ctx, &pb.LockTryLockRequest{
		Key:       req.Key,
		HolderId:  req.HolderID,
		Ttl:       req.TTL,
		Reentrant: req.Reentrant,
	})
	if err != nil {
		return nil, mapGRPCError("LockTryLock", err)
	}

	return protoToLockInfo(resp.GetLock()), nil
}

// LockRelease releases the distributed lock identified by key and fencing
// token through the Unix transport.
func (t *Transport) LockRelease(ctx context.Context, req *transport.LockReleaseRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	_, err := t.client.LockRelease(ctx, &pb.LockReleaseRequest{
		Key:          req.Key,
		FencingToken: req.FencingToken,
	})
	if err != nil {
		return mapGRPCError("LockRelease", err)
	}

	return nil
}

// LockExtend refreshes the TTL of an existing lock through the Unix transport.
func (t *Transport) LockExtend(ctx context.Context, req *transport.LockExtendRequest) (*transport.LockInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LockExtend(ctx, &pb.LockExtendRequest{
		Key:          req.Key,
		FencingToken: req.FencingToken,
	})
	if err != nil {
		return nil, mapGRPCError("LockExtend", err)
	}

	return protoToLockInfo(resp.GetLock()), nil
}

// LockStatus returns the current lock state for key through the Unix transport.
// Returns nil if no lock is held for the key.
func (t *Transport) LockStatus(ctx context.Context, key string) (*transport.LockInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LockStatus(ctx, &pb.LockStatusRequest{
		Key: key,
	})
	if err != nil {
		return nil, mapGRPCError("LockStatus", err)
	}

	return protoToLockInfo(resp.GetLock()), nil
}

// LockList returns all active locks whose keys start with prefix through the
// Unix transport.
func (t *Transport) LockList(ctx context.Context, prefix string) (*transport.LockListResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LockList(ctx, &pb.LockListRequest{
		Prefix: prefix,
	})
	if err != nil {
		return nil, mapGRPCError("LockList", err)
	}

	locks := make([]*transport.LockInfo, len(resp.GetLocks()))
	for i, l := range resp.GetLocks() {
		locks[i] = protoToLockInfo(l)
	}

	return &transport.LockListResponse{Locks: locks}, nil
}

// ---------------------------------------------------------------------------
// Conversion helpers
// ---------------------------------------------------------------------------

// protoToLockInfo converts a proto LockInfo to a transport LockInfo.
func protoToLockInfo(l *pb.LockInfo) *transport.LockInfo {
	if l == nil {
		return nil
	}
	return &transport.LockInfo{
		Key:          l.GetKey(),
		FencingToken: l.GetFencingToken(),
		LeaseID:      l.GetLeaseId(),
		HolderID:     l.GetHolderId(),
		Reentrant:    l.GetReentrant(),
		AcquireCount: l.GetAcquireCount(),
		TTL:          l.GetTtl(),
		AcquiredAt:   l.GetAcquiredAt(),
	}
}
