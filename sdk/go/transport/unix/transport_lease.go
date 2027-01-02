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
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.LeaseClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// LeaseClient implementation
// ---------------------------------------------------------------------------

// mapLeaseAbsent is mapGRPCError for the lease-by-ID endpoints. It mirrors
// sdk/go/transport/grpc's function of the same name: the unix transport is
// gRPC over a domain socket talking to the identical pkg/api/grpc server, so
// it receives the identical codes.NotFound for both service.LeaseNotFoundError
// and service.LeaseExpiredError and needs the identical message-text split to
// tell them apart (go-qrdb#169, completing #141 for the lease family), and to
// tell them from a codes.NotFound about something else, such as the client's
// database. See the grpc package's mapLeaseAbsent for the full rationale,
// including what is not established about service.LeaseExpiredError's
// production reachability.
func mapLeaseAbsent(method string, leaseID int64, err error) error {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.NotFound {
		return mapGRPCError(method, err)
	}
	switch msg := st.Message(); {
	case strings.Contains(msg, "lease expired: "):
		return &transport.LeaseExpiredError{LeaseID: leaseID}
	case strings.Contains(msg, "lease not found: "):
		return &transport.LeaseNotFoundError{LeaseID: leaseID}
	}
	return mapGRPCError(method, err)
}

// mapOpsNotFoundError mirrors sdk/go/transport/grpc's function of the same
// name: ExecuteTransaction and ExecuteBatch's only NotFound-classed outcome
// is a write naming a lease the state machine does not hold, so the lease ID
// is read back out of the request's own ops rather than guessed from the
// server's message text. See the grpc package's copy for the full rationale.
func mapOpsNotFoundError(method string, ops []transport.Op, err error) error {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.NotFound {
		return mapGRPCError(method, err)
	}
	if id, found := transport.FirstLeaseID(ops); found {
		return &transport.LeaseNotFoundError{LeaseID: id}
	}
	return mapGRPCError(method, err)
}

// LeaseGrant creates a new lease with the specified TTL in seconds.
func (t *Transport) LeaseGrant(ctx context.Context, ttl int64) (*transport.LeaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LeaseGrant(ctx, &pb.LeaseGrantRequest{
		Ttl: ttl,
	})
	if err != nil {
		return nil, mapGRPCError("LeaseGrant", err)
	}

	return protoToLeaseInfo(resp.GetLease()), nil
}

// LeaseRevoke immediately expires a lease and deletes attached keys.
func (t *Transport) LeaseRevoke(ctx context.Context, leaseID int64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	_, err := t.client.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{
		LeaseId: leaseID,
	})
	if err != nil {
		return mapLeaseAbsent("LeaseRevoke", leaseID, err)
	}
	return nil
}

// LeaseKeepAlive resets the TTL on an existing lease.
func (t *Transport) LeaseKeepAlive(ctx context.Context, leaseID int64) (*transport.LeaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LeaseKeepAlive(ctx, &pb.LeaseKeepAliveRequest{
		LeaseId: leaseID,
	})
	if err != nil {
		return nil, mapLeaseAbsent("LeaseKeepAlive", leaseID, err)
	}

	return protoToLeaseInfo(resp.GetLease()), nil
}

// LeaseTimeToLive returns the current state of a lease.
func (t *Transport) LeaseTimeToLive(ctx context.Context, leaseID int64) (*transport.LeaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{
		LeaseId: leaseID,
	})
	if err != nil {
		return nil, mapLeaseAbsent("LeaseTimeToLive", leaseID, err)
	}

	return protoToLeaseInfo(resp.GetLease()), nil
}

// LeaseList returns all active leases.
func (t *Transport) LeaseList(ctx context.Context) ([]*transport.LeaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.LeaseList(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("LeaseList", err)
	}

	leases := make([]*transport.LeaseInfo, len(resp.GetLeases()))
	for i, l := range resp.GetLeases() {
		leases[i] = protoToLeaseInfo(l)
	}

	return leases, nil
}

// ---------------------------------------------------------------------------
// Proto conversion helpers
// ---------------------------------------------------------------------------

// protoToLeaseInfo converts a proto Lease to a transport LeaseInfo.
func protoToLeaseInfo(l *pb.Lease) *transport.LeaseInfo {
	if l == nil {
		return nil
	}
	return &transport.LeaseInfo{
		ID:           l.GetId(),
		TTL:          l.GetTtl(),
		GrantedTTL:   l.GetGrantedTtl(),
		RemainingTTL: l.GetRemainingTtl(),
		Keys:         l.GetKeys(),
	}
}
