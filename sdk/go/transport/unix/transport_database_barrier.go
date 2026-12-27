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
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sealconv"
)

// SealDatabase seals a database's encryption barrier via the DatabaseSeal gRPC
// method over the Unix domain socket.
func (t *Transport) SealDatabase(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if _, err := t.client.DatabaseSeal(ctx, &pb.DatabaseSealRequest{Name: name}); err != nil {
		return mapGRPCError("SealDatabase", err)
	}
	return nil
}

// UnsealDatabase unseals a database's encryption barrier via the DatabaseUnseal
// gRPC method over the Unix domain socket.
func (t *Transport) UnsealDatabase(ctx context.Context, name, secret string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if err := t.requireTLS(transport.DatabaseUnsealSecret(secret)); err != nil {
		return err
	}
	if _, err := t.client.DatabaseUnseal(ctx, &pb.DatabaseUnsealRequest{Name: name, Secret: secret}); err != nil {
		return mapGRPCError("UnsealDatabase", err)
	}
	return nil
}

// DatabaseBarrierStatus returns a database barrier's status via the
// DatabaseBarrierStatus gRPC method over the Unix domain socket.
func (t *Transport) DatabaseBarrierStatus(ctx context.Context, name string) (*transport.DatabaseBarrierStatus, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.DatabaseBarrierStatus(ctx, &pb.DatabaseBarrierStatusRequest{Name: name})
	if err != nil {
		return nil, mapGRPCError("DatabaseBarrierStatus", err)
	}
	return &transport.DatabaseBarrierStatus{
		Sealed:         resp.GetSealed(),
		Strategy:       resp.GetStrategy(),
		HardwareBacked: resp.GetHardwareBacked(),
		InitializedAt:  time.Unix(resp.GetInitializedAtUnix(), 0),
		ClusterSeal:    sealconv.FromProto(resp.GetClusterSeal()),
		KeyProvider:    holderconv.TenantBarrierKeyProviderFromPB(resp.GetKeyProvider()),
	}, nil
}
