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

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.BackupClient = (*Transport)(nil)

// CreateBackup captures a new backup via the BackupCreate RPC over the Unix
// domain socket.
func (t *Transport) CreateBackup(ctx context.Context, req *transport.BackupRequest) (*transport.BackupInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := transport.RequireBackupScope(ctx, t.Capabilities, "CreateBackup", req.Tenants, req.Databases); err != nil {
		return nil, err
	}

	resp, err := t.client.BackupCreate(ctx, &pb.BackupCreateRequest{
		Destination:   req.Destination,
		Compression:   string(req.Compression),
		Encryption:    string(req.Encryption),
		KeyProviderId: req.KeyProviderID,
		KeyRef:        req.KeyRef,
		Metadata:      req.Metadata,
		ShardIds:      req.ShardIDs,
		Tenants:       req.Tenants,
		Databases:     req.Databases,
	})
	if err != nil {
		return nil, mapGRPCError("CreateBackup", err)
	}

	return protoToBackupInfo(resp), nil
}

// ListBackups returns metadata for all backups via the BackupList RPC over
// the Unix domain socket.
func (t *Transport) ListBackups(ctx context.Context) ([]transport.BackupInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.BackupList(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, mapGRPCError("ListBackups", err)
	}

	backups := make([]transport.BackupInfo, len(resp.GetBackups()))
	for i, b := range resp.GetBackups() {
		backups[i] = *protoToBackupInfo(b)
	}
	return backups, nil
}

// GetBackup returns metadata for a backup by ID via the BackupGet RPC over
// the Unix domain socket.
func (t *Transport) GetBackup(ctx context.Context, id string) (*transport.BackupInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.BackupGet(ctx, &pb.BackupGetRequest{Id: id})
	if err != nil {
		return nil, mapGRPCError("GetBackup", err)
	}
	return protoToBackupInfo(resp), nil
}

// DeleteBackup removes a backup by ID via the BackupDelete RPC over the Unix
// domain socket.
func (t *Transport) DeleteBackup(ctx context.Context, id string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	if _, err := t.client.BackupDelete(ctx, &pb.BackupDeleteRequest{Id: id}); err != nil {
		return mapGRPCError("DeleteBackup", err)
	}
	return nil
}

// RestoreBackup restores shards via the BackupRestore RPC over the Unix
// domain socket.
func (t *Transport) RestoreBackup(ctx context.Context, req *transport.RestoreRequest) (*transport.RestoreResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := transport.RequireBackupScope(ctx, t.Capabilities, "RestoreBackup", req.Tenants, req.Databases); err != nil {
		return nil, err
	}

	resp, err := t.client.BackupRestore(ctx, &pb.BackupRestoreRequest{
		BackupId:         req.BackupID,
		TargetShards:     req.TargetShards,
		Tenants:          req.Tenants,
		Databases:        req.Databases,
		ValidateFirst:    req.ValidateFirst,
		DecryptionKeyRef: req.DecryptionKeyRef,
		AllowPlaintext:   req.AllowPlaintext,
	})
	if err != nil {
		return nil, mapGRPCError("RestoreBackup", err)
	}

	errs := make([]transport.ShardError, len(resp.GetErrors()))
	for i, e := range resp.GetErrors() {
		errs[i] = transport.ShardError{ShardID: e.GetShardId(), Message: e.GetMessage()}
	}
	return &transport.RestoreResult{
		BackupID:       resp.GetBackupId(),
		ShardsRestored: int(resp.GetShardsRestored()),
		Duration:       time.Duration(resp.GetDurationNs()),
		Errors:         errs,
	}, nil
}

// VerifyBackup verifies a backup's integrity via the BackupVerify RPC over
// the Unix domain socket.
func (t *Transport) VerifyBackup(ctx context.Context, id string) (*transport.VerifyResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.BackupVerify(ctx, &pb.BackupVerifyRequest{Id: id})
	if err != nil {
		return nil, mapGRPCError("VerifyBackup", err)
	}
	return &transport.VerifyResult{
		Valid:            resp.GetValid(),
		ChecksumMatch:    resp.GetChecksumMatch(),
		ExpectedChecksum: resp.GetExpectedChecksum(),
		ActualChecksum:   resp.GetActualChecksum(),
		Errors:           resp.GetErrors(),
	}, nil
}

// protoToBackupInfo converts a proto BackupInfo to its transport representation.
func protoToBackupInfo(b *pb.BackupInfo) *transport.BackupInfo {
	if b == nil {
		return nil
	}
	return &transport.BackupInfo{
		ID:            b.GetId(),
		Timestamp:     time.Unix(0, b.GetTimestampNs()),
		Size:          b.GetSize(),
		ShardCount:    int(b.GetShardCount()),
		Status:        transport.BackupStatus(b.GetStatus()),
		Checksum:      b.GetChecksum(),
		Destination:   b.GetDestination(),
		Compression:   transport.CompressionType(b.GetCompression()),
		Encryption:    transport.EncryptionType(b.GetEncryption()),
		KeyProviderID: b.GetKeyProviderId(),
		Metadata:      b.GetMetadata(),
		Duration:      time.Duration(b.GetDurationNs()),
		ErrorMessage:  b.GetErrorMessage(),
	}
}
