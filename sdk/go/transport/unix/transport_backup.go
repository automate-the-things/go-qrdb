// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package unix

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
)

// Compile-time interface assertion.
var _ transport.BackupClient = (*Transport)(nil)

var _ transport.TenantTransferClient = (*Transport)(nil)

// CreateBackup captures a new backup via the BackupCreate RPC over the Unix
// domain socket.
func (t *Transport) CreateBackup(ctx context.Context, req *transport.BackupRequest) (*transport.BackupInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	resp, err := t.client.BackupCreate(ctx, &pb.BackupCreateRequest{
		Destination:   req.Destination,
		Compression:   string(req.Compression),
		Encryption:    string(req.Encryption),
		KeyProviderId: req.KeyProviderID,
		KeyRef:        req.KeyRef,
		Metadata:      req.Metadata,
		ShardIds:      req.ShardIDs,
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

	resp, err := t.client.BackupRestore(ctx, &pb.BackupRestoreRequest{
		BackupId:         req.BackupID,
		TargetShards:     req.TargetShards,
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

// ExportTenant seals every database of one tenant into a signed bundle.
func (t *Transport) ExportTenant(ctx context.Context, req *transport.TenantExportRequest) (*transport.TenantExportResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		req = &transport.TenantExportRequest{}
	}
	resp, err := t.client.BackupExportTenant(ctx, &pb.BackupExportTenantRequest{
		TenantId: req.TenantID, KeyProviderId: req.KeyProviderID, KeyRef: req.KeyRef,
	})
	if err != nil {
		return nil, mapGRPCError("ExportTenant", err)
	}
	bundle := resp.GetBundle()
	if id := resp.GetTransferId(); id != "" {
		bundle, err = tenantxfer.ReadAll(ctx, resp.GetBundleSize(), func(ctx context.Context, offset uint64) ([]byte, bool, error) {
			chunk, err := t.client.BackupExportTenantRead(ctx, &pb.BackupExportTenantReadRequest{TransferId: id, Offset: offset})
			if err != nil {
				return nil, false, mapGRPCError("ExportTenant", err)
			}
			return chunk.GetData(), chunk.GetEof(), nil
		})
		if err != nil {
			return nil, err
		}
	}
	return &transport.TenantExportResult{BundleID: resp.GetBundleId(), Databases: resp.GetDatabases(), Bundle: bundle}, nil
}

// ImportTenant creates the bundle's tenant on the requested isolation rung.
func (t *Transport) ImportTenant(ctx context.Context, req *transport.TenantImportRequest) (*transport.TenantImportResult, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req != nil && tenantxfer.Chunked(req.Bundle) {
		head := *req
		head.Bundle = nil
		return tenantxfer.Import[*transport.TenantImportResult]{
			Begin: func(ctx context.Context) (string, error) {
				resp, err := t.client.BackupImportTenantBegin(ctx, enrollconv.TenantImportRequest(&head))
				if err != nil {
					return "", mapGRPCError("ImportTenant", err)
				}
				return resp.GetTransferId(), nil
			},
			Append: func(ctx context.Context, id string, seq uint64, chunk []byte) error {
				if _, err := t.client.BackupImportTenantAppend(ctx, &pb.BackupImportTenantAppendRequest{TransferId: id, Seq: seq, Data: chunk}); err != nil {
					return mapGRPCError("ImportTenant", err)
				}
				return nil
			},
			Commit: func(ctx context.Context, id string) (*transport.TenantImportResult, error) {
				resp, err := t.client.BackupImportTenantCommit(ctx, &pb.BackupImportTenantCommitRequest{TransferId: id})
				if err != nil {
					return nil, mapGRPCError("ImportTenant", err)
				}
				return enrollconv.TenantImportResult(resp), nil
			},
			Abort: func(ctx context.Context, id string) error {
				_, err := t.client.BackupImportTenantAbort(ctx, &pb.BackupImportTenantAbortRequest{TransferId: id})
				return err
			},
		}.Run(ctx, req.Bundle)
	}
	resp, err := t.client.BackupImportTenant(ctx, enrollconv.TenantImportRequest(req))
	if err != nil {
		return nil, mapGRPCError("ImportTenant", err)
	}
	return enrollconv.TenantImportResult(resp), nil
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
