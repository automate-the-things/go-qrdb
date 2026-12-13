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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// backupInfoToProto converts a service.BackupInfo to its protobuf representation.
func backupInfoToProto(b *service.BackupInfo) *pb.BackupInfo {
	if b == nil {
		return nil
	}
	return &pb.BackupInfo{
		Id:            b.ID,
		TimestampNs:   b.Timestamp.UnixNano(),
		Size:          b.Size,
		ShardCount:    int32(b.ShardCount),
		Status:        string(b.Status),
		Checksum:      b.Checksum,
		Destination:   b.Destination,
		Compression:   string(b.Compression),
		Encryption:    string(b.Encryption),
		Metadata:      b.Metadata,
		DurationNs:    int64(b.Duration),
		ErrorMessage:  b.ErrorMessage,
		KeyProviderId: b.KeyProviderID,
	}
}

// handleBackupCreate captures a snapshot of the selected shards as a backup.
func (s *Server) handleBackupCreate(ctx context.Context, payload []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	var req pb.BackupCreateRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	info, err := s.backupSvc.CreateBackup(ctx, service.BackupOptions{
		Destination:   req.GetDestination(),
		Compression:   service.CompressionType(req.GetCompression()),
		Encryption:    service.EncryptionType(req.GetEncryption()),
		KeyProviderID: req.GetKeyProviderId(),
		KeyRef:        req.GetKeyRef(),
		Metadata:      req.GetMetadata(),
		ShardIDs:      req.GetShardIds(),
	})
	if err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(backupInfoToProto(info))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleBackupList returns metadata for all stored backups.
func (s *Server) handleBackupList(ctx context.Context, _ []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	backups, err := s.backupSvc.ListBackups(ctx)
	if err != nil {
		return nil, err
	}

	pbBackups := make([]*pb.BackupInfo, len(backups))
	for i := range backups {
		pbBackups[i] = backupInfoToProto(&backups[i])
	}
	resp, err := proto.Marshal(&pb.BackupListResponse{Backups: pbBackups})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleBackupGet returns metadata for a single backup by ID.
func (s *Server) handleBackupGet(ctx context.Context, payload []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	var req pb.BackupGetRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	info, err := s.backupSvc.GetBackup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(backupInfoToProto(info))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleBackupDelete removes a stored backup and its artifact.
func (s *Server) handleBackupDelete(ctx context.Context, payload []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	var req pb.BackupDeleteRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	if err := s.backupSvc.DeleteBackup(ctx, req.GetId()); err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(&emptypb.Empty{})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleBackupRestore restores shards from a previously created backup.
func (s *Server) handleBackupRestore(ctx context.Context, payload []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	var req pb.BackupRestoreRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	result, err := s.backupSvc.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:         req.GetBackupId(),
		TargetShards:     req.GetTargetShards(),
		ValidateFirst:    req.GetValidateFirst(),
		DecryptionKeyRef: req.GetDecryptionKeyRef(),
		AllowPlaintext:   req.GetAllowPlaintext(),
	})
	if err != nil {
		return nil, err
	}

	pbErrors := make([]*pb.ShardError, len(result.Errors))
	for i := range result.Errors {
		pbErrors[i] = &pb.ShardError{ShardId: result.Errors[i].ShardID, Message: result.Errors[i].Message}
	}
	resp, err := proto.Marshal(&pb.BackupRestoreResponse{
		BackupId:       result.BackupID,
		ShardsRestored: int32(result.ShardsRestored),
		DurationNs:     int64(result.Duration),
		Errors:         pbErrors,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// handleBackupVerify validates the integrity of a stored backup.
func (s *Server) handleBackupVerify(ctx context.Context, payload []byte) ([]byte, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}

	var req pb.BackupVerifyRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	result, err := s.backupSvc.VerifyBackup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	resp, err := proto.Marshal(&pb.BackupVerifyResponse{
		Valid:            result.Valid,
		ChecksumMatch:    result.ChecksumMatch,
		ExpectedChecksum: result.ExpectedChecksum,
		ActualChecksum:   result.ActualChecksum,
		Errors:           result.Errors,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// tenantTransfer returns the backup service's tenant export/import side.
func (s *Server) tenantTransfer() (service.TenantTransferServicer, error) {
	if s.backupSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "backup"}
	}
	transfer, ok := s.backupSvc.(service.TenantTransferServicer)
	if !ok {
		return nil, &ServiceNotConfiguredError{Service: "tenant transfer"}
	}
	return transfer, nil
}

// handleBackupExportTenant seals every database of one tenant into a
// signed bundle.
func (s *Server) handleBackupExportTenant(ctx context.Context, payload []byte) ([]byte, error) {
	transfer, err := s.tenantTransfer()
	if err != nil {
		return nil, err
	}
	var req pb.BackupExportTenantRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	opts := service.ExportTenantOptions{
		TenantID:      req.GetTenantId(),
		KeyProviderID: req.GetKeyProviderId(),
		KeyRef:        req.GetKeyRef(),
	}
	var out *pb.BackupExportTenantResponse
	if sessions, ok := transfer.(service.TenantTransferSessionServicer); ok {
		begin, err := sessions.BeginTenantExport(ctx, opts)
		if err != nil {
			return nil, err
		}
		out = &pb.BackupExportTenantResponse{
			BundleId: begin.BundleID, Databases: begin.Databases, Bundle: begin.Bundle,
			TransferId: begin.TransferID, BundleSize: begin.Size,
		}
	} else {
		result, err := transfer.ExportTenantBundle(ctx, opts)
		if err != nil {
			return nil, err
		}
		out = &pb.BackupExportTenantResponse{
			BundleId: result.BundleID, Databases: result.Databases, Bundle: result.Bundle,
			BundleSize: uint64(len(result.Bundle)),
		}
	}
	return marshalTenantTransfer(out)
}

// marshalTenantTransfer marshals a tenant transfer response.
func marshalTenantTransfer(m proto.Message) ([]byte, error) {
	resp, err := proto.Marshal(m)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}

// tenantTransferSessions resolves the backup service's chunked tenant
// transfer side and unmarshals payload into req.
func (s *Server) tenantTransferSessions(payload []byte, req proto.Message) (service.TenantTransferSessionServicer, error) {
	transfer, err := s.tenantTransfer()
	if err != nil {
		return nil, err
	}
	sessions, ok := transfer.(service.TenantTransferSessionServicer)
	if !ok {
		return nil, &ServiceNotConfiguredError{Service: "tenant transfer sessions"}
	}
	if err := proto.Unmarshal(payload, req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return sessions, nil
}

// handleBackupExportTenantRead reads the next piece of an export transfer.
func (s *Server) handleBackupExportTenantRead(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BackupExportTenantReadRequest
	sessions, err := s.tenantTransferSessions(payload, &req)
	if err != nil {
		return nil, err
	}
	chunk, err := sessions.ReadTenantExport(ctx, req.GetTransferId(), req.GetOffset())
	if err != nil {
		return nil, err
	}
	return marshalTenantTransfer(&pb.BackupExportTenantReadResponse{Data: chunk.Data, Eof: chunk.EOF})
}

// handleBackupImportTenantBegin opens an import transfer.
func (s *Server) handleBackupImportTenantBegin(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BackupImportTenantRequest
	sessions, err := s.tenantTransferSessions(payload, &req)
	if err != nil {
		return nil, err
	}
	id, err := sessions.BeginTenantImport(ctx, importTenantOptions(&req))
	if err != nil {
		return nil, err
	}
	return marshalTenantTransfer(&pb.BackupImportTenantBeginResponse{TransferId: id})
}

// handleBackupImportTenantAppend stages the next piece of an import
// transfer.
func (s *Server) handleBackupImportTenantAppend(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BackupImportTenantAppendRequest
	sessions, err := s.tenantTransferSessions(payload, &req)
	if err != nil {
		return nil, err
	}
	if err := sessions.AppendTenantImport(ctx, req.GetTransferId(), req.GetSeq(), req.GetData()); err != nil {
		return nil, err
	}
	return marshalTenantTransfer(&pb.BackupImportTenantAppendResponse{})
}

// handleBackupImportTenantCommit imports an import transfer's staged
// bundle.
func (s *Server) handleBackupImportTenantCommit(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BackupImportTenantCommitRequest
	sessions, err := s.tenantTransferSessions(payload, &req)
	if err != nil {
		return nil, err
	}
	result, err := sessions.CommitTenantImport(ctx, req.GetTransferId())
	if err != nil {
		return nil, err
	}
	return marshalTenantTransfer(tenantImportResponse(result))
}

// handleBackupImportTenantAbort releases a transfer.
func (s *Server) handleBackupImportTenantAbort(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BackupImportTenantAbortRequest
	sessions, err := s.tenantTransferSessions(payload, &req)
	if err != nil {
		return nil, err
	}
	if err := sessions.AbortTenantImport(ctx, req.GetTransferId()); err != nil {
		return nil, err
	}
	return marshalTenantTransfer(&pb.BackupImportTenantAbortResponse{})
}

// handleBackupImportTenant creates a bundle's tenant on the requested
// isolation rung and restores its databases.
func (s *Server) handleBackupImportTenant(ctx context.Context, payload []byte) ([]byte, error) {
	transfer, err := s.tenantTransfer()
	if err != nil {
		return nil, err
	}
	var req pb.BackupImportTenantRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	result, err := transfer.ImportTenantBundle(ctx, importTenantOptions(&req))
	if err != nil {
		return nil, err
	}
	return marshalTenantTransfer(tenantImportResponse(result))
}

// importTenantOptions maps a tenant import request onto the service's.
func importTenantOptions(req *pb.BackupImportTenantRequest) service.ImportTenantOptions {
	return service.ImportTenantOptions{
		Bundle:           req.GetBundle(),
		Isolation:        tenant.IsolationType(req.GetIsolation()),
		DecryptionKeyRef: req.GetDecryptionKeyRef(),
		FirstAdmin:       importFirstAdmin(req),
	}
}

// tenantImportResponse maps an import's result onto the wire.
func tenantImportResponse(result *service.TenantImportResult) *pb.BackupImportTenantResponse {
	return &pb.BackupImportTenantResponse{
		BundleId:  result.BundleID,
		TenantId:  result.TenantID,
		Isolation: string(result.Isolation),
		Databases: result.Databases,
		Admin:     tenantAdminCredentialToProto(result.Admin),
	}
}

// importFirstAdmin carries the tenant import's first-admin input, the same
// input tenant create takes, into the service request.
func importFirstAdmin(req *pb.BackupImportTenantRequest) *service.OnboardTenantRequest {
	return &service.OnboardTenantRequest{
		BarrierAutoUnseal: req.GetBarrierAutoUnseal(),
		VolumePool:        req.GetVolumePool(),
		AdminUsername:     req.GetAdminUsername(),
		AdminCSRPEM:       []byte(req.GetAdminCsrPem()),
		AdminCertPEM:      []byte(req.GetAdminCertPem()),
		AdminChainPEM:     []byte(req.GetAdminChainPem()),
		TrustAnchorsPEM:   []byte(req.GetTrustAnchorsPem()),
	}
}
