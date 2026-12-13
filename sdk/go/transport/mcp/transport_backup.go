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

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
)

// Compile-time interface assertion.
var _ transport.BackupClient = (*Transport)(nil)

var _ transport.TenantTransferClient = (*Transport)(nil)

// mcpBackupInfo mirrors the JSON emitted by the MCP backup tools, which
// marshal the service-layer BackupInfo directly (PascalCase field names, no
// json tags). Duration is encoded as integer nanoseconds.
type mcpBackupInfo struct {
	ID            string
	Timestamp     time.Time
	Size          int64
	ShardCount    int
	Status        string
	Checksum      string
	Destination   string
	Compression   string
	Encryption    string
	KeyProviderID string
	Metadata      map[string]string
	Duration      time.Duration
	ErrorMessage  string
}

// toBackupInfo converts the MCP wire shape to the transport contract.
func (m *mcpBackupInfo) toBackupInfo() *transport.BackupInfo {
	return &transport.BackupInfo{
		ID:            m.ID,
		Timestamp:     m.Timestamp,
		Size:          m.Size,
		ShardCount:    m.ShardCount,
		Status:        transport.BackupStatus(m.Status),
		Checksum:      m.Checksum,
		Destination:   m.Destination,
		Compression:   transport.CompressionType(m.Compression),
		Encryption:    transport.EncryptionType(m.Encryption),
		KeyProviderID: m.KeyProviderID,
		Metadata:      m.Metadata,
		Duration:      m.Duration,
		ErrorMessage:  m.ErrorMessage,
	}
}

// CreateBackup captures a new backup via the qrdb_backup_create tool.
func (t *Transport) CreateBackup(ctx context.Context, req *transport.BackupRequest) (*transport.BackupInfo, error) {
	args := map[string]any{"destination": req.Destination}
	if req.Compression != "" {
		args["compression"] = string(req.Compression)
	}
	if req.Encryption != "" {
		args["encryption"] = string(req.Encryption)
	}
	if req.KeyProviderID != "" {
		args["key_provider_id"] = req.KeyProviderID
	}
	if req.KeyRef != "" {
		args["key_ref"] = req.KeyRef
	}
	if len(req.ShardIDs) > 0 {
		args["shard_ids"] = req.ShardIDs
	}

	text, err := t.callTool(ctx, "qrdb_backup_create", args)
	if err != nil {
		return nil, &transport.RequestError{Method: "CreateBackup", Err: err}
	}
	var info mcpBackupInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		return nil, &transport.RequestError{Method: "CreateBackup", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return info.toBackupInfo(), nil
}

// ListBackups returns metadata for all backups via the qrdb_backup_list tool.
func (t *Transport) ListBackups(ctx context.Context) ([]transport.BackupInfo, error) {
	text, err := t.callTool(ctx, "qrdb_backup_list", map[string]any{})
	if err != nil {
		return nil, &transport.RequestError{Method: "ListBackups", Err: err}
	}
	var infos []mcpBackupInfo
	if jsonErr := json.Unmarshal([]byte(text), &infos); jsonErr != nil {
		return nil, &transport.RequestError{Method: "ListBackups", Err: &jsonDecodeError{Err: jsonErr}}
	}
	out := make([]transport.BackupInfo, len(infos))
	for i := range infos {
		out[i] = *infos[i].toBackupInfo()
	}
	return out, nil
}

// GetBackup returns metadata for a backup by ID via the qrdb_backup_get tool.
func (t *Transport) GetBackup(ctx context.Context, id string) (*transport.BackupInfo, error) {
	text, err := t.callTool(ctx, "qrdb_backup_get", map[string]any{"id": id})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetBackup", Err: err}
	}
	var info mcpBackupInfo
	if jsonErr := json.Unmarshal([]byte(text), &info); jsonErr != nil {
		return nil, &transport.RequestError{Method: "GetBackup", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return info.toBackupInfo(), nil
}

// DeleteBackup removes a backup by ID via the qrdb_backup_delete tool.
func (t *Transport) DeleteBackup(ctx context.Context, id string) error {
	if _, err := t.callTool(ctx, "qrdb_backup_delete", map[string]any{"id": id}); err != nil {
		return &transport.RequestError{Method: "DeleteBackup", Err: err}
	}
	return nil
}

// RestoreBackup restores shards via the qrdb_backup_restore tool.
func (t *Transport) RestoreBackup(ctx context.Context, req *transport.RestoreRequest) (*transport.RestoreResult, error) {
	args := map[string]any{"backup_id": req.BackupID}
	if len(req.TargetShards) > 0 {
		args["target_shards"] = req.TargetShards
	}
	if req.ValidateFirst {
		args["validate_first"] = true
	}
	if req.DecryptionKeyRef != "" {
		args["decryption_key_ref"] = req.DecryptionKeyRef
	}
	if req.AllowPlaintext {
		args["allow_plaintext"] = true
	}

	text, err := t.callTool(ctx, "qrdb_backup_restore", args)
	if err != nil {
		return nil, &transport.RequestError{Method: "RestoreBackup", Err: err}
	}
	var wire struct {
		BackupID       string
		ShardsRestored int
		Duration       time.Duration
		Errors         []struct {
			ShardID uint64
			Message string
		}
	}
	if jsonErr := json.Unmarshal([]byte(text), &wire); jsonErr != nil {
		return nil, &transport.RequestError{Method: "RestoreBackup", Err: &jsonDecodeError{Err: jsonErr}}
	}
	errs := make([]transport.ShardError, len(wire.Errors))
	for i := range wire.Errors {
		errs[i] = transport.ShardError{ShardID: wire.Errors[i].ShardID, Message: wire.Errors[i].Message}
	}
	return &transport.RestoreResult{
		BackupID:       wire.BackupID,
		ShardsRestored: wire.ShardsRestored,
		Duration:       wire.Duration,
		Errors:         errs,
	}, nil
}

// VerifyBackup verifies a backup's integrity via the qrdb_backup_verify tool.
func (t *Transport) VerifyBackup(ctx context.Context, id string) (*transport.VerifyResult, error) {
	text, err := t.callTool(ctx, "qrdb_backup_verify", map[string]any{"id": id})
	if err != nil {
		return nil, &transport.RequestError{Method: "VerifyBackup", Err: err}
	}
	var wire struct {
		Valid            bool
		ChecksumMatch    bool
		ExpectedChecksum string
		ActualChecksum   string
		Errors           []string
	}
	if jsonErr := json.Unmarshal([]byte(text), &wire); jsonErr != nil {
		return nil, &transport.RequestError{Method: "VerifyBackup", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &transport.VerifyResult{
		Valid:            wire.Valid,
		ChecksumMatch:    wire.ChecksumMatch,
		ExpectedChecksum: wire.ExpectedChecksum,
		ActualChecksum:   wire.ActualChecksum,
		Errors:           wire.Errors,
	}, nil
}

// ExportTenant seals every database of one tenant into a signed bundle.
// mcpTenantExport is the qrdb_backup_export_tenant result: the bundle
// inline, or the transfer that serves a bundle larger than one chunk.
type mcpTenantExport struct {
	BundleID   string   `json:"bundle_id"`
	Databases  []string `json:"databases"`
	Bundle     []byte   `json:"bundle"`
	TransferID string   `json:"transfer_id"`
	BundleSize uint64   `json:"bundle_size"`
}

// mcpTenantExportChunk is one qrdb_backup_export_tenant_read result.
type mcpTenantExportChunk struct {
	Data []byte `json:"data"`
	EOF  bool   `json:"eof"`
}

// callTenantTool calls a tenant transfer tool and decodes its JSON result
// into dest, unless dest is nil.
func (t *Transport) callTenantTool(ctx context.Context, method, tool string, args map[string]any, dest any) error {
	text, err := t.callTool(ctx, tool, args)
	if err != nil {
		return &transport.RequestError{Method: method, Err: err}
	}
	if dest == nil {
		return nil
	}
	if jsonErr := json.Unmarshal([]byte(text), dest); jsonErr != nil {
		return &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: jsonErr}}
	}
	return nil
}

// tenantImportArgs is an import's tool arguments other than the bundle.
func tenantImportArgs(req *transport.TenantImportRequest) map[string]any {
	args := map[string]any{"isolation": req.Isolation}
	if req.DecryptionKeyRef != "" {
		args["decryption_key_ref"] = req.DecryptionKeyRef
	}
	if req.BarrierAutoUnseal {
		args["barrier_auto_unseal"] = true
	}
	for name, v := range map[string]string{
		"volume_pool":       req.VolumePool,
		"admin_username":    req.AdminUsername,
		"admin_csr_pem":     req.AdminCSRPEM,
		"admin_cert_pem":    req.AdminCertPEM,
		"admin_chain_pem":   req.AdminChainPEM,
		"trust_anchors_pem": req.TrustAnchorsPEM,
	} {
		if v != "" {
			args[name] = v
		}
	}
	return args
}

func (t *Transport) ExportTenant(ctx context.Context, req *transport.TenantExportRequest) (*transport.TenantExportResult, error) {
	if req == nil {
		req = &transport.TenantExportRequest{}
	}
	args := map[string]any{"tenant_id": req.TenantID, "key_ref": req.KeyRef}
	if req.KeyProviderID != "" {
		args["key_provider_id"] = req.KeyProviderID
	}
	var head mcpTenantExport
	if err := t.callTenantTool(ctx, "ExportTenant", "qrdb_backup_export_tenant", args, &head); err != nil {
		return nil, err
	}
	bundle := head.Bundle
	if head.TransferID != "" {
		var err error
		bundle, err = tenantxfer.ReadAll(ctx, head.BundleSize, func(ctx context.Context, offset uint64) ([]byte, bool, error) {
			var chunk mcpTenantExportChunk
			if err := t.callTenantTool(ctx, "ExportTenant", "qrdb_backup_export_tenant_read", map[string]any{"transfer_id": head.TransferID, "offset": offset}, &chunk); err != nil {
				return nil, false, err
			}
			return chunk.Data, chunk.EOF, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return &transport.TenantExportResult{BundleID: head.BundleID, Databases: head.Databases, Bundle: bundle}, nil
}

// ImportTenant creates the bundle's tenant on the requested isolation rung.
// The tool takes the bundle base64-encoded.
func (t *Transport) ImportTenant(ctx context.Context, req *transport.TenantImportRequest) (*transport.TenantImportResult, error) {
	if req == nil {
		req = &transport.TenantImportRequest{}
	}
	if tenantxfer.Chunked(req.Bundle) {
		return tenantxfer.Import[*transport.TenantImportResult]{
			Begin: func(ctx context.Context) (string, error) {
				var resp struct {
					TransferID string `json:"transfer_id"`
				}
				if err := t.callTenantTool(ctx, "ImportTenant", "qrdb_backup_import_tenant_begin", tenantImportArgs(req), &resp); err != nil {
					return "", err
				}
				return resp.TransferID, nil
			},
			Append: func(ctx context.Context, id string, seq uint64, chunk []byte) error {
				args := map[string]any{"transfer_id": id, "seq": seq, "data": base64.StdEncoding.EncodeToString(chunk)}
				return t.callTenantTool(ctx, "ImportTenant", "qrdb_backup_import_tenant_append", args, nil)
			},
			Commit: func(ctx context.Context, id string) (*transport.TenantImportResult, error) {
				var result transport.TenantImportResult
				if err := t.callTenantTool(ctx, "ImportTenant", "qrdb_backup_import_tenant_commit", map[string]any{"transfer_id": id}, &result); err != nil {
					return nil, err
				}
				return &result, nil
			},
			Abort: func(ctx context.Context, id string) error {
				return t.callTenantTool(ctx, "ImportTenant", "qrdb_backup_import_tenant_abort", map[string]any{"transfer_id": id}, nil)
			},
		}.Run(ctx, req.Bundle)
	}
	args := tenantImportArgs(req)
	args["bundle"] = base64.StdEncoding.EncodeToString(req.Bundle)
	var result transport.TenantImportResult
	if err := t.callTenantTool(ctx, "ImportTenant", "qrdb_backup_import_tenant", args, &result); err != nil {
		return nil, err
	}
	return &result, nil
}
