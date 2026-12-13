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

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// backupTools returns the MCP tool registrations for backup lifecycle
// management: create, list, get, delete, restore, and verify.
func backupTools(svc service.BackupServicer) []serverTool {
	return []serverTool{
		{Tool: toolBackupCreate(), Perm: permission.BackupCreate, Handler: handleBackupCreate(svc)},
		{Tool: toolBackupList(), Perm: permission.BackupList, Handler: handleBackupList(svc)},
		{Tool: toolBackupGet(), Perm: permission.BackupRead, Handler: handleBackupGet(svc)},
		{Tool: toolBackupDelete(), Perm: permission.BackupDelete, Handler: handleBackupDelete(svc)},
		{Tool: toolBackupRestore(), Perm: permission.BackupRestore, Handler: handleBackupRestore(svc)},
		{Tool: toolBackupVerify(), Perm: permission.BackupVerify, Handler: handleBackupVerify(svc)},
		{Tool: toolBackupExportTenant(), Perm: permission.BackupCreate, Handler: handleBackupExportTenant(svc)},
		{Tool: toolBackupImportTenant(), Perm: permission.BackupRestore, Handler: handleBackupImportTenant(svc)},
		{Tool: toolBackupExportTenantRead(), Perm: permission.BackupCreate, Handler: handleBackupExportTenantRead(svc)},
		{Tool: toolBackupImportTenantBegin(), Perm: permission.BackupRestore, Handler: handleBackupImportTenantBegin(svc)},
		{Tool: toolBackupImportTenantAppend(), Perm: permission.BackupRestore, Handler: handleBackupImportTenantAppend(svc)},
		{Tool: toolBackupImportTenantCommit(), Perm: permission.BackupRestore, Handler: handleBackupImportTenantCommit(svc)},
		{Tool: toolBackupImportTenantAbort(), Perm: permission.BackupRestore, Handler: handleBackupImportTenantAbort(svc)},
	}
}

// parseShardIDs reads an optional numeric array argument into a []uint64.
func parseShardIDs(req mcp.CallToolRequest, key string) []uint64 {
	raw := mcp.ParseArgument(req, key, nil)
	slice, ok := raw.([]interface{})
	if !ok || len(slice) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(slice))
	for _, v := range slice {
		if f, ok := v.(float64); ok {
			ids = append(ids, uint64(f))
		}
	}
	return ids
}

// toolBackupCreate defines the qrdb_backup_create tool schema.
func toolBackupCreate() mcp.Tool {
	return mcp.NewTool("qrdb_backup_create",
		mcp.WithDescription("Create a backup snapshot of the selected shards (or all shards)."),
		mcp.WithString("destination",
			mcp.Required(),
			mcp.Description("The backup destination identifier or path."),
		),
		mcp.WithString("compression",
			mcp.Description("Compression algorithm: 'none' (default), 'zstd', or 'snappy'."),
		),
		mcp.WithString("encryption",
			mcp.Description("Encryption algorithm: 'aes256' (default; requires key_ref) or 'none' (explicit plaintext override)."),
		),
		mcp.WithString("key_provider_id",
			mcp.Description("The registered keywrap.Provider to wrap this backup's DEK with. Defaults to 'software' when key_ref is set."),
		),
		mcp.WithString("key_ref",
			mcp.Description("The key reference the named provider resolves -- the bare name of a key file inside the server's configured key directory for 'software'. Required unless encryption is explicitly 'none'."),
		),
		mcp.WithArray("shard_ids",
			mcp.Description("Optional list of shard IDs to back up. Empty backs up all shards."),
		),
	)
}

// handleBackupCreate returns a tool handler that captures a new backup.
func handleBackupCreate(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		destination := mcp.ParseString(req, "destination", "")
		if destination == "" {
			return mcp.NewToolResultError("destination is required"), nil
		}

		info, err := svc.CreateBackup(ctx, service.BackupOptions{
			Destination:   destination,
			Compression:   service.CompressionType(mcp.ParseString(req, "compression", "")),
			Encryption:    service.EncryptionType(mcp.ParseString(req, "encryption", "")),
			KeyProviderID: mcp.ParseString(req, "key_provider_id", ""),
			KeyRef:        mcp.ParseString(req, "key_ref", ""),
			ShardIDs:      parseShardIDs(req, "shard_ids"),
		})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_create", Err: err}
		}

		return marshalToolResult("qrdb_backup_create", info)
	}
}

// toolBackupList defines the qrdb_backup_list tool schema.
func toolBackupList() mcp.Tool {
	return mcp.NewTool("qrdb_backup_list",
		mcp.WithDescription("List metadata for all stored backups."),
	)
}

// handleBackupList returns a tool handler that lists all backups.
func handleBackupList(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		backups, err := svc.ListBackups(ctx)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_list", Err: err}
		}
		return marshalToolResult("qrdb_backup_list", backups)
	}
}

// toolBackupGet defines the qrdb_backup_get tool schema.
func toolBackupGet() mcp.Tool {
	return mcp.NewTool("qrdb_backup_get",
		mcp.WithDescription("Retrieve metadata for a single backup by ID."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The backup ID to retrieve."),
		),
	)
}

// handleBackupGet returns a tool handler that retrieves a backup by ID.
func handleBackupGet(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		info, err := svc.GetBackup(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_get", Err: err}
		}
		return marshalToolResult("qrdb_backup_get", info)
	}
}

// toolBackupDelete defines the qrdb_backup_delete tool schema.
func toolBackupDelete() mcp.Tool {
	return mcp.NewTool("qrdb_backup_delete",
		mcp.WithDescription("Delete a stored backup and its artifact."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The backup ID to delete."),
		),
	)
}

// handleBackupDelete returns a tool handler that deletes a backup by ID.
func handleBackupDelete(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if err := svc.DeleteBackup(ctx, id); err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_delete", Err: err}
		}
		return mcp.NewToolResultText(`{"deleted":true}`), nil
	}
}

// toolBackupRestore defines the qrdb_backup_restore tool schema.
func toolBackupRestore() mcp.Tool {
	return mcp.NewTool("qrdb_backup_restore",
		mcp.WithDescription("Restore shards from a previously created backup."),
		mcp.WithString("backup_id",
			mcp.Required(),
			mcp.Description("The backup ID to restore from."),
		),
		mcp.WithArray("target_shards",
			mcp.Description("Optional list of shard IDs to restore. Empty restores all captured shards."),
		),
		mcp.WithBoolean("validate_first",
			mcp.Description("Verify backup integrity before restoring."),
		),
		mcp.WithString("decryption_key_ref",
			mcp.Description("Overrides the key reference stored in the backup's own envelope (e.g. the key file moved, or restore runs on a different node). Left unset, the stored reference is used."),
		),
		mcp.WithBoolean("allow_plaintext",
			mcp.Description("Explicit opt-in required to restore a backup whose stored state is plaintext. Refused with a typed error when unset and the backup's stored state is plaintext."),
		),
	)
}

// handleBackupRestore returns a tool handler that restores from a backup.
func handleBackupRestore(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		backupID := mcp.ParseString(req, "backup_id", "")
		if backupID == "" {
			return mcp.NewToolResultError("backup_id is required"), nil
		}

		result, err := svc.RestoreBackup(ctx, service.RestoreOptions{
			BackupID:         backupID,
			TargetShards:     parseShardIDs(req, "target_shards"),
			ValidateFirst:    mcp.ParseBoolean(req, "validate_first", false),
			DecryptionKeyRef: mcp.ParseString(req, "decryption_key_ref", ""),
			AllowPlaintext:   mcp.ParseBoolean(req, "allow_plaintext", false),
		})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_restore", Err: err}
		}
		return marshalToolResult("qrdb_backup_restore", result)
	}
}

// toolBackupVerify defines the qrdb_backup_verify tool schema.
func toolBackupVerify() mcp.Tool {
	return mcp.NewTool("qrdb_backup_verify",
		mcp.WithDescription("Verify the integrity (checksum) of a stored backup."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The backup ID to verify."),
		),
	)
}

// handleBackupVerify returns a tool handler that verifies a backup's integrity.
func handleBackupVerify(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		result, err := svc.VerifyBackup(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_verify", Err: err}
		}
		return marshalToolResult("qrdb_backup_verify", result)
	}
}

// toolBackupExportTenant defines the qrdb_backup_export_tenant tool schema.
func toolBackupExportTenant() mcp.Tool {
	return mcp.NewTool("qrdb_backup_export_tenant",
		mcp.WithDescription("Seal every database of one tenant into a bundle signed by the deployment's tenant bundle signing key. The result's bundle field is the bundle, base64-encoded; a bundle larger than one 1 MiB chunk is not inline and transfer_id names the transfer qrdb_backup_export_tenant_read reads it from."),
		mcp.WithString("tenant_id",
			mcp.Required(),
			mcp.Description("The tenant to export."),
		),
		mcp.WithString("key_ref",
			mcp.Required(),
			mcp.Description("Reference of the key that wraps the bundle's data key (a key file name for the software provider). A tenant bundle is never plaintext."),
		),
		mcp.WithString("key_provider_id",
			mcp.Description("The key-wrap provider that resolves key_ref. Defaults to the software provider."),
		),
	)
}

// tenantExportToolResult is the qrdb_backup_export_tenant result.
type tenantExportToolResult struct {
	BundleID   string   `json:"bundle_id"`
	Databases  []string `json:"databases"`
	Bundle     []byte   `json:"bundle"`
	TransferID string   `json:"transfer_id,omitempty"`
	BundleSize uint64   `json:"bundle_size"`
}

// handleBackupExportTenant returns a tool handler that exports a tenant.
func handleBackupExportTenant(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		transfer, ok := svc.(service.TenantTransferServicer)
		if !ok {
			return mcp.NewToolResultError("tenant export is not available on this server"), nil
		}
		tenantID := mcp.ParseString(req, "tenant_id", "")
		if tenantID == "" {
			return mcp.NewToolResultError("tenant_id is required"), nil
		}
		opts := service.ExportTenantOptions{
			TenantID:      tenantID,
			KeyProviderID: mcp.ParseString(req, "key_provider_id", ""),
			KeyRef:        mcp.ParseString(req, "key_ref", ""),
		}
		if sessions, ok := transfer.(service.TenantTransferSessionServicer); ok {
			begin, err := sessions.BeginTenantExport(ctx, opts)
			if err != nil {
				return nil, &ToolError{Tool: "qrdb_backup_export_tenant", Err: err}
			}
			return marshalToolResult("qrdb_backup_export_tenant", tenantExportToolResult{
				BundleID: begin.BundleID, Databases: begin.Databases, Bundle: begin.Bundle,
				TransferID: begin.TransferID, BundleSize: begin.Size,
			})
		}
		result, err := transfer.ExportTenantBundle(ctx, opts)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_export_tenant", Err: err}
		}
		return marshalToolResult("qrdb_backup_export_tenant", tenantExportToolResult{
			BundleID: result.BundleID, Databases: result.Databases, Bundle: result.Bundle,
			BundleSize: uint64(len(result.Bundle)),
		})
	}
}

// toolBackupImportTenant defines the qrdb_backup_import_tenant tool schema.
func toolBackupImportTenant() mcp.Tool {
	return mcp.NewTool("qrdb_backup_import_tenant",
		append([]mcp.ToolOption{
			mcp.WithDescription("Create a tenant bundle's tenant on the chosen isolation rung and restore its databases. The bundle's signer must be in the deployment's trust set; a refused bundle leaves nothing behind."),
			mcp.WithString("bundle",
				mcp.Required(),
				mcp.Description("The bundle qrdb_backup_export_tenant returned, base64-encoded."),
			),
		}, importTenantToolOptions()...)...,
	)
}

// importTenantToolOptions are the parameters qrdb_backup_import_tenant
// and qrdb_backup_import_tenant_begin share: everything but the bundle.
func importTenantToolOptions() []mcp.ToolOption {
	return []mcp.ToolOption{
		mcp.WithString("isolation",
			mcp.Required(),
			mcp.Description("The isolation rung to create the tenant on: prefix, barrier, volume or raft."),
		),
		mcp.WithString("decryption_key_ref",
			mcp.Description("Overrides the key reference the bundle records (the key has another name on this deployment)."),
		),
		mcp.WithBoolean("barrier_auto_unseal",
			mcp.Description("Opt a dedicated-isolation tenant (barrier/volume/raft) into the system-managed auto-unseal key-management mode (entitlement-gated), as qrdb_tenant_create does. Default false = self-managed."),
		),
		mcp.WithString("volume_pool",
			mcp.Description("The named volume pool a volume or raft tenant is placed on. Empty (default) uses the tenant's default pool."),
		),
		mcp.WithString("admin_username",
			mcp.Required(),
			mcp.Description("The imported tenant's first admin, given exactly as to qrdb_tenant_create. Nothing about the admin is read from the bundle; an import without one is refused."),
		),
		mcp.WithString("admin_csr_pem",
			mcp.Description("The admin's PEM certificate signing request, signed by the tenant's own CA; the admin keeps its key. Exactly one of this and admin_cert_pem."),
		),
		mcp.WithString("admin_cert_pem",
			mcp.Description("The admin's own PEM certificate, leaf first; it must chain to one of trust_anchors_pem."),
		),
		mcp.WithString("admin_chain_pem",
			mcp.Description("Optional PEM intermediates for admin_cert_pem."),
		),
		mcp.WithString("trust_anchors_pem",
			mcp.Description("A PEM bundle of CA certificates to register as the tenant's trust anchors."),
		),
	}
}

// tenantImportToolResult is the qrdb_backup_import_tenant result.
type tenantImportToolResult struct {
	BundleID  string   `json:"bundle_id"`
	TenantID  string   `json:"tenant_id"`
	Isolation string   `json:"isolation"`
	Databases []string `json:"databases"`
	// Admin is the imported tenant's first admin, enrolled from the
	// operator's input.
	Admin *tenantAdminCredentialJSON `json:"admin,omitempty"`
}

// handleBackupImportTenant returns a tool handler that imports a tenant.
func handleBackupImportTenant(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		transfer, ok := svc.(service.TenantTransferServicer)
		if !ok {
			return mcp.NewToolResultError("tenant import is not available on this server"), nil
		}
		encoded := mcp.ParseString(req, "bundle", "")
		if encoded == "" {
			return mcp.NewToolResultError("bundle is required"), nil
		}
		bundle, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return mcp.NewToolResultError("bundle is not base64"), nil
		}
		opts := importTenantToolArgs(req)
		opts.Bundle = bundle
		result, err := transfer.ImportTenantBundle(ctx, opts)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_import_tenant", Err: err}
		}
		return marshalToolResult("qrdb_backup_import_tenant", tenantImportToolOutput(result))
	}
}

// importTenantToolArgs reads the import parameters other than the bundle.
func importTenantToolArgs(req mcp.CallToolRequest) service.ImportTenantOptions {
	return service.ImportTenantOptions{
		Isolation:        tenant.IsolationType(mcp.ParseString(req, "isolation", "")),
		DecryptionKeyRef: mcp.ParseString(req, "decryption_key_ref", ""),
		FirstAdmin: &service.OnboardTenantRequest{
			BarrierAutoUnseal: mcp.ParseBoolean(req, "barrier_auto_unseal", false),
			VolumePool:        mcp.ParseString(req, "volume_pool", ""),
			AdminUsername:     mcp.ParseString(req, "admin_username", ""),
			AdminCSRPEM:       []byte(mcp.ParseString(req, "admin_csr_pem", "")),
			AdminCertPEM:      []byte(mcp.ParseString(req, "admin_cert_pem", "")),
			AdminChainPEM:     []byte(mcp.ParseString(req, "admin_chain_pem", "")),
			TrustAnchorsPEM:   []byte(mcp.ParseString(req, "trust_anchors_pem", "")),
		},
	}
}

// tenantImportToolOutput maps an import's result onto the tool result.
func tenantImportToolOutput(result *service.TenantImportResult) tenantImportToolResult {
	out := tenantImportToolResult{
		BundleID:  result.BundleID,
		TenantID:  result.TenantID,
		Isolation: string(result.Isolation),
		Databases: result.Databases,
	}
	if result.Admin != nil {
		admin := credentialJSON(*result.Admin)
		out.Admin = &admin
	}
	return out
}

// tenantTransferSessions returns svc's chunked tenant transfer side.
func tenantTransferSessions(svc service.BackupServicer) (service.TenantTransferSessionServicer, bool) {
	sessions, ok := svc.(service.TenantTransferSessionServicer)
	return sessions, ok
}

// transferIDParam is the transfer_id parameter every chunked transfer
// tool after the first takes.
func transferIDParam() mcp.ToolOption {
	return mcp.WithString("transfer_id",
		mcp.Required(),
		mcp.Description("The transfer qrdb_backup_export_tenant or qrdb_backup_import_tenant_begin opened."),
	)
}

const tenantTransferUnavailable = "chunked tenant transfer is not available on this server"

// toolBackupExportTenantRead defines the qrdb_backup_export_tenant_read
// tool schema.
func toolBackupExportTenantRead() mcp.Tool {
	return mcp.NewTool("qrdb_backup_export_tenant_read",
		mcp.WithDescription("Read up to 1 MiB of an export transfer's bundle from offset. The result's data field is base64-encoded; eof reports that it ends the bundle, and that read releases the transfer."),
		transferIDParam(),
		mcp.WithNumber("offset",
			mcp.Description("The byte offset to read from. Default 0."),
		),
	)
}

// tenantExportReadToolResult is the qrdb_backup_export_tenant_read result.
type tenantExportReadToolResult struct {
	Data []byte `json:"data"`
	EOF  bool   `json:"eof"`
}

// handleBackupExportTenantRead returns a tool handler that reads an
// export transfer.
func handleBackupExportTenantRead(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		sessions, ok := tenantTransferSessions(svc)
		if !ok {
			return mcp.NewToolResultError(tenantTransferUnavailable), nil
		}
		chunk, err := sessions.ReadTenantExport(ctx, mcp.ParseString(req, "transfer_id", ""), mcp.ParseUInt64(req, "offset", 0))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_export_tenant_read", Err: err}
		}
		return marshalToolResult("qrdb_backup_export_tenant_read", tenantExportReadToolResult{Data: chunk.Data, EOF: chunk.EOF})
	}
}

// toolBackupImportTenantBegin defines the qrdb_backup_import_tenant_begin
// tool schema.
func toolBackupImportTenantBegin() mcp.Tool {
	return mcp.NewTool("qrdb_backup_import_tenant_begin",
		append([]mcp.ToolOption{
			mcp.WithDescription("Open an import transfer for a tenant bundle sent in 1 MiB pieces (qrdb_backup_import_tenant_append, then qrdb_backup_import_tenant_commit). Takes qrdb_backup_import_tenant's parameters without the bundle."),
		}, importTenantToolOptions()...)...,
	)
}

// handleBackupImportTenantBegin returns a tool handler that opens an
// import transfer.
func handleBackupImportTenantBegin(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		sessions, ok := tenantTransferSessions(svc)
		if !ok {
			return mcp.NewToolResultError(tenantTransferUnavailable), nil
		}
		id, err := sessions.BeginTenantImport(ctx, importTenantToolArgs(req))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_import_tenant_begin", Err: err}
		}
		return marshalToolResult("qrdb_backup_import_tenant_begin", map[string]string{"transfer_id": id})
	}
}

// toolBackupImportTenantAppend defines the
// qrdb_backup_import_tenant_append tool schema.
func toolBackupImportTenantAppend() mcp.Tool {
	return mcp.NewTool("qrdb_backup_import_tenant_append",
		mcp.WithDescription("Stage the next piece (at most 1 MiB) of an import transfer. Pieces are numbered from 0; a replay of the last piece with the same bytes is a no-op."),
		transferIDParam(),
		mcp.WithNumber("seq",
			mcp.Required(),
			mcp.Description("The piece's sequence number, from 0."),
		),
		mcp.WithString("data",
			mcp.Required(),
			mcp.Description("The piece, base64-encoded."),
		),
	)
}

// handleBackupImportTenantAppend returns a tool handler that stages a
// piece of an import transfer.
func handleBackupImportTenantAppend(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		sessions, ok := tenantTransferSessions(svc)
		if !ok {
			return mcp.NewToolResultError(tenantTransferUnavailable), nil
		}
		data, err := base64.StdEncoding.DecodeString(mcp.ParseString(req, "data", ""))
		if err != nil {
			return mcp.NewToolResultError("data is not base64"), nil
		}
		if err := sessions.AppendTenantImport(ctx, mcp.ParseString(req, "transfer_id", ""), mcp.ParseUInt64(req, "seq", 0), data); err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_import_tenant_append", Err: err}
		}
		return marshalToolResult("qrdb_backup_import_tenant_append", map[string]bool{"staged": true})
	}
}

// toolBackupImportTenantCommit defines the
// qrdb_backup_import_tenant_commit tool schema.
func toolBackupImportTenantCommit() mcp.Tool {
	return mcp.NewTool("qrdb_backup_import_tenant_commit",
		mcp.WithDescription("Verify an import transfer's whole staged bundle and create its tenant, as qrdb_backup_import_tenant does. The transfer is released either way."),
		transferIDParam(),
	)
}

// handleBackupImportTenantCommit returns a tool handler that imports an
// import transfer's staged bundle.
func handleBackupImportTenantCommit(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		sessions, ok := tenantTransferSessions(svc)
		if !ok {
			return mcp.NewToolResultError(tenantTransferUnavailable), nil
		}
		result, err := sessions.CommitTenantImport(ctx, mcp.ParseString(req, "transfer_id", ""))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_import_tenant_commit", Err: err}
		}
		return marshalToolResult("qrdb_backup_import_tenant_commit", tenantImportToolOutput(result))
	}
}

// toolBackupImportTenantAbort defines the qrdb_backup_import_tenant_abort
// tool schema.
func toolBackupImportTenantAbort() mcp.Tool {
	return mcp.NewTool("qrdb_backup_import_tenant_abort",
		mcp.WithDescription("Release a tenant transfer without importing anything."),
		transferIDParam(),
	)
}

// handleBackupImportTenantAbort returns a tool handler that releases a
// transfer.
func handleBackupImportTenantAbort(svc service.BackupServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		sessions, ok := tenantTransferSessions(svc)
		if !ok {
			return mcp.NewToolResultError(tenantTransferUnavailable), nil
		}
		if err := sessions.AbortTenantImport(ctx, mcp.ParseString(req, "transfer_id", "")); err != nil {
			return nil, &ToolError{Tool: "qrdb_backup_import_tenant_abort", Err: err}
		}
		return marshalToolResult("qrdb_backup_import_tenant_abort", map[string]bool{"aborted": true})
	}
}

// marshalToolResult JSON-encodes v and returns it as an MCP text result,
// wrapping any marshal failure in a ToolError tagged with tool.
func marshalToolResult(tool string, v any) (*mcp.CallToolResult, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}
