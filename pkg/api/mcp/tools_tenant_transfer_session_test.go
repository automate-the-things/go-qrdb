package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// mcpTransferSessions is a backup service that also serves chunked
// tenant transfers, recording what each call received.
type mcpTransferSessions struct {
	mcpTenantTransfer
	readID     string
	readOffset uint64
	beginOpts  service.ImportTenantOptions
	appendSeq  uint64
	appendData []byte
	committed  string
	aborted    string
}

var _ service.TenantTransferSessionServicer = (*mcpTransferSessions)(nil)

func (m *mcpTransferSessions) BeginTenantExport(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportBegin, error) {
	m.exportOpts = opts
	return &service.TenantExportBegin{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "x-1", Size: 5 << 20}, nil
}

func (m *mcpTransferSessions) ReadTenantExport(_ context.Context, id string, offset uint64) (*service.TenantExportChunk, error) {
	m.readID, m.readOffset = id, offset
	return &service.TenantExportChunk{Data: []byte("piece"), EOF: true}, nil
}

func (m *mcpTransferSessions) BeginTenantImport(_ context.Context, opts service.ImportTenantOptions) (string, error) {
	m.beginOpts = opts
	return "i-1", nil
}

func (m *mcpTransferSessions) AppendTenantImport(_ context.Context, id string, seq uint64, data []byte) error {
	if id != "i-1" {
		return &service.TenantTransferNotFoundError{TransferID: id}
	}
	m.appendSeq, m.appendData = seq, data
	return nil
}

func (m *mcpTransferSessions) CommitTenantImport(_ context.Context, id string) (*service.TenantImportResult, error) {
	m.committed = id
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: tenant.IsolationRaft, Databases: []string{"orders"}}, nil
}

func (m *mcpTransferSessions) AbortTenantImport(_ context.Context, id string) error {
	m.aborted = id
	return nil
}

// TestHandleBackupTenantTransferSessions maps every chunked transfer
// tool onto the service and back.
func TestHandleBackupTenantTransferSessions(t *testing.T) {
	ctx := context.Background()
	svc := &mcpTransferSessions{}

	res, err := handleBackupExportTenant(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_export_tenant", map[string]any{"tenant_id": "acme", "key_ref": "k"}))
	if err != nil || res.IsError {
		t.Fatalf("export: err %v, result %+v", err, res)
	}
	var exp tenantExportToolResult
	if err := json.Unmarshal([]byte(firstText(t, res)), &exp); err != nil {
		t.Fatal(err)
	}
	if exp.TransferID != "x-1" || exp.BundleSize != 5<<20 || len(exp.Bundle) != 0 {
		t.Fatalf("export = %+v, want transfer x-1 of 5 MiB and nothing inline", exp)
	}

	res, err = handleBackupExportTenantRead(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_export_tenant_read", map[string]any{"transfer_id": "x-1", "offset": 7}))
	if err != nil || res.IsError {
		t.Fatalf("read: err %v, result %+v", err, res)
	}
	var read tenantExportReadToolResult
	if err := json.Unmarshal([]byte(firstText(t, res)), &read); err != nil {
		t.Fatal(err)
	}
	if svc.readID != "x-1" || svc.readOffset != 7 || string(read.Data) != "piece" || !read.EOF {
		t.Fatalf("read = %+v (service saw %q@%d)", read, svc.readID, svc.readOffset)
	}

	res, err = handleBackupImportTenantBegin(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_begin", map[string]any{"isolation": "raft", "admin_username": "admin"}))
	if err != nil || res.IsError {
		t.Fatalf("begin: err %v, result %+v", err, res)
	}
	var begin map[string]string
	if err := json.Unmarshal([]byte(firstText(t, res)), &begin); err != nil {
		t.Fatal(err)
	}
	if begin["transfer_id"] != "i-1" || svc.beginOpts.Isolation != tenant.IsolationRaft || svc.beginOpts.FirstAdmin.AdminUsername != "admin" {
		t.Fatalf("begin = %v, options %+v", begin, svc.beginOpts)
	}

	res, err = handleBackupImportTenantAppend(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_append", map[string]any{
		"transfer_id": "i-1", "seq": 3, "data": base64.StdEncoding.EncodeToString([]byte("abc")),
	}))
	if err != nil || res.IsError || svc.appendSeq != 3 || string(svc.appendData) != "abc" {
		t.Fatalf("append: err %v, result %+v, service saw seq %d data %q", err, res, svc.appendSeq, svc.appendData)
	}
	res, err = handleBackupImportTenantAppend(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_append", map[string]any{"transfer_id": "i-1", "seq": 4, "data": "!!"}))
	if err != nil || !res.IsError {
		t.Fatalf("append of non-base64 data: err %v, result %+v; want a tool error result", err, res)
	}
	_, err = handleBackupImportTenantAppend(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_append", map[string]any{"transfer_id": "gone", "seq": 0, "data": "YQ=="}))
	var notFound *service.TenantTransferNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("append to an unknown transfer = %v, want TenantTransferNotFoundError", err)
	}

	res, err = handleBackupImportTenantCommit(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_commit", map[string]any{"transfer_id": "i-1"}))
	if err != nil || res.IsError {
		t.Fatalf("commit: err %v, result %+v", err, res)
	}
	var commit tenantImportToolResult
	if err := json.Unmarshal([]byte(firstText(t, res)), &commit); err != nil {
		t.Fatal(err)
	}
	if svc.committed != "i-1" || commit.TenantID != "acme" || commit.Isolation != "raft" {
		t.Fatalf("commit = %+v (service saw %q)", commit, svc.committed)
	}

	res, err = handleBackupImportTenantAbort(svc)(ctx, buildCallToolRequest(t, "qrdb_backup_import_tenant_abort", map[string]any{"transfer_id": "i-1"}))
	if err != nil || res.IsError || svc.aborted != "i-1" {
		t.Fatalf("abort: err %v, result %+v, service saw %q", err, res, svc.aborted)
	}
}

// TestHandleBackupTenantTransferSessions_Unsupported: a backup service
// without the session side answers the chunked tools with an error result.
func TestHandleBackupTenantTransferSessions_Unsupported(t *testing.T) {
	res, err := handleBackupExportTenantRead(&mcpTenantTransfer{})(context.Background(), buildCallToolRequest(t, "qrdb_backup_export_tenant_read", map[string]any{"transfer_id": "x-1"}))
	if err != nil || !res.IsError {
		t.Fatalf("read without sessions: err %v, result %+v; want a tool error result", err, res)
	}
}
