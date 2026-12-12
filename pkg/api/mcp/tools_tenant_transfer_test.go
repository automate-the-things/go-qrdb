package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// mcpBackupOnly is a backup service with no tenant export or import. The
// tests never call its backup methods.
type mcpBackupOnly struct{ service.BackupServicer }

// mcpTenantTransfer is a backup service that also exports and imports
// tenants, recording the options each call received.
type mcpTenantTransfer struct {
	mcpBackupOnly
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
	importErr  error
}

var _ service.TenantTransferServicer = (*mcpTenantTransfer)(nil)

func (m *mcpTenantTransfer) ExportTenantBundle(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	m.exportOpts = opts
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (m *mcpTenantTransfer) ImportTenantBundle(_ context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	m.importOpts = opts
	if m.importErr != nil {
		return nil, m.importErr
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func firstText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if result == nil || len(result.Content) == 0 {
		t.Fatal("tool result has no content")
	}
	text, ok := result.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("content[0] is %T, want mcp.TextContent", result.Content[0])
	}
	return text.Text
}

func TestHandleBackupExportTenant_Success(t *testing.T) {
	svc := &mcpTenantTransfer{}
	result, err := handleBackupExportTenant(svc)(context.Background(), buildCallToolRequest(t, "qrdb_backup_export_tenant", map[string]any{
		"tenant_id": "acme", "key_ref": "tenant.key", "key_provider_id": "software",
	}))
	if err != nil || result.IsError {
		t.Fatalf("export: err %v, result %+v", err, result)
	}
	want := service.ExportTenantOptions{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"}
	if svc.exportOpts != want {
		t.Fatalf("export options = %+v, want %+v", svc.exportOpts, want)
	}
	var out tenantExportToolResult
	if err := json.Unmarshal([]byte(firstText(t, result)), &out); err != nil {
		t.Fatalf("result JSON: %v", err)
	}
	if out.BundleID != "tb-1" || string(out.Bundle) != "sealed" {
		t.Fatalf("result = %+v, want the service's bundle", out)
	}
}

func TestHandleBackupImportTenant_Success(t *testing.T) {
	svc := &mcpTenantTransfer{}
	result, err := handleBackupImportTenant(svc)(context.Background(), buildCallToolRequest(t, "qrdb_backup_import_tenant", map[string]any{
		"bundle":             base64.StdEncoding.EncodeToString([]byte("sealed")),
		"isolation":          "barrier",
		"decryption_key_ref": "other.key",
	}))
	if err != nil || result.IsError {
		t.Fatalf("import: err %v, result %+v", err, result)
	}
	if string(svc.importOpts.Bundle) != "sealed" || svc.importOpts.Isolation != tenant.IsolationBarrier || svc.importOpts.DecryptionKeyRef != "other.key" {
		t.Fatalf("import options = %+v, want the request's bundle, rung and key ref", svc.importOpts)
	}
	var out tenantImportToolResult
	if err := json.Unmarshal([]byte(firstText(t, result)), &out); err != nil {
		t.Fatalf("result JSON: %v", err)
	}
	if out.TenantID != "acme" || out.Isolation != "barrier" {
		t.Fatalf("result = %+v, want tenant acme on barrier", out)
	}
}

func TestHandleBackupImportTenant_RefusedBundle(t *testing.T) {
	svc := &mcpTenantTransfer{importErr: &service.TenantBundleSignatureError{BundleID: "tb-1", Reason: service.TenantBundleBadSignature}}
	_, err := handleBackupImportTenant(svc)(context.Background(), buildCallToolRequest(t, "qrdb_backup_import_tenant", map[string]any{
		"bundle": base64.StdEncoding.EncodeToString([]byte("x")), "isolation": "prefix",
	}))
	var got *service.TenantBundleSignatureError
	if !errors.As(err, &got) {
		t.Fatalf("err = %v, want *service.TenantBundleSignatureError", err)
	}
}

func TestHandleBackupTenantTransfer_ToolErrors(t *testing.T) {
	cases := map[string]struct {
		handler func(service.BackupServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		svc     service.BackupServicer
		args    map[string]any
	}{
		"export without tenants": {exportHandler, mcpBackupOnly{}, map[string]any{"tenant_id": "acme"}},
		"export without tenant":  {exportHandler, &mcpTenantTransfer{}, map[string]any{}},
		"import without tenants": {importHandler, mcpBackupOnly{}, map[string]any{"bundle": "eA==", "isolation": "prefix"}},
		"import without bundle":  {importHandler, &mcpTenantTransfer{}, map[string]any{"isolation": "prefix"}},
		"import bad base64":      {importHandler, &mcpTenantTransfer{}, map[string]any{"bundle": "!!", "isolation": "prefix"}},
	}
	for name, tc := range cases {
		result, err := tc.handler(tc.svc)(context.Background(), buildCallToolRequest(t, "tool", tc.args))
		if err != nil || result == nil || !result.IsError {
			t.Errorf("%s: err %v, result %+v, want a tool error result", name, err, result)
		}
	}
}

func exportHandler(svc service.BackupServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleBackupExportTenant(svc)
}

func importHandler(svc service.BackupServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleBackupImportTenant(svc)
}
