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
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tenantTransferBackupSvc is a backup service that also moves tenants: it
// records the options the MCP tools pass and answers canned results, or err.
type tenantTransferBackupSvc struct {
	*minimalBackupSvc
	mu         sync.Mutex
	err        error
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
}

var _ service.TenantTransferServicer = (*tenantTransferBackupSvc)(nil)

func newTenantTransferBackupSvc() *tenantTransferBackupSvc {
	return &tenantTransferBackupSvc{minimalBackupSvc: newMinimalBackupSvc()}
}

func (s *tenantTransferBackupSvc) ExportTenantBundle(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exportOpts = opts
	if s.err != nil {
		return nil, s.err
	}
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (s *tenantTransferBackupSvc) ImportTenantBundle(_ context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.importOpts = opts
	if s.err != nil {
		return nil, s.err
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func TestMCPExportTenant_Success(t *testing.T) {
	svc := newTenantTransferBackupSvc()
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	result, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{
		TenantID: "acme", KeyProviderID: "kp-1", KeyRef: "tenant.key",
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if got := svc.exportOpts; got.TenantID != "acme" || got.KeyProviderID != "kp-1" || got.KeyRef != "tenant.key" {
		t.Fatalf("options = %+v, want tenant acme, provider kp-1, key tenant.key", got)
	}
	if result.BundleID != "tb-1" || !slices.Equal(result.Databases, []string{"orders"}) || !bytes.Equal(result.Bundle, []byte("sealed")) {
		t.Fatalf("result = %+v, want the server's bundle", result)
	}
}

// The tool takes the bundle base64-encoded; the service sees the raw bytes.
func TestMCPImportTenant_Success(t *testing.T) {
	svc := newTenantTransferBackupSvc()
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	result, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{
		Bundle: []byte("sealed"), Isolation: "barrier", DecryptionKeyRef: "dek",
	})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if got := svc.importOpts; !bytes.Equal(got.Bundle, []byte("sealed")) || string(got.Isolation) != "barrier" || got.DecryptionKeyRef != "dek" {
		t.Fatalf("options = %+v, want the bundle on barrier with key dek", got)
	}
	if result.BundleID != "tb-1" || result.TenantID != "acme" || result.Isolation != "barrier" || !slices.Equal(result.Databases, []string{"orders"}) {
		t.Fatalf("result = %+v, want tenant acme on barrier", result)
	}
}

func TestMCPTenantTransfer_ServerError(t *testing.T) {
	svc := newTenantTransferBackupSvc()
	svc.err = errors.New("refused")
	tr, cleanup := connectBackupInProcess(t, svc)
	defer cleanup()

	var re *transport.RequestError
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme", KeyRef: "k"})
	if !errors.As(err, &re) || re.Method != "ExportTenant" {
		t.Errorf("ExportTenant error = %v, want a RequestError for ExportTenant", err)
	}
	_, err = tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x"), Isolation: "prefix"})
	if !errors.As(err, &re) || re.Method != "ImportTenant" {
		t.Errorf("ImportTenant error = %v, want a RequestError for ImportTenant", err)
	}
}

// A nil request sends empty arguments, which the tools refuse.
func TestMCPTenantTransfer_NilRequest(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newTenantTransferBackupSvc())
	defer cleanup()

	if _, err := tr.ExportTenant(context.Background(), nil); err == nil {
		t.Error("ExportTenant(nil) succeeded without a tenant_id")
	}
	if _, err := tr.ImportTenant(context.Background(), nil); err == nil {
		t.Error("ImportTenant(nil) succeeded without a bundle")
	}
}

// A server whose backup service cannot move tenants refuses both tools.
func TestMCPTenantTransfer_Unavailable(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()

	if _, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"}); err == nil {
		t.Error("ExportTenant succeeded on a server without tenant transfer")
	}
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x")}); err == nil {
		t.Error("ImportTenant succeeded on a server without tenant transfer")
	}
}

// A tool reply that is not the result's JSON is a decode error, not a result.
func TestMCPTenantTransfer_BadReply(t *testing.T) {
	srv := mcpserver.NewMCPServer("tenant-transfer-stub", "0")
	for _, name := range []string{"qrdb_backup_export_tenant", "qrdb_backup_import_tenant"} {
		srv.AddTool(mcp.NewTool(name), func(_ context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return mcp.NewToolResultText("not json"), nil
		})
	}
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	var decodeErr *jsonDecodeError
	if _, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"}); !errors.As(err, &decodeErr) {
		t.Errorf("ExportTenant error = %v, want a JSON decode error", err)
	}
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x")}); !errors.As(err, &decodeErr) {
		t.Errorf("ImportTenant error = %v, want a JSON decode error", err)
	}
}
