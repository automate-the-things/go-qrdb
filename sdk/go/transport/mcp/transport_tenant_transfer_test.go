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
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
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

// mcpChunkedStub serves the tenant transfer tools of a chunked transfer and
// records the tools called.
type mcpChunkedStub struct {
	mu         sync.Mutex
	calls      []string
	staged     []byte
	export     []byte
	failRead   bool
	failAppend bool
	failCommit bool
}

func (s *mcpChunkedStub) record(tool string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, tool)
}

func (s *mcpChunkedStub) called() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func (s *mcpChunkedStub) connect(t *testing.T) *Transport {
	t.Helper()
	srv := mcpserver.NewMCPServer("tenant-transfer-chunked-stub", "0")
	reply := func(v any) (*mcp.CallToolResult, error) {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return mcp.NewToolResultText(string(b)), nil
	}
	tool := func(name string, fn func(args map[string]any) (*mcp.CallToolResult, error)) {
		srv.AddTool(mcp.NewTool(name), func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			s.record(name)
			args := req.GetArguments()
			if name != "qrdb_backup_export_tenant" && name != "qrdb_backup_import_tenant_begin" && args["transfer_id"] != "tx-1" {
				return mcp.NewToolResultError("unknown transfer"), nil
			}
			return fn(args)
		})
	}
	tool("qrdb_backup_export_tenant", func(map[string]any) (*mcp.CallToolResult, error) {
		return reply(mcpTenantExport{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "tx-1", BundleSize: uint64(len(s.export))})
	})
	tool("qrdb_backup_export_tenant_read", func(args map[string]any) (*mcp.CallToolResult, error) {
		if s.failRead {
			return mcp.NewToolResultError("transfer expired"), nil
		}
		off, _ := args["offset"].(float64)
		end := min(int(off)+8, len(s.export))
		return reply(mcpTenantExportChunk{Data: s.export[int(off):end], EOF: end == len(s.export)})
	})
	tool("qrdb_backup_import_tenant_begin", func(map[string]any) (*mcp.CallToolResult, error) {
		return reply(map[string]string{"transfer_id": "tx-1"})
	})
	tool("qrdb_backup_import_tenant_append", func(args map[string]any) (*mcp.CallToolResult, error) {
		if s.failAppend {
			return mcp.NewToolResultError("append refused"), nil
		}
		enc, _ := args["data"].(string)
		chunk, err := base64.StdEncoding.DecodeString(enc)
		if err != nil {
			return mcp.NewToolResultError("bad chunk"), nil
		}
		s.mu.Lock()
		s.staged = append(s.staged, chunk...)
		s.mu.Unlock()
		return mcp.NewToolResultText("{}"), nil
	})
	tool("qrdb_backup_import_tenant_commit", func(map[string]any) (*mcp.CallToolResult, error) {
		if s.failCommit {
			return mcp.NewToolResultError("commit refused"), nil
		}
		return reply(transport.TenantImportResult{BundleID: "tb-1", TenantID: "acme"})
	})
	tool("qrdb_backup_import_tenant_abort", func(map[string]any) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("{}"), nil
	})
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func mcpChunkedBundle(t *testing.T) []byte {
	t.Helper()
	bundle := bytes.Repeat([]byte("q"), tenantxfer.ChunkBytes+7)
	if !tenantxfer.Chunked(bundle) {
		t.Fatal("bundle is not chunked")
	}
	return bundle
}

func TestMCPExportTenant_ChunkedReadsEveryChunk(t *testing.T) {
	stub := &mcpChunkedStub{export: []byte("a sealed bundle in chunks")}
	tr := stub.connect(t)
	result, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme", KeyRef: "k"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if !bytes.Equal(result.Bundle, stub.export) || result.BundleID != "tb-1" {
		t.Fatalf("result = %+v, want the reassembled bundle", result)
	}
	want := []string{"qrdb_backup_export_tenant"}
	for range 4 {
		want = append(want, "qrdb_backup_export_tenant_read")
	}
	if got := stub.called(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestMCPExportTenant_ChunkedReadError(t *testing.T) {
	stub := &mcpChunkedStub{export: []byte("sealed"), failRead: true}
	tr := stub.connect(t)
	var re *transport.RequestError
	if _, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme", KeyRef: "k"}); !errors.As(err, &re) || re.Method != "ExportTenant" {
		t.Fatalf("ExportTenant error = %v, want a RequestError for ExportTenant", err)
	}
}

func TestMCPImportTenant_ChunkedBeginAppendCommit(t *testing.T) {
	stub := &mcpChunkedStub{}
	tr := stub.connect(t)
	bundle := mcpChunkedBundle(t)
	result, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: bundle, Isolation: "prefix"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if result.TenantID != "acme" {
		t.Errorf("result = %+v, want tenant acme", result)
	}
	want := []string{"qrdb_backup_import_tenant_begin", "qrdb_backup_import_tenant_append", "qrdb_backup_import_tenant_append", "qrdb_backup_import_tenant_commit"}
	if got := stub.called(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	if !bytes.Equal(stub.staged, bundle) {
		t.Errorf("staged %d bytes, want the %d byte bundle", len(stub.staged), len(bundle))
	}
}

func TestMCPImportTenant_ChunkedAppendFailureAborts(t *testing.T) {
	stub := &mcpChunkedStub{failAppend: true}
	tr := stub.connect(t)
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: mcpChunkedBundle(t), Isolation: "prefix"}); err == nil {
		t.Fatal("ImportTenant succeeded on a failed append")
	}
	want := []string{"qrdb_backup_import_tenant_begin", "qrdb_backup_import_tenant_append", "qrdb_backup_import_tenant_abort"}
	if got := stub.called(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestMCPImportTenant_ChunkedCommitFailure(t *testing.T) {
	stub := &mcpChunkedStub{failCommit: true}
	tr := stub.connect(t)
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: mcpChunkedBundle(t), Isolation: "prefix"}); err == nil {
		t.Fatal("ImportTenant succeeded on a failed commit")
	}
	if got := stub.called(); len(got) == 0 || got[len(got)-1] != "qrdb_backup_import_tenant_commit" {
		t.Errorf("calls = %v, want the commit last", got)
	}
}

// A begin the server refuses returns its error and stages nothing.
func TestMCPImportTenant_ChunkedBeginFailure(t *testing.T) {
	tr, cleanup := connectBackupInProcess(t, newMinimalBackupSvc())
	defer cleanup()
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: mcpChunkedBundle(t), Isolation: "prefix"}); err == nil {
		t.Fatal("ImportTenant succeeded on a server without tenant transfer")
	}
}

// Every optional import argument reaches the tool when set.
func TestMCPImportTenant_OptionalArguments(t *testing.T) {
	args := tenantImportArgs(&transport.TenantImportRequest{
		Isolation: "barrier", DecryptionKeyRef: "dek", BarrierAutoUnseal: true,
		VolumePool: "pool", AdminUsername: "admin", AdminCSRPEM: "csr",
		AdminCertPEM: "cert", AdminChainPEM: "chain", TrustAnchorsPEM: "anchors",
	})
	want := map[string]any{
		"isolation": "barrier", "decryption_key_ref": "dek", "barrier_auto_unseal": true,
		"volume_pool": "pool", "admin_username": "admin", "admin_csr_pem": "csr",
		"admin_cert_pem": "cert", "admin_chain_pem": "chain", "trust_anchors_pem": "anchors",
	}
	if len(args) != len(want) {
		t.Fatalf("args = %v, want %v", args, want)
	}
	for k, v := range want {
		if args[k] != v {
			t.Errorf("args[%q] = %v, want %v", k, args[k], v)
		}
	}
}

// Backup tool replies that are not JSON are decode errors, and a restore
// reply's shard failures reach the result.
func TestMCPBackupTools_Replies(t *testing.T) {
	srv := mcpserver.NewMCPServer("backup-reply-stub", "0")
	for _, name := range []string{"qrdb_backup_create", "qrdb_backup_list", "qrdb_backup_get", "qrdb_backup_verify"} {
		srv.AddTool(mcp.NewTool(name), func(_ context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return mcp.NewToolResultText("not json"), nil
		})
	}
	var restoreArgs map[string]any
	srv.AddTool(mcp.NewTool("qrdb_backup_restore"), func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		restoreArgs = req.GetArguments()
		if restoreArgs["backup_id"] == "bad" {
			return mcp.NewToolResultText("not json"), nil
		}
		return mcp.NewToolResultText(`{"BackupID":"b-1","ShardsRestored":1,"Errors":[{"ShardID":7,"Message":"shard offline"}]}`), nil
	})
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	ctx := context.Background()

	var decodeErr *jsonDecodeError
	if _, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "/b"}); !errors.As(err, &decodeErr) {
		t.Errorf("CreateBackup error = %v, want a JSON decode error", err)
	}
	if _, err := tr.ListBackups(ctx); !errors.As(err, &decodeErr) {
		t.Errorf("ListBackups error = %v, want a JSON decode error", err)
	}
	if _, err := tr.GetBackup(ctx, "b-1"); !errors.As(err, &decodeErr) {
		t.Errorf("GetBackup error = %v, want a JSON decode error", err)
	}
	if _, err := tr.VerifyBackup(ctx, "b-1"); !errors.As(err, &decodeErr) {
		t.Errorf("VerifyBackup error = %v, want a JSON decode error", err)
	}
	if _, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "bad"}); !errors.As(err, &decodeErr) {
		t.Errorf("RestoreBackup error = %v, want a JSON decode error", err)
	}
	restored, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b-1", ValidateFirst: true, TargetShards: []uint64{7}})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if restoreArgs["validate_first"] != true {
		t.Errorf("restore arguments = %v, want validate_first", restoreArgs)
	}
	if len(restored.Errors) != 1 || restored.Errors[0].ShardID != 7 || restored.Errors[0].Message != "shard offline" {
		t.Errorf("restore errors = %+v, want shard 7's failure", restored.Errors)
	}
}

// The registration tools answer through callRegistration; a closed
// transport and a nil request are refused before any call.
func TestMCPTenantRegistration_Replies(t *testing.T) {
	srv := mcpserver.NewMCPServer("registration-stub", "0")
	srv.AddTool(mcp.NewTool("qrdb_tenant_set_registration"), func(_ context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("{}"), nil
	})
	srv.AddTool(mcp.NewTool("qrdb_tenant_get_registration"), func(_ context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return mcp.NewToolResultText("not json"), nil
	})
	tr, err := NewInProcess(srv)
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	ctx := context.Background()
	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme"}); err != nil {
		t.Errorf("SetTenantRegistration: %v", err)
	}
	var decodeErr *jsonDecodeError
	if _, err := tr.GetTenantRegistration(ctx, "acme"); !errors.As(err, &decodeErr) {
		t.Errorf("GetTenantRegistration error = %v, want a JSON decode error", err)
	}
	var nilReq *transport.NilRequestError
	if _, err := tr.SetTenantRegistration(ctx, nil); !errors.As(err, &nilReq) {
		t.Errorf("SetTenantRegistration(nil) error = %v, want a NilRequestError", err)
	}
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme"}); !errors.As(err, &closed) {
		t.Errorf("SetTenantRegistration after Close = %v, want a ClosedError", err)
	}
	if _, err := tr.GetTenantRegistration(ctx, "acme"); !errors.As(err, &closed) {
		t.Errorf("GetTenantRegistration after Close = %v, want a ClosedError", err)
	}
}
