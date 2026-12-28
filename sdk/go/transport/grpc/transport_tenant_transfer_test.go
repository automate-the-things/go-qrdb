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


package grpc

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tenantTransferStub records the last tenant export/import request and
// answers the canned reply, or err when set.
type tenantTransferStub struct {
	pb.UnimplementedQRDBServiceServer
	mu         sync.Mutex
	err        error
	exportReq  *pb.BackupExportTenantRequest
	importReq  *pb.BackupImportTenantRequest
	exportResp *pb.BackupExportTenantResponse
	importResp *pb.BackupImportTenantResponse
}

func (s *tenantTransferStub) BackupExportTenant(_ context.Context, in *pb.BackupExportTenantRequest) (*pb.BackupExportTenantResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.exportReq = in
	if s.err != nil {
		return nil, s.err
	}
	return s.exportResp, nil
}

func (s *tenantTransferStub) BackupImportTenant(_ context.Context, in *pb.BackupImportTenantRequest) (*pb.BackupImportTenantResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.importReq = in
	if s.err != nil {
		return nil, s.err
	}
	return s.importResp, nil
}

func startTenantTransferStub(t *testing.T, s *tenantTransferStub) *Transport {
	t.Helper()
	gs := googlegrpc.NewServer()
	pb.RegisterQRDBServiceServer(gs, s)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = gs.Serve(lis) }()
	conn, err := googlegrpc.NewClient(lis.Addr().String(), googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		gs.Stop()
	})
	return &Transport{config: &transport.Config{Address: lis.Addr().String()}, conn: conn, client: pb.NewQRDBServiceClient(conn)}
}

func TestGRPCExportTenant_Success(t *testing.T) {
	stub := &tenantTransferStub{exportResp: &pb.BackupExportTenantResponse{
		BundleId: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed"),
	}}
	tr := startTenantTransferStub(t, stub)
	result, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{
		TenantID: "acme", KeyProviderID: "kp-1", KeyRef: "tenant.key",
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	got := stub.exportReq
	if got.GetTenantId() != "acme" || got.GetKeyProviderId() != "kp-1" || got.GetKeyRef() != "tenant.key" {
		t.Fatalf("request = %v, want tenant acme, provider kp-1, key tenant.key", got)
	}
	if result.BundleID != "tb-1" || !slices.Equal(result.Databases, []string{"orders"}) || !bytes.Equal(result.Bundle, []byte("sealed")) {
		t.Fatalf("result = %+v, want the server's bundle", result)
	}
}

func TestGRPCImportTenant_Success(t *testing.T) {
	stub := &tenantTransferStub{importResp: &pb.BackupImportTenantResponse{
		BundleId: "tb-1", TenantId: "acme", Isolation: "barrier", Databases: []string{"orders"},
	}}
	tr := startTenantTransferStub(t, stub)
	result, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{
		Bundle: []byte("sealed"), Isolation: "barrier", DecryptionKeyRef: "dek",
	})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	got := stub.importReq
	if !bytes.Equal(got.GetBundle(), []byte("sealed")) || got.GetIsolation() != "barrier" || got.GetDecryptionKeyRef() != "dek" {
		t.Fatalf("request = %v, want the bundle on barrier with key dek", got)
	}
	if result.BundleID != "tb-1" || result.TenantID != "acme" || result.Isolation != "barrier" || !slices.Equal(result.Databases, []string{"orders"}) {
		t.Fatalf("result = %+v, want tenant acme on barrier", result)
	}
}

func TestGRPCTenantTransfer_NilRequest(t *testing.T) {
	stub := &tenantTransferStub{
		exportResp: &pb.BackupExportTenantResponse{BundleId: "tb-1"},
		importResp: &pb.BackupImportTenantResponse{BundleId: "tb-1"},
	}
	tr := startTenantTransferStub(t, stub)
	if _, err := tr.ExportTenant(context.Background(), nil); err != nil {
		t.Fatalf("ExportTenant(nil): %v", err)
	}
	if stub.exportReq.GetTenantId() != "" {
		t.Fatalf("export request = %v, want empty", stub.exportReq)
	}
	if _, err := tr.ImportTenant(context.Background(), nil); err != nil {
		t.Fatalf("ImportTenant(nil): %v", err)
	}
	if len(stub.importReq.GetBundle()) != 0 {
		t.Fatalf("import request = %v, want empty", stub.importReq)
	}
}

func TestGRPCTenantTransfer_ServerError(t *testing.T) {
	tr := startTenantTransferStub(t, &tenantTransferStub{err: status.Error(codes.PermissionDenied, "refused")})
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "ExportTenant" || re.StatusCode != int(codes.PermissionDenied) {
		t.Errorf("ExportTenant error = %v, want a PermissionDenied RequestError for ExportTenant", err)
	}
	_, err = tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x")})
	if !errors.As(err, &re) || re.Method != "ImportTenant" || re.StatusCode != int(codes.PermissionDenied) {
		t.Errorf("ImportTenant error = %v, want a PermissionDenied RequestError for ImportTenant", err)
	}
}

func TestGRPCTenantTransfer_AfterClose(t *testing.T) {
	tr := newUpliftClosed()
	var ce *transport.ClosedError
	if _, err := tr.ExportTenant(context.Background(), nil); !errors.As(err, &ce) {
		t.Errorf("ExportTenant after Close = %v, want ClosedError", err)
	}
	if _, err := tr.ImportTenant(context.Background(), nil); !errors.As(err, &ce) {
		t.Errorf("ImportTenant after Close = %v, want ClosedError", err)
	}
}
