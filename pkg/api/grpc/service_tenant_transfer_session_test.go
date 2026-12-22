package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// mockTransferSessions is a backup service that also serves chunked
// tenant transfers, recording what each call received.
type mockTransferSessions struct {
	mockTenantTransfer
	readID     string
	readOffset uint64
	beginOpts  service.ImportTenantOptions
	appendSeq  uint64
	appendData []byte
	committed  string
	aborted    string
}

var _ service.TenantTransferSessionServicer = (*mockTransferSessions)(nil)

func (m *mockTransferSessions) BeginTenantExport(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportBegin, error) {
	m.exportOpts = opts
	return &service.TenantExportBegin{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "x-1", Size: 5 << 20}, nil
}

func (m *mockTransferSessions) ReadTenantExport(_ context.Context, id string, offset uint64) (*service.TenantExportChunk, error) {
	m.readID, m.readOffset = id, offset
	return &service.TenantExportChunk{Data: []byte("piece"), EOF: true}, nil
}

func (m *mockTransferSessions) BeginTenantImport(_ context.Context, opts service.ImportTenantOptions) (string, error) {
	m.beginOpts = opts
	return "i-1", nil
}

func (m *mockTransferSessions) AppendTenantImport(_ context.Context, id string, seq uint64, data []byte) error {
	if id != "i-1" {
		return &service.TenantTransferNotFoundError{TransferID: id}
	}
	m.appendSeq, m.appendData = seq, data
	return nil
}

func (m *mockTransferSessions) CommitTenantImport(_ context.Context, id string) (*service.TenantImportResult, error) {
	m.committed = id
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: tenant.IsolationRaft, Databases: []string{"orders"}}, nil
}

func (m *mockTransferSessions) AbortTenantImport(_ context.Context, id string) error {
	m.aborted = id
	return nil
}

// TestGRPC_BackupTenantTransferSessions maps every chunked transfer RPC
// onto the service and back.
func TestGRPC_BackupTenantTransferSessions(t *testing.T) {
	svc := &mockTransferSessions{}
	client, cleanup := startTestServerFull(t, WithBackupService(svc))
	defer cleanup()
	ctx := context.Background()

	exp, err := client.BackupExportTenant(ctx, &pb.BackupExportTenantRequest{TenantId: "acme", KeyRef: "k"})
	if err != nil {
		t.Fatalf("BackupExportTenant: %v", err)
	}
	if exp.GetTransferId() != "x-1" || exp.GetBundleSize() != 5<<20 || len(exp.GetBundle()) != 0 {
		t.Fatalf("export = %v, want transfer x-1 of 5 MiB and nothing inline", exp)
	}

	read, err := client.BackupExportTenantRead(ctx, &pb.BackupExportTenantReadRequest{TransferId: "x-1", Offset: 7})
	if err != nil {
		t.Fatalf("BackupExportTenantRead: %v", err)
	}
	if svc.readID != "x-1" || svc.readOffset != 7 || string(read.GetData()) != "piece" || !read.GetEof() {
		t.Fatalf("read = %v (service saw %q@%d)", read, svc.readID, svc.readOffset)
	}

	begin, err := client.BackupImportTenantBegin(ctx, &pb.BackupImportTenantRequest{Isolation: "raft", AdminUsername: "admin"})
	if err != nil {
		t.Fatalf("BackupImportTenantBegin: %v", err)
	}
	if begin.GetTransferId() != "i-1" || svc.beginOpts.Isolation != tenant.IsolationRaft || svc.beginOpts.FirstAdmin.AdminUsername != "admin" {
		t.Fatalf("begin = %v, options %+v", begin, svc.beginOpts)
	}

	if _, err := client.BackupImportTenantAppend(ctx, &pb.BackupImportTenantAppendRequest{TransferId: "i-1", Seq: 3, Data: []byte("abc")}); err != nil {
		t.Fatalf("BackupImportTenantAppend: %v", err)
	}
	if svc.appendSeq != 3 || string(svc.appendData) != "abc" {
		t.Fatalf("append saw seq %d data %q", svc.appendSeq, svc.appendData)
	}
	_, err = client.BackupImportTenantAppend(ctx, &pb.BackupImportTenantAppendRequest{TransferId: "gone", Data: []byte("a")})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("append to an unknown transfer = %v, want NotFound", err)
	}

	commit, err := client.BackupImportTenantCommit(ctx, &pb.BackupImportTenantCommitRequest{TransferId: "i-1"})
	if err != nil {
		t.Fatalf("BackupImportTenantCommit: %v", err)
	}
	if svc.committed != "i-1" || commit.GetTenantId() != "acme" || commit.GetIsolation() != "raft" {
		t.Fatalf("commit = %v (service saw %q)", commit, svc.committed)
	}

	if _, err := client.BackupImportTenantAbort(ctx, &pb.BackupImportTenantAbortRequest{TransferId: "i-1"}); err != nil || svc.aborted != "i-1" {
		t.Fatalf("BackupImportTenantAbort: %v (service saw %q)", err, svc.aborted)
	}
}

// TestGRPC_BackupTenantTransferSessions_Unsupported: a backup service
// without the session side refuses the chunked RPCs.
func TestGRPC_BackupTenantTransferSessions_Unsupported(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithBackupService(&mockTenantTransfer{}))
	defer cleanup()
	_, err := client.BackupExportTenantRead(context.Background(), &pb.BackupExportTenantReadRequest{TransferId: "x-1"})
	if err == nil || status.Code(err) == codes.OK {
		t.Fatalf("read without sessions = %v, want a refusal", err)
	}
}
