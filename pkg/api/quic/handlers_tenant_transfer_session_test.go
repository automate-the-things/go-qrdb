package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// quicTransferSessions is a backup service that also serves chunked
// tenant transfers, recording what each call received.
type quicTransferSessions struct {
	quicTenantTransfer
	readID     string
	readOffset uint64
	beginOpts  service.ImportTenantOptions
	appendSeq  uint64
	appendData []byte
	committed  string
	aborted    string
}

var _ service.TenantTransferSessionServicer = (*quicTransferSessions)(nil)

func (q *quicTransferSessions) BeginTenantExport(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportBegin, error) {
	q.exportOpts = opts
	return &service.TenantExportBegin{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "x-1", Size: 5 << 20}, nil
}

func (q *quicTransferSessions) ReadTenantExport(_ context.Context, id string, offset uint64) (*service.TenantExportChunk, error) {
	q.readID, q.readOffset = id, offset
	return &service.TenantExportChunk{Data: []byte("piece"), EOF: true}, nil
}

func (q *quicTransferSessions) BeginTenantImport(_ context.Context, opts service.ImportTenantOptions) (string, error) {
	q.beginOpts = opts
	return "i-1", nil
}

func (q *quicTransferSessions) AppendTenantImport(_ context.Context, id string, seq uint64, data []byte) error {
	if id != "i-1" {
		return &service.TenantTransferNotFoundError{TransferID: id}
	}
	q.appendSeq, q.appendData = seq, data
	return nil
}

func (q *quicTransferSessions) CommitTenantImport(_ context.Context, id string) (*service.TenantImportResult, error) {
	q.committed = id
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: tenant.IsolationRaft, Databases: []string{"orders"}}, nil
}

func (q *quicTransferSessions) AbortTenantImport(_ context.Context, id string) error {
	q.aborted = id
	return nil
}

func quicCall(t *testing.T, h func(context.Context, []byte) ([]byte, error), req, resp proto.Message) {
	t.Helper()
	payload, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	out, err := h(context.Background(), payload)
	if err != nil {
		t.Fatalf("handler: %v", err)
	}
	if err := proto.Unmarshal(out, resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
}

// TestHandleBackupTenantTransferSessions maps every chunked transfer
// method onto the service and back.
func TestHandleBackupTenantTransferSessions(t *testing.T) {
	svc := &quicTransferSessions{}
	srv := NewServer(nil, nil, "localhost:0", WithBackupService(svc))

	var exp pb.BackupExportTenantResponse
	quicCall(t, srv.handleBackupExportTenant, &pb.BackupExportTenantRequest{TenantId: "acme", KeyRef: "k"}, &exp)
	if exp.GetTransferId() != "x-1" || exp.GetBundleSize() != 5<<20 || len(exp.GetBundle()) != 0 {
		t.Fatalf("export = %v, want transfer x-1 of 5 MiB and nothing inline", &exp)
	}

	var read pb.BackupExportTenantReadResponse
	quicCall(t, srv.handleBackupExportTenantRead, &pb.BackupExportTenantReadRequest{TransferId: "x-1", Offset: 7}, &read)
	if svc.readID != "x-1" || svc.readOffset != 7 || string(read.GetData()) != "piece" || !read.GetEof() {
		t.Fatalf("read = %v (service saw %q@%d)", &read, svc.readID, svc.readOffset)
	}

	var begin pb.BackupImportTenantBeginResponse
	quicCall(t, srv.handleBackupImportTenantBegin, &pb.BackupImportTenantRequest{Isolation: "raft", AdminUsername: "admin"}, &begin)
	if begin.GetTransferId() != "i-1" || svc.beginOpts.Isolation != tenant.IsolationRaft || svc.beginOpts.FirstAdmin.AdminUsername != "admin" {
		t.Fatalf("begin = %v, options %+v", &begin, svc.beginOpts)
	}

	quicCall(t, srv.handleBackupImportTenantAppend, &pb.BackupImportTenantAppendRequest{TransferId: "i-1", Seq: 3, Data: []byte("abc")}, &pb.BackupImportTenantAppendResponse{})
	if svc.appendSeq != 3 || string(svc.appendData) != "abc" {
		t.Fatalf("append saw seq %d data %q", svc.appendSeq, svc.appendData)
	}

	var commit pb.BackupImportTenantResponse
	quicCall(t, srv.handleBackupImportTenantCommit, &pb.BackupImportTenantCommitRequest{TransferId: "i-1"}, &commit)
	if svc.committed != "i-1" || commit.GetTenantId() != "acme" || commit.GetIsolation() != "raft" {
		t.Fatalf("commit = %v (service saw %q)", &commit, svc.committed)
	}

	quicCall(t, srv.handleBackupImportTenantAbort, &pb.BackupImportTenantAbortRequest{TransferId: "i-1"}, &pb.BackupImportTenantAbortResponse{})
	if svc.aborted != "i-1" {
		t.Fatalf("abort saw %q", svc.aborted)
	}

	payload, _ := proto.Marshal(&pb.BackupImportTenantAppendRequest{TransferId: "gone", Data: []byte("a")})
	var notFound *service.TenantTransferNotFoundError
	if _, err := srv.handleBackupImportTenantAppend(context.Background(), payload); !errors.As(err, &notFound) {
		t.Fatalf("append to an unknown transfer = %v, want TenantTransferNotFoundError", err)
	}
}

// TestHandleBackupTenantTransferSessions_Unsupported: a backup service
// without the session side refuses the chunked methods.
func TestHandleBackupTenantTransferSessions_Unsupported(t *testing.T) {
	srv := NewServer(nil, nil, "localhost:0", WithBackupService(&quicTenantTransfer{}))
	payload, _ := proto.Marshal(&pb.BackupExportTenantReadRequest{TransferId: "x-1"})
	var notConfigured *ServiceNotConfiguredError
	if _, err := srv.handleBackupExportTenantRead(context.Background(), payload); !errors.As(err, &notConfigured) {
		t.Fatalf("read without sessions = %v, want ServiceNotConfiguredError", err)
	}
}
