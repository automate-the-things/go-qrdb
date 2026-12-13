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

package grpc

import (
	"bytes"
	"context"
	"crypto/rand"
	"net"
	"sync"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
)

// chunkedTransferStub serves a tenant export transfer of bundle and
// stages an import transfer the way the server does: in sequence, then a
// commit that hands back what was staged. Every message stays under the
// default 4 MiB gRPC cap, so a bundle above it only moves in chunks.
type chunkedTransferStub struct {
	pb.UnimplementedQRDBServiceServer
	mu        sync.Mutex
	bundle    []byte
	staged    []byte
	nextSeq   uint64
	begun     *pb.BackupImportTenantRequest
	appendErr error
	committed bool
	aborted   bool
}

func (s *chunkedTransferStub) BackupExportTenant(context.Context, *pb.BackupExportTenantRequest) (*pb.BackupExportTenantResponse, error) {
	return &pb.BackupExportTenantResponse{BundleId: "tb-big", Databases: []string{"bulk"}, TransferId: "x-1", BundleSize: uint64(len(s.bundle))}, nil
}

func (s *chunkedTransferStub) BackupExportTenantRead(_ context.Context, in *pb.BackupExportTenantReadRequest) (*pb.BackupExportTenantReadResponse, error) {
	if in.GetTransferId() != "x-1" || in.GetOffset() > uint64(len(s.bundle)) {
		return nil, status.Error(codes.OutOfRange, "bad read")
	}
	end := min(int(in.GetOffset())+tenantxfer.ChunkBytes, len(s.bundle))
	return &pb.BackupExportTenantReadResponse{Data: s.bundle[in.GetOffset():end], Eof: end == len(s.bundle)}, nil
}

func (s *chunkedTransferStub) BackupImportTenant(context.Context, *pb.BackupImportTenantRequest) (*pb.BackupImportTenantResponse, error) {
	return nil, status.Error(codes.InvalidArgument, "a bundle over one chunk must not travel inline")
}

func (s *chunkedTransferStub) BackupImportTenantBegin(_ context.Context, in *pb.BackupImportTenantRequest) (*pb.BackupImportTenantBeginResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(in.GetBundle()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "begin carries no bundle")
	}
	s.begun = in
	return &pb.BackupImportTenantBeginResponse{TransferId: "i-1"}, nil
}

func (s *chunkedTransferStub) BackupImportTenantAppend(_ context.Context, in *pb.BackupImportTenantAppendRequest) (*pb.BackupImportTenantAppendResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendErr != nil {
		return nil, s.appendErr
	}
	if in.GetSeq() != s.nextSeq || len(in.GetData()) > tenantxfer.ChunkBytes {
		return nil, status.Error(codes.FailedPrecondition, "out of sequence")
	}
	s.nextSeq++
	s.staged = append(s.staged, in.GetData()...)
	return &pb.BackupImportTenantAppendResponse{}, nil
}

func (s *chunkedTransferStub) BackupImportTenantCommit(_ context.Context, in *pb.BackupImportTenantCommitRequest) (*pb.BackupImportTenantResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = true
	return &pb.BackupImportTenantResponse{BundleId: "tb-big", TenantId: s.begun.GetAdminUsername(), Isolation: s.begun.GetIsolation()}, nil
}

func (s *chunkedTransferStub) BackupImportTenantAbort(context.Context, *pb.BackupImportTenantAbortRequest) (*pb.BackupImportTenantAbortResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aborted = true
	return &pb.BackupImportTenantAbortResponse{}, nil
}

// bigBundle is random bytes over the 4 MiB gRPC message cap.
func bigBundle(t *testing.T) []byte {
	t.Helper()
	b := make([]byte, 5<<20+12345)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return b
}

// TestGRPCTenantTransfer_OverFourMiB round trips a bundle above the gRPC
// message cap: the export reassembles the transfer, the import stages it
// in sequenced chunks and commits.
func TestGRPCTenantTransfer_OverFourMiB(t *testing.T) {
	stub := &chunkedTransferStub{bundle: bigBundle(t)}
	tr := startChunkedTransferStub(t, stub)
	ctx := context.Background()

	exp, err := tr.ExportTenant(ctx, &transport.TenantExportRequest{TenantID: "acme", KeyRef: "k"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if exp.BundleID != "tb-big" || !bytes.Equal(exp.Bundle, stub.bundle) {
		t.Fatalf("export = %s with %d bytes, want the %d byte bundle", exp.BundleID, len(exp.Bundle), len(stub.bundle))
	}

	res, err := tr.ImportTenant(ctx, &transport.TenantImportRequest{Bundle: exp.Bundle, Isolation: "raft", AdminUsername: "admin"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if !stub.committed || stub.aborted || !bytes.Equal(stub.staged, stub.bundle) || stub.nextSeq != 6 {
		t.Fatalf("import staged %d bytes in %d chunks (committed %v, aborted %v)", len(stub.staged), stub.nextSeq, stub.committed, stub.aborted)
	}
	if res.Isolation != "raft" || res.TenantID != "admin" {
		t.Fatalf("import result = %+v, want the begin options carried through", res)
	}
}

// TestGRPCTenantTransfer_AppendFailureAborts: a refused chunk aborts the
// transfer and surfaces the refusal.
func TestGRPCTenantTransfer_AppendFailureAborts(t *testing.T) {
	stub := &chunkedTransferStub{appendErr: status.Error(codes.ResourceExhausted, "too large")}
	tr := startChunkedTransferStub(t, stub)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: bigBundle(t), Isolation: "raft", AdminUsername: "admin"})
	if err == nil || !stub.aborted || stub.committed {
		t.Fatalf("ImportTenant = %v (aborted %v, committed %v), want a refusal and an abort", err, stub.aborted, stub.committed)
	}
}

func startChunkedTransferStub(t *testing.T, s *chunkedTransferStub) *Transport {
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
