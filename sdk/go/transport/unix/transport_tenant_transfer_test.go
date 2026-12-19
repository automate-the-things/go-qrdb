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

package unix

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"strings"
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

func TestUnixExportTenant_Success(t *testing.T) {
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

func TestUnixImportTenant_Success(t *testing.T) {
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

func TestUnixTenantTransfer_NilRequest(t *testing.T) {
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

func TestUnixTenantTransfer_ServerError(t *testing.T) {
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

func TestUnixTenantTransfer_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	if _, err := tr.ExportTenant(context.Background(), nil); !errors.As(err, &ce) {
		t.Errorf("ExportTenant after Close = %v, want ClosedError", err)
	}
	if _, err := tr.ImportTenant(context.Background(), nil); !errors.As(err, &ce) {
		t.Errorf("ImportTenant after Close = %v, want ClosedError", err)
	}
}

// unixChunkedStub serves a chunked tenant export of bundle and stages a
// chunked import in sequence, failing the step whose error is set.
type unixChunkedStub struct {
	pb.UnimplementedQRDBServiceServer
	mu        sync.Mutex
	bundle    []byte
	reads     []uint64
	readErr   error
	begun     *pb.BackupImportTenantRequest
	beginErr  error
	staged    []byte
	nextSeq   uint64
	appendErr error
	commitErr error
	committed bool
	aborted   bool
}

func (s *unixChunkedStub) BackupExportTenant(context.Context, *pb.BackupExportTenantRequest) (*pb.BackupExportTenantResponse, error) {
	return &pb.BackupExportTenantResponse{BundleId: "tb-big", Databases: []string{"bulk"}, TransferId: "x-1", BundleSize: uint64(len(s.bundle))}, nil
}

func (s *unixChunkedStub) BackupExportTenantRead(_ context.Context, in *pb.BackupExportTenantReadRequest) (*pb.BackupExportTenantReadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, in.GetOffset())
	if s.readErr != nil {
		return nil, s.readErr
	}
	if in.GetTransferId() != "x-1" || in.GetOffset() > uint64(len(s.bundle)) {
		return nil, status.Error(codes.OutOfRange, "bad read")
	}
	end := min(int(in.GetOffset())+tenantxfer.ChunkBytes, len(s.bundle))
	return &pb.BackupExportTenantReadResponse{Data: s.bundle[in.GetOffset():end], Eof: end == len(s.bundle)}, nil
}

func (s *unixChunkedStub) BackupImportTenant(context.Context, *pb.BackupImportTenantRequest) (*pb.BackupImportTenantResponse, error) {
	return nil, status.Error(codes.InvalidArgument, "a bundle over one chunk must not travel inline")
}

func (s *unixChunkedStub) BackupImportTenantBegin(_ context.Context, in *pb.BackupImportTenantRequest) (*pb.BackupImportTenantBeginResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.beginErr != nil {
		return nil, s.beginErr
	}
	if len(in.GetBundle()) != 0 {
		return nil, status.Error(codes.InvalidArgument, "begin carries no bundle")
	}
	s.begun = in
	return &pb.BackupImportTenantBeginResponse{TransferId: "i-1"}, nil
}

func (s *unixChunkedStub) BackupImportTenantAppend(_ context.Context, in *pb.BackupImportTenantAppendRequest) (*pb.BackupImportTenantAppendResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.appendErr != nil {
		return nil, s.appendErr
	}
	if in.GetTransferId() != "i-1" || in.GetSeq() != s.nextSeq || len(in.GetData()) > tenantxfer.ChunkBytes {
		return nil, status.Error(codes.FailedPrecondition, "out of sequence")
	}
	s.nextSeq++
	s.staged = append(s.staged, in.GetData()...)
	return &pb.BackupImportTenantAppendResponse{}, nil
}

func (s *unixChunkedStub) BackupImportTenantCommit(context.Context, *pb.BackupImportTenantCommitRequest) (*pb.BackupImportTenantResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.commitErr != nil {
		return nil, s.commitErr
	}
	s.committed = true
	return &pb.BackupImportTenantResponse{BundleId: "tb-big", TenantId: s.begun.GetAdminUsername(), Isolation: s.begun.GetIsolation()}, nil
}

func (s *unixChunkedStub) BackupImportTenantAbort(context.Context, *pb.BackupImportTenantAbortRequest) (*pb.BackupImportTenantAbortResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.aborted = true
	return &pb.BackupImportTenantAbortResponse{}, nil
}

func startUnixChunkedStub(t *testing.T, s *unixChunkedStub) *Transport {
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

// unixChunkedBundle is a patterned bundle of two full chunks and a tail.
func unixChunkedBundle() []byte {
	b := make([]byte, 2*tenantxfer.ChunkBytes+777)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

func TestUnixExportTenant_ChunkedReadsEveryChunk(t *testing.T) {
	stub := &unixChunkedStub{bundle: unixChunkedBundle()}
	tr := startUnixChunkedStub(t, stub)
	res, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if res.BundleID != "tb-big" || !slices.Equal(res.Databases, []string{"bulk"}) || !bytes.Equal(res.Bundle, stub.bundle) {
		t.Fatalf("export = %s with %d bytes, want the %d byte bundle", res.BundleID, len(res.Bundle), len(stub.bundle))
	}
	want := []uint64{0, tenantxfer.ChunkBytes, 2 * tenantxfer.ChunkBytes}
	if !slices.Equal(stub.reads, want) {
		t.Fatalf("read offsets = %v, want %v", stub.reads, want)
	}
}

func TestUnixExportTenant_ChunkedReadError(t *testing.T) {
	stub := &unixChunkedStub{bundle: unixChunkedBundle(), readErr: status.Error(codes.OutOfRange, "transfer gone")}
	tr := startUnixChunkedStub(t, stub)
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "ExportTenant" || re.StatusCode != int(codes.OutOfRange) {
		t.Fatalf("ExportTenant error = %v, want the OutOfRange read error for ExportTenant", err)
	}
}

func TestUnixImportTenant_ChunkedBeginAppendCommit(t *testing.T) {
	stub := &unixChunkedStub{}
	tr := startUnixChunkedStub(t, stub)
	bundle := unixChunkedBundle()
	res, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: bundle, Isolation: "raft", AdminUsername: "admin"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if !stub.committed || stub.aborted || !bytes.Equal(stub.staged, bundle) || stub.nextSeq != 3 {
		t.Fatalf("import staged %d bytes in %d chunks (committed %v, aborted %v)", len(stub.staged), stub.nextSeq, stub.committed, stub.aborted)
	}
	if res.Isolation != "raft" || res.TenantID != "admin" {
		t.Fatalf("import result = %+v, want the begin options carried through", res)
	}
}

func TestUnixImportTenant_ChunkedAppendFailureAborts(t *testing.T) {
	stub := &unixChunkedStub{appendErr: status.Error(codes.ResourceExhausted, "too large")}
	tr := startUnixChunkedStub(t, stub)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: unixChunkedBundle(), Isolation: "raft"})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "ImportTenant" || re.StatusCode != int(codes.ResourceExhausted) {
		t.Fatalf("ImportTenant error = %v, want the ResourceExhausted append refusal", err)
	}
	if !stub.aborted || stub.committed {
		t.Fatalf("aborted %v, committed %v; want an abort and no commit", stub.aborted, stub.committed)
	}
}

func TestUnixImportTenant_ChunkedCommitFailure(t *testing.T) {
	stub := &unixChunkedStub{commitErr: status.Error(codes.FailedPrecondition, "bundle refused")}
	tr := startUnixChunkedStub(t, stub)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: unixChunkedBundle(), Isolation: "raft"})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "ImportTenant" || re.StatusCode != int(codes.FailedPrecondition) {
		t.Fatalf("ImportTenant error = %v, want the FailedPrecondition commit refusal", err)
	}
	if stub.committed {
		t.Fatal("commit recorded despite its refusal")
	}
}

func TestUnixImportTenant_ChunkedBeginFailure(t *testing.T) {
	stub := &unixChunkedStub{beginErr: status.Error(codes.PermissionDenied, "refused")}
	tr := startUnixChunkedStub(t, stub)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: unixChunkedBundle()})
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "ImportTenant" || re.StatusCode != int(codes.PermissionDenied) {
		t.Fatalf("ImportTenant error = %v, want the PermissionDenied begin refusal", err)
	}
	if stub.nextSeq != 0 || stub.committed {
		t.Fatalf("appended %d chunks, committed %v after a refused begin", stub.nextSeq, stub.committed)
	}
}

// TestUnixBackupCalls_ServerRefusals: every backup RPC a server without
// backups refuses surfaces as an unsupported capability naming the RPC.
func TestUnixBackupCalls_ServerRefusals(t *testing.T) {
	tr := startTenantTransferStub(t, &tenantTransferStub{})
	ctx := context.Background()
	_, createErr := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "local"})
	_, listErr := tr.ListBackups(ctx)
	_, getErr := tr.GetBackup(ctx, "b-1")
	deleteErr := tr.DeleteBackup(ctx, "b-1")
	_, restoreErr := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b-1"})
	_, verifyErr := tr.VerifyBackup(ctx, "b-1")
	for rpc, err := range map[string]error{
		"BackupCreate": createErr, "BackupList": listErr, "BackupGet": getErr,
		"BackupDelete": deleteErr, "BackupRestore": restoreErr, "BackupVerify": verifyErr,
	} {
		var ue *transport.CapabilityUnsupportedError
		if !errors.As(err, &ue) || !strings.Contains(ue.Message, rpc) {
			t.Errorf("%s error = %v, want an unsupported capability naming it", rpc, err)
		}
	}
}

// registrationStub answers the tenant registration RPCs, or err when set.
type registrationStub struct {
	pb.UnimplementedQRDBServiceServer
	err error
}

func (s *registrationStub) TenantSetRegistration(_ context.Context, in *pb.TenantSetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: in.GetId(), Mode: in.GetMode(), Effective: in.GetMode()}, nil
}

func (s *registrationStub) TenantGetRegistration(_ context.Context, in *pb.TenantGetRegistrationRequest) (*pb.TenantRegistrationResponse, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &pb.TenantRegistrationResponse{TenantId: in.GetId(), Mode: "invite", Effective: "invite"}, nil
}

func startRegistrationStub(t *testing.T, s *registrationStub) *Transport {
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

func TestUnixTenantRegistration_Replies(t *testing.T) {
	ctx := context.Background()
	tr := startRegistrationStub(t, &registrationStub{})
	set, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"})
	if err != nil || set.TenantID != "acme" || set.Mode != "open" || set.Effective != "open" {
		t.Fatalf("SetTenantRegistration = %+v, %v; want acme open", set, err)
	}
	got, err := tr.GetTenantRegistration(ctx, "acme")
	if err != nil || got.TenantID != "acme" || got.Mode != "invite" {
		t.Fatalf("GetTenantRegistration = %+v, %v; want acme invite", got, err)
	}
	var re *transport.RequestError
	if _, err := tr.SetTenantRegistration(ctx, nil); !errors.As(err, &re) || re.Method != "SetTenantRegistration" {
		t.Errorf("SetTenantRegistration(nil) = %v, want a nil-request RequestError", err)
	}

	refused := startRegistrationStub(t, &registrationStub{err: status.Error(codes.PermissionDenied, "refused")})
	if _, err := refused.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "acme", Mode: "open"}); !errors.As(err, &re) || re.Method != "SetTenantRegistration" {
		t.Errorf("SetTenantRegistration refused = %v, want a RequestError", err)
	}
	if _, err := refused.GetTenantRegistration(ctx, "acme"); !errors.As(err, &re) || re.Method != "GetTenantRegistration" {
		t.Errorf("GetTenantRegistration refused = %v, want a RequestError", err)
	}

	var ce *transport.ClosedError
	closed := newClosedTransport()
	if _, err := closed.SetTenantRegistration(ctx, nil); !errors.As(err, &ce) {
		t.Errorf("SetTenantRegistration after Close = %v, want ClosedError", err)
	}
	if _, err := closed.GetTenantRegistration(ctx, "acme"); !errors.As(err, &ce) {
		t.Errorf("GetTenantRegistration after Close = %v, want ClosedError", err)
	}
}
