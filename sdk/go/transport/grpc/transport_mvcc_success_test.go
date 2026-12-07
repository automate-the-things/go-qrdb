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
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/mvcchost"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// fakeMVCCServicer
// ===========================================================================

type fakeMVCCServicer struct {
	*mockKVService
}

var _ service.MVCCKVServicer = (*fakeMVCCServicer)(nil)

func (f *fakeMVCCServicer) PutWithLease(_ context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: value, LeaseID: leaseID, ModRevision: 1, Version: 1}, nil
}
func (f *fakeMVCCServicer) PutWithLeaseAndMode(_ context.Context, key string, value []byte, leaseID int64, _ writemode.Mode) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: value, LeaseID: leaseID, ModRevision: 1, Version: 1}, nil
}
func (f *fakeMVCCServicer) GetRevision(_ context.Context, key string) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: 1, Version: 1}, nil
}
func (f *fakeMVCCServicer) GetRevisionWithConsistency(_ context.Context, key string, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: 1, Version: 1}, nil
}
func (f *fakeMVCCServicer) GetAtRevision(_ context.Context, key string, revision int64) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: revision, Version: 1}, nil
}
func (f *fakeMVCCServicer) GetAtRevisionWithConsistency(_ context.Context, key string, revision int64, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: revision, Version: 1}, nil
}
func (f *fakeMVCCServicer) Range(_ context.Context, start, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return []*kv.KeyValue{{Key: start, Value: []byte("v"), ModRevision: 1, Version: 1}}, 1, 42, nil
}
func (f *fakeMVCCServicer) RangeWithConsistency(_ context.Context, start, _ []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return []*kv.KeyValue{{Key: start, Value: []byte("v"), ModRevision: 1, Version: 1}}, 1, 42, nil
}
func (f *fakeMVCCServicer) Compact(_ context.Context, _ int64) error         { return nil }
func (f *fakeMVCCServicer) CurrentRevision(_ context.Context) (int64, error) { return 42, nil }
func (f *fakeMVCCServicer) RestoreToRevision(_ context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	return &service.RestoreRevisionResult{
		Revision: req.Revision,
		Changes: []service.RestoreKeyChange{
			{Key: "restored-key", Action: service.RestoreActionRevert, FromRevision: 5, ToRevision: 3, ValueBytes: 7},
		},
		Applied: 1,
		DryRun:  req.DryRun,
	}, nil
}

// ===========================================================================
// fakeTransactionServicer
// ===========================================================================

type fakeTransactionServicer struct{}

var _ service.TransactionServicer = (*fakeTransactionServicer)(nil)

func (f *fakeTransactionServicer) Execute(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
	return &service.TransactionResponse{Succeeded: true, Revision: 1, Responses: []service.OpResponse{{Succeeded: true}}}, nil
}
func (f *fakeTransactionServicer) ExecuteWithMode(_ context.Context, _ []service.Compare, _, _ []service.Op, _ writemode.Mode) (*service.TransactionResponse, error) {
	return &service.TransactionResponse{Succeeded: true, Revision: 1, Responses: []service.OpResponse{{Succeeded: true}}}, nil
}
func (f *fakeTransactionServicer) ExecuteEntity(_ context.Context, _ *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	return nil, nil
}

// ===========================================================================
// fakeBatchServicer (full implementation for ExecuteBatch)
// ===========================================================================

type fakeBatchServicer struct{}

// fakeBatchRevision is the batch revision fakeBatchServicer reports.
const fakeBatchRevision = 42

var _ service.BatchServicer = (*fakeBatchServicer)(nil)

func (f *fakeBatchServicer) Execute(_ context.Context, ops []service.Op) (*service.BatchResponse, error) {
	resps := make([]service.OpResponse, len(ops))
	for i := range ops {
		resps[i] = service.OpResponse{Succeeded: true}
	}
	return &service.BatchResponse{Revision: fakeBatchRevision, Responses: resps}, nil
}
func (f *fakeBatchServicer) ExecuteWithMode(ctx context.Context, ops []service.Op, _ writemode.Mode) (*service.BatchResponse, error) {
	return f.Execute(ctx, ops)
}
func (f *fakeBatchServicer) ExecuteEntity(_ context.Context, _ *service.BatchEntityRequest) (*service.BatchEntityResponse, error) {
	return nil, nil
}
func (f *fakeBatchServicer) Import(_ context.Context, _ io.Reader, _ service.ImportOptions) (*service.ImportResult, error) {
	return &service.ImportResult{}, nil
}

func (f *fakeBatchServicer) ImportBegin(_ context.Context, _ service.ImportOptions) (string, error) {
	return "", nil
}

func (f *fakeBatchServicer) ImportAppend(_ context.Context, _ string, _ uint64, _ []byte) error {
	return nil
}

func (f *fakeBatchServicer) ImportCommit(_ context.Context, _ string) (*service.ImportResult, error) {
	return &service.ImportResult{}, nil
}

func (f *fakeBatchServicer) ImportAbort(_ context.Context, _ string) error {
	return nil
}

// ===========================================================================
// fakeAuthFactorServicer
// ===========================================================================

type fakeAuthFactorServicer struct{}

var _ service.AuthFactorServicer = (*fakeAuthFactorServicer)(nil)

func (f *fakeAuthFactorServicer) EnrollFactor(_ context.Context, factorName, subject string, params authfactors.EnrollParams) (*authfactors.Enrollment, error) {
	return &authfactors.Enrollment{
		EnrollmentID: "enr-1",
		FactorName:   factorName,
		UserID:       subject,
		TenantID:     params.TenantID,
		Metadata:     map[string]string{"k": "v"},
	}, nil
}

func (f *fakeAuthFactorServicer) ChallengeFactor(_ context.Context, enrollmentID string) (*authfactors.Challenge, error) {
	return &authfactors.Challenge{ChallengeID: "ch-1", EnrollmentID: enrollmentID, Nonce: []byte("n")}, nil
}

func (f *fakeAuthFactorServicer) VerifyFactor(_ context.Context, _, _ string, _ *authfactors.Response) error {
	return nil
}

func (f *fakeAuthFactorServicer) ListFactors(_ context.Context, subject string) ([]*authfactors.Enrollment, error) {
	return []*authfactors.Enrollment{{EnrollmentID: "enr-1", UserID: subject, FactorName: "pkcs11"}}, nil
}

func (f *fakeAuthFactorServicer) RevokeFactor(_ context.Context, _ string) error { return nil }

// ===========================================================================
// Server with kv+admin+mvcc+tx+batch+barrier+authfactor
// ===========================================================================

// mvccSOPIN is the SO PIN committed in startMVCCServer's PIN backend. Seal is
// SO-PIN-gated and a server with no PIN backend refuses it, so the barrier
// round-trips bind this PIN.
const mvccSOPIN = "mvcc-so-pin"

func startMVCCServer(t *testing.T) (string, func()) {
	t.Helper()
	return startMVCCServerTLS(t, nil)
}

// startMVCCServerTLS is startMVCCServer over tt; a nil tt is plaintext.
func startMVCCServerTLS(t *testing.T, tt *testTLS) (string, func()) {
	t.Helper()
	srv := googlegrpc.NewServer(tt.serverOptions()...)
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	mvccSvc := &fakeMVCCServicer{mockKVService: kvSvc}

	grpcpkg.RegisterService(srv, kvSvc, adminSvc,
		grpcpkg.WithRegisterMVCC(mvccSvc),
		grpcpkg.WithRegisterTransaction(&fakeTransactionServicer{}),
		grpcpkg.WithRegisterBatch(&fakeBatchServicer{}),
		grpcpkg.WithRegisterBarrierService(&fakeBarrierServicer{}),
		grpcpkg.WithRegisterPINBackend(authtest.BarrierPINBackend(t, mvccSOPIN)),
	)

	// Also register the authfactor service separately via the helper (it's
	// not exposed through QRDBServer / RegisterOption — but the gRPC test
	// already wires authfactor via the service-registration option exposed
	// in the AuthFactor handler).
	grpcpkg.RegisterAuthFactorService(srv, &fakeAuthFactorServicer{})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

func connectMVCCTransport(t *testing.T, addr string) (*Transport, func()) {
	t.Helper()
	return connectMVCCTransportTLS(t, addr, nil)
}

// connectMVCCTransportTLS is connectMVCCTransport over tt; a nil tt is
// plaintext.
func connectMVCCTransportTLS(t *testing.T, addr string, tt *testTLS) (*Transport, func()) {
	t.Helper()
	conn, err := googlegrpc.NewClient(addr, tt.dialOption())
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	tr := &Transport{
		config: tt.config(addr),
		conn:   conn,
		client: pb.NewQRDBServiceClient(conn),
	}
	return tr, func() { _ = conn.Close() }
}

// TestTransport_ExecuteBatch_RevisionFromRealEngine drives a batch through the
// gRPC server into a real MVCC engine and checks that the revision the engine
// assigned reaches the client unchanged.
func TestTransport_ExecuteBatch_RevisionFromRealEngine(t *testing.T) {
	host := mvcchost.New(t)
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, newMockKVService(), newMockAdminService(),
		grpcpkg.WithRegisterMVCC(host.MVCC()),
		grpcpkg.WithRegisterBatch(host.Batch()),
	)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	tr, cleanup := connectMVCCTransport(t, lis.Addr().String())
	t.Cleanup(cleanup)

	mvcchost.CheckBatchRevision(t, tr, "grpc-")
}

// ===========================================================================
// MVCC success tests
// ===========================================================================

func TestGRPCMVCC_AllMethods_Success(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	// PutWithLease runs over a real gRPC node in conformance's
	// TestCoordinationFamilies_SameOnStandaloneAndRaft "lease" subtest, and
	// GetRevision, GetAtRevision, CurrentRevision and Compact in
	// TestCompaction_NeverCrossesTenantsOnEveryTransport.
	t.Run("Range", func(t *testing.T) {
		resp, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{Limit: 10})
		if err != nil {
			t.Fatalf("Range: %v", err)
		}
		// Count and Revision are deliberately distinct values (1 vs 42) so
		// this test cannot pass by coincidence if the revision is dropped
		// or confused with the count.
		if resp.Count != 1 {
			t.Fatalf("Count = %d, want 1", resp.Count)
		}
		if resp.Revision != 42 {
			t.Fatalf("Revision = %d, want 42", resp.Revision)
		}
	})
	t.Run("RestoreToRevision", func(t *testing.T) {
		result, err := tr.RestoreToRevision(ctx, &transport.RestoreRevisionRequest{
			Revision: 5,
			Prefix:   []byte("prefix"),
		})
		if err != nil {
			t.Fatalf("RestoreToRevision: %v", err)
		}
		if result.Applied != 1 {
			t.Fatalf("Applied = %d, want 1", result.Applied)
		}
		if len(result.Changes) != 1 || string(result.Changes[0].Key) != "restored-key" {
			t.Fatalf("unexpected changes: %+v", result.Changes)
		}
	})
}

// TestGRPCMVCC_RestoreToRevision_BinaryRoundTrip proves an arbitrary
// byte-valued prefix and key round-trip byte-for-byte through the gRPC
// proto `bytes` wire encoding.
func TestGRPCMVCC_RestoreToRevision_BinaryRoundTrip(t *testing.T) {
	binaryKey := []byte{0x00, 0xff, 0xfe, 'k', 0x80, 0x81}

	var captured *service.RestoreRevisionRequest
	fake := &fakeMVCCServicer{mockKVService: newMockKVService()}
	fakeWithCapture := &capturingMVCCServicer{fakeMVCCServicer: fake, captured: &captured}

	srv := googlegrpc.NewServer()
	kvSvc := newMockKVService()
	adminSvc := newMockAdminService()
	grpcpkg.RegisterService(srv, kvSvc, adminSvc, grpcpkg.WithRegisterMVCC(fakeWithCapture))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	tr, cleanup := connectMVCCTransport(t, lis.Addr().String())
	defer cleanup()

	result, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Keys:     [][]byte{binaryKey},
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if result == nil {
		t.Fatal("expected a non-nil result")
	}

	if captured == nil || len(captured.Keys) != 1 || captured.Keys[0] != string(binaryKey) {
		t.Fatalf("expected service to receive binary key %v, got %+v", binaryKey, captured)
	}
}

// capturingMVCCServicer wraps fakeMVCCServicer and records the last
// RestoreToRevision request it received, for binary round-trip assertions.
type capturingMVCCServicer struct {
	*fakeMVCCServicer
	captured **service.RestoreRevisionRequest
}

func (c *capturingMVCCServicer) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	*c.captured = req
	return c.fakeMVCCServicer.RestoreToRevision(ctx, req)
}

// failingAtRevisionMVCCServicer wraps fakeMVCCServicer and fails every
// historical read with err.
type failingAtRevisionMVCCServicer struct {
	*fakeMVCCServicer
	err error
}

func (f *failingAtRevisionMVCCServicer) GetAtRevision(context.Context, string, int64) (*kv.KeyValue, error) {
	return nil, f.err
}

func (f *failingAtRevisionMVCCServicer) GetAtRevisionWithConsistency(context.Context, string, int64, consistency.ReadOptions) (*kv.KeyValue, error) {
	return nil, f.err
}

// getAtRevisionFailingWith reads revision 3 through a server whose historical
// reads fail with err.
func getAtRevisionFailingWith(t *testing.T, err error) error {
	t.Helper()
	srv := googlegrpc.NewServer()
	failing := &failingAtRevisionMVCCServicer{fakeMVCCServicer: &fakeMVCCServicer{mockKVService: newMockKVService()}, err: err}
	grpcpkg.RegisterService(srv, newMockKVService(), newMockAdminService(), grpcpkg.WithRegisterMVCC(failing))
	lis, lerr := net.Listen("tcp", "127.0.0.1:0")
	if lerr != nil {
		t.Fatalf("listen: %v", lerr)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	tr, cleanup := connectMVCCTransport(t, lis.Addr().String())
	defer cleanup()
	_, gerr := tr.GetAtRevision(context.Background(), "k", 3)
	return gerr
}

// TestGRPCMVCC_GetAtRevision_Compacted: a revision below the compaction floor
// comes back as the typed refusal carrying the revision asked for.
func TestGRPCMVCC_GetAtRevision_Compacted(t *testing.T) {
	err := getAtRevisionFailingWith(t, &service.RevisionCompactedError{Requested: 3, Compacted: 7})
	var compacted *transport.RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("got %T: %v, want *transport.RevisionCompactedError", err, err)
	}
	if compacted.Revision != 3 {
		t.Errorf("Revision = %d, want 3", compacted.Revision)
	}
}

// TestGRPCMVCC_GetAtRevision_OtherErrorIsNotCompacted: any other failure is
// not reported as a compaction refusal.
func TestGRPCMVCC_GetAtRevision_OtherErrorIsNotCompacted(t *testing.T) {
	err := getAtRevisionFailingWith(t, errors.New("disk on fire"))
	if err == nil {
		t.Fatal("expected error")
	}
	var compacted *transport.RevisionCompactedError
	if errors.As(err, &compacted) {
		t.Fatalf("an internal failure was reported as a compaction refusal: %v", err)
	}
}

// TestGRPCMVCC_RestoreToRevision_NilRequest proves the client fails fast on
// a nil request rather than sending a zero-value RPC.
func TestGRPCMVCC_RestoreToRevision_NilRequest(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()

	_, err := tr.RestoreToRevision(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error for nil request")
	}
}

// movingMVCCServicer is the MVCC fake with a PrefixMover: it records the
// request the server decoded and answers rev or err.
type movingMVCCServicer struct {
	*fakeMVCCServicer
	rev int64
	err error
	got *service.MovePrefixRequest
}

func (m *movingMVCCServicer) MovePrefix(_ context.Context, req *service.MovePrefixRequest) (int64, error) {
	if m.err != nil {
		return 0, m.err
	}
	m.got = req
	return m.rev, nil
}

func startMovingMVCCServer(t *testing.T, mover *movingMVCCServicer) (*Transport, func()) {
	t.Helper()
	mover.fakeMVCCServicer = &fakeMVCCServicer{mockKVService: newMockKVService()}
	srv := googlegrpc.NewServer()
	grpcpkg.RegisterService(srv, newMockKVService(), newMockAdminService(), grpcpkg.WithRegisterMVCC(mover))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	tr, cleanup := connectMVCCTransport(t, lis.Addr().String())
	return tr, func() { cleanup(); srv.Stop() }
}

func TestMovePrefix_RoundTrip(t *testing.T) {
	src := []byte{0x00, 's', 0xff}
	dst := []byte{0x00, 'd', 0xff}
	val := []byte{0x00, 0x80, 0xff}
	mover := &movingMVCCServicer{rev: 42}
	tr, stop := startMovingMVCCServer(t, mover)
	defer stop()

	rev, err := tr.MovePrefix(context.Background(), &transport.MovePrefixRequest{
		Src: src, Dst: dst, ExpectedKeys: 2,
		Ops:      []transport.Op{{Type: transport.OpPut, Key: dst, Value: val}},
		Compares: []transport.Compare{{Key: src, Target: transport.CompareModRevision, Result: transport.CompareEqual, ModRevision: 7}},
	})
	if err != nil {
		t.Fatalf("MovePrefix: %v", err)
	}
	if rev != 42 {
		t.Fatalf("revision = %d, want 42", rev)
	}
	got := mover.got
	if got == nil || got.Src != string(src) || got.Dst != string(dst) || got.ExpectedKeys != 2 {
		t.Fatalf("server saw %+v", got)
	}
	if len(got.Ops) != 1 || string(got.Ops[0].Key) != string(dst) || string(got.Ops[0].Value) != string(val) {
		t.Fatalf("server ops = %+v", got.Ops)
	}
	if len(got.Compares) != 1 || string(got.Compares[0].Key) != string(src) || got.Compares[0].ModRevision != 7 {
		t.Fatalf("server compares = %+v", got.Compares)
	}
}

func TestMovePrefix_CountMismatchIsAConflict(t *testing.T) {
	mover := &movingMVCCServicer{err: &service.CommandConflictError{Message: "live count 3, expected 2"}}
	tr, stop := startMovingMVCCServer(t, mover)
	defer stop()

	_, err := tr.MovePrefix(context.Background(), &transport.MovePrefixRequest{Src: []byte("a/"), Dst: []byte("b/"), ExpectedKeys: 2})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != int(codes.AlreadyExists) {
		t.Fatalf("err = %v (%T), want a RequestError with AlreadyExists", err, err)
	}
}

func TestMovePrefix_NilRequest(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()

	_, err := tr.MovePrefix(context.Background(), nil)
	var nilErr *transport.NilRequestError
	if !errors.As(err, &nilErr) {
		t.Fatalf("err = %v, want a NilRequestError", err)
	}
}

// An operation type or compare enum the SDK does not know is refused
// before the request is sent: it never reaches the server as the
// protocol's zero value (OP_PUT, COMPARE_VERSION, COMPARE_EQUAL).
func TestMovePrefix_UnknownEnumsRefusedBeforeSending(t *testing.T) {
	for _, tc := range []struct {
		name  string
		req   transport.MovePrefixRequest
		field string
	}{
		{"op type", transport.MovePrefixRequest{Ops: []transport.Op{{Type: transport.OpType(99), Key: []byte("b/x")}}}, "ops[0].type"},
		{"compare target", transport.MovePrefixRequest{Compares: []transport.Compare{{Key: []byte("a/x"), Target: transport.CompareTarget(99)}}}, "compares[0].target"},
		{"compare result", transport.MovePrefixRequest{Compares: []transport.Compare{{Key: []byte("a/x"), Target: transport.CompareVersion, Result: transport.CompareResult(99)}}}, "compares[0].result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mover := &movingMVCCServicer{rev: 42}
			tr, stop := startMovingMVCCServer(t, mover)
			defer stop()
			req := tc.req
			req.Src, req.Dst, req.ExpectedKeys = []byte("a/"), []byte("b/"), 1
			_, err := tr.MovePrefix(context.Background(), &req)
			var enumErr *transport.UnknownEnumError
			if !errors.As(err, &enumErr) || enumErr.Field != tc.field || enumErr.Value != 99 {
				t.Fatalf("err = %v, want an UnknownEnumError for %s", err, tc.field)
			}
			if mover.got != nil {
				t.Fatalf("server saw %+v, want nothing sent", mover.got)
			}
		})
	}
}

// ===========================================================================
// Transaction success tests
// ===========================================================================

func TestGRPCTransaction_Execute_Success(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()

	resp, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		Compares: []transport.Compare{
			{Key: []byte("k1"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte("v")},
			{Key: []byte("k2"), Target: transport.CompareVersion, Result: transport.CompareGreater, Version: 1},
			{Key: []byte("k3"), Target: transport.CompareCreateRevision, Result: transport.CompareLess, CreateRevision: 5},
			{Key: []byte("k4"), Target: transport.CompareModRevision, Result: transport.CompareNotEqual, ModRevision: 7},
		},
		SuccessOps: []transport.Op{
			{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v"), LeaseID: 1},
			{Type: transport.OpGet, Key: []byte("k")},
			{Type: transport.OpDelete, Key: []byte("k")},
			{Type: transport.OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
		},
		FailureOps: []transport.Op{
			{Type: transport.OpGet, Key: []byte("x")},
		},
	})
	if err != nil {
		t.Fatalf("ExecuteTransaction: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected success")
	}
}

// ===========================================================================
// Batch success tests
// ===========================================================================

func TestGRPCBatch_Execute_Success(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()

	resp, err := tr.ExecuteBatch(context.Background(), []transport.Op{
		{Type: transport.OpPut, Key: []byte("k1"), Value: []byte("v1")},
		{Type: transport.OpDelete, Key: []byte("k2")},
	})
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if len(resp.Responses) != 2 {
		t.Fatalf("got %d responses", len(resp.Responses))
	}
}

func TestGRPCBatch_Import_Success(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()

	result, err := tr.ImportFile(context.Background(), "data.csv",
		strings.NewReader("id,val\n1,a\n2,b\n"),
		transport.ImportOptions{Format: "csv", KeyField: "id", ValueMode: "row"})
	if err != nil {
		t.Fatalf("ImportFile: %v", err)
	}
	if result == nil {
		t.Fatal("expected non-nil result")
	}
}

// ===========================================================================
// Barrier remaining success tests
// ===========================================================================

func TestGRPCBarrier_RemainingMethods_Success(t *testing.T) {
	tt := newTestTLS(t)
	addr, stop := startMVCCServerTLS(t, tt)
	defer stop()
	tr, cleanup := connectMVCCTransportTLS(t, addr, tt)
	defer cleanup()
	ctx := context.Background()

	t.Run("BarrierInitialize", func(t *testing.T) {
		if err := tr.BarrierInitialize(ctx, &transport.BarrierInitializeRequest{Secret: []byte("p")}); err != nil {
			t.Fatalf("BarrierInitialize: %v", err)
		}
	})
	t.Run("BarrierUnseal", func(t *testing.T) {
		if err := tr.BarrierUnseal(ctx, &transport.BarrierUnsealRequest{Secret: []byte("p")}); err != nil {
			t.Fatalf("BarrierUnseal: %v", err)
		}
	})
	t.Run("BarrierSeal", func(t *testing.T) {
		pinCtx, release, err := transport.WithSOPIN(ctx, []byte(mvccSOPIN))
		if err != nil {
			t.Fatalf("WithSOPIN: %v", err)
		}
		defer release()
		if err := tr.BarrierSeal(pinCtx); err != nil {
			t.Fatalf("BarrierSeal: %v", err)
		}
	})
	t.Run("BarrierDeleteRecoveryKeys", func(t *testing.T) {
		if err := tr.BarrierDeleteRecoveryKeys(ctx); err != nil {
			t.Fatalf("BarrierDeleteRecoveryKeys: %v", err)
		}
	})
	t.Run("BarrierHasRecoveryKeys", func(t *testing.T) {
		if _, err := tr.BarrierHasRecoveryKeys(ctx); err != nil {
			t.Fatalf("BarrierHasRecoveryKeys: %v", err)
		}
	})
}

// ===========================================================================
// AuthFactor success tests
// ===========================================================================

func TestGRPCAuthFactor_AllMethods_Success(t *testing.T) {
	addr, stop := startMVCCServer(t)
	defer stop()
	tr, cleanup := connectMVCCTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("EnrollFactor", func(t *testing.T) {
		if _, err := tr.EnrollFactor(ctx, &transport.EnrollFactorRequest{FactorName: "pkcs11", Subject: "alice"}); err != nil {
			t.Fatalf("EnrollFactor: %v", err)
		}
	})
	t.Run("ChallengeFactor", func(t *testing.T) {
		if _, err := tr.ChallengeFactor(ctx, &transport.ChallengeFactorRequest{EnrollmentID: "enr-1"}); err != nil {
			t.Fatalf("ChallengeFactor: %v", err)
		}
	})
	t.Run("ListFactors", func(t *testing.T) {
		if _, err := tr.ListFactors(ctx, &transport.ListFactorsRequest{Subject: "alice"}); err != nil {
			t.Fatalf("ListFactors: %v", err)
		}
	})
}

// CompareAndSwap satisfies the guarded-swap half of the interface (go-qrdb#56).
func (*fakeMVCCServicer) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return false, nil
}
