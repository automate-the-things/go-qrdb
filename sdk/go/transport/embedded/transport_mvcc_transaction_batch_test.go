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

package embedded

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// Mock: MVCCKVServicer
// ===========================================================================

type mockMVCCService struct {
	*mockKVService
	currentRev int64
}

func newMockMVCCService() *mockMVCCService {
	return &mockMVCCService{
		mockKVService: newMockKVService(),
		currentRev:    1,
	}
}

func (m *mockMVCCService) PutWithLease(_ context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error) {
	return &kv.KeyValue{
		Key:         []byte(key),
		Value:       value,
		LeaseID:     leaseID,
		ModRevision: m.currentRev,
		Version:     1,
	}, nil
}

func (m *mockMVCCService) PutWithLeaseAndMode(_ context.Context, key string, value []byte, leaseID int64, _ writemode.Mode) (*kv.KeyValue, error) {
	return &kv.KeyValue{
		Key:         []byte(key),
		Value:       value,
		LeaseID:     leaseID,
		ModRevision: m.currentRev,
		Version:     1,
	}, nil
}

func (m *mockMVCCService) GetRevision(_ context.Context, key string) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: 1, Version: 1}, nil
}

func (m *mockMVCCService) GetRevisionWithConsistency(_ context.Context, key string, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: 1, Version: 1}, nil
}

func (m *mockMVCCService) GetAtRevision(_ context.Context, key string, revision int64) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: revision, Version: 1}, nil
}

func (m *mockMVCCService) GetAtRevisionWithConsistency(_ context.Context, key string, revision int64, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: revision, Version: 1}, nil
}

func (m *mockMVCCService) Range(_ context.Context, start, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return []*kv.KeyValue{
		{Key: start, Value: []byte("v"), ModRevision: 1, Version: 1},
	}, 1, 77, nil
}

func (m *mockMVCCService) RangeWithConsistency(_ context.Context, start, _ []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return []*kv.KeyValue{
		{Key: start, Value: []byte("v"), ModRevision: 1, Version: 1},
	}, 1, 77, nil
}

func (m *mockMVCCService) Compact(_ context.Context, _ int64) error {
	return nil
}

func (m *mockMVCCService) CurrentRevision(_ context.Context) (int64, error) {
	return m.currentRev, nil
}

func (m *mockMVCCService) RestoreToRevision(_ context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	return &service.RestoreRevisionResult{
		Revision: req.Revision,
		Changes: []service.RestoreKeyChange{
			{Key: "restored-key", Action: service.RestoreActionRevert, FromRevision: 5, ToRevision: 3, ValueBytes: 7},
		},
		Applied: 1,
		DryRun:  req.DryRun,
	}, nil
}

var _ service.MVCCKVServicer = (*mockMVCCService)(nil)

// ===========================================================================
// MVCC success-path tests
// ===========================================================================

func TestEmbeddedMVCC_PutWithLease_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	kv, err := tr.PutWithLease(context.Background(), "k", []byte("v"), 42)
	if err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	if string(kv.Key) != "k" || kv.LeaseID != 42 {
		t.Fatalf("unexpected: %+v", kv)
	}
}

func TestEmbeddedMVCC_GetRevision_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	kv, err := tr.GetRevision(context.Background(), "k")
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	if string(kv.Key) != "k" {
		t.Fatalf("unexpected: %+v", kv)
	}
}

func TestEmbeddedMVCC_GetAtRevision_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	kv, err := tr.GetAtRevision(context.Background(), "k", 7)
	if err != nil {
		t.Fatalf("GetAtRevision: %v", err)
	}
	if kv.ModRevision != 7 {
		t.Fatalf("ModRevision = %d", kv.ModRevision)
	}
}

func TestEmbeddedMVCC_Range_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	// The span stays clear of the hard-confined system/ keys.
	resp, err := tr.Range(context.Background(), []byte("a"), []byte("m"), transport.RangeOptions{Limit: 10})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if resp.Count != 1 || len(resp.Kvs) != 1 {
		t.Fatalf("unexpected: %+v", resp)
	}
	// Revision (77) is deliberately distinct from Count (1) so this
	// assertion cannot pass by coincidence if the revision is dropped.
	if resp.Revision != 77 {
		t.Fatalf("Revision = %d, want 77", resp.Revision)
	}
}

func TestEmbeddedMVCC_Range_WithConsistency(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	// The span stays clear of the hard-confined system/ keys.
	resp, err := tr.Range(context.Background(), []byte("a"), []byte("m"), transport.RangeOptions{Limit: 10}, transport.WithConsistency(transport.ConsistencyLinearizable))
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if resp.Count != 1 {
		t.Fatalf("Count = %d", resp.Count)
	}
	if resp.Revision != 77 {
		t.Fatalf("Revision = %d, want 77", resp.Revision)
	}
}

func TestEmbeddedMVCC_Compact_Success(t *testing.T) {
	svc := &recordingMVCCService{mockMVCCService: newMockMVCCService()}
	tr := newExtTransport(t, WithMVCCService(svc))
	if err := tr.Compact(context.Background(), 100); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if len(svc.compacted) != 1 || svc.compacted[0] != 100 {
		t.Fatalf("service compacted %v, want exactly revision 100", svc.compacted)
	}
}

// recordingMVCCService wraps mockMVCCService and records the revisions it was
// told to compact and the options of each range it was asked for.
type recordingMVCCService struct {
	*mockMVCCService
	compacted []int64
	ranges    []service.RangeOptions
}

func (r *recordingMVCCService) Compact(_ context.Context, revision int64) error {
	r.compacted = append(r.compacted, revision)
	return nil
}

func (r *recordingMVCCService) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	var got service.RangeOptions
	for _, opt := range opts {
		opt(&got)
	}
	r.ranges = append(r.ranges, got)
	return r.mockMVCCService.Range(ctx, start, end, opts...)
}

func TestEmbeddedMVCC_CurrentRevision_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	rev, err := tr.CurrentRevision(context.Background())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	if rev != 1 {
		t.Fatalf("rev = %d", rev)
	}
}

func TestEmbeddedMVCC_RestoreToRevision_Success(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	result, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   []byte("prefix"),
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if result.Revision != 5 || result.Applied != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(result.Changes) != 1 || string(result.Changes[0].Key) != "restored-key" {
		t.Fatalf("unexpected changes: %+v", result.Changes)
	}
}

func TestEmbeddedMVCC_RestoreToRevision_NilRequest(t *testing.T) {
	tr := newExtTransport(t, WithMVCCService(newMockMVCCService()))
	_, err := tr.RestoreToRevision(context.Background(), nil)
	var nre *transport.NilRequestError
	if !errors.As(err, &nre) {
		t.Fatalf("expected *transport.NilRequestError, got %T: %v", err, err)
	}
}

func TestEmbeddedMVCC_RestoreToRevision_NilService(t *testing.T) {
	tr := newExtTransport(t)
	_, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{Revision: 1})
	var nse *NilServiceError
	if !errors.As(err, &nse) {
		t.Fatalf("expected *NilServiceError, got %T: %v", err, err)
	}
}

// TestEmbeddedMVCC_RestoreToRevision_BinaryRoundTrip proves an arbitrary
// byte-valued prefix/key survives the []byte<->string conversion the
// embedded transport applies between the SDK's binary-safe DTO and the
// service layer's string-keyed RestoreRevisionRequest -- a lossless,
// in-process conversion, unlike the JSON/base64 or proto `bytes` encodings
// the other transports apply across the wire.
func TestEmbeddedMVCC_RestoreToRevision_BinaryRoundTrip(t *testing.T) {
	binaryPrefix := []byte{0x00, 0xff, 0xfe, 'p'}
	binaryKey := []byte{0x00, 0xff, 0xfe, 'k'}

	svc := &captureRestoreMVCCService{mockMVCCService: newMockMVCCService()}
	tr := newExtTransport(t, WithMVCCService(svc))

	result, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   binaryPrefix,
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if len(svc.requests) == 0 || svc.requests[0].Prefix != string(binaryPrefix) {
		t.Fatalf("service received %+v, want first request with prefix %v", svc.requests, binaryPrefix)
	}
	if len(result.Changes) != 1 || string(result.Changes[0].Key) != "restored-key" {
		t.Fatalf("unexpected changes: %+v", result.Changes)
	}

	// Keys direction, using a genuinely non-UTF-8 key.
	svc.requests = nil
	if _, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Keys:     [][]byte{binaryKey},
	}); err != nil {
		t.Fatalf("RestoreToRevision (keys): %v", err)
	}
	if len(svc.requests) == 0 || len(svc.requests[0].Keys) != 1 || svc.requests[0].Keys[0] != string(binaryKey) {
		t.Fatalf("expected service to receive binary key %v first, got %+v", binaryKey, svc.requests)
	}
}

// captureRestoreMVCCService wraps mockMVCCService and records the last
// RestoreToRevision request it received.
type captureRestoreMVCCService struct {
	*mockMVCCService
	// requests holds every restore request the service received, in order.
	// The transport's SQLite guard plans a restore with a dry run of the
	// caller's request before it applies the planned keys, so the caller's
	// request is the first one of each call.
	requests []*service.RestoreRevisionRequest
}

func (c *captureRestoreMVCCService) RestoreToRevision(ctx context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	c.requests = append(c.requests, req)
	return c.mockMVCCService.RestoreToRevision(ctx, req)
}

// ===========================================================================
// MVCC dispatch handlers
// ===========================================================================

func TestEmbeddedMVCC_Dispatch(t *testing.T) {
	svc := &recordingMVCCService{mockMVCCService: newMockMVCCService()}
	tr := newExtTransport(t, WithMVCCService(svc))
	ctx := context.Background()

	t.Run("PutWithLease", func(t *testing.T) {
		var resp *transport.MVCCKeyValue
		if err := tr.Request(ctx, "PutWithLease", &putWithLeaseRequest{Key: "k", Value: []byte("v"), LeaseID: 1}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || string(resp.Key) != "k" || string(resp.Value) != "v" || resp.LeaseID != 1 {
			t.Fatalf("response = %+v, want k=v under lease 1", resp)
		}
	})
	t.Run("GetRevision", func(t *testing.T) {
		var resp *transport.MVCCKeyValue
		if err := tr.Request(ctx, "GetRevision", &getRevisionRequest{Key: "k"}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || string(resp.Key) != "k" || string(resp.Value) != "v" {
			t.Fatalf("response = %+v, want k=v", resp)
		}
	})
	t.Run("GetAtRevision", func(t *testing.T) {
		var resp *transport.MVCCKeyValue
		if err := tr.Request(ctx, "GetAtRevision", &getAtRevisionRequest{Key: "k", Revision: 7}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || string(resp.Key) != "k" || resp.ModRevision != 7 {
			t.Fatalf("response = %+v, want k at revision 7", resp)
		}
	})
	t.Run("Range", func(t *testing.T) {
		var resp *transport.RangeResponse
		if err := tr.Request(ctx, "Range", &rangeRequest{Start: []byte("a"), End: []byte("z")}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != "a" || resp.Revision != 77 {
			t.Fatalf("response = %+v, want the one key a at revision 77", resp)
		}
	})
	t.Run("Compact", func(t *testing.T) {
		if err := tr.Request(ctx, "Compact", &compactRequest{Revision: 9}, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if len(svc.compacted) != 1 || svc.compacted[0] != 9 {
			t.Fatalf("service compacted %v, want exactly revision 9", svc.compacted)
		}
	})
	t.Run("CurrentRevision", func(t *testing.T) {
		var rev int64
		if err := tr.Request(ctx, "CurrentRevision", nil, &rev); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if rev != 1 {
			t.Fatalf("revision = %d, want 1", rev)
		}
	})
	t.Run("RestoreToRevision", func(t *testing.T) {
		var resp *transport.RestoreRevisionResult
		req := &transport.RestoreRevisionRequest{Revision: 5, Prefix: []byte("prefix")}
		if err := tr.Request(ctx, "RestoreToRevision", req, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.Applied != 1 {
			t.Fatalf("unexpected dispatch result: %+v", resp)
		}
	})
	t.Run("RestoreToRevision_InvalidRequestType", func(t *testing.T) {
		err := tr.Request(ctx, "RestoreToRevision", "not-a-request", nil)
		var ire *InvalidRequestError
		if !errors.As(err, &ire) {
			t.Fatalf("expected *InvalidRequestError, got %T: %v", err, err)
		}
	})
}

// ===========================================================================
// Mock: TransactionServicer
// ===========================================================================

type mockTxService struct {
	executeFn         func(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error)
	executeWithModeFn func(ctx context.Context, compares []service.Compare, success, failure []service.Op, mode writemode.Mode) (*service.TransactionResponse, error)
}

func (m *mockTxService) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	if m.executeFn != nil {
		return m.executeFn(ctx, compares, success, failure)
	}
	return &service.TransactionResponse{
		Succeeded: true,
		Revision:  1,
		Responses: []service.OpResponse{{Succeeded: true}},
	}, nil
}

func (m *mockTxService) ExecuteWithMode(ctx context.Context, compares []service.Compare, success, failure []service.Op, mode writemode.Mode) (*service.TransactionResponse, error) {
	if m.executeWithModeFn != nil {
		return m.executeWithModeFn(ctx, compares, success, failure, mode)
	}
	return &service.TransactionResponse{
		Succeeded: true,
		Revision:  1,
		Responses: []service.OpResponse{{Succeeded: true}},
	}, nil
}

func (m *mockTxService) ExecuteEntity(_ context.Context, _ *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	return nil, errors.New("not implemented")
}

var _ service.TransactionServicer = (*mockTxService)(nil)

// ===========================================================================
// Transaction tests
// ===========================================================================

func TestEmbeddedTx_Dispatch(t *testing.T) {
	tr := newExtTransport(t, WithTransactionService(&mockTxService{}))
	var resp *transport.TransactionResponse
	if err := tr.Request(context.Background(), "ExecuteTransaction", &transport.TransactionRequest{}, &resp); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if resp == nil || !resp.Succeeded || resp.Revision != 1 || len(resp.Responses) != 1 {
		t.Fatalf("response = %+v, want the service's success at revision 1", resp)
	}
}

// ===========================================================================
// Batch tests
// ===========================================================================

func TestEmbeddedBatch_Execute_Success(t *testing.T) {
	tr := newExtTransport(t, WithBatchService(&fullBatchExecSvc{}))
	resp, err := tr.ExecuteBatch(context.Background(), []transport.Op{
		{Key: []byte("k"), Value: []byte("v")},
	})
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if resp.Revision != 1 || len(resp.Responses) != 1 || !resp.Responses[0].Succeeded {
		t.Fatalf("response = %+v, want one success at revision 1", resp)
	}
	if kvs := resp.Responses[0].Kvs; len(kvs) != 1 || string(kvs[0].Key) != "k" || string(kvs[0].Value) != "v" {
		t.Fatalf("kvs = %+v, want k=v", kvs)
	}
}

func TestEmbeddedBatch_ExecuteWithMode(t *testing.T) {
	svc := &fullBatchExecSvc{}
	tr := newExtTransport(t, WithBatchService(svc))
	ops := []transport.Op{{Key: []byte("k"), Value: []byte("v")}}
	resp, err := tr.ExecuteBatch(context.Background(), ops, transport.WithWriteMode(transport.WriteModeSync))
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if resp.Revision != 1 || len(resp.Responses) != 1 {
		t.Fatalf("response = %+v, want one response at revision 1", resp)
	}
	if len(svc.modes) != 1 || svc.modes[0] != writemode.Sync {
		t.Fatalf("service received write modes %v, want exactly the sync mode", svc.modes)
	}
}

// TestEmbeddedBatch_ServiceError requires that an error of the service reaches
// the caller, from Execute and from ExecuteWithMode. Each method fails with its
// own error, so the error also names the method that was called.
func TestEmbeddedBatch_ServiceError(t *testing.T) {
	svc := &failingBatchSvc{executeErr: errors.New("execute refused"), modeErr: errors.New("execute with mode refused")}
	tr := newExtTransport(t, WithBatchService(svc))
	ops := []transport.Op{{Key: []byte("k"), Value: []byte("v")}}

	for _, tc := range []struct {
		name string
		opts []transport.WriteOption
		want error
	}{
		{"Execute", nil, svc.executeErr},
		{"ExecuteWithMode", []transport.WriteOption{transport.WithWriteMode(transport.WriteModeSync)}, svc.modeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := tr.ExecuteBatch(context.Background(), ops, tc.opts...)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ExecuteBatch error = %v, want the service's %q", err, tc.want)
			}
			if resp != nil {
				t.Fatalf("response = %+v, want none beside the error", resp)
			}
		})
	}
}

// failingBatchSvc refuses Execute and ExecuteWithMode, each with its own error.
type failingBatchSvc struct {
	fullBatchExecSvc
	executeErr, modeErr error
}

func (s *failingBatchSvc) Execute(_ context.Context, _ []service.Op) (*service.BatchResponse, error) {
	return nil, s.executeErr
}

func (s *failingBatchSvc) ExecuteWithMode(_ context.Context, _ []service.Op, _ writemode.Mode) (*service.BatchResponse, error) {
	return nil, s.modeErr
}

// fullBatchExecSvc satisfies BatchServicer with Execute methods that echo
// each operation, and records the operations and write modes it received.
type fullBatchExecSvc struct {
	ops   []service.Op
	modes []writemode.Mode
}

func (s *fullBatchExecSvc) Execute(_ context.Context, ops []service.Op) (*service.BatchResponse, error) {
	s.ops = append(s.ops, ops...)
	resps := make([]service.OpResponse, len(ops))
	for i := range ops {
		resps[i] = service.OpResponse{Succeeded: true, Count: 1, Kvs: []*kv.KeyValue{
			{Key: ops[i].Key, Value: ops[i].Value, ModRevision: 1, Version: 1},
		}}
	}
	return &service.BatchResponse{Revision: 1, Responses: resps}, nil
}

func (s *fullBatchExecSvc) ExecuteWithMode(ctx context.Context, ops []service.Op, mode writemode.Mode) (*service.BatchResponse, error) {
	s.modes = append(s.modes, mode)
	return s.Execute(ctx, ops)
}

func (s *fullBatchExecSvc) ExecuteEntity(_ context.Context, _ *service.BatchEntityRequest) (*service.BatchEntityResponse, error) {
	return nil, errors.New("not implemented")
}

func (s *fullBatchExecSvc) Import(_ context.Context, _ io.Reader, _ service.ImportOptions) (*service.ImportResult, error) {
	return &service.ImportResult{}, nil
}

func (s *fullBatchExecSvc) ImportBegin(_ context.Context, _ service.ImportOptions) (string, error) {
	return "", nil
}

func (s *fullBatchExecSvc) ImportAppend(_ context.Context, _ string, _ uint64, _ []byte) error {
	return nil
}

func (s *fullBatchExecSvc) ImportCommit(_ context.Context, _ string) (*service.ImportResult, error) {
	return nil, nil
}

func (s *fullBatchExecSvc) ImportAbort(_ context.Context, _ string) error {
	return nil
}

// ===========================================================================
// Type conversion helpers, through a successful batch and transaction
// ===========================================================================

func TestEmbeddedBatch_ExecuteAllOpTypes(t *testing.T) {
	svc := &fullBatchExecSvc{}
	tr := newExtTransport(t, WithBatchService(svc))
	// Every op type goes through toServiceOps and toTransportOpResponses: it
	// reaches the service with its fields, and every answer comes back in order.
	ops := []transport.Op{
		{Type: transport.OpPut, Key: []byte("k1"), Value: []byte("v1"), LeaseID: 1},
		{Type: transport.OpGet, Key: []byte("k2")},
		{Type: transport.OpDelete, Key: []byte("k3")},
		// The span stays clear of the hard-confined system/ keys.
		{Type: transport.OpRange, Key: []byte("a"), RangeEnd: []byte("m")},
	}
	resp, err := tr.ExecuteBatch(context.Background(), ops)
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if len(resp.Responses) != 4 {
		t.Fatalf("got %d responses", len(resp.Responses))
	}
	want := []service.Op{
		{Type: service.OpPut, Key: []byte("k1"), Value: []byte("v1"), LeaseID: 1},
		{Type: service.OpGet, Key: []byte("k2")},
		{Type: service.OpDelete, Key: []byte("k3")},
		{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("m")},
	}
	if !reflect.DeepEqual(svc.ops, want) {
		t.Fatalf("service received %+v, want %+v", svc.ops, want)
	}
	for i, r := range resp.Responses {
		if !r.Succeeded || r.Count != 1 || len(r.Kvs) != 1 || !bytes.Equal(r.Kvs[0].Key, ops[i].Key) {
			t.Errorf("response %d = %+v, want the answer for key %q", i, r, ops[i].Key)
		}
	}
}

func TestEmbeddedTx_ExecuteAllOpTypesAndCompares(t *testing.T) {
	var gotCompares []service.Compare
	var gotSuccess, gotFailure []service.Op
	tr := newExtTransport(t, WithTransactionService(&mockTxService{
		executeFn: func(_ context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
			gotCompares, gotSuccess, gotFailure = compares, success, failure
			return &service.TransactionResponse{
				Succeeded: true,
				Revision:  1,
				Responses: []service.OpResponse{
					{Succeeded: true, Kvs: []*kv.KeyValue{{Key: []byte("k"), Value: []byte("v")}}, Count: 1},
				},
			}, nil
		},
	}))
	resp, err := tr.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		Compares: []transport.Compare{
			{Key: []byte("k1"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte("v")},
			{Key: []byte("k2"), Target: transport.CompareVersion, Result: transport.CompareGreater, Version: 1},
			{Key: []byte("k3"), Target: transport.CompareCreateRevision, Result: transport.CompareLess, CreateRevision: 5},
			{Key: []byte("k4"), Target: transport.CompareModRevision, Result: transport.CompareNotEqual, ModRevision: 7},
		},
		SuccessOps: []transport.Op{
			{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")},
			{Type: transport.OpGet, Key: []byte("k")},
		},
		FailureOps: []transport.Op{
			{Type: transport.OpDelete, Key: []byte("k")},
			// The span stays clear of the hard-confined system/ keys.
			{Type: transport.OpRange, Key: []byte("a"), RangeEnd: []byte("m")},
		},
	})
	if err != nil {
		t.Fatalf("ExecuteTransaction: %v", err)
	}
	if !resp.Succeeded {
		t.Fatal("expected success")
	}
	if len(resp.Responses) != 1 || len(resp.Responses[0].Kvs) != 1 || string(resp.Responses[0].Kvs[0].Value) != "v" {
		t.Errorf("responses = %+v, want the service's k=v", resp.Responses)
	}
	wantCompares := []service.Compare{
		{Key: []byte("k1"), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte("v")},
		{Key: []byte("k2"), Target: service.CompareVersion, Result: service.CompareGreater, Version: 1},
		{Key: []byte("k3"), Target: service.CompareCreateRevision, Result: service.CompareLess, CreateRevision: 5},
		{Key: []byte("k4"), Target: service.CompareModRevision, Result: service.CompareNotEqual, ModRevision: 7},
	}
	if !reflect.DeepEqual(gotCompares, wantCompares) {
		t.Errorf("service received compares %+v, want %+v", gotCompares, wantCompares)
	}
	wantSuccess := []service.Op{
		{Type: service.OpPut, Key: []byte("k"), Value: []byte("v")},
		{Type: service.OpGet, Key: []byte("k")},
	}
	if !reflect.DeepEqual(gotSuccess, wantSuccess) {
		t.Errorf("service received success ops %+v, want %+v", gotSuccess, wantSuccess)
	}
	wantFailure := []service.Op{
		{Type: service.OpDelete, Key: []byte("k")},
		{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("m")},
	}
	if !reflect.DeepEqual(gotFailure, wantFailure) {
		t.Errorf("service received failure ops %+v, want %+v", gotFailure, wantFailure)
	}
}

// ===========================================================================
// Range passes every RangeOptions field to the service
// ===========================================================================

func TestEmbeddedMVCC_Range_WithRangeOptions(t *testing.T) {
	svc := &recordingMVCCService{mockMVCCService: newMockMVCCService()}
	tr := newExtTransport(t, WithMVCCService(svc))
	// The span stays clear of the hard-confined system/ keys.
	resp, err := tr.Range(context.Background(), []byte("a"), []byte("m"),
		transport.RangeOptions{Limit: 5, Revision: 1, SortOrder: transport.SortDescend, SortTarget: transport.SortByVersion, KeysOnly: true})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if resp.Count != 1 {
		t.Fatalf("Count = %d, want 1", resp.Count)
	}
	want := service.RangeOptions{Limit: 5, Revision: 1, SortOrder: service.SortDescend, SortTarget: service.SortByVersion, KeysOnly: true}
	if len(svc.ranges) != 1 || svc.ranges[0] != want {
		t.Fatalf("service received range options %+v, want exactly %+v", svc.ranges, want)
	}
}

// ===========================================================================
// MVCC error helpers — translateError paths
// ===========================================================================

type mockMVCCFailing struct {
	*mockKVService
}

func (m *mockMVCCFailing) PutWithLease(_ context.Context, _ string, _ []byte, _ int64) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) PutWithLeaseAndMode(_ context.Context, _ string, _ []byte, _ int64, _ writemode.Mode) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) GetRevision(_ context.Context, _ string) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) GetRevisionWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) GetAtRevision(_ context.Context, _ string, _ int64) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) GetAtRevisionWithConsistency(_ context.Context, _ string, _ int64, _ consistency.ReadOptions) (*kv.KeyValue, error) {
	return nil, errSentinel
}
func (m *mockMVCCFailing) Range(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return nil, 0, 0, errSentinel
}
func (m *mockMVCCFailing) RangeWithConsistency(_ context.Context, _, _ []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return nil, 0, 0, errSentinel
}
func (m *mockMVCCFailing) Compact(_ context.Context, _ int64) error { return errSentinel }
func (m *mockMVCCFailing) CurrentRevision(_ context.Context) (int64, error) {
	return 0, errSentinel
}
func (m *mockMVCCFailing) RestoreToRevision(_ context.Context, _ *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	return nil, errSentinel
}

var _ service.MVCCKVServicer = (*mockMVCCFailing)(nil)

func TestEmbeddedMVCC_AllMethods_ServiceError(t *testing.T) {
	svc := &mockMVCCFailing{mockKVService: newMockKVService()}
	tr := newExtTransport(t, WithMVCCService(svc))
	ctx := context.Background()

	if _, err := tr.PutWithLease(ctx, "k", []byte("v"), 1); !errors.Is(err, errSentinel) {
		t.Errorf("PutWithLease: error = %v, want the service error", err)
	}
	if _, err := tr.GetRevision(ctx, "k"); !errors.Is(err, errSentinel) {
		t.Errorf("GetRevision: error = %v, want the service error", err)
	}
	if _, err := tr.GetAtRevision(ctx, "k", 1); !errors.Is(err, errSentinel) {
		t.Errorf("GetAtRevision: error = %v, want the service error", err)
	}
	if _, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{}); !errors.Is(err, errSentinel) {
		t.Errorf("Range: error = %v, want the service error", err)
	}
	if err := tr.Compact(ctx, 1); !errors.Is(err, errSentinel) {
		t.Errorf("Compact: error = %v, want the service error", err)
	}
	if _, err := tr.CurrentRevision(ctx); !errors.Is(err, errSentinel) {
		t.Errorf("CurrentRevision: error = %v, want the service error", err)
	}
	if _, err := tr.RestoreToRevision(ctx, &transport.RestoreRevisionRequest{Revision: 1, Prefix: []byte("k")}); !errors.Is(err, errSentinel) {
		t.Errorf("RestoreToRevision: error = %v, want the service error", err)
	}
	// With consistency
	if _, err := tr.GetRevision(ctx, "k", transport.WithConsistency(transport.ConsistencyLinearizable)); !errors.Is(err, errSentinel) {
		t.Errorf("GetRevision/consistency: error = %v, want the service error", err)
	}
	if _, err := tr.GetAtRevision(ctx, "k", 1, transport.WithConsistency(transport.ConsistencyLinearizable)); !errors.Is(err, errSentinel) {
		t.Errorf("GetAtRevision/consistency: error = %v, want the service error", err)
	}
	if _, err := tr.Range(ctx, []byte("a"), []byte("z"), transport.RangeOptions{}, transport.WithConsistency(transport.ConsistencyLinearizable)); !errors.Is(err, errSentinel) {
		t.Errorf("Range/consistency: error = %v, want the service error", err)
	}
	if _, err := tr.PutWithLease(ctx, "k", []byte("v"), 1, transport.WithWriteMode(transport.WriteModeSync)); !errors.Is(err, errSentinel) {
		t.Errorf("PutWithLease/writemode: error = %v, want the service error", err)
	}
}

// The transaction's MVCC revision must survive the hop through this transport,
// on BOTH the plain and the write-mode path.
//
// A caller that reads the revision of its write (GuardedSwapResult.Revision,
// go-qrdb#44) must see the service's revision, not 0. Asserting only Succeeded
// does not catch a response construction that leaves Revision out.
func TestEmbeddedTx_PropagatesTheRevision(t *testing.T) {
	const wantRevision int64 = 4242

	svc := &mockTxService{
		executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return &service.TransactionResponse{
				Succeeded: true,
				Revision:  wantRevision,
				Responses: []service.OpResponse{{Succeeded: true}},
			}, nil
		},
		executeWithModeFn: func(context.Context, []service.Compare, []service.Op, []service.Op, writemode.Mode) (*service.TransactionResponse, error) {
			return &service.TransactionResponse{
				Succeeded: true,
				Revision:  wantRevision,
				Responses: []service.OpResponse{{Succeeded: true}},
			}, nil
		},
	}
	tr := newExtTransport(t, WithTransactionService(svc))
	req := &transport.TransactionRequest{
		SuccessOps: []transport.Op{{Key: []byte("k"), Value: []byte("v")}},
	}

	t.Run("plain path", func(t *testing.T) {
		resp, err := tr.ExecuteTransaction(context.Background(), req)
		if err != nil {
			t.Fatalf("ExecuteTransaction: %v", err)
		}
		if resp.Revision != wantRevision {
			t.Errorf("Revision = %d, want %d — the transport dropped it", resp.Revision, wantRevision)
		}
	})

	t.Run("write-mode path", func(t *testing.T) {
		resp, err := tr.ExecuteTransaction(context.Background(), req, transport.WithWriteMode(transport.WriteModeSync))
		if err != nil {
			t.Fatalf("ExecuteTransaction: %v", err)
		}
		if resp.Revision != wantRevision {
			t.Errorf("Revision = %d, want %d — the write-mode path dropped it", resp.Revision, wantRevision)
		}
	})
}

// CompareAndSwap satisfies the guarded-swap half of the interface.
//
// A canned answer is right HERE and wrong elsewhere. These doubles stand in for
// the SERVICE beneath the embedded transport, and what the transport is tested
// for is forwarding: that a call reaches the service and its answer comes back.
// The swap SEMANTICS are tested where they live, against the real evaluator,
// in pkg/service and pkg/server — which is why the kvstore-level double there
// was implemented for real instead of stubbed.
func (*mockMVCCService) CompareAndSwap(_ context.Context, _ string, _, _ []byte) (bool, error) {
	return false, nil
}

// CompareAndSwap satisfies the guarded-swap half of the interface.
// See mockMVCCService.CompareAndSwap for why a canned answer is correct here.
func (*mockMVCCFailing) CompareAndSwap(_ context.Context, _ string, _, _ []byte) (bool, error) {
	return false, nil
}
