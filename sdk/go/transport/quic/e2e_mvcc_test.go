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

package quic

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// MVCC
// ---------------------------------------------------------------------------

func TestE2E_PutWithLease_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.PutWithLease", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.PutWithLeaseResponse{
			Kv: &pb.KeyValue{Key: []byte("k"), Value: []byte("v"), Version: 1, LeaseId: 99},
		})
	})
	kv, err := tr.PutWithLease(context.Background(), "k", []byte("v"), 99)
	if err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	if kv.LeaseID != 99 {
		t.Fatalf("LeaseID = %d, want 99", kv.LeaseID)
	}
}

func TestE2E_GetRevision_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.GetRevision", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.GetRevisionResponse{
			Kv: &pb.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 3},
		})
	})
	kv, err := tr.GetRevision(context.Background(), "k")
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	if kv.ModRevision != 3 {
		t.Fatalf("ModRevision = %d, want 3", kv.ModRevision)
	}
}

func TestE2E_GetAtRevision_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.GetAtRevision", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.GetAtRevisionResponse{
			Kv: &pb.KeyValue{Key: []byte("k"), Value: []byte("v"), Version: 5},
		})
	})
	kv, err := tr.GetAtRevision(context.Background(), "k", 5)
	if err != nil {
		t.Fatalf("GetAtRevision: %v", err)
	}
	if kv.Version != 5 {
		t.Fatalf("Version = %d, want 5", kv.Version)
	}
}

func TestE2E_Range_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.Range", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.RangeResponse{
			Kvs: []*pb.KeyValue{
				{Key: []byte("a"), Value: []byte("1")},
				{Key: []byte("b"), Value: []byte("2")},
			},
			Count: 2,
		})
	})
	resp, err := tr.Range(context.Background(), []byte("a"), []byte("z"), transport.RangeOptions{
		Limit:      10,
		Revision:   0,
		SortOrder:  transport.SortAscend,
		SortTarget: transport.SortByKey,
	})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if resp.Count != 2 || len(resp.Kvs) != 2 {
		t.Fatalf("Range = %+v", resp)
	}
}

func TestE2E_Compact_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.Compact", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.Compact(context.Background(), 7); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

func TestE2E_CurrentRevision_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.CurrentRevision", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.CurrentRevisionResponse{Revision: 42})
	})
	rev, err := tr.CurrentRevision(context.Background())
	if err != nil {
		t.Fatalf("CurrentRevision: %v", err)
	}
	if rev != 42 {
		t.Fatalf("rev = %d, want 42", rev)
	}
}

func TestE2E_RestoreToRevision_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.RestoreToRevision", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.RestoreRevisionResponse{
			Revision: 5,
			Changes: []*pb.RestoreKeyChange{
				{Key: []byte("a"), Action: pb.RestoreAction_RESTORE_ACTION_REVERT, FromRevision: 9, ToRevision: 5, ValueBytes: 3},
			},
			Applied: 1,
		})
	})
	result, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   []byte("prefix"),
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if result.Revision != 5 || result.Applied != 1 {
		t.Fatalf("RestoreToRevision result = %+v", result)
	}
	if len(result.Changes) != 1 || string(result.Changes[0].Key) != "a" {
		t.Fatalf("unexpected changes: %+v", result.Changes)
	}
}

// TestE2E_RestoreToRevision_BinaryRoundTrip proves an arbitrary byte-valued
// prefix and key round-trip byte-for-byte through the QUIC wire protocol's
// proto `bytes` encoding, in both directions.
func TestE2E_RestoreToRevision_BinaryRoundTrip(t *testing.T) {
	binaryPrefix := []byte{0x00, 0xff, 0xfe, 'p'}
	binaryRespKey := []byte{0x00, 0xff, 0xfe, 'k'}

	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.RestoreToRevision", func(payload []byte) (uint16, []byte) {
		var req pb.RestoreRevisionRequest
		if err := proto.Unmarshal(payload, &req); err != nil {
			t.Fatalf("server failed to unmarshal request: %v", err)
		}
		if string(req.GetPrefix()) != string(binaryPrefix) {
			t.Fatalf("server received prefix %v, want %v", req.GetPrefix(), binaryPrefix)
		}
		return wire.StatusOK, mustMarshal(&pb.RestoreRevisionResponse{
			Revision: 5,
			Changes: []*pb.RestoreKeyChange{
				{Key: binaryRespKey, Action: pb.RestoreAction_RESTORE_ACTION_DELETE},
			},
		})
	})

	result, err := tr.RestoreToRevision(context.Background(), &transport.RestoreRevisionRequest{
		Revision: 5,
		Prefix:   binaryPrefix,
	})
	if err != nil {
		t.Fatalf("RestoreToRevision: %v", err)
	}
	if len(result.Changes) != 1 || string(result.Changes[0].Key) != string(binaryRespKey) {
		t.Fatalf("expected round-tripped binary response key %v, got %+v", binaryRespKey, result.Changes)
	}
}

func TestMovePrefix_RoundTrip(t *testing.T) {
	src := []byte{0x00, 's', 0xff}
	dst := []byte{0x00, 'd', 0xff}
	val := []byte{0x00, 0x80, 0xff}

	srv, tr := startE2EServer(t)
	var got pb.MovePrefixRequest
	srv.SetResponder("mvcc.MovePrefix", func(payload []byte) (uint16, []byte) {
		if err := proto.Unmarshal(payload, &got); err != nil {
			t.Errorf("server failed to unmarshal request: %v", err)
		}
		return wire.StatusOK, mustMarshal(&pb.MovePrefixResponse{Revision: 42})
	})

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
	if !bytes.Equal(got.GetSrc(), src) || !bytes.Equal(got.GetDst(), dst) || got.GetExpectedKeys() != 2 {
		t.Fatalf("server saw src=%v dst=%v expected=%d", got.GetSrc(), got.GetDst(), got.GetExpectedKeys())
	}
	if len(got.GetOps()) != 1 || !bytes.Equal(got.GetOps()[0].GetKey(), dst) || !bytes.Equal(got.GetOps()[0].GetValue(), val) {
		t.Fatalf("server ops = %v", got.GetOps())
	}
	if len(got.GetCompares()) != 1 || !bytes.Equal(got.GetCompares()[0].GetKey(), src) {
		t.Fatalf("server compares = %v", got.GetCompares())
	}
}

// An operation type or compare enum the SDK does not know is refused before
// the request is sent: it never reaches the server as the protocol's zero
// value (OP_PUT, COMPARE_VERSION, COMPARE_EQUAL).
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
			srv, tr := startE2EServer(t)
			var sent atomic.Bool
			srv.SetResponder("mvcc.MovePrefix", func([]byte) (uint16, []byte) {
				sent.Store(true)
				return wire.StatusOK, mustMarshal(&pb.MovePrefixResponse{Revision: 42})
			})
			req := tc.req
			req.Src, req.Dst, req.ExpectedKeys = []byte("a/"), []byte("b/"), 1
			_, err := tr.MovePrefix(context.Background(), &req)
			var enumErr *transport.UnknownEnumError
			if !errors.As(err, &enumErr) || enumErr.Field != tc.field || enumErr.Value != 99 {
				t.Fatalf("err = %v, want an UnknownEnumError for %s", err, tc.field)
			}
			if sent.Load() {
				t.Fatal("server saw the request, want nothing sent")
			}
		})
	}
}

func TestMovePrefix_CountMismatchIsAConflict(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("mvcc.MovePrefix", func(_ []byte) (uint16, []byte) {
		return wire.StatusAlreadyExists, []byte("live count 3, expected 2")
	})

	_, err := tr.MovePrefix(context.Background(), &transport.MovePrefixRequest{Src: []byte("a/"), Dst: []byte("b/"), ExpectedKeys: 2})
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.StatusCode != int(wire.StatusAlreadyExists) {
		t.Fatalf("err = %v (%T), want a RequestError with StatusAlreadyExists", err, err)
	}
}

func TestMovePrefix_NilRequest(t *testing.T) {
	_, tr := startE2EServer(t)
	_, err := tr.MovePrefix(context.Background(), nil)
	var nilErr *transport.NilRequestError
	if !errors.As(err, &nilErr) {
		t.Fatalf("err = %v, want a NilRequestError", err)
	}
}

// ---------------------------------------------------------------------------
// Transaction
// ---------------------------------------------------------------------------

func TestE2E_ExecuteTransaction_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tx.Transaction", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.TransactionResponse{
			Succeeded: true,
			Revision:  9,
			Responses: []*pb.OpResponse{
				{Succeeded: true, Count: 1, Kvs: []*pb.KeyValue{{Key: []byte("a"), Value: []byte("1")}}},
			},
		})
	})
	req := &transport.TransactionRequest{
		Compares: []transport.Compare{
			{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual, Version: 1},
		},
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")}},
		FailureOps: []transport.Op{{Type: transport.OpGet, Key: []byte("k")}},
	}
	resp, err := tr.ExecuteTransaction(context.Background(), req)
	if err != nil {
		t.Fatalf("ExecuteTransaction: %v", err)
	}
	if !resp.Succeeded || resp.Revision != 9 {
		t.Fatalf("Resp = %+v", resp)
	}
}

// ---------------------------------------------------------------------------
// Batch
// ---------------------------------------------------------------------------

func TestE2E_ExecuteBatch_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("batch.Batch", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.BatchResponse{
			Responses: []*pb.OpResponse{
				{Succeeded: true, Count: 1},
			},
		})
	})
	ops := []transport.Op{
		{Type: transport.OpPut, Key: []byte("k"), Value: []byte("v")},
		{Type: transport.OpDelete, Key: []byte("k2")},
	}
	resp, err := tr.ExecuteBatch(context.Background(), ops)
	if err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	if len(resp.Responses) != 1 {
		t.Fatalf("Responses = %+v", resp)
	}
}

func TestE2E_ImportFile_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)

	var staged []byte
	srv.SetResponder("batch.ImportBegin", func(req []byte) (uint16, []byte) {
		var pbReq pb.ImportBeginRequest
		if err := proto.Unmarshal(req, &pbReq); err != nil {
			t.Fatalf("unmarshal request: %v", err)
		}
		if pbReq.GetFormat() != "csv" || pbReq.GetKeyField() != "id" {
			t.Errorf("request = %+v", &pbReq)
		}
		return wire.StatusOK, mustMarshal(&pb.ImportBeginResponse{SessionId: "sess-1"})
	})
	srv.SetResponder("batch.ImportAppend", func(req []byte) (uint16, []byte) {
		var pbReq pb.ImportAppendRequest
		if err := proto.Unmarshal(req, &pbReq); err != nil {
			t.Fatalf("unmarshal request: %v", err)
		}
		if pbReq.GetSessionId() != "sess-1" {
			t.Errorf("session id = %q", pbReq.GetSessionId())
		}
		staged = append(staged, pbReq.GetChunk()...)
		return wire.StatusOK, mustMarshal(&pb.ImportAppendResponse{})
	})
	srv.SetResponder("batch.ImportCommit", func(req []byte) (uint16, []byte) {
		var pbReq pb.ImportCommitRequest
		if err := proto.Unmarshal(req, &pbReq); err != nil {
			t.Fatalf("unmarshal request: %v", err)
		}
		if pbReq.GetSessionId() != "sess-1" {
			t.Errorf("session id = %q", pbReq.GetSessionId())
		}
		if string(staged) != "id,val\n1,a\n" {
			t.Errorf("staged = %q", staged)
		}
		return wire.StatusOK, mustMarshal(&pb.ImportCommitResponse{
			Total:     1,
			Succeeded: 1,
			Errors: []*pb.BatchImportError{
				{Row: 2, Key: "1", Message: "duplicate"},
			},
		})
	})

	result, err := tr.ImportFile(context.Background(), "data.csv",
		strings.NewReader("id,val\n1,a\n"),
		transport.ImportOptions{Format: "csv", KeyField: "id", ValueMode: "row"})
	if err != nil {
		t.Fatalf("ImportFile: %v", err)
	}
	if result.Total != 1 || result.Succeeded != 1 {
		t.Fatalf("result = %+v", result)
	}
	if len(result.Errors) != 1 || result.Errors[0].Message != "duplicate" {
		t.Fatalf("errors = %+v", result.Errors)
	}
}

func TestE2E_ImportFile_ServerError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("batch.ImportBegin", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.ImportBeginResponse{SessionId: "sess-1"})
	})
	srv.SetResponder("batch.ImportAppend", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("import failed")
	})

	_, err := tr.ImportFile(context.Background(), "data.csv", strings.NewReader("x"), transport.ImportOptions{Format: "csv"})
	if err == nil {
		t.Fatal("expected error from server")
	}
}

// ---------------------------------------------------------------------------
// Lease
// ---------------------------------------------------------------------------

func TestE2E_LeaseGrant_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("lease.Grant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.LeaseGrantResponse{
			Lease: &pb.Lease{Id: 1, Ttl: 60, GrantedTtl: 60},
		})
	})
	info, err := tr.LeaseGrant(context.Background(), 60)
	if err != nil {
		t.Fatalf("LeaseGrant: %v", err)
	}
	if info.ID != 1 || info.TTL != 60 {
		t.Fatalf("info = %+v", info)
	}
}

func TestE2E_LeaseRevoke_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("lease.Revoke", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.LeaseRevoke(context.Background(), 1); err != nil {
		t.Fatalf("LeaseRevoke: %v", err)
	}
}

func TestE2E_LeaseKeepAlive_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("lease.KeepAlive", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.LeaseKeepAliveResponse{
			Lease: &pb.Lease{Id: 1, Ttl: 60, RemainingTtl: 55},
		})
	})
	info, err := tr.LeaseKeepAlive(context.Background(), 1)
	if err != nil {
		t.Fatalf("LeaseKeepAlive: %v", err)
	}
	if info.RemainingTTL != 55 {
		t.Fatalf("RemainingTTL = %d", info.RemainingTTL)
	}
}

func TestE2E_LeaseTimeToLive_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("lease.TimeToLive", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.LeaseTimeToLiveResponse{
			Lease: &pb.Lease{Id: 1, Ttl: 60, Keys: [][]byte{[]byte("k")}},
		})
	})
	info, err := tr.LeaseTimeToLive(context.Background(), 1)
	if err != nil {
		t.Fatalf("LeaseTimeToLive: %v", err)
	}
	if len(info.Keys) != 1 {
		t.Fatalf("Keys = %v", info.Keys)
	}
}

func TestE2E_LeaseList_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("lease.List", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.LeaseListResponse{
			Leases: []*pb.Lease{{Id: 1}, {Id: 2}},
		})
	})
	leases, err := tr.LeaseList(context.Background())
	if err != nil {
		t.Fatalf("LeaseList: %v", err)
	}
	if len(leases) != 2 {
		t.Fatalf("leases = %v", leases)
	}
}
