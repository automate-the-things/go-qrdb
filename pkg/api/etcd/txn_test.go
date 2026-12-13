//go:build qrdb_etcd && !integration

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

package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordingTx records the one Execute call a Txn makes and answers it.
type recordingTx struct {
	service.TransactionServicer
	calls    int
	compares []service.Compare
	success  []service.Op
	failure  []service.Op
	resp     *service.TransactionResponse
	err      error
}

func (r *recordingTx) Execute(_ context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	r.calls++
	r.compares, r.success, r.failure = compares, success, failure
	return r.resp, r.err
}

// noReadsMVCC fails the test on any read or write: a Txn goes to the
// transaction service as one entry and touches the MVCC service not at all.
func noReadsMVCC(t *testing.T) *mockMVCCKVServicer {
	t.Helper()
	fail := func(what string) { t.Errorf("Txn called the MVCC service's %s", what) }
	return &mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*service.KeyValue, error) {
			fail("GetRevision")
			return nil, errors.New("no")
		},
		putWithLeaseFn: func(context.Context, string, []byte, int64) (*service.KeyValue, error) {
			fail("PutWithLease")
			return nil, errors.New("no")
		},
		deleteFn: func(context.Context, string) error { fail("Delete"); return errors.New("no") },
	}
}

// TestTxn_IsOneTransactionServiceEntry: an etcd Txn is translated whole,
// compares (range_end and lease included), every op kind and a nested
// transaction, into one TransactionService.Execute call; the MVCC service is
// not read or written, and the answer carries the entry's revision and each
// op's own response.
func TestTxn_IsOneTransactionServiceEntry(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{
		Succeeded: true,
		Revision:  42,
		Responses: []service.OpResponse{
			{Kvs: []*kv.KeyValue{{Key: []byte("a"), Value: []byte("1"), ModRevision: 40}, {Key: []byte("b"), Value: []byte("2"), ModRevision: 41}}, Count: 2},
			{PrevKvs: []*kv.KeyValue{{Key: []byte("k"), Value: []byte("old"), ModRevision: 39}}},
			{Deleted: 3, PrevKvs: []*kv.KeyValue{{Key: []byte("d1")}, {Key: []byte("d2")}, {Key: []byte("d3")}}},
			{Txn: &service.TransactionResponse{Succeeded: false, Revision: 42, Responses: []service.OpResponse{{Kvs: []*kv.KeyValue{{Key: []byte("n")}}, Count: 1}}}},
		},
	}}
	srv := newTestKVServer(noReadsMVCC(t), tx)
	req := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{Key: []byte("k"), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: 0}},
			{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: pb.Compare_VALUE, Result: pb.Compare_NOT_EQUAL, TargetUnion: &pb.Compare_Value{Value: []byte("x")}},
			{Key: []byte("l"), Target: pb.Compare_LEASE, Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_Lease{Lease: 7}},
			{Key: []byte("v"), RangeEnd: []byte{0}, Target: pb.Compare_VERSION, Result: pb.Compare_LESS, TargetUnion: &pb.Compare_Version{Version: 3}},
		},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("c")}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), Value: []byte("new"), Lease: 9, PrevKv: true}}},
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("d"), RangeEnd: []byte{0}, PrevKv: true}}},
			{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
				Compare: []*pb.Compare{{Key: []byte("n"), Target: pb.Compare_CREATE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 5}}},
				Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("never"), Value: []byte("x")}}}},
				Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("n")}}}},
			}}},
		},
		Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("f"), Value: []byte("y")}}}},
	}
	resp, err := srv.Txn(context.Background(), req)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if tx.calls != 1 {
		t.Fatalf("Execute called %d times, want once", tx.calls)
	}

	wantCompares := []service.Compare{
		{Key: []byte("k"), Target: service.CompareModRevision, Result: service.CompareEqual},
		{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: service.CompareValue, Result: service.CompareNotEqual, Value: []byte("x")},
		{Key: []byte("l"), Target: service.CompareLease, Result: service.CompareGreater, Lease: 7},
		{Key: []byte("v"), RangeEnd: keyspaceEnd, Target: service.CompareVersion, Result: service.CompareLess, Version: 3},
	}
	if !reflect.DeepEqual(tx.compares, wantCompares) {
		t.Fatalf("compares = %+v\nwant %+v", tx.compares, wantCompares)
	}
	wantSuccess := []service.Op{
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("c")},
		{Type: service.OpPut, Key: []byte("k"), Value: []byte("new"), LeaseID: 9, PrevKV: true},
		{Type: service.OpDelete, Key: []byte("d"), RangeEnd: keyspaceEnd, PrevKV: true},
		{Type: service.OpTxn, Txn: &service.TxnOp{
			Compares: []service.Compare{{Key: []byte("n"), Target: service.CompareCreateRevision, Result: service.CompareEqual, CreateRevision: 5}},
			Success:  []service.Op{{Type: service.OpPut, Key: []byte("never"), Value: []byte("x")}},
			Failure:  []service.Op{{Type: service.OpGet, Key: []byte("n")}},
		}},
	}
	if !reflect.DeepEqual(tx.success, wantSuccess) {
		t.Fatalf("success = %+v\nwant %+v", tx.success, wantSuccess)
	}
	if wantFailure := []service.Op{{Type: service.OpPut, Key: []byte("f"), Value: []byte("y")}}; !reflect.DeepEqual(tx.failure, wantFailure) {
		t.Fatalf("failure = %+v, want %+v", tx.failure, wantFailure)
	}

	if !resp.Succeeded || resp.Header.Revision != 42 || len(resp.Responses) != 4 {
		t.Fatalf("resp = %+v, want succeeded at revision 42 with 4 responses", resp)
	}
	rng := resp.Responses[0].GetResponseRange()
	if rng == nil || rng.Count != 2 || len(rng.Kvs) != 2 || string(rng.Kvs[1].Value) != "2" || rng.Header.Revision != 42 {
		t.Fatalf("range response = %+v", rng)
	}
	put := resp.Responses[1].GetResponsePut()
	if put == nil || put.PrevKv == nil || string(put.PrevKv.Value) != "old" || put.Header.Revision != 42 {
		t.Fatalf("put response = %+v, want prev_kv old at revision 42", put)
	}
	del := resp.Responses[2].GetResponseDeleteRange()
	if del == nil || del.Deleted != 3 || len(del.PrevKvs) != 3 {
		t.Fatalf("delete response = %+v, want 3 deleted with their prev_kvs", del)
	}
	nested := resp.Responses[3].GetResponseTxn()
	if nested == nil || nested.Succeeded || nested.Header.Revision != 42 || len(nested.Responses) != 1 ||
		!bytes.Equal(nested.Responses[0].GetResponseRange().Kvs[0].Key, []byte("n")) {
		t.Fatalf("nested response = %+v, want its failure branch's read of n", nested)
	}
}

// TestTxn_FailureBranchAnswersItsOwnOps: when the compares fail the
// responses follow the failure ops, and a put asked for no prev_kv answers
// none.
func TestTxn_FailureBranchAnswersItsOwnOps(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{
		Succeeded: false, Revision: 8,
		Responses: []service.OpResponse{{PrevKvs: []*kv.KeyValue{{Key: []byte("f")}}}},
	}}
	srv := newTestKVServer(noReadsMVCC(t), tx)
	resp, err := srv.Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("s")}}},
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("s2")}}},
		},
		Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("f"), Value: []byte("v")}}}},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if resp.Succeeded || resp.Header.Revision != 8 || len(resp.Responses) != 1 {
		t.Fatalf("resp = %+v, want the failure branch at revision 8", resp)
	}
	if put := resp.Responses[0].GetResponsePut(); put == nil || put.PrevKv != nil {
		t.Fatalf("put response = %+v, want no prev_kv", put)
	}
}

// TestTxn_RefusesWhatTheServiceCannotExpress: requests the transaction
// service has no field for are refused InvalidArgument before anything is
// executed.
func TestTxn_RefusesWhatTheServiceCannotExpress(t *testing.T) {
	get := func(r *pb.RangeRequest) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: r}}
	}
	cases := map[string]*pb.TxnRequest{
		"empty compare key":   {Compare: []*pb.Compare{{Target: pb.Compare_VERSION}}},
		"unknown target":      {Compare: []*pb.Compare{{Key: []byte("k"), Target: pb.Compare_CompareTarget(99)}}},
		"unknown result":      {Compare: []*pb.Compare{{Key: []byte("k"), Result: pb.Compare_CompareResult(99)}}},
		"range limit":         {Success: []*pb.RequestOp{get(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z"), Limit: 1})}},
		"range revision":      {Success: []*pb.RequestOp{get(&pb.RangeRequest{Key: []byte("a"), Revision: 3})}},
		"range count only":    {Success: []*pb.RequestOp{get(&pb.RangeRequest{Key: []byte("a"), CountOnly: true})}},
		"range sort":          {Success: []*pb.RequestOp{get(&pb.RangeRequest{Key: []byte("a"), SortOrder: pb.RangeRequest_DESCEND})}},
		"empty range key":     {Success: []*pb.RequestOp{get(&pb.RangeRequest{})}},
		"put ignore value":    {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), IgnoreValue: true}}}}},
		"empty put key":       {Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{}}}}},
		"empty delete key":    {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{}}}}},
		"unknown op":          {Success: []*pb.RequestOp{{}}},
		"bad op in a nested":  {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: []*pb.RequestOp{{}}}}}}},
		"bad compare, nested": {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Compare: []*pb.Compare{{}}}}}}},
	}
	for name, req := range cases {
		tx := &recordingTx{}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument || tx.calls != 0 {
			t.Errorf("%s: err = %v, %d Execute calls; want InvalidArgument and none", name, err, tx.calls)
		}
	}
}

// TestTxn_ServiceErrorsMapToStatus: the service's refusals keep their kind.
func TestTxn_ServiceErrorsMapToStatus(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"encode refusal", &service.EncodeRequestError{Err: errors.New("inverted range")}, codes.InvalidArgument},
		{"rejected write", &service.CommandRejectedError{}, codes.FailedPrecondition},
		{"inactive feature", &feature.NotActiveError{}, codes.Unavailable},
		{"other", errors.New("boom"), codes.Internal},
	}
	for _, c := range cases {
		tx := &recordingTx{err: c.err}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{})
		if status.Code(err) != c.want {
			t.Errorf("%s: code = %v (%v), want %v", c.name, status.Code(err), err, c.want)
		}
	}
}

// TestTxn_LeaseNotFoundIsEtcdsError: a put whose lease was never granted,
// expired or was revoked answers etcd's lease-not-found status, whether the
// service or the lessor names it and however it is wrapped.
func TestTxn_LeaseNotFoundIsEtcdsError(t *testing.T) {
	put := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), Value: []byte("v"), Lease: 7}}}}}
	for name, svcErr := range map[string]error{
		"service":         &service.LeaseNotFoundError{LeaseID: 7},
		"wrapped service": fmt.Errorf("apply: %w", &service.LeaseNotFoundError{LeaseID: 7}),
		"lessor":          &lease.NotFoundError{ID: 7},
	} {
		tx := &recordingTx{err: svcErr}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), put)
		if !errors.Is(err, rpctypes.ErrGRPCLeaseNotFound) {
			t.Errorf("%s: err = %v, want %v", name, err, rpctypes.ErrGRPCLeaseNotFound)
		}
	}
}

// TestTxn_ResponseCountMismatchIsInternal: a service answer that does not
// match the chosen branch op for op is an internal error, not a short reply.
func TestTxn_ResponseCountMismatchIsInternal(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true}}
	_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a")}}}},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
	tx.resp = &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{{}}}
	_, err = newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{}}}},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("nested without its response: err = %v, want Internal", err)
	}
}

// TestTxn_NilTxSvcReturnsUnimplemented: without a transaction service a Txn
// is Unimplemented.
func TestTxn_NilTxSvcReturnsUnimplemented(t *testing.T) {
	_, err := newTestKVServer(noReadsMVCC(t), nil).Txn(context.Background(), &pb.TxnRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("err = %v, want Unimplemented", err)
	}
}
