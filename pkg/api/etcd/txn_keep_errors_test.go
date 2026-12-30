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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"reflect"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

type executeFunc = func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error)

// keepValueOp is a put keeping key's stored value.
func keepValueOp(key string) *pb.RequestOp { return keepPutOp(key, "", 0, true, false) }

// neverExecutes fails the test when a Txn that must be refused is proposed.
func neverExecutes(t *testing.T) *mockTransactionServicer {
	t.Helper()
	return &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		t.Error("the Txn was proposed")
		return nil, errors.New("proposed")
	}}
}

// noHistoryMVCC is a store that keeps no revision history.
type noHistoryMVCC struct{ *mockMVCCKVServicer }

func (noHistoryMVCC) KeepsRevisionHistory() bool { return false }

// neverReads fails the test when a kept key is read outside the entry.
func neverReads(t *testing.T) *mockMVCCKVServicer {
	t.Helper()
	return &mockMVCCKVServicer{getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
		t.Error("a key was read")
		return nil, errors.New("read")
	}}
}

// A put with ignore_value or ignore_lease, in either branch and at any
// depth, is proposed once as a put that keeps its key's value or lease: the
// key is not read first, no guard is added, and neither the kept value nor
// the kept lease is in the command. A lease the client names is sent.
func TestTxnKeep_SendsTheKeepFlags(t *testing.T) {
	keepValue := service.Op{Type: service.OpPut, Key: []byte("a"), KeepValue: true, LeaseID: 7}
	keepLease := service.Op{Type: service.OpPut, Key: []byte("b"), Value: []byte("new"), KeepLease: true}
	keepBoth := service.Op{Type: service.OpPut, Key: []byte("c"), KeepValue: true, KeepLease: true}
	put := func(op service.Op) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
			Key: op.Key, Value: op.Value, Lease: op.LeaseID, IgnoreValue: op.KeepValue, IgnoreLease: op.KeepLease,
		}}}
	}
	proposals := 0
	tx := &mockTransactionServicer{executeFn: func(_ context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
		proposals++
		if len(compares) != 0 {
			t.Errorf("compares = %+v, want none", compares)
		}
		if want := []service.Op{keepValue, keepLease}; !reflect.DeepEqual(success, want) {
			t.Errorf("success = %+v, want %+v", success, want)
		}
		if len(failure) != 1 || failure[0].Txn == nil || len(failure[0].Txn.Compares) != 0 ||
			!reflect.DeepEqual(failure[0].Txn.Success, []service.Op{keepBoth}) {
			t.Errorf("failure = %+v, want a nested transaction of %+v", failure, keepBoth)
		}
		return &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: make([]service.OpResponse, 2)}, nil
	}}
	resp, err := newTestKVServer(neverReads(t), tx).Txn(context.Background(), &pb.TxnRequest{
		Success: ops(put(keepValue), put(keepLease)),
		Failure: ops(nestedOp(ops(put(keepBoth)), nil)),
	})
	if err != nil || !resp.Succeeded || len(resp.Responses) != 2 || proposals != 1 {
		t.Fatalf("Txn = %+v, %v after %d proposals; want both puts answered by one", resp, err, proposals)
	}
}

// The transaction service's refusals of a kept put, from Put and from Txn:
// an absent key is etcd's key-not-found, and a cluster that has not activated
// the keep flags answers Unavailable, which clients retry.
func TestTxnKeep_ServiceRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want codes.Code
		etcd error // The etcd error a client matches; nil when etcd has none.
	}{
		"absent key":           {&service.TxnKeepKeyNotFoundError{}, status.Code(rpctypes.ErrGRPCKeyNotFound), rpctypes.ErrGRPCKeyNotFound},
		"gate off":             {&feature.NotActiveError{Feature: featuregate.EtcdTxnKeep}, codes.Unavailable, nil},
		"past an apply limit":  {&service.TxnApplyLimitError{Which: protocol.TxnLimitStoredBytes, Limit: 10, Need: 11}, codes.ResourceExhausted, nil},
		"larger than an entry": {&service.TransactionTooLargeError{Max: 10}, status.Code(rpctypes.ErrGRPCRequestTooLarge), rpctypes.ErrGRPCRequestTooLarge},
	} {
		proposals := 0
		srv := newTestKVServer(neverReads(t), &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			proposals++
			return nil, tc.err
		}})
		_, txnErr := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(nestedOp(ops(keepValueOp("k")), nil))})
		_, putErr := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), IgnoreValue: true})
		for _, err := range []error{txnErr, putErr} {
			if status.Code(err) != tc.want {
				t.Errorf("%s: err = %v, want %v", name, err, tc.want)
			}
			if tc.etcd != nil {
				wantEtcdError(t, name, err, tc.etcd)
			}
		}
		if proposals != 2 {
			t.Errorf("%s: %d proposals, want one for each request", name, proposals)
		}
	}
}

// A malformed op beside a put keeping a value is refused before anything is
// proposed, and so is a request that puts the kept key twice, in one branch
// or across its nested transactions.
func TestTxnKeep_MalformedBranchIsRefused(t *testing.T) {
	srv := newTestKVServer(neverReads(t), neverExecutes(t))
	_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"), putOp("", "v"))})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty put key: err = %v, want InvalidArgument", err)
	}
	for name, branch := range map[string][]*pb.RequestOp{
		"one branch":            ops(keepValueOp("k"), keepValueOp("k")),
		"outer and nested":      ops(putOp("k", "v"), nestedOp(ops(keepValueOp("k")), nil)),
		"two nested":            ops(nestedOp(ops(keepValueOp("k")), nil), nestedOp(nil, ops(keepPutOp("k", "v", 0, false, true)))),
		"inside one nested":     ops(nestedOp(ops(keepValueOp("k"), putOp("k", "v")), nil)),
		"under an outer delete": ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("k")}), nestedOp(ops(keepValueOp("k")), nil)),
	} {
		for _, req := range []*pb.TxnRequest{{Success: branch}, {Failure: branch}} {
			_, err = srv.Txn(context.Background(), req)
			wantEtcdError(t, name, err, rpctypes.ErrGRPCDuplicateKey)
		}
	}
}

// A put keeping a value is refused on a store without revision history.
func TestTxnKeep_WithoutRevisionHistoryIsRefused(t *testing.T) {
	srv := newTestKVServer(nil, neverExecutes(t))
	srv.mvccSvc = noHistoryMVCC{neverReads(t)}
	_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"))})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
	}
}

// On a cluster that has not activated the read options, a Txn keeping a
// value goes again without them; when an op of either branch cannot be
// expressed without them it answers Unavailable instead.
func TestTxnKeep_ReadOptionsInactive(t *testing.T) {
	run := func(req *pb.TxnRequest) (*pb.TxnResponse, [][]service.Op, error) {
		var calls [][]service.Op
		tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
			calls = append(calls, success)
			if len(calls) == 1 {
				return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions}
			}
			return &service.TransactionResponse{Succeeded: true, Revision: 9,
				Responses: []service.OpResponse{{}, {}, {Count: 3}}}, nil
		}}
		resp, err := newTestKVServer(neverReads(t), tx).Txn(context.Background(), req)
		return resp, calls, err
	}

	resp, calls, err := run(&pb.TxnRequest{Success: ops(keepValueOp("k"),
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("b"), Limit: 1}))})
	if err != nil || !resp.Succeeded || len(resp.Responses) != 2 {
		t.Fatalf("Txn = %+v, %v; want both ops answered", resp, err)
	}
	if len(calls) != 2 || calls[0][2].Limit != 1 || calls[1][2].Limit != 0 {
		t.Fatalf("calls = %+v, want the limit sent once, then left out", calls)
	}
	if got := calls[1][1]; got.Type != service.OpPut || !got.KeepValue {
		t.Fatalf("second put = %+v, want it to keep the value", got)
	}

	openDelete := deleteOp(&pb.DeleteRangeRequest{Key: []byte("x"), RangeEnd: []byte{0}})
	for name, req := range map[string]*pb.TxnRequest{
		"success": {Success: ops(keepValueOp("k"), openDelete)},
		"failure": {Success: ops(keepValueOp("k")), Failure: ops(openDelete)},
	} {
		_, calls, err := run(req)
		if status.Code(err) != codes.Unavailable || len(calls) != 1 {
			t.Fatalf("%s: err = %v after %d proposals, want Unavailable after 1", name, err, len(calls))
		}
	}
}

// A service answer that does not match the request is Internal, never a
// made-up etcd response.
func TestTxn_MismatchedServiceAnswerIsInternal(t *testing.T) {
	keep := &pb.TxnRequest{Success: ops(keepValueOp("k"))}
	nested := &pb.TxnRequest{Success: ops(nestedOp(ops(putOp("k", "v")), nil))}
	answer := func(r *service.TransactionResponse) executeFunc {
		return func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return r, nil
		}
	}
	for name, tc := range map[string]struct {
		req    *pb.TxnRequest
		answer *service.TransactionResponse
		prefix string
	}{
		"kept put missing its op answer": {keep, &service.TransactionResponse{Succeeded: true}, "txn: the service answered 0 op responses"},
		"nested txn unanswered": {nested, &service.TransactionResponse{Succeeded: true,
			Responses: []service.OpResponse{{}}}, "txn: the service answered no nested"},
		"nested branch missing its op answers": {nested, &service.TransactionResponse{Succeeded: true,
			Responses: []service.OpResponse{{Txn: &service.TransactionResponse{Succeeded: true}}}}, "txn: the service answered 0 op responses"},
	} {
		srv := newTestKVServer(neverReads(t), &mockTransactionServicer{executeFn: answer(tc.answer)})
		_, err := srv.Txn(context.Background(), tc.req)
		wantInternal(t, name, err, tc.prefix)
	}
}

// A malformed nested transaction is refused as the same request outside one
// is, before anything is proposed.
func TestTxn_MalformedNestedTxnIsRefused(t *testing.T) {
	srv := newTestKVServer(&mockMVCCKVServicer{}, neverExecutes(t))
	txn := func(op *pb.RequestOp) error {
		_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(op)})
		return err
	}
	wantEtcdError(t, "nested ignore_value with a value",
		txn(nestedOp(ops(keepPutOp("k", "v", 0, true, false)), nil)), rpctypes.ErrGRPCValueProvided)
	wantEtcdError(t, "nested ignore_lease with a lease",
		txn(nestedOp(ops(keepPutOp("k", "v", 7, false, true)), nil)), rpctypes.ErrGRPCLeaseProvided)
	if err := txn(nestedOp(nil, ops(putOp("", "v")))); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nested failure branch with an empty put key: err = %v, want InvalidArgument", err)
	}
	badCompare := &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
		Compare: []*pb.Compare{valueCmp("", pb.Compare_EQUAL, "v")}}}}
	if err := txn(badCompare); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nested compare with an empty key: err = %v, want InvalidArgument", err)
	}
}

// A write or a Txn on a server without a transaction service is
// Unimplemented, not a panic.
func TestWritesWithoutTransactionServiceAreUnimplemented(t *testing.T) {
	srv := &kvServer{mvccSvc: neverReads(t)}
	ctx := context.Background()
	for name, call := range map[string]func() error{
		"put": func() error {
			_, err := srv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
			return err
		},
		"put keeping the value": func() error {
			_, err := srv.Put(ctx, &pb.PutRequest{Key: []byte("k"), IgnoreValue: true})
			return err
		},
		"delete": func() error {
			_, err := srv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("k")})
			return err
		},
		"txn": func() error {
			_, err := srv.Txn(ctx, &pb.TxnRequest{Success: ops(putOp("k", "v"))})
			return err
		},
	} {
		if err := call(); status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: err = %v, want Unimplemented", name, err)
		}
	}
}
