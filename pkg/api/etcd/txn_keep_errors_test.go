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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

type executeFunc = func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error)

// keepValueOp is a put keeping key's stored value.
func keepValueOp(key string) *pb.RequestOp { return keepPutOp(key, "", 0, true, false) }

// storedKey is a store whose every key holds value under lease, at mod
// revision 5.
func storedKey(value []byte, lease int64) *mockMVCCKVServicer {
	return &mockMVCCKVServicer{getRevisionFn: func(_ context.Context, key string) (*kv.KeyValue, error) {
		return &kv.KeyValue{Key: []byte(key), Value: value, LeaseID: lease, ModRevision: 5}, nil
	}}
}

// keptAnswer is the service's answer to the entry of a Txn keeping a key:
// the success branch chosen, its guard holding or not, its ops answered by
// responses.
func keptAnswer(guardHeld bool, responses ...service.OpResponse) *service.TransactionResponse {
	inner := &service.TransactionResponse{Succeeded: guardHeld, Revision: 9, Responses: responses}
	chosen := &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: []service.OpResponse{{Txn: inner}}}
	return &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: []service.OpResponse{{Txn: chosen}}}
}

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

// A failed read of a kept key, in either branch, answers Internal and
// proposes nothing.
func TestTxnKeep_ReadFailureIsInternal(t *testing.T) {
	mvcc := &mockMVCCKVServicer{getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
		return nil, errors.New("disk gone")
	}}
	for name, req := range map[string]*pb.TxnRequest{
		"success": {Success: ops(keepValueOp("k"))},
		"failure": {Failure: ops(keepValueOp("k"))},
	} {
		_, err := newTestKVServer(mvcc, neverExecutes(t)).Txn(context.Background(), req)
		wantInternal(t, name, err, "txn put: disk gone")
	}
}

// A malformed op beside a put keeping a value is refused before any key is
// read, and so is a branch putting the kept key twice.
func TestTxnKeep_MalformedBranchIsRefusedBeforeAnyRead(t *testing.T) {
	mvcc := &mockMVCCKVServicer{getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
		t.Error("a key was read")
		return nil, errors.New("read")
	}}
	srv := newTestKVServer(mvcc, neverExecutes(t))
	_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"), putOp("", "v"))})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty put key: err = %v, want InvalidArgument", err)
	}
	_, err = srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"), keepValueOp("k"))})
	wantEtcdError(t, "kept key put twice", err, rpctypes.ErrGRPCDuplicateKey)
}

// A put keeping a value is refused on a store without revision history.
func TestTxnKeep_WithoutRevisionHistoryIsRefused(t *testing.T) {
	srv := newTestKVServer(nil, neverExecutes(t))
	srv.mvccSvc = noHistoryMVCC{storedKey([]byte("v"), 0)}
	_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"))})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
	}
}

// A kept value counts against the entry's size.
func TestTxnKeep_KeptValueOverTheEntrySizeIsTooLarge(t *testing.T) {
	srv := newTestKVServer(storedKey(make([]byte, maxTxnCommandSize), 0), neverExecutes(t))
	_, err := srv.Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"))})
	wantEtcdError(t, "oversize kept value", err, rpctypes.ErrGRPCRequestTooLarge)
}

// On a cluster that has not activated the read options, a Txn keeping a
// value goes again without them; when an op of either branch cannot be
// expressed without them it answers Unavailable instead.
func TestTxnKeep_ReadOptionsInactive(t *testing.T) {
	run := func(req *pb.TxnRequest) (*pb.TxnResponse, [][]service.Op, error) {
		var calls [][]service.Op
		tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
			calls = append(calls, success[0].Txn.Success[0].Txn.Success)
			if len(calls) == 1 {
				return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions}
			}
			return keptAnswer(true, service.OpResponse{}, service.OpResponse{}, service.OpResponse{Count: 3}), nil
		}}
		resp, err := newTestKVServer(storedKey([]byte("v"), 0), tx).Txn(context.Background(), req)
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
	if got := calls[1][1]; got.Type != service.OpPut || string(got.Value) != "v" {
		t.Fatalf("second put = %+v, want the kept value", got)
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

// A kept lease revoked with its key after the read is read again; one whose
// key is unchanged answers etcd's lease-not-found.
func TestTxnKeep_LeaseRevokedAfterTheRead(t *testing.T) {
	keepLease := keepPutOp("k", "new", 0, false, true)

	revoked := false
	mvcc := &mockMVCCKVServicer{getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
		if revoked {
			return &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 6}, nil
		}
		return &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), LeaseID: 7, ModRevision: 5}, nil
	}}
	var leases []int64
	tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
		put := success[0].Txn.Success[0].Txn.Success[1]
		leases = append(leases, put.LeaseID)
		if put.LeaseID == 7 {
			revoked = true
			return nil, &service.LeaseNotFoundError{LeaseID: 7}
		}
		return keptAnswer(true, service.OpResponse{}, service.OpResponse{}), nil
	}}
	resp, err := newTestKVServer(mvcc, tx).Txn(context.Background(), &pb.TxnRequest{Success: ops(keepLease)})
	if err != nil || !resp.Succeeded {
		t.Fatalf("Txn = %+v, %v; want it to succeed on the second read", resp, err)
	}
	if len(leases) != 2 || leases[0] != 7 || leases[1] != 0 {
		t.Fatalf("leases sent = %v, want 7 then none", leases)
	}

	mvcc = &mockMVCCKVServicer{getRevisionFn: func(_ context.Context, key string) (*kv.KeyValue, error) {
		if key == "absent" {
			return nil, &service.KeyNotFoundError{Key: key}
		}
		return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), LeaseID: 7, ModRevision: 5}, nil
	}}
	executes := 0
	tx = &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		executes++
		return nil, &service.LeaseNotFoundError{LeaseID: 7}
	}}
	_, err = newTestKVServer(mvcc, tx).Txn(context.Background(), &pb.TxnRequest{
		Success: ops(keepLease), Failure: ops(keepValueOp("absent"))})
	wantEtcdError(t, "unchanged key", err, rpctypes.ErrGRPCLeaseNotFound)
	if executes != 1 {
		t.Fatalf("proposed %d times, want 1", executes)
	}
}

// A kept key that changes before every write ends the Txn as Aborted.
func TestTxnKeep_GivesUpWhenTheKeyKeepsChanging(t *testing.T) {
	executes := 0
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		executes++
		return keptAnswer(false), nil
	}}
	_, err := newTestKVServer(storedKey([]byte("v"), 0), tx).Txn(context.Background(), &pb.TxnRequest{Success: ops(keepValueOp("k"))})
	if status.Code(err) != codes.Aborted || executes != putKeepRetries {
		t.Fatalf("err = %v after %d attempts, want Aborted after %d", err, executes, putKeepRetries)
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
		"kept entry without its nested answer": {keep, &service.TransactionResponse{Succeeded: true}, "txn: the entry did not answer"},
		"kept branch missing its op answers":   {keep, keptAnswer(true), "txn: the service answered 0 op responses"},
		"nested txn unanswered": {nested, &service.TransactionResponse{Succeeded: true,
			Responses: []service.OpResponse{{}}}, "txn: the service answered no nested"},
		"nested branch missing its op answers": {nested, &service.TransactionResponse{Succeeded: true,
			Responses: []service.OpResponse{{Txn: &service.TransactionResponse{Succeeded: true}}}}, "txn: the service answered 0 op responses"},
	} {
		srv := newTestKVServer(storedKey([]byte("v"), 0), &mockTransactionServicer{executeFn: answer(tc.answer)})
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
	srv := &kvServer{mvccSvc: storedKey([]byte("v"), 0)}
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
