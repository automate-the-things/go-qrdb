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
	"reflect"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// belowFloorVersionIs is a compare over a range wholly below the floor of a
// store that keeps the 0x00 namespace: it compares as an absent key.
func belowFloorVersionIs(v int64) *pb.Compare {
	return &pb.Compare{
		Key: []byte{0}, RangeEnd: []byte{1}, Target: pb.Compare_VERSION,
		Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: v},
	}
}

// recordedExecute is the arguments of one TransactionServicer.Execute call.
type recordedExecute struct {
	compares         []service.Compare
	success, failure []service.Op
}

// recordingTx records what each Execute receives and passes it on.
type recordingTx struct {
	service.TransactionServicer
	calls []recordedExecute
}

func (r *recordingTx) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	r.calls = append(r.calls, recordedExecute{compares, success, failure})
	return r.TransactionServicer.Execute(ctx, compares, success, failure)
}

// TestTxn_FailedEmptyCompareValidatesBothBranches: a compare over the empty
// interval that fails still sends the whole request to the store, both
// branches under a compare no key satisfies, beside the request's others, so
// the store validates the branch that does not run; the failure branch runs
// and the answer says the compares did not hold.
func TestTxn_FailedEmptyCompareValidatesBothBranches(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	rec := &recordingTx{TransactionServicer: s.kv.txSvc}
	s.kv.txSvc = rec

	resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{belowFloorVersionIs(1), versionCmp("s", pb.Compare_EQUAL, 0)},
		Success: []*pb.RequestOp{putOp("s", "v")},
		Failure: []*pb.RequestOp{putOp("f", "v")},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if resp.Succeeded || len(s.get(t, "f").Kvs) != 1 || len(s.get(t, "s").Kvs) != 0 {
		t.Fatalf("Txn with a failing empty compare: succeeded %v, f %d keys, s %d keys; want false, 1, 0",
			resp.Succeeded, len(s.get(t, "f").Kvs), len(s.get(t, "s").Kvs))
	}

	if len(rec.calls) != 1 {
		t.Fatalf("Execute was called %d times, want 1", len(rec.calls))
	}
	call := rec.calls[0]
	if len(call.success) != 1 || string(call.success[0].Key) != "s" || len(call.failure) != 1 || string(call.failure[0].Key) != "f" {
		t.Fatalf("Execute received success %+v and failure %+v, want the put of each branch", call.success, call.failure)
	}
	if len(call.compares) != 2 || string(call.compares[0].Key) != "s" || !reflect.DeepEqual(call.compares[1], neverHoldsCompare) {
		t.Fatalf("Execute received compares %+v, want the request's own and the one that never holds", call.compares)
	}

	resp, err = s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{belowFloorVersionIs(0)},
		Success: []*pb.RequestOp{putOp("s", "v")},
	})
	if err != nil || !resp.Succeeded || len(s.get(t, "s").Kvs) != 1 {
		t.Fatalf("Txn with a holding empty compare = %v, %v; want success and s written", resp, err)
	}
}

// TestTxn_EqualEndpointsAreEmpty: [b, b) and [c, b) hold no key in a Txn as
// in Range: a compare over either compares as an absent key, a read over
// either answers no key, and neither is refused.
func TestTxn_EqualEndpointsAreEmpty(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("b", "v")}})

	for _, iv := range [][2]string{{"b", "b"}, {"c", "b"}} {
		resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Key: []byte(iv[0]), RangeEnd: []byte(iv[1]), Target: pb.Compare_VERSION,
				Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 0},
			}},
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
				Key: []byte(iv[0]), RangeEnd: []byte(iv[1]),
			}}}},
		})
		if err != nil {
			t.Fatalf("Txn over [%s, %s): %v", iv[0], iv[1], err)
		}
		if !resp.Succeeded {
			t.Fatalf("version = 0 over [%s, %s) did not hold", iv[0], iv[1])
		}
		if got := resp.Responses[0].GetResponseRange(); len(got.Kvs) != 0 || got.Count != 0 {
			t.Fatalf("Txn range over [%s, %s) = %d keys, count %d; want none", iv[0], iv[1], len(got.Kvs), got.Count)
		}
		r, err := s.kv.Range(ctx, &pb.RangeRequest{Key: []byte(iv[0]), RangeEnd: []byte(iv[1])})
		if err != nil || len(r.Kvs) != 0 || r.Count != 0 {
			t.Fatalf("Range over [%s, %s) = %v, %v; want no key", iv[0], iv[1], r, err)
		}
	}
}

// TestTxn_OpenEndedReadsThatFitAreAdmitted: reads to the end of the keyspace
// whose encoded command fits in one Raft entry are not refused, even though
// each carries the long open end.
func TestTxn_OpenEndedReadsThatFitAreAdmitted(t *testing.T) {
	s := newTxnStack(t)
	n := maxTxnCommandSize/(len(allKeysEnd)+1) - 1
	ops := make([]*pb.RequestOp, n)
	for i := range ops {
		ops[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
			Key: []byte("k"), RangeEnd: []byte{0},
		}}}
	}
	if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: ops}); err != nil {
		t.Fatalf("Txn of %d open-ended reads that fit one entry: %v", n, err)
	}
}

// TestTxnExceedsEntry: the admission bound counts the bytes the command
// carries and refuses exactly past one entry; many ops sharing one long end
// are refused without the count overflowing.
func TestTxnExceedsEntry(t *testing.T) {
	fits := make([]byte, maxTxnCommandSize-1)
	if txnExceedsEntry(nil, []service.Op{{Key: []byte("k"), Value: fits}}) {
		t.Fatal("a command of exactly one entry's bytes was refused")
	}
	if !txnExceedsEntry(nil, []service.Op{{Key: []byte("kk"), Value: fits}}) {
		t.Fatal("a command one byte over the entry was admitted")
	}
	if !txnExceedsEntry([]service.Compare{{Key: []byte("k"), RangeEnd: fits}, {Key: []byte("k"), RangeEnd: fits}}) {
		t.Fatal("two compares over the entry were admitted")
	}
	many := make([]service.Op, 1<<20)
	for i := range many {
		many[i] = service.Op{Type: service.OpRange, Key: []byte("k"), RangeEnd: allKeysEnd}
	}
	if !txnExceedsEntry(nil, many) {
		t.Fatalf("%d ops sharing the open end were admitted", len(many))
	}
}

// TestTxnExceedsEntry_NestedTransactions: the bytes a nested transaction
// carries, its compares and both branches at any depth, spend the same budget
// as the ops beside it.
func TestTxnExceedsEntry_NestedTransactions(t *testing.T) {
	half := make([]byte, maxTxnCommandSize/2)
	nest := func(txn service.TxnOp) service.Op { return service.Op{Type: service.OpTxn, Txn: &txn} }
	put := service.Op{Type: service.OpPut, Value: half}
	cmp := service.Compare{Value: half}
	over := service.Compare{Key: []byte("k"), Value: half}
	for name, tc := range map[string]struct {
		compares []service.Compare
		ops      []service.Op
		want     bool
	}{
		"one entry exactly":      {ops: []service.Op{put, nest(service.TxnOp{Success: []service.Op{put}})}},
		"nested compares":        {ops: []service.Op{nest(service.TxnOp{Compares: []service.Compare{cmp, over}})}, want: true},
		"beside the outer op":    {ops: []service.Op{put, nest(service.TxnOp{Failure: []service.Op{put, {Key: []byte("k")}}})}, want: true},
		"beside the outer guard": {compares: []service.Compare{over}, ops: []service.Op{nest(service.TxnOp{Success: []service.Op{put}})}, want: true},
		"both nested branches":   {ops: []service.Op{nest(service.TxnOp{Success: []service.Op{put}, Failure: []service.Op{put, {Key: []byte("k")}}})}, want: true},
		"two transactions deep":  {ops: []service.Op{put, nest(service.TxnOp{Success: []service.Op{nest(service.TxnOp{Compares: []service.Compare{over}})}})}, want: true},
	} {
		if got := txnExceedsEntry(tc.compares, tc.ops); got != tc.want {
			t.Errorf("%s: txnExceedsEntry = %v, want %v", name, got, tc.want)
		}
	}
}
