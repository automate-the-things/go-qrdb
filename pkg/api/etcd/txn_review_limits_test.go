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
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTxn_EtcdTxnInactiveFallsBack pins that a shaped Txn on a cluster which
// has not activated the extended transaction itself (the EtcdTxn gate, not
// only its read options) goes again unshaped instead of failing.
func TestTxn_EtcdTxnInactiveFallsBack(t *testing.T) {
	calls := 0
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		calls++
		if calls == 1 {
			return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxn}
		}
		return &service.TransactionResponse{Succeeded: true, Revision: 2, Responses: []service.OpResponse{{}}}, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z"), CountOnly: true}),
	}})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if calls != 2 {
		t.Fatalf("Execute ran %d times, want 2 (shaped, then unshaped)", calls)
	}
}

// TestTxn_EtcdTxnInactiveIsUnavailable pins that a Txn refused because the
// cluster has not activated the extended transaction (a rolling upgrade)
// answers Unavailable, which clients retry, not a revision error.
func TestTxn_EtcdTxnInactiveIsUnavailable(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxn}
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{putOp("a", "v")}})
	if st, _ := status.FromError(err); st.Code() != codes.Unavailable {
		t.Fatalf("Txn err = %v, want Unavailable", err)
	}
}

// TestTxn_TooManyOpsRefused pins etcd's per-branch op limit, checked before
// anything is planned.
func TestTxn_TooManyOpsRefused(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		t.Fatal("Execute ran for an oversized Txn")
		return nil, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	ops := make([]*pb.RequestOp, maxTxnOps+1)
	for i := range ops {
		ops[i] = putOp(fmt.Sprintf("k%03d", i), "v")
	}
	if _, err := s.Txn(context.Background(), &pb.TxnRequest{Success: ops}); !errors.Is(err, rpctypes.ErrGRPCTooManyOps) {
		t.Fatalf("Txn err = %v, want ErrGRPCTooManyOps", err)
	}
}

// A put keeping the stored value or lease is refused before anything is
// proposed. A range read asking for another order or a revision bound is
// sent whole, without its limit or keys_only, so txnRangeResponse sorts and
// bounds every key before it limits them, as Range does.
func TestTxn_UnsupportedOptionsRefusedBeforeProposing(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		t.Fatal("Execute ran for a Txn with an unsupported option")
		return nil, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	rng := func(r *pb.RangeRequest) *pb.RequestOp {
		r.Key, r.RangeEnd = []byte("a"), []byte("z")
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: r}}
	}
	put := func(r *pb.PutRequest) *pb.RequestOp {
		r.Key = []byte("k")
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: r}}
	}
	// A put keeping the stored value or lease is planned in the request's
	// own branches (txnKeepingCurrent), and refused in a nested txn.
	nested := func(op *pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: []*pb.RequestOp{op}}}}
	}
	for name, op := range map[string]*pb.RequestOp{
		"nested put ignore_value": nested(put(&pb.PutRequest{IgnoreValue: true})),
		"nested put ignore_lease": nested(put(&pb.PutRequest{IgnoreLease: true})),
	} {
		for _, branch := range []string{"success", "failure"} {
			req := &pb.TxnRequest{Success: []*pb.RequestOp{op}}
			if branch == "failure" {
				req = &pb.TxnRequest{Failure: []*pb.RequestOp{op}}
			}
			_, err := s.Txn(context.Background(), req)
			if status.Code(err) != codes.Unimplemented {
				t.Fatalf("%s in %s: err = %v, want Unimplemented", name, branch, err)
			}
		}
	}
	var sent []service.Op
	tx.executeFn = func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
		sent = success
		return &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{{}}}, nil
	}
	for name, tc := range map[string]struct {
		req   *pb.RangeRequest
		whole bool
	}{
		"range descending": {&pb.RangeRequest{SortOrder: pb.RangeRequest_DESCEND, Limit: 1, KeysOnly: true}, true},
		"range by mod":     {&pb.RangeRequest{SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_MOD, Limit: 1}, true},
		"range min_mod":    {&pb.RangeRequest{MinModRevision: 2, Limit: 1}, true},
		"range max_mod":    {&pb.RangeRequest{MaxModRevision: 2, Limit: 1}, true},
		"range min_create": {&pb.RangeRequest{MinCreateRevision: 2, Limit: 1}, true},
		"range max_create": {&pb.RangeRequest{MaxCreateRevision: 2, Limit: 1}, true},
		"range ascending":  {&pb.RangeRequest{SortOrder: pb.RangeRequest_ASCEND, Limit: 1, KeysOnly: true}, false},
	} {
		sent = nil
		if _, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{rng(tc.req)}}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(sent) != 1 {
			t.Fatalf("%s: sent %d ops, want 1", name, len(sent))
		}
		if whole := sent[0].Limit == 0 && !sent[0].KeysOnly; whole != tc.whole {
			t.Fatalf("%s: sent limit %d keys_only %v, want whole read %v", name, sent[0].Limit, sent[0].KeysOnly, tc.whole)
		}
	}
}

// TestRefuseDuplicateTxnKeys_MergedIntervals pins the interval check across
// overlapping, adjacent and open delete ranges.
func TestRefuseDuplicateTxnKeys_MergedIntervals(t *testing.T) {
	r := func(a, b string) [2][]byte {
		if b == "" {
			return [2][]byte{[]byte(a), nil}
		}
		return [2][]byte{[]byte(a), []byte(b)}
	}
	dels := [][2][]byte{r("m", "p"), r("c", "f"), r("e", "h"), r("x", "")}
	for key, dup := range map[string]bool{
		"b": false, "c": true, "g": true, "h": false, "n": true, "p": false, "w": false, "x": true, "zz": true,
	} {
		err := refuseDuplicateTxnKeys([][]byte{[]byte(key)}, dels)
		if got := errors.Is(err, rpctypes.ErrGRPCDuplicateKey); got != dup {
			t.Errorf("put %q: duplicate = %v, want %v", key, got, dup)
		}
	}
	if err := refuseDuplicateTxnKeys([][]byte{[]byte("a"), []byte("a")}, nil); !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
		t.Errorf("double put err = %v", err)
	}
}
