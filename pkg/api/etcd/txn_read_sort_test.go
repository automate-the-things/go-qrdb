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
	"fmt"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTxnRequests_OrderedPageOverLargeValues pins that a page a standalone
// Range answers is answered inside a Txn too, whatever its whole range
// weighs: over values past the reply bound together, a limited or bounded
// read in any order, at any depth, equals Range's.
func TestTxnRequests_OrderedPageOverLargeValues(t *testing.T) {
	s := newTxnStack(t)
	big := strings.Repeat("x", 1<<20)
	var mid int64
	for i := range 5 {
		rev := s.put(t, fmt.Sprintf("c/%d", i), fmt.Sprintf("%d%s", (i*3)%5, big)).Header.Revision
		if i == 3 {
			mid = rev
		}
	}
	for name, r := range map[string]*pb.RangeRequest{
		"key descending":   {SortOrder: pb.RangeRequest_DESCEND, Limit: 1},
		"value":            {SortTarget: pb.RangeRequest_VALUE, Limit: 2},
		"mod descending":   {SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD, Limit: 2},
		"create":           {SortTarget: pb.RangeRequest_CREATE, Limit: 3},
		"version":          {SortTarget: pb.RangeRequest_VERSION, Limit: 1},
		"min mod":          {MinModRevision: mid},
		"max create limit": {MaxCreateRevision: mid, Limit: 1},
		"keys only":        {SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_VALUE, KeysOnly: true},
	} {
		r.Key, r.RangeEnd = []byte("c/"), []byte("c0")
		want, err := s.kv.Range(context.Background(), r)
		if err != nil {
			t.Fatalf("%s: Range: %v", name, err)
		}
		want.Header = nil
		resp := s.txn(t, &pb.TxnRequest{Success: ops(rangeOp(r), nestedOp(nil, nil))})
		inner := s.txn(t, &pb.TxnRequest{Success: ops(nestedOp(ops(rangeOp(r)), nil))})
		for where, got := range map[string]*pb.RangeResponse{
			"txn":    resp.Responses[0].GetResponseRange(),
			"nested": inner.Responses[0].GetResponseTxn().Responses[0].GetResponseRange(),
		} {
			got.Header = nil
			if !proto.Equal(got, want) {
				t.Fatalf("%s, %s: %d keys count %d more %v, want Range's %d keys count %d more %v",
					name, where, len(got.Kvs), got.Count, got.More, len(want.Kvs), want.Count, want.More)
			}
		}
	}
}

// inactiveGatesTx refuses, before proposing, a transaction whose reads need
// one of the features in off, as the service of a cluster that has not
// activated them does, and runs any other on the store.
type inactiveGatesTx struct {
	service.TransactionServicer
	off   map[feature.Feature]bool
	calls *int
}

func (tx inactiveGatesTx) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	*tx.calls++
	for _, op := range append(append([]service.Op(nil), success...), failure...) {
		sorted := op.SortOrder != service.SortNone || op.SortTarget != service.SortByKey ||
			op.MinModRevision != 0 || op.MaxModRevision != 0 || op.MinCreateRevision != 0 || op.MaxCreateRevision != 0
		for f, needed := range map[feature.Feature]bool{
			featuregate.EtcdTxnReadOptions: sorted || op.Limit != 0 || op.KeysOnly || op.CountOnly,
			featuregate.EtcdTxnReadSort:    sorted,
		} {
			if needed && tx.off[f] {
				return nil, &feature.NotActiveError{Feature: f}
			}
		}
	}
	return tx.TransactionServicer.Execute(ctx, compares, success, failure)
}

// TestTxnRequests_SortBeforeItsGateFallsBack pins that on a cluster which has
// not activated the sorted reads a Txn's sorted or bounded range is read
// whole and shaped here, answering the same page, while a plain limit beside
// it is still sent; and that the same holds without any read option.
func TestTxnRequests_SortBeforeItsGateFallsBack(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "s/a", "2")
	rev := s.put(t, "s/b", "3").Header.Revision
	s.put(t, "s/c", "1")
	rng := func(r *pb.RangeRequest) *pb.RequestOp {
		r.Key, r.RangeEnd = []byte("s/"), []byte("s0")
		return rangeOp(r)
	}
	req := &pb.TxnRequest{Success: ops(
		rng(&pb.RangeRequest{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_VALUE, Limit: 2, KeysOnly: true}),
		rng(&pb.RangeRequest{MinModRevision: rev, Limit: 1}),
		rng(&pb.RangeRequest{Limit: 1}),
	)}
	want := s.txn(t, req)
	if k := want.Responses[0].GetResponseRange().Kvs; len(k) != 2 || string(k[0].Key) != "s/b" || string(k[1].Key) != "s/a" {
		t.Fatalf("by value descending = %v, want s/b and s/a", k)
	}
	direct := s.kv.txSvc
	for name, tc := range map[string]struct {
		off   map[feature.Feature]bool
		calls int
	}{
		"sort off":        {map[feature.Feature]bool{featuregate.EtcdTxnReadSort: true}, 2},
		"all options off": {map[feature.Feature]bool{featuregate.EtcdTxnReadSort: true, featuregate.EtcdTxnReadOptions: true}, 0},
	} {
		calls := 0
		s.kv.txSvc = inactiveGatesTx{TransactionServicer: direct, off: tc.off, calls: &calls}
		got := s.txn(t, req)
		if tc.calls != 0 && calls != tc.calls {
			t.Fatalf("%s: Execute ran %d times, want %d", name, calls, tc.calls)
		}
		for i := range want.Responses {
			g, w := got.Responses[i].GetResponseRange(), want.Responses[i].GetResponseRange()
			g.Header, w.Header = nil, nil
			if !proto.Equal(g, w) {
				t.Fatalf("%s: range %d = %v, want %v", name, i, g, w)
			}
		}
	}
}
