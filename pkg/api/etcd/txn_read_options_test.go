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
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTxn_ReadOptionsSentAndFallBack pins that a Txn range sends its limit
// and keys_only with the service op, and that on a cluster which has not
// activated them (the service refuses before proposing) the Txn goes again
// with the whole bounded range read and shaped here.
func TestTxn_ReadOptionsSentAndFallBack(t *testing.T) {
	var calls [][]service.Op
	tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
		calls = append(calls, success)
		if len(calls) == 1 {
			return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions}
		}
		kvs := []*kv.KeyValue{
			{Key: []byte("a"), Value: []byte("1"), ModRevision: 2},
			{Key: []byte("b"), Value: []byte("2"), ModRevision: 3},
			{Key: []byte("c"), Value: []byte("3"), ModRevision: 4},
		}
		return &service.TransactionResponse{Succeeded: true, Revision: 4, Responses: []service.OpResponse{
			{Kvs: kvs, Count: 3},
		}}, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	resp, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("y"), Limit: 2, KeysOnly: true}),
	}})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("Execute ran %d times, want 2 (shaped, then legacy)", len(calls))
	}
	shaped, legacy := calls[0], calls[1]
	if op := shaped[0]; string(op.RangeEnd) != "y" || op.OpenEnd || op.Limit != 2 || !op.KeysOnly || op.CountOnly {
		t.Fatalf("shaped range = %+v, want limit 2 and keys only", op)
	}
	for i, op := range legacy {
		if op.Limit != 0 || op.KeysOnly || op.CountOnly || op.OpenEnd {
			t.Fatalf("legacy op %d = %+v, want no read options", i, op)
		}
	}
	r0 := resp.Responses[0].GetResponseRange()
	if len(r0.Kvs) != 2 || r0.Count != 3 || !r0.More || len(r0.Kvs[0].Value) != 0 {
		t.Fatalf("fallback limit 2 keys only = %d kvs count %d more %v", len(r0.Kvs), r0.Count, r0.More)
	}
}

// readOptionsInactiveTx refuses, before proposing, a transaction with a
// count-only op, as the service of a cluster that has not activated the read
// options does, and runs any other on the store.
type readOptionsInactiveTx struct{ service.TransactionServicer }

func (tx readOptionsInactiveTx) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	for _, op := range append(append([]service.Op(nil), success...), failure...) {
		if op.CountOnly {
			return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions}
		}
	}
	return tx.TransactionServicer.Execute(ctx, compares, success, failure)
}

// TestTxn_CountOnlyBeforeReadOptionsIsRetryable pins that a bounded
// count-only range over values past the reply bound, on a cluster that has
// not activated the read options, answers Unavailable, retryable, rather
// than being refused for the size of values it never answers; nothing of
// the Txn is written.
func TestTxn_CountOnlyBeforeReadOptionsIsRetryable(t *testing.T) {
	s := newTxnStack(t)
	big := strings.Repeat("x", 1<<20)
	for i := 0; i < 5; i++ {
		s.put(t, fmt.Sprintf("c/%d", i), big)
	}
	s.kv.txSvc = readOptionsInactiveTx{s.kv.txSvc}
	_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("c/"), RangeEnd: []byte("c0"), CountOnly: true}),
		putOp("written", "v"),
	}})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Txn error = %v, want Unavailable", err)
	}
	if kvs := s.get(t, "written").Kvs; len(kvs) != 0 {
		t.Fatalf("written = %+v, want nothing written", kvs)
	}
}

// TestTxn_OpenEndBeforeReadOptionsIsRetryable pins that an op only the read
// options carry (an open range end on a range or a delete-range, or a
// delete-range overlapping the SQLite keyspace) on a cluster which has not
// activated them answers Unavailable, retryable, and is never sent narrowed
// to a bound that would miss keys above it: the shaped attempt is the only
// one proposed.
func TestTxn_OpenEndBeforeReadOptionsIsRetryable(t *testing.T) {
	for name, op := range map[string]*pb.RequestOp{
		"open range":          rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte{0}}),
		"all keys count":      rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, CountOnly: true}),
		"open delete":         deleteOp(&pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte{0}}),
		"delete over sqlite/": deleteOp(&pb.DeleteRangeRequest{Key: []byte("s"), RangeEnd: []byte("t")}),
	} {
		t.Run(name, func(t *testing.T) {
			var calls [][]service.Op
			tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
				calls = append(calls, success)
				return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxnReadOptions}
			}}
			s := newTestKVServer(&mockMVCCKVServicer{}, tx)
			_, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{op}})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Txn error = %v, want Unavailable", err)
			}
			if len(calls) != 1 {
				t.Fatalf("Execute ran %d times, want 1 (the shaped attempt only)", len(calls))
			}
			if o := calls[0][0]; !o.OpenEnd && !o.ExcludeSQLite {
				t.Fatalf("shaped op = %+v, want an open end or the SQLite exclusion", o)
			}
		})
	}
}

// TestTxn_ExecuteFailureIsInternal pins that a service error with no etcd
// meaning (not a lease, reply size or revision error) answers Internal.
func TestTxn_ExecuteFailureIsInternal(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		return nil, errors.New("disk on fire")
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a")}),
	}})
	if status.Code(err) != codes.Internal {
		t.Fatalf("Txn error = %v, want Internal", err)
	}
}

// TestTxn_SingleKeyGetWithoutCountCountsItsKeys pins that a single-key read
// answered without a count (an OpGet) reports the keys it found as its count.
func TestTxn_SingleKeyGetWithoutCountCountsItsKeys(t *testing.T) {
	var ops []service.Op
	tx := &mockTransactionServicer{executeFn: func(_ context.Context, _ []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
		ops = success
		return &service.TransactionResponse{Succeeded: true, Revision: 2, Responses: []service.OpResponse{
			{Kvs: []*kv.KeyValue{{Key: []byte("a"), Value: []byte("1"), ModRevision: 2}}},
		}}, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	resp, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a")}),
	}})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if len(ops) != 1 || ops[0].Type != service.OpGet {
		t.Fatalf("ops = %+v, want one OpGet", ops)
	}
	if r := resp.Responses[0].GetResponseRange(); r.Count != 1 || len(r.Kvs) != 1 || r.More {
		t.Fatalf("range = count %d, %d kvs, more %v; want count 1, 1 kv", r.Count, len(r.Kvs), r.More)
	}
}

// TestTxn_OpenRangeEndReachesPastAllKeysEnd pins that a Txn range or
// delete-range with range_end "\x00" covers every key from its key on, a key
// sorting above allKeysEnd included, as etcd's does.
func TestTxn_OpenRangeEndReachesPastAllKeysEnd(t *testing.T) {
	s := newTxnStack(t)
	high := "\xff\xff\xff\xff\xff\xff\xff\xff\x01"
	s.put(t, "a", "1")
	s.put(t, "b", "2")
	s.put(t, high, "h")

	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte{0}}),
		rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, CountOnly: true}),
		rangeOp(&pb.RangeRequest{Key: []byte("b"), RangeEnd: []byte{0}, Limit: 1}),
	}})
	if r := resp.Responses[0].GetResponseRange(); len(r.Kvs) != 3 || r.Count != 3 || string(r.Kvs[2].Key) != high {
		t.Fatalf("open range from a = %d kvs count %d, want a, b and the key past allKeysEnd", len(r.Kvs), r.Count)
	}
	if r := resp.Responses[1].GetResponseRange(); r.Count != 3 {
		t.Fatalf("all-keys count = %d, want 3", r.Count)
	}
	if r := resp.Responses[2].GetResponseRange(); len(r.Kvs) != 1 || string(r.Kvs[0].Key) != "b" || r.Count != 2 || !r.More {
		t.Fatalf("open range from b limit 1 = %d kvs count %d more %v, want [b] count 2 more", len(r.Kvs), r.Count, r.More)
	}

	del := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("b"), RangeEnd: []byte{0}, PrevKv: true}),
	}})
	if d := del.Responses[0].GetResponseDeleteRange(); d.Deleted != 2 || len(d.PrevKvs) != 2 {
		t.Fatalf("open delete from b = %d deleted, %d prev kvs; want 2 and 2", d.Deleted, len(d.PrevKvs))
	}
	if got := s.get(t, high); len(got.Kvs) != 0 {
		t.Fatal("open delete kept the key past allKeysEnd")
	}
	if got := s.get(t, "a"); len(got.Kvs) != 1 {
		t.Fatal("open delete from b removed a")
	}
}
