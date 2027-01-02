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
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// executeCounter counts the transactions that reach the transaction service.
type executeCounter struct {
	service.TransactionServicer
	calls int
}

func (c *executeCounter) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	c.calls++
	return c.TransactionServicer.Execute(ctx, compares, success, failure)
}

func txnOp(req *pb.TxnRequest) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: req}}
}

// nestedAt returns a transaction holding inner depth transactions deep, in
// the success and the failure branch by turns.
func nestedAt(depth int, inner *pb.TxnRequest) *pb.TxnRequest {
	for i := range depth {
		ops := []*pb.RequestOp{txnOp(inner)}
		if i%2 == 0 {
			inner = &pb.TxnRequest{Success: ops}
		} else {
			inner = &pb.TxnRequest{Failure: ops}
		}
	}
	return inner
}

// openCompares are n compares to the end of the keyspace: a few bytes each in
// the request, the longest client key each in the transaction command.
func openCompares(n int) []*pb.Compare {
	out := make([]*pb.Compare, n)
	for i := range out {
		out[i] = versionCmp("k", pb.Compare_EQUAL, 0)
		out[i].RangeEnd = []byte{0}
	}
	return out
}

// TestTxn_NestedOverSizeIsRefusedBeforeExecute: a transaction whose nested
// transactions take it past one Raft entry is refused with etcd's
// request-too-large status at every depth the listener accepts, whether its
// compares, its writes or its reads do, and never reaches the transaction
// service.
func TestTxn_NestedOverSizeIsRefusedBeforeExecute(t *testing.T) {
	half := string(make([]byte, maxTxnCommandSize/2))
	longEnd := bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength)
	ranges := make([]*pb.RequestOp, maxTxnOps)
	for i := range ranges {
		ranges[i] = rangeOp(&pb.RangeRequest{Key: []byte("k"), RangeEnd: longEnd})
	}
	inner := []struct {
		name string
		req  *pb.TxnRequest
	}{
		{"compares", &pb.TxnRequest{Compare: openCompares(maxTxnOps)}},
		{"puts", &pb.TxnRequest{Success: []*pb.RequestOp{putOp("a", half), putOp("b", half)}}},
		{"ranges of both branches", &pb.TxnRequest{Success: ranges[:maxTxnOps/2], Failure: ranges}},
	}
	for _, depth := range []int{1, 2, protocol.MaxTxnDepth - 1} {
		for _, tc := range inner {
			t.Run(fmt.Sprintf("%s at depth %d", tc.name, depth), func(t *testing.T) {
				s := newTxnStack(t)
				exec := &executeCounter{TransactionServicer: s.kv.txSvc}
				s.kv.txSvc = exec
				_, err := s.kv.Txn(context.Background(), nestedAt(depth, tc.req))
				if !errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) {
					t.Errorf("err = %v, want %v", err, rpctypes.ErrGRPCRequestTooLarge)
				}
				if exec.calls != 0 {
					t.Errorf("Execute was called %d times, want 0", exec.calls)
				}
			})
		}
	}
}

// TestTxn_NestedSizesAddUp: nested transactions that each fit are refused
// when they do not fit together.
func TestTxn_NestedSizesAddUp(t *testing.T) {
	s := newTxnStack(t)
	exec := &executeCounter{TransactionServicer: s.kv.txSvc}
	s.kv.txSvc = exec
	part := func() *pb.RequestOp { return txnOp(&pb.TxnRequest{Compare: openCompares(maxTxnOps / 2)}) }
	if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{part()}}); err != nil {
		t.Fatalf("one nested transaction: %v", err)
	}
	exec.calls = 0
	_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{part()}, Failure: []*pb.RequestOp{part()}})
	if !errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) || exec.calls != 0 {
		t.Fatalf("two nested transactions: err = %v with %d executions, want %v and none", err, exec.calls, rpctypes.ErrGRPCRequestTooLarge)
	}
}

// TestTxn_DeepestNestedTxnRuns: a transaction under the limit at the deepest
// level the listener accepts runs and answers at every level.
func TestTxn_DeepestNestedTxnRuns(t *testing.T) {
	s := newTxnStack(t)
	req := &pb.TxnRequest{
		Compare: openCompares(1),
		Success: []*pb.RequestOp{putOp("deep", "v")},
	}
	for range protocol.MaxTxnDepth - 1 {
		req = &pb.TxnRequest{Success: []*pb.RequestOp{txnOp(req)}}
	}
	resp := s.txn(t, req)
	for range protocol.MaxTxnDepth - 1 {
		if !resp.Succeeded || len(resp.Responses) != 1 {
			t.Fatalf("txn = %+v, want success with one response", resp)
		}
		resp = resp.Responses[0].GetResponseTxn()
	}
	if !resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponsePut() == nil {
		t.Fatalf("deepest txn = %+v, want its put", resp)
	}
	if kvs := s.get(t, "deep").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "v" {
		t.Fatalf("deep = %+v, want v", kvs)
	}
}
