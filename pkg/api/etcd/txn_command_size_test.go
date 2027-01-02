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
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// sizeSample is a transaction holding every compare and op whose size the
// count tells apart, in nested transactions of both branches.
func sizeSample() *pb.TxnRequest {
	valueRange := valueCmp("r/", pb.Compare_NOT_EQUAL, "value")
	valueRange.RangeEnd = []byte("r0")
	belowFloor := versionCmp("\x00", pb.Compare_EQUAL, 1)
	belowFloor.RangeEnd = []byte{1}
	prevPut := putOp("prev", "value")
	prevPut.GetRequestPut().PrevKv = true
	return &pb.TxnRequest{
		Compare: []*pb.Compare{versionCmp("outer", pb.Compare_EQUAL, 0)},
		Success: []*pb.RequestOp{
			putOp("a", "1"),
			txnOp(&pb.TxnRequest{
				Compare: append(openCompares(2), valueRange, belowFloor),
				Success: []*pb.RequestOp{
					prevPut,
					rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("c")}),
					rangeOp(&pb.RangeRequest{Key: []byte("one")}),
				},
				Failure: []*pb.RequestOp{
					txnOp(&pb.TxnRequest{
						Compare: []*pb.Compare{valueCmp("inner", pb.Compare_EQUAL, "v")},
						Failure: []*pb.RequestOp{deleteOp(&pb.DeleteRangeRequest{Key: []byte("d"), RangeEnd: []byte{0}})},
					}),
					txnOp(&pb.TxnRequest{}),
				},
			}),
		},
		Failure: []*pb.RequestOp{
			rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}),
			rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{1}}),
			txnOp(&pb.TxnRequest{Success: []*pb.RequestOp{deleteOp(&pb.DeleteRangeRequest{Key: []byte("e")})}}),
		},
	}
}

// flattened is req with every compare and op of its nested transactions in
// its own compares and success branch, each nested transaction left in place
// as an op that holds nothing.
func flattened(req *pb.TxnRequest) *pb.TxnRequest {
	flat := &pb.TxnRequest{}
	var add func(*pb.TxnRequest)
	add = func(r *pb.TxnRequest) {
		flat.Compare = append(flat.Compare, r.Compare...)
		for _, ops := range [][]*pb.RequestOp{r.Success, r.Failure} {
			for _, op := range ops {
				nested := op.GetRequestTxn()
				if nested == nil {
					flat.Success = append(flat.Success, op)
					continue
				}
				flat.Success = append(flat.Success, txnOp(&pb.TxnRequest{}))
				add(nested)
			}
		}
	}
	add(req)
	return flat
}

// plannedSize adds up the keys, range ends and values of translated compares
// and ops, nested transactions included, with txnOverheadBytes for each.
func plannedSize(compares []service.Compare, branches ...[]service.Op) int {
	n := 0
	for _, c := range compares {
		n += len(c.Key) + len(c.RangeEnd) + len(c.Value) + txnOverheadBytes
	}
	for _, ops := range branches {
		for _, op := range ops {
			n += len(op.Key) + len(op.RangeEnd) + len(op.Value) + txnOverheadBytes
			if op.Txn != nil {
				n += plannedSize(op.Txn.Compares, op.Txn.Success, op.Txn.Failure)
			}
		}
	}
	return n
}

// TestTxnCommandSize_NestedCountsAsFlat: a transaction counts the same as its
// compares and operations written flat, and no less than what the listener
// translates it to and proposes.
func TestTxnCommandSize_NestedCountsAsFlat(t *testing.T) {
	req := sizeSample()
	for _, floor := range [][]byte{clientKeysStart, allKeysStart} {
		got := txnCommandSize(req, floor)
		if flat := txnCommandSize(flattened(req), floor); got != flat {
			t.Errorf("floor %x: nested counts %d, flat %d", floor, got, flat)
		}
		compares, _, err := txnCompares(req.Compare, floor)
		if err != nil {
			t.Fatalf("txnCompares: %v", err)
		}
		success, err := txnBranch(req.Success, floor, true)
		if err != nil {
			t.Fatalf("success branch: %v", err)
		}
		failure, err := txnBranch(req.Failure, floor, true)
		if err != nil {
			t.Fatalf("failure branch: %v", err)
		}
		// neverHoldsCompare's key is the one byte the count leaves to its
		// overhead, for the sample's one compare below clientKeysStart.
		planned := plannedSize(compares, success.ops, failure.ops)
		if string(floor) == string(clientKeysStart) {
			planned -= len(neverHoldsCompare.Key)
		}
		if got != planned {
			t.Errorf("floor %x: counted %d, translated to %d", floor, got, planned)
		}
	}

	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := &proposalRecorder{LocalBackend: backend.NewLocalBackend(eng)}
	t.Cleanup(func() { _ = host.Close() })
	kv := &kvServer{mvccSvc: service.NewMVCCKVService(host, 1), txSvc: service.NewTransactionService(host, 1)}
	if _, err := kv.Txn(context.Background(), req); err != nil {
		t.Fatalf("Txn: %v", err)
	}
	host.lastTxn(t)
	if proposed, counted := len(host.cmds[len(host.cmds)-1]), txnCommandSize(req, kv.keyFloor()); proposed > counted {
		t.Errorf("proposed %d bytes, counted %d", proposed, counted)
	}
}

// errExecuted is what refusingExecutor answers.
var errExecuted = errors.New("executed")

// refusingExecutor fails every transaction that reaches it.
type refusingExecutor struct{ service.TransactionServicer }

func (refusingExecutor) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	return nil, errExecuted
}

// TestTxnCommandSize_LimitIsExact: a nested transaction of exactly the limit
// is executed and one a byte larger is refused.
func TestTxnCommandSize_LimitIsExact(t *testing.T) {
	s := newTxnStack(t)
	s.kv.txSvc = refusingExecutor{}
	sized := func(value int) *pb.TxnRequest {
		return nestedAt(2, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("k", string(make([]byte, value)))}})
	}
	fits := maxTxnCommandSize - txnCommandSize(sized(0), s.kv.keyFloor())
	if _, err := s.kv.Txn(context.Background(), sized(fits)); err == nil || errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) {
		t.Errorf("at the limit: err = %v, want the executor's", err)
	}
	if _, err := s.kv.Txn(context.Background(), sized(fits+1)); !errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) {
		t.Errorf("one byte over: err = %v, want %v", err, rpctypes.ErrGRPCRequestTooLarge)
	}
}

// TestTxnCommandSize_StopsAndCopiesNothing: the count of an over-limit
// request ends at the compare that passes the limit, does not descend below
// the depth the listener accepts, and refusing the request allocates nothing,
// however many nested transactions it holds.
func TestTxnCommandSize_StopsAndCopiesNothing(t *testing.T) {
	ops := make([]*pb.RequestOp, maxTxnOps)
	for i := range ops {
		ops[i] = txnOp(&pb.TxnRequest{Compare: openCompares(maxTxnOps)})
	}
	req := &pb.TxnRequest{Success: ops, Failure: ops}
	one := txnCompareSize(openCompares(1)[0], clientKeysStart)
	if n := txnCommandSize(req, clientKeysStart); n <= maxTxnCommandSize || n > maxTxnCommandSize+one {
		t.Errorf("counted %d, want the count to stop within %d of the limit %d", n, one, maxTxnCommandSize)
	}

	s := newTxnStack(t)
	ctx := context.Background()
	if allocs := testing.AllocsPerRun(10, func() {
		if _, err := s.kv.Txn(ctx, req); !errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) {
			t.Errorf("err = %v, want %v", err, rpctypes.ErrGRPCRequestTooLarge)
		}
	}); allocs != 0 {
		t.Errorf("refusing the request made %v allocations, want 0", allocs)
	}

	tooDeep := nestedAt(protocol.MaxTxnDepth, &pb.TxnRequest{Compare: openCompares(maxTxnOps)})
	if n, want := txnCommandSize(tooDeep, clientKeysStart), protocol.MaxTxnDepth*txnOverheadBytes; n != want {
		t.Errorf("a request nested too deep counts %d, want its accepted levels' %d", n, want)
	}
}
