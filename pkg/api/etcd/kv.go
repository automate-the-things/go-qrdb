//go:build qrdb_etcd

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
	"sort"

	quicraftproto "github.com/jeremyhahn/go-quicraft/pkg/proto"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	kv "github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// kvServer implements etcdserverpb.KVServer by delegating to qrdb's
// MVCC and transaction service layers.
type kvServer struct {
	pb.UnimplementedKVServer
	mvccSvc   service.MVCCKVServicer
	txSvc     service.TransactionServicer
	clusterID uint64
	memberID  uint64
}

// keyFloor is the lowest key a client can write through this listener, the
// floor etcdRangeBounds starts a range at. It is read from the resolved
// database service before anything is proposed: clientKeysStart where the
// store keeps the 0x00 namespace for its own records, allKeysStart where it
// accepts a client key there. A request is therefore one proposal, never a
// refusal and a retry.
func (s *kvServer) keyFloor() []byte {
	if service.ReservesZeroNamespace(s.mvccSvc) {
		return clientKeysStart
	}
	return allKeysStart
}

// Range handles etcd Range (get/list/scan) requests.
func (s *kvServer) Range(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if len(req.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	// One read answers keys, count and the header revision together, as
	// etcd's does. Count is every key in the range at the read's revision,
	// and more needs to know whether a key lies past the limit after the
	// revision bounds are applied. A limited range reads its page
	// (service.WithPage): the store answers the count, the page and the key
	// past it from the keys' metadata and loads the page's values alone. A
	// store that does not page answers the whole range, and the bounds and
	// limit below cut the same page from it.
	start, end, none := rangeBounds(req.Key, req.RangeEnd, s.keyFloor())
	if none {
		return s.emptyRange(ctx, req)
	}
	opts := rangeOptions(req)

	var (
		kvs   []*service.KeyValue
		count int64
		rev   int64
		err   error
	)
	if req.Serializable {
		// A serializable range is answered by the local replica, without
		// a round of consensus.
		kvs, count, rev, err = s.mvccSvc.RangeWithConsistency(ctx, start, end,
			consistency.ReadOptions{Consistency: consistency.Eventual}, opts...)
	} else {
		kvs, count, rev, err = s.mvccSvc.Range(ctx, start, end, opts...)
	}
	if err != nil {
		return nil, revisionStatus("range", err)
	}
	if req.Revision > rev {
		return nil, rpctypes.ErrGRPCFutureRev
	}

	resp := &pb.RangeResponse{
		Header: responseHeader(s.clusterID, s.memberID, rev, 0),
		Count:  count,
	}
	if req.CountOnly {
		return resp, nil
	}

	kvs = pruneByRevisionBounds(kvs, req)
	if req.Limit > 0 && int64(len(kvs)) > req.Limit {
		kvs = kvs[:req.Limit]
		resp.More = true
	}
	resp.Kvs = kvsToEtcd(kvs)
	if req.KeysOnly {
		for _, kv := range resp.Kvs {
			kv.Value = nil
		}
	}
	return resp, nil
}

// rangeBounds is etcdRangeBounds for Range, which reads through the MVCC
// service. An empty range_end is the single key, sent as [key, key+"\x00"): a
// nil end means the single key to the store but every key to the end of the
// namespace to a namespaced service, so the explicit successor is the one
// bound both read as exactly one key. none is a range wholly below floor,
// which holds no key a client can write.
func rangeBounds(key, rangeEnd, floor []byte) (start, end []byte, none bool) {
	start, end, none = etcdRangeBounds(key, rangeEnd, floor)
	if !none && end == nil {
		end = append(bytes.Clone(key), 0)
	}
	return start, end, none
}

// emptyRange answers a Range over the empty intersection (see
// etcdRangeBounds): no key, at the store's current revision.
func (s *kvServer) emptyRange(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	rev, err := s.mvccSvc.CurrentRevision(ctx)
	if err != nil {
		return nil, revisionStatus("range", err)
	}
	if req.Revision > rev {
		return nil, rpctypes.ErrGRPCFutureRev
	}
	return &pb.RangeResponse{Header: responseHeader(s.clusterID, s.memberID, rev, 0)}, nil
}

// rangeUpperBound is the end of a range with no upper key: allKeysEnd, which
// sorts above every key the protocol admits, a key of 0xff bytes included.
func rangeUpperBound() []byte {
	return bytes.Clone(allKeysEnd)
}

// rangeOptions are the store options of an etcd range: its revision, count-
// and keys-only, and its sort. No limit: the limit is applied after the
// revision bounds, so count and more are etcd's. The sort is always given,
// because etcd answers in ascending key order when none is asked for, and a
// sort target other than the key with no order sorts ascending.
func rangeOptions(req *pb.RangeRequest) []service.RangeOption {
	var opts []service.RangeOption
	if req.Revision > 0 {
		opts = append(opts, service.WithRevision(req.Revision))
	}
	if req.CountOnly {
		opts = append(opts, service.WithCountOnly())
	}
	// A sort by value needs the values: the store clears them under
	// keys-only before it sorts, so Range clears them after the sort and
	// the limit instead.
	if req.KeysOnly && req.SortTarget != pb.RangeRequest_VALUE {
		opts = append(opts, service.WithKeysOnly())
	}
	order, target := rangeSort(req.SortOrder, req.SortTarget)
	opts = append(opts, func(o *service.RangeOptions) {
		o.SortOrder = order
		o.SortTarget = target
	})
	// A limited range asks the store for its page alone: count, more, the
	// revision bounds and the sort come from the keys' metadata, and only
	// the page's values are loaded (etcd-range-page-memory).
	if req.Limit > 0 && !req.CountOnly {
		opts = append(opts, service.WithPage(service.RangePage{
			Limit:             req.Limit,
			MinModRevision:    req.MinModRevision,
			MaxModRevision:    req.MaxModRevision,
			MinCreateRevision: req.MinCreateRevision,
			MaxCreateRevision: req.MaxCreateRevision,
		}))
	}
	return opts
}

// rangeSort maps etcd's sort order and target onto the store's.
func rangeSort(order pb.RangeRequest_SortOrder, target pb.RangeRequest_SortTarget) (service.SortOrder, service.SortTarget) {
	var t service.SortTarget
	switch target {
	case pb.RangeRequest_VERSION:
		t = service.SortByVersion
	case pb.RangeRequest_CREATE:
		t = service.SortByCreateRevision
	case pb.RangeRequest_MOD:
		t = service.SortByModRevision
	case pb.RangeRequest_VALUE:
		t = service.SortByValue
	default:
		t = service.SortByKey
	}
	if order == pb.RangeRequest_DESCEND {
		return service.SortDescend, t
	}
	return service.SortAscend, t
}

// pruneByRevisionBounds drops the keys outside the request's minimum and
// maximum mod-revision and create-revision bounds; a zero bound is unset.
func pruneByRevisionBounds(kvs []*service.KeyValue, req *pb.RangeRequest) []*service.KeyValue {
	if req.MinModRevision == 0 && req.MaxModRevision == 0 &&
		req.MinCreateRevision == 0 && req.MaxCreateRevision == 0 {
		return kvs
	}
	kept := kvs[:0:0]
	for _, kv := range kvs {
		if req.MinModRevision != 0 && kv.ModRevision < req.MinModRevision {
			continue
		}
		if req.MaxModRevision != 0 && kv.ModRevision > req.MaxModRevision {
			continue
		}
		if req.MinCreateRevision != 0 && kv.CreateRevision < req.MinCreateRevision {
			continue
		}
		if req.MaxCreateRevision != 0 && kv.CreateRevision > req.MaxCreateRevision {
			continue
		}
		kept = append(kept, kv)
	}
	return kept
}

// RangeStream answers Unimplemented: the listener serves a long range by
// paging Range with limit and more, and an etcd client that gets
// Unimplemented from RangeStream falls back to exactly that.
func (s *kvServer) RangeStream(*pb.RangeRequest, grpc.ServerStreamingServer[pb.RangeStreamResponse]) error {
	return status.Error(codes.Unimplemented, "etcd: RangeStream is not served; page with Range limit and more")
}

// Put handles etcd Put requests.
func (s *kvServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if len(req.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	if req.IgnoreValue && len(req.Value) != 0 {
		return nil, rpctypes.ErrGRPCValueProvided
	}
	if req.IgnoreLease && req.Lease != 0 {
		return nil, rpctypes.ErrGRPCLeaseProvided
	}
	// An etcd put answers with the write's revision; a store without
	// revision history has none, and answering revision 0 would tell the
	// client its write is older than every other.
	if !keepsRevisionHistory(s.mvccSvc) {
		return nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	if s.txSvc == nil {
		// A server built without a transaction service still serves a
		// plain put: one MVCC write, at one revision. Keeping the current
		// value or lease needs the compare only a transaction gives.
		if req.IgnoreValue || req.IgnoreLease {
			return nil, status.Error(codes.Unimplemented, "put: ignore_value and ignore_lease need transactions, which are not available")
		}
		return s.putMVCC(ctx, req)
	}
	if !req.IgnoreValue && !req.IgnoreLease {
		resp, _, err := s.putTxn(ctx, req, nil)
		return resp, err
	}
	// ignore_value and ignore_lease keep the key's current value or lease.
	// The current key is read, then written under a compare that its
	// mod_revision is unchanged, so the value or lease kept is the one the
	// write replaces; a write in between fails the compare and the put is
	// tried again.
	for attempt := 0; attempt < putKeepRetries; attempt++ {
		cur, err := s.mvccSvc.GetRevision(ctx, string(req.Key))
		if err != nil {
			var notFound interface{ KeyNotFound() string }
			if errors.As(err, &notFound) {
				return nil, rpctypes.ErrGRPCKeyNotFound
			}
			return nil, revisionStatus("put", err)
		}
		put := &pb.PutRequest{Key: req.Key, Value: req.Value, Lease: req.Lease, PrevKv: req.PrevKv}
		if req.IgnoreValue {
			put.Value = cur.Value
		}
		if req.IgnoreLease {
			put.Lease = cur.LeaseID
		}
		unchanged := &pb.Compare{
			Key: req.Key, Target: pb.Compare_MOD, Result: pb.Compare_EQUAL,
			TargetUnion: &pb.Compare_ModRevision{ModRevision: cur.ModRevision},
		}
		resp, ok, err := s.putTxn(ctx, put, unchanged)
		if err != nil || ok {
			return resp, err
		}
	}
	return nil, status.Errorf(codes.Aborted, "put: key %q changed on each of %d attempts", req.Key, putKeepRetries)
}

// putKeepRetries bounds the attempts of a put with ignore_value or
// ignore_lease whose key keeps changing between its read and its write.
const putKeepRetries = 16

// putTxn runs one put as a one-op transaction, guarded by cmp when it is not
// nil: the write and its prev_kv read are one entry at one revision, and the
// response header carries that revision. ok is false when cmp failed and
// nothing was written.
func (s *kvServer) putTxn(ctx context.Context, req *pb.PutRequest, cmp *pb.Compare) (*pb.PutResponse, bool, error) {
	txn := &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestPut{RequestPut: req}},
	}}
	if cmp != nil {
		txn.Compare = []*pb.Compare{cmp}
	}
	resp, err := s.Txn(ctx, txn)
	if err != nil {
		return nil, false, err
	}
	if !resp.Succeeded {
		return nil, false, nil
	}
	return resp.Responses[0].GetResponsePut(), true, nil
}

// putMVCC writes a plain put straight through the MVCC service, for a
// server that has no transaction service. prev_kv is read just before the
// write, so it is the key's previous entry unless another write lands in
// between.
func (s *kvServer) putMVCC(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	resp := &pb.PutResponse{}
	if req.PrevKv {
		cur, err := s.mvccSvc.GetRevision(ctx, string(req.Key))
		if err == nil {
			resp.PrevKv = kvToEtcd(cur)
		} else {
			var notFound interface{ KeyNotFound() string }
			if !errors.As(err, &notFound) {
				return nil, revisionStatus("put", err)
			}
		}
	}
	written, err := s.mvccSvc.PutWithLease(ctx, string(req.Key), req.Value, req.Lease)
	if err != nil {
		return nil, revisionStatus("put", err)
	}
	resp.Header = responseHeader(s.clusterID, s.memberID, written.ModRevision, 0)
	return resp, nil
}

// DeleteRange handles etcd DeleteRange requests.
func (s *kvServer) DeleteRange(ctx context.Context, req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if len(req.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	if s.txSvc == nil {
		// Without a transaction service a single key is still deleted
		// through the MVCC service; a range in one entry needs a
		// transaction.
		if len(req.RangeEnd) != 0 {
			return nil, status.Error(codes.Unimplemented, "delete range: a key range needs transactions, which are not available")
		}
		return s.deleteMVCC(ctx, req)
	}
	// A delete is a one-op transaction: the engine deletes every live key in
	// the range in one entry at one revision and answers how many it
	// removed; an absent key writes nothing and answers 0. prev_kvs is a
	// read in that same entry.
	resp, err := s.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: req}},
	}})
	if err != nil {
		return nil, err
	}
	return resp.Responses[0].GetResponseDeleteRange(), nil
}

// deleteMVCC deletes one key straight through the MVCC service, for a
// server that has no transaction service. An absent key writes nothing and
// answers 0 deleted, as the transaction path does.
func (s *kvServer) deleteMVCC(ctx context.Context, req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	resp := &pb.DeleteRangeResponse{}
	cur, err := s.mvccSvc.GetRevision(ctx, string(req.Key))
	if err != nil {
		var notFound interface{ KeyNotFound() string }
		if !errors.As(err, &notFound) {
			return nil, revisionStatus("delete", err)
		}
	} else {
		if err := s.mvccSvc.Delete(ctx, string(req.Key)); err != nil {
			return nil, revisionStatus("delete", err)
		}
		resp.Deleted = 1
		if req.PrevKv {
			resp.PrevKvs = []*mvccpb.KeyValue{kvToEtcd(cur)}
		}
	}
	rev, err := s.mvccSvc.CurrentRevision(ctx)
	if err != nil {
		return nil, revisionStatus("delete", err)
	}
	resp.Header = responseHeader(s.clusterID, s.memberID, rev, 0)
	return resp, nil
}

// Txn handles etcd Txn (transaction) requests. The whole request is one
// proposal to the transaction service: the state machine evaluates every
// compare and applies the chosen branch at one revision, so no other write
// lands between a compare and the ops it guards, and the response header
// carries the revision the branch wrote at (or, for a branch that wrote
// nothing, the revision it read at). A compare on an absent key reads its
// version, create and mod revision as 0, and a value compare on it fails, as
// etcd's does.
//
// What the translation cannot carry is refused with Unimplemented, never run
// outside the transaction: a compare on a lease, a range op at a past
// revision, and a nested txn.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}
	floor := s.keyFloor()
	compares, holds, err := txnCompares(req.Compare, floor)
	if err != nil {
		return nil, err
	}
	success, err := txnBranch(req.Success, floor)
	if err != nil {
		return nil, err
	}
	failure, err := txnBranch(req.Failure, floor)
	if err != nil {
		return nil, err
	}
	// An etcd write answers with the revision it wrote at; a store without
	// revision history has none (see Put).
	if (success.writes || failure.writes) && !keepsRevisionHistory(s.mvccSvc) {
		return nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	if txnCommandSize(compares, success.ops, failure.ops) > maxTxnCommandSize {
		return nil, rpctypes.ErrGRPCRequestTooLarge
	}

	// A compare over the empty intersection is settled here (see
	// txnCompares). One that fails decides the transaction: the failure
	// branch runs alone, as the one proposal, and the response says the
	// compares did not hold.
	var resp *service.TransactionResponse
	if holds {
		resp, err = s.txSvc.Execute(ctx, compares, success.ops, failure.ops)
	} else {
		resp, err = s.txSvc.Execute(ctx, nil, failure.ops, nil)
		if resp != nil {
			resp.Succeeded = false
		}
	}
	if err != nil {
		return nil, revisionStatus("txn", err)
	}
	executed := failure
	if resp.Succeeded {
		executed = success
	}
	header := responseHeader(s.clusterID, s.memberID, resp.Revision, 0)
	return &pb.TxnResponse{
		Header:    header,
		Succeeded: resp.Succeeded,
		Responses: executed.responses(resp, header),
	}, nil
}

// maxTxnCommandSize is the largest transaction the listener proposes: one
// Raft log entry (proto.MaxEntrySize) less a margin for the entry's own
// framing.
const maxTxnCommandSize = int(quicraftproto.MaxEntrySize) - 64<<10

// txnOverheadBytes bounds what the transaction command adds to a compare's
// or an op's keys and values: its type, target, result, revisions, lease and
// the length prefixes of its fields.
const txnOverheadBytes = 64

// txnCommandSize is the size the transaction command of compares and ops
// grows to once encoded, counted before anything is encoded, so an
// over-limit transaction is refused without its frames ever being built.
func txnCommandSize(compares []service.Compare, branches ...[]service.Op) int {
	n := 0
	for _, c := range compares {
		n += len(c.Key) + len(c.RangeEnd) + len(c.Value) + txnOverheadBytes
	}
	for _, ops := range branches {
		for _, op := range ops {
			n += len(op.Key) + len(op.RangeEnd) + len(op.Value) + txnOverheadBytes
		}
	}
	return n
}

// txnCompares translates etcd compares to the transaction service's. A
// compare's key and range_end address the keys etcdRangeBounds maps them to
// from floor, the keys a Range or a delete of the same key and range_end
// addresses; a compare over a range holds when every key in it satisfies it.
//
// A compare over the empty intersection (a range wholly below floor) reads
// as a compare on an absent key, as etcd reads a range holding no key: its
// version, create and mod revision are 0 and a value compare fails. It is
// settled here and never sent: one that holds is dropped, and holds is false
// when one fails.
func txnCompares(in []*pb.Compare, floor []byte) (out []service.Compare, holds bool, err error) {
	out = make([]service.Compare, 0, len(in))
	holds = true
	for _, c := range in {
		if len(c.Key) == 0 {
			return nil, false, status.Error(codes.InvalidArgument, "txn compare: key is required")
		}
		key, end, none := etcdRangeBounds(c.Key, c.RangeEnd, floor)
		if none {
			ok, err := absentCompareHolds(c)
			if err != nil {
				return nil, false, err
			}
			holds = holds && ok
			continue
		}
		cmp := service.Compare{Key: key, RangeEnd: end}
		switch c.Target {
		case pb.Compare_VERSION:
			cmp.Target, cmp.Version = service.CompareVersion, c.GetVersion()
		case pb.Compare_CREATE:
			cmp.Target, cmp.CreateRevision = service.CompareCreateRevision, c.GetCreateRevision()
		case pb.Compare_MOD:
			cmp.Target, cmp.ModRevision = service.CompareModRevision, c.GetModRevision()
		case pb.Compare_VALUE:
			cmp.Target, cmp.Value = service.CompareValue, c.GetValue()
			// etcd fails a value compare on an absent key whatever its
			// result, where the service reads the absent value as empty:
			// the key must exist (create revision above 0) as well; over a
			// range, every key in it exists and the range is not empty.
			out = append(out, service.Compare{
				Key: key, RangeEnd: end, Target: service.CompareCreateRevision,
				Result: service.CompareGreater, CreateRevision: 0,
			})
		default:
			return nil, false, status.Errorf(codes.Unimplemented, "txn compare on target %s is not supported", c.Target)
		}
		switch c.Result {
		case pb.Compare_EQUAL:
			cmp.Result = service.CompareEqual
		case pb.Compare_GREATER:
			cmp.Result = service.CompareGreater
		case pb.Compare_LESS:
			cmp.Result = service.CompareLess
		case pb.Compare_NOT_EQUAL:
			cmp.Result = service.CompareNotEqual
		default:
			return nil, false, status.Errorf(codes.InvalidArgument, "txn compare: unknown result %s", c.Result)
		}
		out = append(out, cmp)
	}
	return out, holds, nil
}

// absentCompareHolds evaluates an etcd compare against an absent key, as
// etcd evaluates one over a range holding no key: a value compare fails, and
// the version, create and mod revision read 0. A target or result the
// service compares cannot carry is refused as txnCompares refuses it.
func absentCompareHolds(c *pb.Compare) (bool, error) {
	var want int64
	switch c.Target {
	case pb.Compare_VERSION:
		want = c.GetVersion()
	case pb.Compare_CREATE:
		want = c.GetCreateRevision()
	case pb.Compare_MOD:
		want = c.GetModRevision()
	case pb.Compare_VALUE:
		want = 0
	default:
		return false, status.Errorf(codes.Unimplemented, "txn compare on target %s is not supported", c.Target)
	}
	var holds bool
	switch c.Result {
	case pb.Compare_EQUAL:
		holds = want == 0
	case pb.Compare_GREATER:
		holds = 0 > want
	case pb.Compare_LESS:
		holds = 0 < want
	case pb.Compare_NOT_EQUAL:
		holds = want != 0
	default:
		return false, status.Errorf(codes.InvalidArgument, "txn compare: unknown result %s", c.Result)
	}
	return holds && c.Target != pb.Compare_VALUE, nil
}

// txnStep is one etcd op of a branch and where its answers are among the
// service ops the branch translates to: a range is one read; a put is a put,
// preceded by a get of its key when it asks for prev_kv; a delete-range is a
// ranged delete, preceded by a read of its range when it asks for prev_kv.
type txnStep struct {
	op *pb.RequestOp
	// read is the index of the service op whose answer is the step's read
	// (the range itself, or the prev_kv read), -1 for none.
	read int
	// write is the index of the step's put, -1 for a range or a delete.
	write int
	// deletes are the indexes of a delete step's deletes, one per part of
	// its range outside the SQLite key space (see sqliteFreeParts), and
	// prevReads those of its prev_kv reads of the same parts.
	deletes, prevReads []int
}

// txnPlan is one branch of an etcd Txn translated to service ops.
type txnPlan struct {
	ops    []service.Op
	steps  []txnStep
	writes bool
}

// txnBranch translates one branch of an etcd Txn.
func txnBranch(in []*pb.RequestOp, floor []byte) (*txnPlan, error) {
	if err := txnDuplicateKeys(in, floor); err != nil {
		return nil, err
	}
	p := &txnPlan{}
	for _, op := range in {
		step := txnStep{op: op, read: -1, write: -1}
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			r := o.RequestRange
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn range: key is required")
			}
			if r.Revision != 0 {
				return nil, status.Error(codes.Unimplemented, "txn range at a past revision is not supported")
			}
			// A range over the empty intersection reads nothing: the step
			// has no read and answers no key.
			if read, ok := txnReadOp(r.Key, r.RangeEnd, floor); ok {
				step.read = p.add(read)
			}
		case *pb.RequestOp_RequestPut:
			r := o.RequestPut
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn put: key is required")
			}
			// A put of a SQLite key is refused as sqlitevfs.GuardedMVCC
			// refuses it: only the SQLite VFS writes a database's pages.
			if err := sqlitevfs.RefuseKey(r.Key); err != nil {
				return nil, revisionStatus("txn put", err)
			}
			if r.PrevKv {
				read, _ := txnReadOp(r.Key, nil, floor)
				step.read = p.add(read)
			}
			step.write = p.add(service.Op{Type: service.OpPut, Key: r.Key, Value: r.Value, LeaseID: r.Lease})
			p.writes = true
		case *pb.RequestOp_RequestDeleteRange:
			r := o.RequestDeleteRange
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn delete: key is required")
			}
			// A single-key delete of a SQLite key is refused as
			// sqlitevfs.GuardedMVCC refuses its Delete.
			if len(r.RangeEnd) == 0 {
				if err := sqlitevfs.RefuseKey(r.Key); err != nil {
					return nil, revisionStatus("txn delete", err)
				}
			}
			start, end, none := etcdRangeBounds(r.Key, r.RangeEnd, floor)
			p.writes = true
			if none {
				// A delete over the empty intersection deletes nothing: the
				// step has no service op and answers 0 deleted.
				p.steps = append(p.steps, step)
				continue
			}
			single := end == nil
			if single {
				// One key is the range [key, key+"\x00"): a ranged delete
				// answers how many keys it removed and writes nothing for
				// an absent key, as etcd's delete does.
				end = append(append([]byte(nil), start...), 0)
			}
			// A ranged delete never removes a SQLite key: only the parts of
			// its range outside the SQLite key space are deleted, in the
			// same entry, and a range wholly inside it is refused.
			parts := [][2][]byte{{start, end}}
			if !single {
				var err error
				if parts, err = sqliteFreeParts(start, end); err != nil {
					return nil, revisionStatus("txn delete", err)
				}
			}
			for _, part := range parts {
				if r.PrevKv {
					read := service.Op{Type: service.OpRange, Key: part[0], RangeEnd: part[1]}
					if single {
						read, _ = txnReadOp(r.Key, nil, floor)
					}
					step.prevReads = append(step.prevReads, p.add(read))
				}
				step.deletes = append(step.deletes, p.add(service.Op{Type: service.OpDelete, Key: part[0], RangeEnd: part[1]}))
			}
			p.writes = true
		case *pb.RequestOp_RequestTxn:
			return nil, status.Error(codes.Unimplemented, "nested txn is not supported")
		default:
			return nil, status.Error(codes.Unimplemented, "unknown operation type")
		}
		p.steps = append(p.steps, step)
	}
	return p, nil
}

// txnDuplicateKeys refuses a branch that writes one key twice, as etcd does
// with its duplicate-key error: two puts of one key, or a put of a key a
// delete-range of the same branch covers. Both writes would land at the
// branch's one revision, where the MVCC record and the watch replay index of
// the key hold one entry, so the second would erase the first.
func txnDuplicateKeys(in []*pb.RequestOp, floor []byte) error {
	puts := make(map[string]struct{})
	var dels [][2][]byte
	for _, op := range in {
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestPut:
			k := string(o.RequestPut.Key)
			if _, ok := puts[k]; ok {
				return rpctypes.ErrGRPCDuplicateKey
			}
			puts[k] = struct{}{}
		case *pb.RequestOp_RequestDeleteRange:
			start, end, none := etcdRangeBounds(o.RequestDeleteRange.Key, o.RequestDeleteRange.RangeEnd, floor)
			if none {
				continue
			}
			if end == nil {
				end = append(bytes.Clone(start), 0)
			}
			dels = append(dels, [2][]byte{start, end})
		}
	}
	for k := range puts {
		for _, d := range dels {
			if bytes.Compare([]byte(k), d[0]) >= 0 && bytes.Compare([]byte(k), d[1]) < 0 {
				return rpctypes.ErrGRPCDuplicateKey
			}
		}
	}
	return nil
}

// add appends op and returns its index.
func (p *txnPlan) add(op service.Op) int {
	p.ops = append(p.ops, op)
	return len(p.ops) - 1
}

// responses builds the etcd answers of the executed branch from the service
// response: every op answers at the transaction's one revision.
func (p *txnPlan) responses(resp *service.TransactionResponse, header *pb.ResponseHeader) []*pb.ResponseOp {
	out := make([]*pb.ResponseOp, 0, len(p.steps))
	for _, step := range p.steps {
		var read service.OpResponse
		if step.read >= 0 {
			read = resp.Responses[step.read]
		}
		switch o := step.op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{
				ResponseRange: txnRangeResponse(o.RequestRange, read, header),
			}})
		case *pb.RequestOp_RequestPut:
			put := &pb.PutResponse{Header: header}
			if len(read.Kvs) > 0 {
				put.PrevKv = kvToEtcd(read.Kvs[0])
			}
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: put}})
		case *pb.RequestOp_RequestDeleteRange:
			del := &pb.DeleteRangeResponse{Header: header}
			for _, i := range step.deletes {
				del.Deleted += deletedCount(resp, i)
			}
			if o.RequestDeleteRange.PrevKv {
				// The prev_kvs of every read of the range, in key order as
				// etcd answers them.
				var prev []*kv.KeyValue
				for _, i := range step.prevReads {
					prev = append(prev, resp.Responses[i].Kvs...)
				}
				del.PrevKvs = kvsToEtcd(sortedByKey(prev))
			}
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: del}})
		}
	}
	return out
}

// txnRangeResponse answers an etcd range op from the read the transaction
// answered as the standalone Range answers it: the keys are sorted by the
// request's order and target, then the revision bounds drop the keys outside
// them, then the limit is applied, so a descending or bounded request gets
// the same first keys either way. count is every key the read found, as
// etcd's is.
func txnRangeResponse(req *pb.RangeRequest, read service.OpResponse, header *pb.ResponseHeader) *pb.RangeResponse {
	resp := &pb.RangeResponse{Header: header, Count: read.Count}
	if req.CountOnly {
		return resp
	}
	kvs := append([]*service.KeyValue(nil), read.Kvs...)
	order, target := rangeSort(req.SortOrder, req.SortTarget)
	sortKVs(kvs, order, target)
	kvs = pruneByRevisionBounds(kvs, req)
	if req.Limit > 0 && int64(len(kvs)) > req.Limit {
		kvs = kvs[:req.Limit]
		resp.More = true
	}
	resp.Kvs = kvsToEtcd(kvs)
	if req.KeysOnly {
		for _, kv := range resp.Kvs {
			kv.Value = nil
		}
	}
	return resp
}

// sortKVs sorts kvs in place by target in order, ties kept in key order, as
// the store sorts a standalone Range.
func sortKVs(kvs []*service.KeyValue, order service.SortOrder, target service.SortTarget) {
	cmp := func(a, b *service.KeyValue) int {
		switch target {
		case service.SortByVersion:
			return cmpInt64(a.Version, b.Version)
		case service.SortByCreateRevision:
			return cmpInt64(a.CreateRevision, b.CreateRevision)
		case service.SortByModRevision:
			return cmpInt64(a.ModRevision, b.ModRevision)
		case service.SortByValue:
			return bytes.Compare(a.Value, b.Value)
		default:
			return bytes.Compare(a.Key, b.Key)
		}
	}
	sort.SliceStable(kvs, func(i, j int) bool {
		if order == service.SortDescend {
			return cmp(kvs[j], kvs[i]) < 0
		}
		return cmp(kvs[i], kvs[j]) < 0
	})
}

// cmpInt64 compares a and b as bytes.Compare does.
func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// txnReadOp is the service read of an etcd key and range end: a get of one
// key when the range end is empty, else a range over etcdRangeBounds from
// floor. ok is false for a range over the empty intersection, which has no
// read.
func txnReadOp(key, rangeEnd, floor []byte) (op service.Op, ok bool) {
	start, end, none := etcdRangeBounds(key, rangeEnd, floor)
	switch {
	case none:
		return service.Op{}, false
	case end == nil:
		return service.Op{Type: service.OpGet, Key: start}, true
	}
	return service.Op{Type: service.OpRange, Key: start, RangeEnd: end}, true
}

// sqliteKeysStart and sqliteKeysEnd bound the SQLite key space
// [sqlite/, sqlite0): every key of the sqlitevfs layout (meta, pages, stage
// keys) sorts inside it.
var (
	sqliteKeysStart = []byte("sqlite/")
	sqliteKeysEnd   = []byte("sqlite0")
)

// sqliteFreeParts returns the parts of the range [start, end) outside the
// SQLite key space, in key order, so a ranged delete removes no SQLite key as
// sqlitevfs.GuardedMVCC refuses to delete one. A range wholly inside that
// space is refused with the *service.SQLiteKeyError the guard returns.
func sqliteFreeParts(start, end []byte) ([][2][]byte, error) {
	if bytes.Compare(start, sqliteKeysEnd) >= 0 || bytes.Compare(end, sqliteKeysStart) <= 0 {
		return [][2][]byte{{start, end}}, nil
	}
	var parts [][2][]byte
	if bytes.Compare(start, sqliteKeysStart) < 0 {
		parts = append(parts, [2][]byte{start, sqliteKeysStart})
	}
	if bytes.Compare(end, sqliteKeysEnd) > 0 {
		parts = append(parts, [2][]byte{sqliteKeysEnd, end})
	}
	if len(parts) == 0 {
		return nil, &service.SQLiteKeyError{Key: string(start)}
	}
	return parts, nil
}

// deletedCount is the number of keys the delete at index i of a transaction
// response removed. An etcd-txn entry (protocol.CmdFlagTxnExtended) answers it
// in Deleted and says so with DeletedCounted; an entry in the plain format
// answers it in Count.
func deletedCount(resp *service.TransactionResponse, i int) int64 {
	if resp.DeletedCounted {
		return resp.Responses[i].Deleted
	}
	return resp.Responses[i].Count
}

// Compact handles etcd Compact requests. The listener's MVCC service is its
// database's namespaced view, so this compacts that database's history and
// nothing else.
func (s *kvServer) Compact(ctx context.Context, req *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	if err := s.mvccSvc.Compact(ctx, req.Revision); err != nil {
		return nil, revisionStatus("compact", err)
	}

	return &pb.CompactionResponse{
		Header: responseHeader(s.clusterID, s.memberID, req.Revision, 0),
	}, nil
}

// keepsRevisionHistory reports whether svc's state machine keeps MVCC
// revision history. A service that does not say is taken at its word as
// the MVCC service it is typed as.
func keepsRevisionHistory(svc service.MVCCKVServicer) bool {
	if r, ok := svc.(service.RevisionHistoryReporter); ok {
		return r.KeepsRevisionHistory()
	}
	return true
}

// revisionStatus answers a revision refusal with etcd's own gRPC error, so an
// etcd client -- kube-apiserver's compactor and its watch-cache relist among
// them -- reads it exactly as it would from etcd: a revision at or below the
// database's compaction floor is rpctypes.ErrGRPCCompacted, and a compaction
// above the current revision rpctypes.ErrGRPCFutureRev. A compaction before
// the cluster activated the feature it needs (feature.NotActiveError) is
// codes.Unavailable: it clears once every node runs a supporting release, and
// the compactor retries Unavailable where it would give up on Internal. Any
// other failure keeps the listener's existing Internal answer, prefixed with
// op.
func revisionStatus(op string, err error) error {
	var compacted *service.RevisionCompactedError
	if errors.As(err, &compacted) {
		return rpctypes.ErrGRPCCompacted
	}
	var future *service.CompactRevisionFutureError
	if errors.As(err, &future) {
		return rpctypes.ErrGRPCFutureRev
	}
	// A missing or foreign lease is etcd's lease-not-found, which a client
	// recognises as rpctypes.ErrLeaseNotFound and renews or replaces.
	if isLeaseNotFound(err) {
		return rpctypes.ErrGRPCLeaseNotFound
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return status.Error(codes.Unavailable, op+": "+err.Error())
	}
	return status.Error(codes.Internal, op+": "+err.Error())
}
