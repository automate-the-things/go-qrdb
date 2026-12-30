//go:build qrdb_etcd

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

package etcd

import (
	"bytes"
	"context"
	"errors"
	"sort"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftproto "github.com/jeremyhahn/go-quicraft/pkg/proto"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// kvServer implements etcdserverpb.KVServer by delegating to qrdb's
// MVCC and transaction service layers. Every write is one transaction, so
// both services are required: Server.Start refuses an MVCC service without a
// transaction service.
type kvServer struct {
	pb.UnimplementedKVServer
	mvccSvc   service.MVCCKVServicer
	txSvc     service.TransactionServicer
	clusterID uint64
	memberID  uint64
	// floor is the key floor resolved when the listener was wired
	// (resolveKeyFloor); nil resolves it from mvccSvc on each request.
	floor []byte
}

// keyFloor is the lowest key a client can write through this listener, the
// floor etcdRangeBounds starts a range at: the floor resolved when the
// listener was wired, before anything is proposed, so a request is one
// proposal, never a refusal and a retry.
func (s *kvServer) keyFloor() []byte {
	if s.floor != nil {
		return s.floor
	}
	return resolveKeyFloor(s.mvccSvc)
}

// resolveKeyFloor is the key floor of the database service svc:
// clientKeysStart where the store behind it reports that it keeps the 0x00
// namespace for its own records, allKeysStart otherwise. A service that does
// not report (a decorator that does not forward
// service.ZeroNamespaceReporter) gets allKeysStart: a range from it names
// every key a client can write, so none is skipped, and a store that keeps
// the 0x00 namespace refuses the range rather than answer part of it.
func resolveKeyFloor(svc service.MVCCKVServicer) []byte {
	if service.ReservesZeroNamespace(svc) {
		return clientKeysStart
	}
	return allKeysStart
}

// Range handles etcd Range (get/list/scan) requests.
func (s *kvServer) Range(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	if len(req.Key) == 0 {
		return nil, rpctypes.ErrGRPCEmptyKey
	}

	// One read answers keys, count and the header revision together, as
	// etcd's does. Count is every key in the range at the read's revision,
	// and more needs to know whether a key lies past the limit after the
	// revision bounds are applied. A limited range reads its page
	// (service.WithPage): the store answers the count, the page and the key
	// past it from the keys' metadata and loads the page's values alone. A
	// store that does not page answers the whole range, and the bounds and
	// limit below cut the same page from it.
	floor := s.keyFloor()
	start, end, none := rangeBounds(req.Key, req.RangeEnd, floor)
	if none {
		// The empty interval is read as the empty range [floor, floor):
		// the same read as any other, so it is held to the requested
		// revision's compaction floor and to the request's consistency,
		// and answers no key.
		start, end = bytes.Clone(floor), bytes.Clone(floor)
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
		return nil, revisionStatus(ctx, "range", err)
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

// errNoTransactions refuses a write on a server without a transaction
// service. Server.Start refuses to serve one; a write that reaches a kvServer
// built any other way is answered rather than run outside a transaction.
var errNoTransactions = status.Error(codes.Unimplemented, "etcd: writes and transactions need a transaction service")

// Put handles etcd Put requests.
func (s *kvServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if len(req.Key) == 0 {
		return nil, rpctypes.ErrGRPCEmptyKey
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
		return nil, errNoTransactions
	}
	// The put is a one-op transaction: the write, its prev_kv read and the
	// value or lease that ignore_value or ignore_lease keeps are one entry at
	// one revision, and the response header carries that revision.
	resp, err := s.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestPut{RequestPut: req}},
	}})
	if err != nil {
		return nil, err
	}
	return resp.Responses[0].GetResponsePut(), nil
}

// DeleteRange handles etcd DeleteRange requests.
func (s *kvServer) DeleteRange(ctx context.Context, req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if len(req.Key) == 0 {
		return nil, rpctypes.ErrGRPCEmptyKey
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

// Txn handles etcd Txn (transaction) requests. The whole request is one
// proposal to the transaction service: the state machine evaluates every
// compare and applies the chosen branch at one revision, so no other write
// lands between a compare and the ops it guards, and the response header
// carries the revision the branch wrote at (or, for a branch that wrote
// nothing, the revision it read at). A compare on an absent key reads its
// version, create and mod revision as 0, and a value compare on it fails, as
// etcd's does.
//
// Compares may carry a range end, and branches may hold nested txns (up to
// protocol.MaxTxnDepth), all evaluated in the one proposal; no two ops of a
// branch, nested txns included, may touch one key as etcd refuses them
// (rpctypes.ErrGRPCDuplicateKey). What the translation cannot carry is
// refused with Unimplemented, never run outside the transaction: a compare
// on a lease and a range op at a past revision.
//
// A put with ignore_value or ignore_lease, at any depth, is sent as one that
// keeps its key's value or lease (service.Op.KeepValue, KeepLease), which the
// state machine resolves in the branch that runs alone: an absent key there
// writes nothing and answers rpctypes.ErrGRPCKeyNotFound.
//
// Keys and range ends map through etcdRangeBounds from the store's key floor
// (keyFloor), as Range and DeleteRange map them: a compare, range or delete
// over the empty intersection below it reads as an absent key, and a put
// below it is refused as InvalidArgument.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, errNoTransactions
	}
	if len(req.Compare) > maxTxnOps || len(req.Success) > maxTxnOps || len(req.Failure) > maxTxnOps {
		return nil, rpctypes.ErrGRPCTooManyOps
	}
	floor := s.keyFloor()
	compares, holds, err := txnCompares(req.Compare, floor)
	if err != nil {
		return nil, err
	}
	reads := txnReadsOrdered
	success, failure, resp, err := s.executeTxn(ctx, req, compares, holds, floor, reads)
	for success != nil {
		// The cluster has not activated the read options the plan sent yet
		// (a rolling upgrade): nothing was proposed, and the branches go
		// again without them, the ranges shaped here.
		fallback, ok := reads.fallback(err, success.shaped || failure.shaped)
		if !ok {
			break
		}
		reads = fallback
		success, failure, resp, err = s.executeTxn(ctx, req, compares, holds, floor, reads)
	}
	if success == nil {
		// Refused before executing: a malformed request, an over-size one,
		// a write to a store without revision history, or an op only the
		// inactive read options carry (readOptionsUnavailable).
		return nil, err
	}
	if err != nil {
		return nil, txnStatus(ctx, err)
	}
	executed := failure
	if resp.Succeeded {
		executed = success
	}
	header := responseHeader(s.clusterID, s.memberID, resp.Revision, 0)
	responses, err := executed.responses(resp, header)
	if err != nil {
		return nil, err
	}
	return &pb.TxnResponse{
		Header:    header,
		Succeeded: resp.Succeeded,
		Responses: responses,
	}, nil
}

// txnStatus answers the error of a Txn's execution as etcd answers it.
func txnStatus(ctx context.Context, err error) error {
	var tooLarge *service.TxnReadResultTooLargeError
	if errors.As(err, &tooLarge) {
		return status.Error(codes.ResourceExhausted, "txn: "+err.Error())
	}
	var noKey *service.TxnKeepKeyNotFoundError
	if errors.As(err, &noKey) {
		// A put keeping the value or lease of an absent key: the whole
		// transaction wrote nothing.
		return rpctypes.ErrGRPCKeyNotFound
	}
	var noLease *service.LeaseNotFoundError
	if errors.As(err, &noLease) {
		// A put naming a lease the database does not own, as etcd answers
		// a put naming a lease it does not hold.
		return rpctypes.ErrGRPCLeaseNotFound
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable {
		// Already answered as retryable: as it stands.
		return err
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		// A gate the cluster has not activated yet (EtcdTxn or EtcdTxnKeep
		// during a rolling upgrade): nothing was proposed, and it clears
		// once the gate activates.
		return status.Error(codes.Unavailable, "txn: "+err.Error())
	}
	return revisionStatus(ctx, "txn", err)
}

// executeTxn plans the request's branches from floor, with the read options
// reads allows sent with each range, and executes them.
//
// A compare over the empty interval is settled by txnCompares. One that
// fails (holds false) is sent as a compare no key satisfies
// (neverHoldsCompare), beside the others and with both branches, so the
// store validates the whole request, as it does any other, before it runs
// the failure branch.
func (s *kvServer) executeTxn(ctx context.Context, req *pb.TxnRequest, compares []service.Compare, holds bool, floor []byte, reads txnReads) (success, failure *txnPlan, resp *service.TransactionResponse, err error) {
	if success, err = txnBranch(req.Success, floor, reads); err != nil {
		return nil, nil, nil, err
	}
	if failure, err = txnBranch(req.Failure, floor, reads); err != nil {
		return nil, nil, nil, err
	}
	// An etcd write answers with the revision it wrote at; a store without
	// revision history has none (see Put).
	if (success.writes || failure.writes) && !keepsRevisionHistory(s.mvccSvc) {
		return nil, nil, nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	if !holds {
		compares = append(compares[:len(compares):len(compares)], neverHoldsCompare)
	}
	if txnExceedsEntry(compares, success.ops, failure.ops) {
		return nil, nil, nil, rpctypes.ErrGRPCRequestTooLarge
	}
	resp, err = s.txSvc.Execute(ctx, compares, success.ops, failure.ops)
	return success, failure, resp, err
}

// maxTxnCommandSize is the largest transaction command one Raft log entry
// (proto.MaxEntrySize) carries.
const maxTxnCommandSize = int(quicraftproto.MaxEntrySize)

// txnExceedsEntry reports whether the transaction command of compares and ops
// cannot fit in one Raft log entry, decided before anything is encoded. It
// counts only the keys, range ends and values, every byte of which the
// encoded command carries, those of nested transactions included, all against
// one budget, so it never refuses a command that fits: the
// encoding adds the namespace, framing and fields on top, and a command that
// passes here but encodes over the entry is refused by the transaction
// service. It stops counting once the budget is spent, so no sum overflows
// however many ops share one long range end in memory.
func txnExceedsEntry(compares []service.Compare, branches ...[]service.Op) bool {
	budget := maxTxnCommandSize
	spend := func(parts ...[]byte) bool {
		for _, p := range parts {
			if len(p) > budget {
				return true
			}
			budget -= len(p)
		}
		return false
	}
	var exceeds func(compares []service.Compare, branches ...[]service.Op) bool
	exceeds = func(compares []service.Compare, branches ...[]service.Op) bool {
		for _, c := range compares {
			if spend(c.Key, c.RangeEnd, c.Value) {
				return true
			}
		}
		for _, ops := range branches {
			for _, op := range ops {
				if spend(op.Key, op.RangeEnd, op.Value) {
					return true
				}
				if op.Txn != nil && exceeds(op.Txn.Compares, op.Txn.Success, op.Txn.Failure) {
					return true
				}
			}
		}
		return false
	}
	return exceeds(compares, branches...)
}

// txnCompares translates etcd compares to the transaction service's. A
// compare's key and range_end address the keys etcdRangeBounds maps them to
// from floor, the keys a Range or a delete of the same key and range_end
// addresses; a compare over a range holds when every key in it satisfies it.
//
// A compare over the empty interval (a range wholly below floor, or one
// whose end does not sort after its start, see etcdRangeBounds) reads
// as a compare on an absent key, as etcd reads a range holding no key: its
// version, create and mod revision are 0 and a value compare fails. It is
// settled here and never sent: one that holds is dropped, and holds is false
// when one fails.
func txnCompares(in []*pb.Compare, floor []byte) (out []service.Compare, holds bool, err error) {
	out = make([]service.Compare, 0, len(in))
	holds = true
	for _, c := range in {
		if len(c.Key) == 0 {
			return nil, false, rpctypes.ErrGRPCEmptyKey
		}
		// A range compare holds when every key of [key, range_end) does,
		// an empty range comparing as one absent key, as etcd's. The
		// bounds are etcdRangeBounds' from floor; the namespace wrapper
		// confines them to the database.
		start, end, none := etcdRangeBounds(c.Key, c.RangeEnd, floor)
		if none {
			ok, err := absentCompareHolds(c)
			if err != nil {
				return nil, false, err
			}
			holds = holds && ok
			continue
		}
		cmp := service.Compare{Key: start, RangeEnd: end}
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
			// operand, empty value included; the service compares an
			// absent key's value as empty. A version > 0 compare on the
			// same key, evaluated in the same apply, fails it there.
			out = append(out, service.Compare{Key: start, RangeEnd: end, Target: service.CompareVersion, Result: service.CompareGreater})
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
	// ordered: the read was sent with the range's sort and revision bounds,
	// so its answer is the page the range asked for.
	ordered bool
	// write is the index of the step's put, -1 for none.
	write int
	// deletes are the indexes of a delete-range's ranged deletes: its range
	// without the SQLite keyspace, which an etcd delete never removes.
	deletes []int
	// txn is the index of a nested transaction's op, -1 for none, and
	// success and failure the plans of its branches.
	txn              int
	success, failure *txnPlan
}

// txnPlan is one branch of an etcd Txn translated to service ops.
type txnPlan struct {
	ops    []service.Op
	steps  []txnStep
	writes bool
	// shaped: an op carries read options (a limit, keys-only, count-only,
	// an open end, a sort or revision bounds), which need
	// featuregate.EtcdTxnReadOptions, the last two EtcdTxnReadSort as well.
	shaped bool
	// puts and dels are every key the branch may put and every range it may
	// delete, its nested transactions' branches included, for the duplicate
	// key check of the branch that holds it (refuseNestedDuplicateKeys).
	puts map[string]struct{}
	dels [][2][]byte
}

// maxTxnOps is the most compares, and the most ops of either branch, one Txn
// may carry: etcd's default --max-txn-ops, answered over it as etcd answers
// (rpctypes.ErrGRPCTooManyOps), before anything is planned.
const maxTxnOps = 128

// txnReads is how much of a range's options a Txn's plan sends with its read,
// each more than the one before under a later feature gate. What a plan does
// not send, txnRangeResponse applies to the answer.
type txnReads int

const (
	// txnReadsWhole sends none: a bounded range is read whole.
	txnReadsWhole txnReads = iota
	// txnReadsShaped sends the options of featuregate.EtcdTxnReadOptions: an
	// open range end, count_only and, for a range in key order without
	// revision bounds, its limit and keys_only.
	txnReadsShaped
	// txnReadsOrdered also sends a range's sort and revision bounds
	// (featuregate.EtcdTxnReadSort), with its limit and keys_only.
	txnReadsOrdered
)

// fallback is the plan to try after err refused one that sent the options of
// r, before anything was proposed: the plan without the options whose gate
// the cluster has not activated. ok is false for any other outcome, and for
// a plan that sent no options (shaped).
func (r txnReads) fallback(err error, shaped bool) (next txnReads, ok bool) {
	var inactive *feature.NotActiveError
	switch {
	case r == txnReadsWhole || !shaped:
		return r, false
	case r == txnReadsOrdered && errors.As(err, &inactive) && inactive.Feature == featuregate.EtcdTxnReadSort:
		return txnReadsShaped, true
	case readOptionsInactive(err):
		return txnReadsWhole, true
	}
	return r, false
}

// readOptionsInactive reports whether err is the transaction service's
// refusal of read options the cluster has not activated, made before
// anything was proposed.
//
// The service checks the extended format's gate (EtcdTxn) before the read
// options' own, so a cluster that has activated neither reports EtcdTxn: a
// refusal of either gate retries the unshaped plan, which then meets
// whichever gate the features it still needs require.
func readOptionsInactive(err error) bool {
	var inactive *feature.NotActiveError
	return errors.As(err, &inactive) && (inactive.Feature == featuregate.EtcdTxnReadOptions || inactive.Feature == featuregate.EtcdTxn)
}

// refuseBelowFloorTxnPut refuses, as InvalidArgument, a Txn put of a key
// below floor before anything is proposed: a key in the 0x00 namespace of a
// store that keeps it for its own records (statemachine.IsReservedKey; see
// kvServer.keyFloor). A store that accepts a client key there has floor
// allKeysStart, below which no key sorts.
func refuseBelowFloorTxnPut(key, floor []byte) error {
	if bytes.Compare(key, floor) >= 0 {
		return nil
	}
	return status.Errorf(codes.InvalidArgument, "txn put: key %q is in the reserved 0x00 namespace", key)
}

// neverHoldsCompare is a compare no key satisfies (a version below 0): a
// nested transaction whose compares over the empty intersection fail
// carries it, so its own apply chooses the failure branch.
var neverHoldsCompare = service.Compare{
	Key: clientKeysStart, Target: service.CompareVersion, Result: service.CompareLess, Version: 0,
}

// refuseSQLiteTxnWrite refuses, as InvalidArgument, a Txn put of a SQLite
// database's key before anything is proposed. The transaction service is
// also the SQLite VFS's own entry point and admits page writes, so the guard
// GuardedMVCC applies to a plain put is applied here, at the etcd boundary.
func refuseSQLiteTxnWrite(op string, key []byte) error {
	if err := sqlitevfs.RefuseKey(key); err != nil {
		return status.Errorf(codes.InvalidArgument, "txn %s: %v", op, err)
	}
	return nil
}

// refuseSQLiteTxnRangeInside refuses, as InvalidArgument with the
// *service.SQLiteKeyError the key guard returns, a ranged delete of
// [start, end) wholly inside the SQLite key space [sqlite/, sqlite0): such a
// range has no part outside that space to delete (SPEC etcd-range-bounds). A
// range that spans the space deletes the keys outside it and leaves every
// SQLite key in place (service.Op.ExcludeSQLite).
func refuseSQLiteTxnRangeInside(start, end []byte) error {
	if bytes.Compare(start, sqliteKeysStart) >= 0 && bytes.Compare(end, sqliteKeysEnd) <= 0 {
		return status.Errorf(codes.InvalidArgument, "txn delete: %v", &service.SQLiteKeyError{Key: string(start)})
	}
	return nil
}

// sqliteKeysStart and sqliteKeysEnd bound the SQLite key space
// [sqlite/, sqlite0): every key of the sqlitevfs layout (meta, pages, stage
// keys) sorts inside it.
var (
	sqliteKeysStart = []byte("sqlite/")
	sqliteKeysEnd   = []byte("sqlite0")
)

// refuseDuplicateTxnKeys refuses, as etcd does (rpctypes.ErrGRPCDuplicateKey),
// a branch that puts one key twice or puts a key a delete of the same branch
// covers: every write of a branch lands at one revision, and the revision
// history keeps one entry per key and revision, so the second write would
// overwrite the first's history entry and lose its watch event on replay.
//
// The deletes are merged into sorted disjoint intervals first, so each put is
// checked by one binary search: O((puts + deletes) log deletes).
func refuseDuplicateTxnKeys(puts [][]byte, dels [][2][]byte) error {
	covered := mergeTxnDeleteRanges(dels)
	seen := make(map[string]bool, len(puts))
	for _, k := range puts {
		if seen[string(k)] {
			return rpctypes.ErrGRPCDuplicateKey
		}
		seen[string(k)] = true
		if txnKeyCovered(covered, k) {
			return rpctypes.ErrGRPCDuplicateKey
		}
	}
	return nil
}

// txnKeyCovered reports whether k is inside one of covered, the sorted
// disjoint intervals mergeTxnDeleteRanges returns.
func txnKeyCovered(covered [][2][]byte, k []byte) bool {
	// The last interval starting at or below k is the only one that can
	// cover it.
	i := sort.Search(len(covered), func(i int) bool { return bytes.Compare(covered[i][0], k) > 0 }) - 1
	return i >= 0 && (covered[i][1] == nil || bytes.Compare(k, covered[i][1]) < 0)
}

// refuseNestedDuplicateKeys extends refuseDuplicateTxnKeys to the nested
// transactions of p, as etcd's interval check does: a nested branch runs in
// the same apply, at the same revision, as the branch that holds it, so each
// of its puts must not be a key the outer branch, or another nested
// transaction of it, puts, nor one their deletes cover, and none of its
// deletes may cover such a put. The success and failure branches of one
// nested transaction are never checked against each other: only one of them
// runs. levelPuts and levelDels are p's own writes, already checked against
// each other; on success p.puts and p.dels hold every write p may make, for
// the check of the branch that holds p.
func (p *txnPlan) refuseNestedDuplicateKeys(levelPuts [][]byte, levelDels [][2][]byte) error {
	// owner names the source of each put: 0 for p's own ops, else one more
	// than the index of the nested step, whose two arms share a source.
	owner := make(map[string]int, len(levelPuts))
	for _, k := range levelPuts {
		owner[string(k)] = 0
	}
	dels := make([]ownedTxnDelete, 0, len(levelDels))
	for _, d := range levelDels {
		dels = append(dels, ownedTxnDelete{bounds: d})
	}
	for i, step := range p.steps {
		if step.txn < 0 {
			continue
		}
		for _, arm := range []*txnPlan{step.success, step.failure} {
			for k := range arm.puts {
				if by, dup := owner[k]; dup && by != i+1 {
					return rpctypes.ErrGRPCDuplicateKey
				}
				owner[k] = i + 1
			}
			for _, d := range arm.dels {
				dels = append(dels, ownedTxnDelete{bounds: d, owner: i + 1})
			}
		}
	}
	if txnDeleteCoversOthersPut(owner, dels) {
		return rpctypes.ErrGRPCDuplicateKey
	}
	p.puts = make(map[string]struct{}, len(owner))
	for k := range owner {
		p.puts[k] = struct{}{}
	}
	p.dels = make([][2][]byte, 0, len(dels))
	for _, d := range dels {
		p.dels = append(p.dels, d.bounds)
	}
	return nil
}

// ownedTxnDelete is a delete's [start, end), a nil end for every key from
// start on, and its source, as refuseNestedDuplicateKeys numbers them.
type ownedTxnDelete struct {
	bounds [2][]byte
	owner  int
}

// txnDeleteCoversOthersPut reports whether a delete covers a put of another
// source. The puts and the deletes are each sorted once and walked together:
// O(w log w) in the writes w, however many nested transactions hold them. It
// sorts dels in place.
func txnDeleteCoversOthersPut(puts map[string]int, dels []ownedTxnDelete) bool {
	if len(puts) == 0 || len(dels) == 0 {
		return false
	}
	keys := make([]string, 0, len(puts))
	for k := range puts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	sort.Slice(dels, func(i, j int) bool { return bytes.Compare(dels[i].bounds[0], dels[j].bounds[0]) < 0 })
	// Of the deletes starting at or below the key reached, far reaches
	// furthest, and other furthest of those with a source other than far's.
	// One of the two covers the key if any delete of another source does.
	var far, other *ownedTxnDelete
	next := 0
	for _, k := range keys {
		for ; next < len(dels) && string(dels[next].bounds[0]) <= k; next++ {
			d := &dels[next]
			switch {
			case far == nil || (d.owner == far.owner && d.endsAfter(far)):
				far = d
			case d.owner == far.owner:
			case d.endsAfter(far):
				far, other = d, far
			case other == nil || d.endsAfter(other):
				other = d
			}
		}
		for _, d := range []*ownedTxnDelete{far, other} {
			if d != nil && d.owner != puts[k] && (d.bounds[1] == nil || k < string(d.bounds[1])) {
				return true
			}
		}
	}
	return false
}

// endsAfter reports whether d reaches past the end of e.
func (d *ownedTxnDelete) endsAfter(e *ownedTxnDelete) bool {
	if e.bounds[1] == nil {
		return false
	}
	return d.bounds[1] == nil || bytes.Compare(d.bounds[1], e.bounds[1]) > 0
}

// mergeTxnDeleteRanges returns the union of dels, each [start, end) with a
// nil end for every key from start on, as sorted disjoint intervals.
func mergeTxnDeleteRanges(dels [][2][]byte) [][2][]byte {
	if len(dels) == 0 {
		return nil
	}
	sorted := append([][2][]byte(nil), dels...)
	sort.Slice(sorted, func(i, j int) bool { return bytes.Compare(sorted[i][0], sorted[j][0]) < 0 })
	out := [][2][]byte{sorted[0]}
	for _, d := range sorted[1:] {
		last := &out[len(out)-1]
		if last[1] != nil && bytes.Compare(d[0], last[1]) > 0 {
			out = append(out, d)
			continue
		}
		// d starts inside, or right at the end of, the last interval.
		if last[1] != nil && (d[1] == nil || bytes.Compare(d[1], last[1]) > 0) {
			last[1] = d[1]
		}
	}
	return out
}

// txnBranch translates one branch of an etcd Txn. A range's options are sent
// with its ops (service.Op read options) as far as reads allows, so the
// engine reads and charges only the answer asked for. With none sent, a
// bounded range is read whole and txnRangeResponse shapes it, as before the
// read options existed, and a count_only range is refused as retryable
// (readOptionsUnavailable): read whole, it would be charged for values it
// never answers.
func txnBranch(in []*pb.RequestOp, floor []byte, reads txnReads) (*txnPlan, error) {
	return txnBranchAt(in, floor, reads, 0)
}

// txnBranchAt plans a branch nested depth transactions deep.
func txnBranchAt(in []*pb.RequestOp, floor []byte, reads txnReads, depth int) (*txnPlan, error) {
	shaped := reads >= txnReadsShaped
	p := &txnPlan{}
	var puts [][]byte
	var dels [][2][]byte
	for _, op := range in {
		step := txnStep{op: op, read: -1, write: -1, txn: -1}
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			r := o.RequestRange
			if len(r.Key) == 0 {
				return nil, rpctypes.ErrGRPCEmptyKey
			}
			if r.Revision != 0 {
				return nil, status.Error(codes.Unimplemented, "txn range at a past revision is not supported")
			}
			read, ok, err := txnReadOp(r.Key, r.RangeEnd, floor, shaped)
			if err != nil {
				return nil, err
			}
			if !ok {
				// A range over the empty intersection reads nothing: the
				// step has no read and answers no key.
				break
			}
			if r.CountOnly && !shaped {
				// Read whole, a count would be refused for the size of
				// values it never answers.
				return nil, readOptionsUnavailable("count-only range")
			}
			if shaped {
				// The engine takes the page of a range sorted otherwise
				// than in key order, or bounded by revision, only when it
				// is sent its sort and bounds; without them it is read
				// whole and txnRangeResponse sorts, bounds and limits it.
				// A count is every key in the range, whatever its sort,
				// bounds and limit.
				reorders := txnRangeReorders(r)
				if reorders && reads >= txnReadsOrdered && !r.CountOnly {
					step.ordered = true
					read.SortOrder, read.SortTarget = rangeSort(r.SortOrder, r.SortTarget)
					read.MinModRevision, read.MaxModRevision = r.MinModRevision, r.MaxModRevision
					read.MinCreateRevision, read.MaxCreateRevision = r.MinCreateRevision, r.MaxCreateRevision
				}
				if !reorders || step.ordered {
					read.Limit = r.Limit
					read.KeysOnly = r.KeysOnly
				}
				read.CountOnly = r.CountOnly
				p.shaped = p.shaped || read.Limit > 0 || read.KeysOnly || read.CountOnly || read.OpenEnd || step.ordered
			}
			step.read = p.add(read)
		case *pb.RequestOp_RequestPut:
			r := o.RequestPut
			if len(r.Key) == 0 {
				return nil, rpctypes.ErrGRPCEmptyKey
			}
			if err := refuseBelowFloorTxnPut(r.Key, floor); err != nil {
				return nil, err
			}
			if err := refuseSQLiteTxnWrite("put", r.Key); err != nil {
				return nil, err
			}
			if r.IgnoreValue && len(r.Value) != 0 {
				return nil, rpctypes.ErrGRPCValueProvided
			}
			if r.IgnoreLease && r.Lease != 0 {
				return nil, rpctypes.ErrGRPCLeaseProvided
			}
			puts = append(puts, r.Key)
			if r.PrevKv {
				step.read = p.add(service.Op{Type: service.OpGet, Key: r.Key})
			}
			step.write = p.add(service.Op{
				Type: service.OpPut, Key: r.Key, Value: r.Value, LeaseID: r.Lease,
				KeepValue: r.IgnoreValue, KeepLease: r.IgnoreLease,
			})
			p.writes = true
		case *pb.RequestOp_RequestDeleteRange:
			r := o.RequestDeleteRange
			if len(r.Key) == 0 {
				return nil, rpctypes.ErrGRPCEmptyKey
			}
			start, end, open, none := txnRangeBounds(r.Key, r.RangeEnd, floor)
			if none {
				// A delete over the empty intersection deletes nothing: the
				// step has no service op and answers 0 deleted.
				p.writes = true
				break
			}
			if end == nil {
				// A single-key delete is proposed in the extended format,
				// behind the etcd-txn gate, so it answers how many keys it
				// removed and writes nothing for an absent key, as etcd's
				// delete does: with prev_kv the key-value it removed, else
				// the count alone, no value charged against the reply.
				// Having no range end, the quota wrapper prices it by a get
				// of its key. A SQLite database's key is written only
				// through its VFS, as GuardedMVCC.Delete refuses it.
				if err := refuseSQLiteTxnWrite("delete", start); err != nil {
					return nil, err
				}
				dels = append(dels, [2][]byte{start, append(append([]byte(nil), start...), 0)})
				step.deletes = append(step.deletes, p.add(service.Op{Type: service.OpDelete, Key: start, PrevKV: r.PrevKv, Counted: !r.PrevKv}))
				p.writes = true
				break
			}
			if !open {
				if err := refuseSQLiteTxnRangeInside(start, end); err != nil {
					return nil, err
				}
			}
			del := service.Op{Type: service.OpDelete, Key: start, RangeEnd: end, PrevKV: r.PrevKv}
			if open {
				dels = append(dels, [2][]byte{start, nil})
				del.RangeEnd, del.OpenEnd = []byte{0}, true
			} else {
				dels = append(dels, [2][]byte{start, end})
			}
			// A SQLite database's keys are written only through its VFS:
			// the delete removes the rest of its range, the store leaving
			// every key sqlitevfs.DatabaseOfKey owns in place, so a key
			// such as "sqlite/foo", which no database owns, is removed.
			del.ExcludeSQLite = sqlitevfs.RefuseRange(start, end) != nil
			if del.OpenEnd || del.ExcludeSQLite {
				if !shaped {
					return nil, readOptionsUnavailable("delete")
				}
				p.shaped = true
			}
			step.deletes = append(step.deletes, p.add(del))
			p.writes = true
		case *pb.RequestOp_RequestTxn:
			// A nested transaction runs in the same apply, at the outer
			// revision: its compares are evaluated there and the branch
			// they choose answers its own responses.
			r := o.RequestTxn
			if depth+1 >= protocol.MaxTxnDepth {
				return nil, status.Errorf(codes.InvalidArgument, "txn: nested deeper than %d levels", protocol.MaxTxnDepth-1)
			}
			if len(r.Compare) > maxTxnOps || len(r.Success) > maxTxnOps || len(r.Failure) > maxTxnOps {
				return nil, rpctypes.ErrGRPCTooManyOps
			}
			compares, holds, err := txnCompares(r.Compare, floor)
			if err != nil {
				return nil, err
			}
			if !holds {
				// A compare over the empty intersection failed: the nested
				// transaction's compares cannot hold, which a compare no
				// key satisfies (a version below 0) says in its own apply.
				compares = append(compares, neverHoldsCompare)
			}
			if step.success, err = txnBranchAt(r.Success, floor, reads, depth+1); err != nil {
				return nil, err
			}
			if step.failure, err = txnBranchAt(r.Failure, floor, reads, depth+1); err != nil {
				return nil, err
			}
			p.writes = p.writes || step.success.writes || step.failure.writes
			p.shaped = p.shaped || step.success.shaped || step.failure.shaped
			step.txn = p.add(service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
				Compares: compares,
				Success:  step.success.ops,
				Failure:  step.failure.ops,
			}})
		default:
			return nil, status.Error(codes.Unimplemented, "unknown operation type")
		}
		p.steps = append(p.steps, step)
	}
	if err := refuseDuplicateTxnKeys(puts, dels); err != nil {
		return nil, err
	}
	if err := p.refuseNestedDuplicateKeys(puts, dels); err != nil {
		return nil, err
	}
	return p, nil
}

// add appends op and returns its index.
func (p *txnPlan) add(op service.Op) int {
	p.ops = append(p.ops, op)
	return len(p.ops) - 1
}

// responses builds the etcd answers of the executed branch from the service
// response: every op answers at the transaction's one revision.
func (p *txnPlan) responses(resp *service.TransactionResponse, header *pb.ResponseHeader) ([]*pb.ResponseOp, error) {
	// The service answers one OpResponse per op of the branch it ran; any
	// other count means the reply cannot be matched to the request.
	if len(resp.Responses) != len(p.ops) {
		return nil, status.Errorf(codes.Internal, "txn: the service answered %d op responses for %d ops", len(resp.Responses), len(p.ops))
	}
	out := make([]*pb.ResponseOp, 0, len(p.steps))
	for _, step := range p.steps {
		var read service.OpResponse
		if step.read >= 0 {
			read = resp.Responses[step.read]
		}
		switch o := step.op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			answer := txnRangeResponse
			if step.ordered {
				answer = txnOrderedRangeResponse
			}
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{
				ResponseRange: answer(o.RequestRange, read, header),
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
				// The key-values the delete removed, as its own answer
				// reports them, in key order as etcd answers them: none of
				// the SQLite keys it left in place.
				var prev []*service.KeyValue
				for _, i := range step.deletes {
					prev = append(prev, resp.Responses[i].PrevKvs...)
				}
				del.PrevKvs = kvsToEtcd(sortedByKey(prev))
			}
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: del}})
		case *pb.RequestOp_RequestTxn:
			nested := resp.Responses[step.txn].Txn
			if nested == nil {
				return nil, status.Error(codes.Internal, "txn: the service answered no nested transaction response")
			}
			branch := step.failure
			if nested.Succeeded {
				branch = step.success
			}
			responses, err := branch.responses(nested, header)
			if err != nil {
				return nil, err
			}
			out = append(out, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: &pb.TxnResponse{
				Header:    header,
				Succeeded: nested.Succeeded,
				Responses: responses,
			}}})
		}
	}
	return out, nil
}

// txnRangeResponse answers an etcd range op from the read the transaction
// answered, as the standalone Range answers it: the keys are sorted by the
// request's order and target (key order by default), then the revision
// bounds drop the keys outside them, then the limit is applied, so a
// descending or bounded request gets the same first keys either way. The
// engine visits a range's keys by length and then by bytes, so even key
// order is restored here: a limit takes the first keys in etcd's order, and a
// client paging on from the last key it saw skips none. count is every key
// the read found, as etcd's is; count_only and keys_only shape the rest.
func txnRangeResponse(req *pb.RangeRequest, read service.OpResponse, header *pb.ResponseHeader) *pb.RangeResponse {
	kvs := append([]*service.KeyValue(nil), read.Kvs...)
	order, target := rangeSort(req.SortOrder, req.SortTarget)
	sortKVs(kvs, order, target)
	resp := &pb.RangeResponse{Header: header, Count: read.Count}
	if resp.Count < int64(len(kvs)) {
		// A get of one key (OpGet) reports no count; the count is the
		// keys it found.
		resp.Count = int64(len(kvs))
	}
	if req.CountOnly {
		// A count-only answer holds no keys and so has none more, as
		// etcd's.
		return resp
	}
	if txnRangeReorders(req) {
		// The read was sent whole (txnReadsShaped or less): the bounds and
		// the limit apply to the sorted keys here.
		kvs = pruneByRevisionBounds(kvs, req)
		if req.Limit > 0 && int64(len(kvs)) > req.Limit {
			kvs = kvs[:req.Limit]
			resp.More = true
		}
	} else {
		if req.Limit > 0 && int64(len(kvs)) > req.Limit {
			kvs = kvs[:req.Limit]
		}
		// A read sent with its limit answers the first keys already and
		// counts every match.
		resp.More = req.Limit > 0 && resp.Count > int64(len(kvs))
	}
	resp.Kvs = kvsToEtcd(kvs)
	if req.KeysOnly {
		for _, kv := range resp.Kvs {
			kv.Value = nil
		}
	}
	return resp
}

// txnOrderedRangeResponse answers an etcd range op whose sort, revision bounds
// and limit the engine applied (txnStep.ordered): the read's keys are the
// page, in its order, without values for keys_only, and more says keys within
// the bounds lie past it.
func txnOrderedRangeResponse(req *pb.RangeRequest, read service.OpResponse, header *pb.ResponseHeader) *pb.RangeResponse {
	return &pb.RangeResponse{
		Header: header,
		Kvs:    kvsToEtcd(read.Kvs),
		Count:  read.Count,
		More:   req.Limit > 0 && read.Matched > int64(len(read.Kvs)),
	}
}

// txnReadOp is the service read of an etcd key and range end: a get of one
// key when the range end is empty, else a range over etcdRangeBounds from
// floor. ok is false for a range over the empty intersection, which has no
// read.
//
// A range through the end of the keyspace keeps etcd's open end (Op.OpenEnd),
// which the engine reads to the last key; the caller then also sends the
// request's limit, keys_only and count_only with the op, and the engine
// charges service.MaxReplyBytes on that answer alone. An open end is a read
// option: without shaped (a cluster that has not activated
// featuregate.EtcdTxnReadOptions) it is refused as retryable
// (readOptionsUnavailable), never narrowed to a bound that would miss keys
// above it. A bounded range without shaped is read whole and
// txnRangeResponse applies the request's options.
func txnReadOp(key, rangeEnd, floor []byte, shaped bool) (op service.Op, ok bool, err error) {
	start, end, open, none := txnRangeBounds(key, rangeEnd, floor)
	switch {
	case none:
		return service.Op{}, false, nil
	case end == nil:
		return service.Op{Type: service.OpGet, Key: start}, true, nil
	case !open:
		return service.Op{Type: service.OpRange, Key: start, RangeEnd: end}, true, nil
	case !shaped:
		return service.Op{}, false, readOptionsUnavailable("range")
	}
	return service.Op{Type: service.OpRange, Key: start, RangeEnd: []byte{0}, OpenEnd: true}, true, nil
}

// txnRangeReorders reports whether a transaction range read's answer is not
// its range's first keys in ascending key order: a sort by another order or
// target, or a create or mod revision bound, all of which apply before the
// limit: a read sent without them is sent without the limit too.
func txnRangeReorders(r *pb.RangeRequest) bool {
	if r.SortTarget != pb.RangeRequest_KEY || (r.SortOrder != pb.RangeRequest_NONE && r.SortOrder != pb.RangeRequest_ASCEND) {
		return true
	}
	return r.MinModRevision != 0 || r.MaxModRevision != 0 || r.MinCreateRevision != 0 || r.MaxCreateRevision != 0
}

// readOptionsUnavailable refuses, as Unavailable, an op only the read
// options can carry (an open range end, a count_only range, or a ranged
// delete that leaves the SQLite keyspace in place) while the cluster has not activated
// featuregate.EtcdTxnReadOptions, a rolling upgrade: nothing was proposed,
// and the client retries once every member runs the release.
func readOptionsUnavailable(op string) error {
	return status.Errorf(codes.Unavailable, "txn %s: the cluster has not activated the etcd transaction read options yet; retry", op)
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

// txnRangeBounds is etcdRangeBounds for a Txn read or delete: open reports
// a range_end of one 0x00 byte (every key from start on, the all-keys pair
// included), which the engine reads with an open end (Op.OpenEnd) rather
// than stopping at allKeysEnd. none is the empty intersection.
func txnRangeBounds(key, rangeEnd, floor []byte) (start, end []byte, open, none bool) {
	start, end, none = etcdRangeBounds(key, rangeEnd, floor)
	open = !none && len(rangeEnd) == 1 && rangeEnd[0] == 0
	return start, end, open, none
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
		return nil, revisionStatus(ctx, "compact", err)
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
// the compactor retries Unavailable where it would give up on Internal.
//
// A fault of the cluster or of the caller's own request answers as etcd does
// too (transientStatus, capacityStatus). Any other failure is Internal,
// prefixed with op.
func revisionStatus(ctx context.Context, op string, err error) error {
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
	if st := transientStatus(ctx, err); st != nil {
		return st
	}
	if st := capacityStatus(err); st != nil {
		return st
	}
	// A paused shard, a dropped proposal, a sealed store, or a wait below that
	// was cancelled while the caller still waits: the node cannot answer now.
	if errclass.Classify(err) == errclass.Unavailable || isCanceled(err) {
		return status.Error(codes.Unavailable, op+": "+err.Error())
	}
	return status.Error(codes.Internal, op+": "+err.Error())
}

func isCanceled(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, quicraft.ErrCanceled)
}

// transientStatus answers the end of the request, a stopping node and a
// missing or moving leader with etcd's error for it, and returns nil for any
// other err.
//
// Canceled and DeadlineExceeded are answered only when ctx, the caller's own
// context, has ended. clientv3 sends a write answered with either again while
// its context is live, and a write that timed out below may be applied.
func transientStatus(ctx context.Context, err error) error {
	timedOut := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, quicraft.ErrTimeout) ||
		errors.Is(err, cluster.ErrAttemptDeadline)
	if timedOut || isCanceled(err) {
		switch ended := ctx.Err(); {
		case errors.Is(ended, context.Canceled):
			return rpctypes.ErrGRPCCanceled
		case ended != nil:
			return rpctypes.ErrGRPCDeadlineExceeded
		case timedOut:
			return rpctypes.ErrGRPCTimeout
		}
	}

	var lessorClosed *lease.LessorClosedError
	var subsystemClosed *service.SubsystemClosedError
	if errors.Is(err, service.ErrNodeClosed) || errors.Is(err, quicraft.ErrClosed) ||
		errors.Is(err, quicraft.ErrStopped) || errors.Is(err, quicraft.ErrDraining) ||
		errors.As(err, &lessorClosed) || errors.As(err, &subsystemClosed) {
		return rpctypes.ErrGRPCStopped
	}

	noLeader := errors.Is(err, quicraft.ErrNoLeader)
	if !noLeader && !service.LeadershipTransient(err) && !errors.Is(err, quicraft.ErrLeadershipChanged) {
		return nil
	}
	if quicraft.MaybeApplied(err) {
		// The leader was lost with the proposal in its log: the next leader
		// may still commit it.
		return rpctypes.ErrGRPCTimeoutDueToLeaderFail
	}
	var notLeader *service.NotLeaderError
	if noLeader || (errors.As(err, &notLeader) && notLeader.LeaderID == 0) {
		return rpctypes.ErrGRPCNoLeader
	}
	return rpctypes.ErrGRPCLeaderChanged
}

// capacityStatus answers a full proposal queue and a lack of space with
// etcd's error for it, and returns nil for any other err. ResourceExhausted
// says the write was refused, so a write already handed to Raft, which may
// still be applied, answers etcd's request timeout instead.
func capacityStatus(err error) error {
	var resource *quota.ExceededError
	var tenantQuota *tenant.QuotaExceededError
	var pool *volume.PoolCapacityExceededError
	busy := errors.Is(err, quicraft.ErrBusy) || errors.Is(err, quicraft.ErrSystemBusy)
	full := errors.Is(err, quicraft.ErrDiskFull) || errors.As(err, &resource) ||
		errors.As(err, &tenantQuota) || errors.As(err, &pool)
	switch {
	case !busy && !full:
		return nil
	case quicraft.MaybeApplied(err):
		return rpctypes.ErrGRPCTimeout
	case busy:
		return rpctypes.ErrGRPCRequestTooManyRequests
	default:
		return rpctypes.ErrGRPCNoSpace
	}
}
