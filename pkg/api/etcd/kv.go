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

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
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
	start, end := rangeBounds(req.Key, req.RangeEnd)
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

// rangeBounds maps an etcd key and range_end onto the store's half-open
// interval. An empty range_end is the single key, sent as [key, key+"\x00"):
// a nil end means the single key to the store but every key to the end of
// the namespace to a namespaced service, so the explicit successor is the
// one bound both read as exactly one key. A range_end of "\x00" is every key
// from key on, and key "\x00" with it is every key.
func rangeBounds(key, rangeEnd []byte) ([]byte, []byte) {
	switch {
	case len(rangeEnd) == 0:
		return key, append(bytes.Clone(key), 0)
	case isAllKeys(key, rangeEnd):
		return []byte{0}, rangeUpperBound()
	case bytes.Equal(rangeEnd, []byte{0}):
		return key, rangeUpperBound()
	default:
		return key, rangeEnd
	}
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
// Compares may carry a range end, and branches may hold nested txns (up to
// protocol.MaxTxnDepth), all evaluated in the one proposal; no two ops of a
// branch, nested txns included, may touch one key as etcd refuses them
// (rpctypes.ErrGRPCDuplicateKey). What the translation cannot carry is
// refused with Unimplemented, never run outside the transaction: a compare
// on a lease, a range op at a past revision, and a put with ignore_value or
// ignore_lease.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}
	if len(req.Compare) > maxTxnOps || len(req.Success) > maxTxnOps || len(req.Failure) > maxTxnOps {
		return nil, rpctypes.ErrGRPCTooManyOps
	}
	compares, err := txnCompares(req.Compare)
	if err != nil {
		return nil, err
	}
	success, failure, resp, err := s.executeTxn(ctx, req, compares, true)
	if success == nil {
		// Refused before executing: a malformed request, or a write to a
		// store without revision history.
		return nil, err
	}
	if readOptionsInactive(err) && (success.shaped || failure.shaped) {
		// The cluster has not activated the read options yet (a rolling
		// upgrade): nothing was proposed, and the branches go again as
		// before them, the whole range read and shaped here. The request
		// passed the shaped plan's checks, which refuse a superset of what
		// the unshaped plan's refuse.
		success, failure, resp, err = s.executeTxn(ctx, req, compares, false)
	}
	var tooLarge *service.TxnReadResultTooLargeError
	if errors.As(err, &tooLarge) {
		return nil, status.Error(codes.ResourceExhausted, "txn: "+err.Error())
	}
	var noLease *service.LeaseNotFoundError
	if errors.As(err, &noLease) {
		// A put naming a lease the database does not own, as etcd answers
		// a put naming a lease it does not hold.
		return nil, rpctypes.ErrGRPCLeaseNotFound
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable {
		// The unshaped plan cannot express an op without the read options
		// (readOptionsUnavailable): retryable, as it stands.
		return nil, err
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		// A gate the cluster has not activated yet (EtcdTxn during a rolling
		// upgrade): nothing was proposed, and it clears once it activates.
		return nil, status.Error(codes.Unavailable, "txn: "+err.Error())
	}
	if err != nil {
		return nil, revisionStatus("txn", err)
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

// executeTxn plans the request's branches, with the etcd read options sent
// with each range when shaped, and executes them.
func (s *kvServer) executeTxn(ctx context.Context, req *pb.TxnRequest, compares []service.Compare, shaped bool) (success, failure *txnPlan, resp *service.TransactionResponse, err error) {
	if success, err = txnBranch(req.Success, shaped); err != nil {
		return nil, nil, nil, err
	}
	if failure, err = txnBranch(req.Failure, shaped); err != nil {
		return nil, nil, nil, err
	}
	// An etcd write answers with the revision it wrote at; a store without
	// revision history has none (see Put).
	if (success.writes || failure.writes) && !keepsRevisionHistory(s.mvccSvc) {
		return nil, nil, nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	resp, err = s.txSvc.Execute(ctx, compares, success.ops, failure.ops)
	return success, failure, resp, err
}

// txnCompares translates etcd compares to the transaction service's.
func txnCompares(in []*pb.Compare) ([]service.Compare, error) {
	out := make([]service.Compare, 0, len(in))
	for _, c := range in {
		if len(c.Key) == 0 {
			return nil, status.Error(codes.InvalidArgument, "txn compare: key is required")
		}
		if err := refuseReservedTxnKey("compare", c.Key, c.RangeEnd); err != nil {
			return nil, err
		}
		// A range compare holds when every key of [key, range_end) does,
		// an empty range comparing as one absent key, as etcd's. The
		// bounds are the client's; the namespace wrapper confines them to
		// the database. An open end is every key from key on: the bound
		// past every client key, prefixed there as any other bound.
		start, end, _ := etcdRangeBounds(c.Key, c.RangeEnd)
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
			return nil, status.Errorf(codes.Unimplemented, "txn compare on target %s is not supported", c.Target)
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
			return nil, status.Errorf(codes.InvalidArgument, "txn compare: unknown result %s", c.Result)
		}
		out = append(out, cmp)
	}
	return out, nil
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
	// shaped: an op carries read options (a limit, keys-only, count-only
	// or an open end), which need featuregate.EtcdTxnReadOptions.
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

// refuseReservedTxnKey refuses, as InvalidArgument, a Txn key or range in the
// reserved 0x00 namespace (statemachine.IsReservedKey), before anything is
// proposed. The one exception is etcd's all-keys pair ("\x00", "\x00"), which
// etcdRangeBounds maps to the client keyspace above that namespace. A range
// whose key is outside the namespace cannot reach into it: every reserved key
// sorts below "\x01".
func refuseReservedTxnKey(op string, key, rangeEnd []byte) error {
	if len(key) == 0 || key[0] != 0 || isAllKeys(key, rangeEnd) {
		return nil
	}
	return status.Errorf(codes.InvalidArgument, "txn %s: key %q is in the reserved 0x00 namespace", op, key)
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
	puts := make(map[string]struct{}, len(levelPuts))
	for _, k := range levelPuts {
		puts[string(k)] = struct{}{}
	}
	dels := append([][2][]byte(nil), levelDels...)
	for _, step := range p.steps {
		if step.txn < 0 {
			continue
		}
		covered := mergeTxnDeleteRanges(dels)
		branches := []*txnPlan{step.success, step.failure}
		for _, branch := range branches {
			for k := range branch.puts {
				if _, dup := puts[k]; dup || txnKeyCovered(covered, []byte(k)) {
					return rpctypes.ErrGRPCDuplicateKey
				}
			}
			if len(branch.dels) == 0 {
				continue
			}
			nestedCovered := mergeTxnDeleteRanges(branch.dels)
			for k := range puts {
				if txnKeyCovered(nestedCovered, []byte(k)) {
					return rpctypes.ErrGRPCDuplicateKey
				}
			}
		}
		for _, branch := range branches {
			for k := range branch.puts {
				puts[k] = struct{}{}
			}
			dels = append(dels, branch.dels...)
		}
	}
	p.puts, p.dels = puts, dels
	return nil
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

// txnBranch translates one branch of an etcd Txn. With shaped, a range's
// limit, keys_only and count_only and an open range end are sent with its
// ops (service.Op read options), so the engine reads and charges only the
// answer asked for; without, a bounded range is read whole and
// txnRangeResponse shapes it, as before the read options existed.
func txnBranch(in []*pb.RequestOp, shaped bool) (*txnPlan, error) {
	return txnBranchAt(in, shaped, 0)
}

// txnBranchAt plans a branch nested depth transactions deep.
func txnBranchAt(in []*pb.RequestOp, shaped bool, depth int) (*txnPlan, error) {
	p := &txnPlan{}
	var puts [][]byte
	var dels [][2][]byte
	for _, op := range in {
		step := txnStep{op: op, read: -1, write: -1, txn: -1}
		switch o := op.Request.(type) {
		case *pb.RequestOp_RequestRange:
			r := o.RequestRange
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn range: key is required")
			}
			if r.Revision != 0 {
				return nil, status.Error(codes.Unimplemented, "txn range at a past revision is not supported")
			}
			if err := refuseReservedTxnKey("range", r.Key, r.RangeEnd); err != nil {
				return nil, err
			}
			read, err := txnReadOp(r.Key, r.RangeEnd, shaped)
			if err != nil {
				return nil, err
			}
			if shaped {
				if !txnRangeReorders(r) {
					// A range in key order without revision bounds takes
					// its first keys at the engine; one sorted otherwise,
					// or bounded, is read whole and txnRangeResponse
					// sorts, bounds and limits it, as Range does.
					read.Limit = r.Limit
					read.KeysOnly = r.KeysOnly
				}
				read.CountOnly = r.CountOnly
				p.shaped = p.shaped || read.Limit > 0 || read.KeysOnly || read.CountOnly || read.OpenEnd
			}
			step.read = p.add(read)
		case *pb.RequestOp_RequestPut:
			r := o.RequestPut
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn put: key is required")
			}
			if err := refuseReservedTxnKey("put", r.Key, nil); err != nil {
				return nil, err
			}
			if err := refuseSQLiteTxnWrite("put", r.Key); err != nil {
				return nil, err
			}
			if r.IgnoreValue || r.IgnoreLease {
				// The planned put writes the request's value and lease; a put
				// keeping the stored ones is refused before anything is
				// proposed, rather than overwriting them.
				return nil, status.Error(codes.Unimplemented, "txn put with ignore_value or ignore_lease is not supported")
			}
			puts = append(puts, r.Key)
			if r.PrevKv {
				step.read = p.add(service.Op{Type: service.OpGet, Key: r.Key})
			}
			step.write = p.add(service.Op{Type: service.OpPut, Key: r.Key, Value: r.Value, LeaseID: r.Lease})
			p.writes = true
		case *pb.RequestOp_RequestDeleteRange:
			r := o.RequestDeleteRange
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn delete: key is required")
			}
			if err := refuseReservedTxnKey("delete", r.Key, r.RangeEnd); err != nil {
				return nil, err
			}
			start, end, open := etcdRangeBounds(r.Key, r.RangeEnd)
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
			compares, err := txnCompares(r.Compare)
			if err != nil {
				return nil, err
			}
			if step.success, err = txnBranchAt(r.Success, shaped, depth+1); err != nil {
				return nil, err
			}
			if step.failure, err = txnBranchAt(r.Failure, shaped, depth+1); err != nil {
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
				// The key-values the delete removed, as its own answer
				// reports them: none of the SQLite keys it left in place.
				var prev []*service.KeyValue
				for _, i := range step.deletes {
					prev = append(prev, resp.Responses[i].PrevKvs...)
				}
				del.PrevKvs = kvsToEtcd(prev)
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
		// The read was sent whole (txnBranchAt): the bounds and the limit
		// apply to the sorted keys here.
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

// txnReadOp is the service read of an etcd key and range end: a get of one
// key when the range end is empty, else a range over etcdRangeBounds.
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
func txnReadOp(key, rangeEnd []byte, shaped bool) (service.Op, error) {
	start, end, open := etcdRangeBounds(key, rangeEnd)
	if end == nil {
		return service.Op{Type: service.OpGet, Key: start}, nil
	}
	if !open {
		return service.Op{Type: service.OpRange, Key: start, RangeEnd: end}, nil
	}
	if !shaped {
		return service.Op{}, readOptionsUnavailable("range")
	}
	return service.Op{Type: service.OpRange, Key: start, RangeEnd: []byte{0}, OpenEnd: true}, nil
}

// txnRangeReorders reports whether a transaction range read's answer is not
// its range's first keys in ascending key order: a sort by another order or
// target, or a create or mod revision bound, which txnRangeResponse applies
// before the limit, so the read is sent without the limit.
func txnRangeReorders(r *pb.RangeRequest) bool {
	if r.SortTarget != pb.RangeRequest_KEY || (r.SortOrder != pb.RangeRequest_NONE && r.SortOrder != pb.RangeRequest_ASCEND) {
		return true
	}
	return r.MinModRevision != 0 || r.MaxModRevision != 0 || r.MinCreateRevision != 0 || r.MaxCreateRevision != 0
}

// readOptionsUnavailable refuses, as Unavailable, an op only the read
// options can carry (an open range end, or a ranged delete that leaves the
// SQLite keyspace in place) while the cluster has not activated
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

// etcdRangeBounds maps an etcd key and range end to the [start, end) the
// store reads: an empty range end is the one key (end nil); a range end of a
// single 0x00 byte is every key from key on, and with key "\x00" every key,
// as Range reads them. Those two answer open, with end allKeysEnd, the bound
// a reader without an open end stops at.
func etcdRangeBounds(key, rangeEnd []byte) (start, end []byte, open bool) {
	if len(rangeEnd) == 0 {
		return key, nil, false
	}
	if isAllKeys(key, rangeEnd) {
		// etcd's all-keys range starts at "\x00", which is the reserved
		// 0x00 namespace here; a transaction naming it is refused. Every
		// client key sorts at or above "\x01".
		return []byte{1}, bytes.Clone(allKeysEnd), true
	}
	if len(rangeEnd) == 1 && rangeEnd[0] == 0 {
		return key, bytes.Clone(allKeysEnd), true
	}
	return key, rangeEnd, false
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
