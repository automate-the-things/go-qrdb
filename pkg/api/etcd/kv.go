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

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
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
// What the translation cannot carry is refused with Unimplemented, never run
// outside the transaction: a compare with a range end, a compare on a lease,
// a range op at a past revision, and a nested txn.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}
	compares, err := txnCompares(req.Compare)
	if err != nil {
		return nil, err
	}
	// A branch, its nested transactions included, that puts one key twice
	// or puts a key one of its deletes covers is refused before anything
	// is proposed, as etcd refuses it.
	for _, branch := range [][]*pb.RequestOp{req.Success, req.Failure} {
		if _, _, err := txnWriteSets(branch); err != nil {
			return nil, err
		}
	}
	success, err := txnBranch(req.Success)
	if err != nil {
		return nil, err
	}
	failure, err := txnBranch(req.Failure)
	if err != nil {
		return nil, err
	}
	// An etcd write answers with the revision it wrote at; a store without
	// revision history has none (see Put).
	if (success.writes || failure.writes) && !keepsRevisionHistory(s.mvccSvc) {
		return nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}
	if txnKeepsCurrent(req.Success) || txnKeepsCurrent(req.Failure) {
		return s.txnKeepingCurrent(ctx, req, compares)
	}

	resp, err := s.txSvc.Execute(ctx, compares, success.ops, failure.ops)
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

// keptKey is a key a put with ignore_value or ignore_lease keeps the value or
// lease of, as read before the entry; absent when the key has none.
type keptKey struct {
	value  []byte
	lease  int64
	mod    int64
	absent bool
}

// txnKeepsCurrent reports whether a branch holds a put with ignore_value or
// ignore_lease.
func txnKeepsCurrent(ops []*pb.RequestOp) bool {
	for _, op := range ops {
		if put := op.GetRequestPut(); put != nil && (put.IgnoreValue || put.IgnoreLease) {
			return true
		}
	}
	return false
}

// txnKeepingCurrent runs a Txn whose puts keep a key's current value or lease
// (ignore_value, ignore_lease). Each kept key is read, and the Txn runs as
// the nested transaction of an entry; each of its branches runs as a further
// nested transaction whose compares are that every key that branch keeps
// still has the mod revision read, so the value or lease a put keeps is the
// one the entry sees. A write in between to a key the chosen branch keeps
// fails its guard, the branch writes nothing, and the Txn is tried again; a
// write to a key only the other branch keeps does not. A branch that keeps
// the value or lease of an absent key runs as no operation at all, and when
// it is the branch the entry chose the Txn answers etcd's key-not-found
// error, having written nothing.
func (s *kvServer) txnKeepingCurrent(ctx context.Context, req *pb.TxnRequest, compares []service.Compare) (*pb.TxnResponse, error) {
	for attempt := 0; attempt < putKeepRetries; attempt++ {
		kept := make(map[string]keptKey)
		successGuards, err := s.readKept(ctx, req.Success, kept)
		if err != nil {
			return nil, err
		}
		failureGuards, err := s.readKept(ctx, req.Failure, kept)
		if err != nil {
			return nil, err
		}
		success, successAbsent, err := keptBranch(req.Success, kept)
		if err != nil {
			return nil, err
		}
		failure, failureAbsent, err := keptBranch(req.Failure, kept)
		if err != nil {
			return nil, err
		}
		// Each branch is guarded on its own kept keys: a write to a key
		// only the branch the compares did not choose keeps changes
		// nothing.
		guarded := func(guards []service.Compare, ops []service.Op) []service.Op {
			return []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Compares: guards, Success: ops}}}
		}
		nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
			Compares: compares,
			Success:  guarded(successGuards, success.ops),
			Failure:  guarded(failureGuards, failure.ops),
		}}
		resp, err := s.txSvc.Execute(ctx, nil, []service.Op{nested}, nil)
		if err != nil {
			var leaseGone *service.LeaseNotFoundError
			if errors.As(err, &leaseGone) && s.keptLeaseStale(ctx, kept) {
				// A lease a put keeps was revoked, and its key with it,
				// after the read: read the key again.
				continue
			}
			return nil, revisionStatus("txn", err)
		}
		if len(resp.Responses) != 1 || resp.Responses[0].Txn == nil ||
			len(resp.Responses[0].Txn.Responses) != 1 || resp.Responses[0].Txn.Responses[0].Txn == nil {
			return nil, status.Error(codes.Internal, "txn: the entry did not answer its nested transaction")
		}
		chosen := resp.Responses[0].Txn
		inner := chosen.Responses[0].Txn
		if !inner.Succeeded {
			// A key the chosen branch keeps changed after the read: the
			// branch wrote nothing; read it again.
			continue
		}
		executed, absent := failure, failureAbsent
		if chosen.Succeeded {
			executed, absent = success, successAbsent
		}
		if absent {
			return nil, rpctypes.ErrGRPCKeyNotFound
		}
		header := responseHeader(s.clusterID, s.memberID, resp.Revision, 0)
		return &pb.TxnResponse{
			Header:    header,
			Succeeded: chosen.Succeeded,
			Responses: executed.responses(inner, header),
		}, nil
	}
	return nil, status.Errorf(codes.Aborted, "txn: a kept key changed on each of %d attempts", putKeepRetries)
}

// readKept reads, into kept, each key a put of branch keeps the value or
// lease of (ignore_value, ignore_lease), and answers the branch's guards:
// that each of those keys' mod revision is still the one read (0 for an
// absent key).
func (s *kvServer) readKept(ctx context.Context, branch []*pb.RequestOp, kept map[string]keptKey) ([]service.Compare, error) {
	var guards []service.Compare
	seen := make(map[string]struct{})
	for _, op := range branch {
		put := op.GetRequestPut()
		if put == nil || (!put.IgnoreValue && !put.IgnoreLease) {
			continue
		}
		key := string(put.Key)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		k, read := kept[key]
		if !read {
			var err error
			if k, err = s.readKeptKey(ctx, key); err != nil {
				return nil, err
			}
			kept[key] = k
		}
		guards = append(guards, service.Compare{
			Key: put.Key, Target: service.CompareModRevision,
			Result: service.CompareEqual, ModRevision: k.mod,
		})
	}
	return guards, nil
}

// readKeptKey reads key's value, lease and mod revision, or reports it
// absent.
func (s *kvServer) readKeptKey(ctx context.Context, key string) (keptKey, error) {
	cur, err := s.mvccSvc.GetRevision(ctx, key)
	if err != nil {
		var notFound interface{ KeyNotFound() string }
		if !errors.As(err, &notFound) {
			return keptKey{}, revisionStatus("txn put", err)
		}
		return keptKey{absent: true}, nil
	}
	return keptKey{value: cur.Value, lease: cur.LeaseID, mod: cur.ModRevision}, nil
}

// keptLeaseStale reports whether a key whose lease a put kept has changed
// since it was read: the lease the put carries may then be one revoked
// since, and the Txn is read again rather than refused for it. A kept lease
// whose key is unchanged, or a lease the client named, stays the client's
// to answer for.
func (s *kvServer) keptLeaseStale(ctx context.Context, kept map[string]keptKey) bool {
	for key, k := range kept {
		if k.absent || k.lease == 0 {
			continue
		}
		now, err := s.readKeptKey(ctx, key)
		if err == nil && (now.absent || now.mod != k.mod) {
			return true
		}
	}
	return false
}

// keptBranch plans a branch with each ignore_value or ignore_lease put given
// the value or lease kept, and reports a branch that keeps those of an absent
// key, which is planned as no operation.
func keptBranch(in []*pb.RequestOp, kept map[string]keptKey) (*txnPlan, bool, error) {
	out := make([]*pb.RequestOp, len(in))
	for i, op := range in {
		put := op.GetRequestPut()
		if put == nil || (!put.IgnoreValue && !put.IgnoreLease) {
			out[i] = op
			continue
		}
		k := kept[string(put.Key)]
		if k.absent {
			return &txnPlan{}, true, nil
		}
		p := &pb.PutRequest{Key: put.Key, Value: put.Value, Lease: put.Lease, PrevKv: put.PrevKv}
		if put.IgnoreValue {
			p.Value = k.value
		}
		if put.IgnoreLease {
			p.Lease = k.lease
		}
		out[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: p}}
	}
	plan, err := txnBranch(out)
	return plan, false, err
}

// txnInterval is the keys a delete of a Txn branch covers, in etcd's terms
// (before etcdRangeBounds maps them to the store's): [start, end), every key
// from start on when end is nil.
type txnInterval struct {
	start, end []byte
}

// etcdInterval is the interval of an etcd key and range end as etcd reads
// it: an empty range end is the one key, a range end of one 0x00 byte every
// key from key on. It is the client's interval, never the store's, so an
// all-keys delete covers a client key that begins with a 0x00 byte too.
func etcdInterval(key, rangeEnd []byte) txnInterval {
	switch {
	case len(rangeEnd) == 0:
		return txnInterval{start: key, end: append(bytes.Clone(key), 0)}
	case len(rangeEnd) == 1 && rangeEnd[0] == 0:
		return txnInterval{start: key}
	}
	return txnInterval{start: key, end: rangeEnd}
}

// covers reports whether key is in the interval.
func (iv txnInterval) covers(key []byte) bool {
	return bytes.Compare(key, iv.start) >= 0 && (iv.end == nil || bytes.Compare(key, iv.end) < 0)
}

// txnIntervalSet is the deletes of a branch, looked up by key in
// logarithmic time: sorted by start, with the furthest end reached by each
// prefix, so a key is covered when the furthest end of the intervals that
// start at or before it lies past it.
type txnIntervalSet struct {
	ivs    []txnInterval
	maxEnd [][]byte // maxEnd[i] is the furthest end of ivs[:i+1]; nil is unbounded
	sorted bool
}

func (s *txnIntervalSet) add(ivs ...txnInterval) {
	s.ivs = append(s.ivs, ivs...)
	s.sorted = false
}

func (s *txnIntervalSet) covers(key []byte) bool {
	if len(s.ivs) == 0 {
		return false
	}
	if !s.sorted {
		sort.Slice(s.ivs, func(i, j int) bool { return bytes.Compare(s.ivs[i].start, s.ivs[j].start) < 0 })
		s.maxEnd = s.maxEnd[:0]
		var furthest []byte
		for i, iv := range s.ivs {
			if i == 0 || (furthest != nil && (iv.end == nil || bytes.Compare(iv.end, furthest) > 0)) {
				furthest = iv.end
			}
			s.maxEnd = append(s.maxEnd, furthest)
		}
		s.sorted = true
	}
	// The last interval that starts at or before key.
	i := sort.Search(len(s.ivs), func(i int) bool { return bytes.Compare(s.ivs[i].start, key) > 0 }) - 1
	return i >= 0 && (s.maxEnd[i] == nil || bytes.Compare(key, s.maxEnd[i]) < 0)
}

// txnPutsMeet reports whether one of ivs covers a key of puts, each interval
// looked up in the sorted keys.
func txnPutsMeet(puts map[string]struct{}, ivs []txnInterval) bool {
	if len(puts) == 0 || len(ivs) == 0 {
		return false
	}
	keys := make([]string, 0, len(puts))
	for k := range puts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, iv := range ivs {
		i := sort.SearchStrings(keys, string(iv.start))
		if i < len(keys) && iv.covers([]byte(keys[i])) {
			return true
		}
	}
	return false
}

// txnWriteSets answers the keys a branch puts and the ranges it deletes, its
// nested transactions included, and etcd's duplicate-key error when the
// branch puts one key twice or puts a key one of its deletes covers. It is
// etcd's check (checkIntervals) on the client's keys: the deletes of a level
// are collected first; a nested transaction's puts may not repeat a put or
// meet a delete collected so far, nor its deletes meet a put an earlier
// sibling made, though its two branches may write the same keys, as only one
// runs; the level's own puts are checked last, against every put and delete
// of the level and of its nested transactions.
func txnWriteSets(reqs []*pb.RequestOp) (map[string]struct{}, []txnInterval, error) {
	var dels txnIntervalSet
	for _, op := range reqs {
		if d := op.GetRequestDeleteRange(); d != nil {
			dels.add(etcdInterval(d.Key, d.RangeEnd))
		}
	}
	puts := make(map[string]struct{})
	for _, op := range reqs {
		nested := op.GetRequestTxn()
		if nested == nil {
			continue
		}
		putsThen, delsThen, err := txnWriteSets(nested.Success)
		if err != nil {
			return nil, nil, err
		}
		putsElse, delsElse, err := txnWriteSets(nested.Failure)
		if err != nil {
			return nil, nil, err
		}
		if txnPutsMeet(puts, delsThen) || txnPutsMeet(puts, delsElse) {
			return nil, nil, rpctypes.ErrGRPCDuplicateKey
		}
		for _, branch := range []map[string]struct{}{putsThen, putsElse} {
			for k := range branch {
				if _, dup := puts[k]; dup || dels.covers([]byte(k)) {
					return nil, nil, rpctypes.ErrGRPCDuplicateKey
				}
			}
		}
		for _, branch := range []map[string]struct{}{putsThen, putsElse} {
			for k := range branch {
				puts[k] = struct{}{}
			}
		}
		dels.add(delsThen...)
		dels.add(delsElse...)
	}
	for _, op := range reqs {
		put := op.GetRequestPut()
		if put == nil {
			continue
		}
		k := string(put.Key)
		if _, dup := puts[k]; dup || dels.covers(put.Key) {
			return nil, nil, rpctypes.ErrGRPCDuplicateKey
		}
		puts[k] = struct{}{}
	}
	return puts, dels.ivs, nil
}

// txnCompares translates etcd compares to the transaction service's.
func txnCompares(in []*pb.Compare) ([]service.Compare, error) {
	out := make([]service.Compare, 0, len(in))
	for _, c := range in {
		if len(c.Key) == 0 {
			return nil, status.Error(codes.InvalidArgument, "txn compare: key is required")
		}
		if len(c.RangeEnd) != 0 {
			return nil, status.Error(codes.Unimplemented, "txn compare with a range_end is not supported")
		}
		cmp := service.Compare{Key: c.Key}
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
			// the key must exist (create revision above 0) as well.
			out = append(out, service.Compare{
				Key: c.Key, Target: service.CompareCreateRevision,
				Result: service.CompareGreater, CreateRevision: 0,
			})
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
func txnBranch(in []*pb.RequestOp) (*txnPlan, error) {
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
			// A count-only range reads no values at apply, so the
			// reply budget is not spent on entries it never returns.
			read := txnReadOp(r.Key, r.RangeEnd)
			read.CountOnly = r.CountOnly
			step.read = p.add(read)
		case *pb.RequestOp_RequestPut:
			r := o.RequestPut
			if len(r.Key) == 0 {
				return nil, status.Error(codes.InvalidArgument, "txn put: key is required")
			}
			if r.IgnoreValue && len(r.Value) != 0 {
				return nil, rpctypes.ErrGRPCValueProvided
			}
			if r.IgnoreLease && r.Lease != 0 {
				return nil, rpctypes.ErrGRPCLeaseProvided
			}
			// A put of a SQLite key is refused as sqlitevfs.GuardedMVCC
			// refuses it: only the SQLite VFS writes a database's pages.
			if err := sqlitevfs.RefuseKey(r.Key); err != nil {
				return nil, revisionStatus("txn put", err)
			}
			if r.PrevKv {
				step.read = p.add(txnReadOp(r.Key, nil))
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
			start, end := etcdRangeBounds(r.Key, r.RangeEnd)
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
						read = txnReadOp(r.Key, nil)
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
				for _, i := range step.prevReads {
					del.PrevKvs = append(del.PrevKvs, kvsToEtcd(resp.Responses[i].Kvs)...)
				}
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
// key when the range end is empty, else a range over etcdRangeBounds.
func txnReadOp(key, rangeEnd []byte) service.Op {
	start, end := etcdRangeBounds(key, rangeEnd)
	if end == nil {
		return service.Op{Type: service.OpGet, Key: start}
	}
	return service.Op{Type: service.OpRange, Key: start, RangeEnd: end}
}

// etcdRangeBounds maps an etcd key and range end to the [start, end) the
// store reads: an empty range end is the one key (end nil); a range end of a
// single 0x00 byte is every key from key on, and with key "\x00" every key,
// as Range reads them.
func etcdRangeBounds(key, rangeEnd []byte) ([]byte, []byte) {
	if len(rangeEnd) == 0 {
		return key, nil
	}
	if isAllKeys(key, rangeEnd) {
		// etcd's all-keys range starts at "\x00", which is the reserved
		// 0x00 namespace here; a transaction naming it is refused. Every
		// client key sorts at or above "\x01".
		return []byte{1}, allKeysEnd
	}
	if len(rangeEnd) == 1 && rangeEnd[0] == 0 {
		return key, allKeysEnd
	}
	return key, rangeEnd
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
