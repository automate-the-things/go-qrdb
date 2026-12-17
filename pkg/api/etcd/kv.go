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

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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
	// etcd's does. It is unlimited: count is every key in the range at the
	// read's revision, and more needs to know whether a key lies past the
	// limit after the revision bounds are applied.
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
