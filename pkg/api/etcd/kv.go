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
	return resp, nil
}

// rangeBounds maps an etcd key and range_end onto the store's half-open
// interval. An empty range_end is the single key (end nil); a range_end of
// "\x00" is every key from key on, and key "\x00" with it is every key.
func rangeBounds(key, rangeEnd []byte) ([]byte, []byte) {
	switch {
	case len(rangeEnd) == 0:
		return key, nil
	case isAllKeys(key, rangeEnd):
		return []byte{0}, rangeUpperBound()
	case bytes.Equal(rangeEnd, []byte{0}):
		return key, rangeUpperBound()
	default:
		return key, rangeEnd
	}
}

// rangeUpperBound is the end of a range with no upper key.
func rangeUpperBound() []byte {
	return []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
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
	if req.KeysOnly {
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

	// Get previous key-value if requested.
	var prevKV *service.KeyValue
	if req.PrevKv {
		prevKV, _ = s.mvccSvc.GetRevision(ctx, string(req.Key))
	}

	// An etcd put answers with the write's revision; a store without
	// revision history has none, and answering revision 0 would tell the
	// client its write is older than every other.
	if !keepsRevisionHistory(s.mvccSvc) {
		return nil, status.Error(codes.FailedPrecondition, (&RevisionHistoryRequiredError{}).Error())
	}

	// Use PutWithLease for all puts (lease 0 = no lease).
	kv, err := s.mvccSvc.PutWithLease(ctx, string(req.Key), req.Value, req.Lease)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "put: %v", err)
	}

	rev := kv.ModRevision

	resp := &pb.PutResponse{
		Header: responseHeader(s.clusterID, s.memberID, rev, 0),
	}
	if req.PrevKv && prevKV != nil {
		resp.PrevKv = kvToEtcd(prevKV)
	}

	return resp, nil
}

// DeleteRange handles etcd DeleteRange requests.
func (s *kvServer) DeleteRange(ctx context.Context, req *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if len(req.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	// Single key delete.
	if len(req.RangeEnd) == 0 {
		var prevKV *service.KeyValue
		if req.PrevKv {
			prevKV, _ = s.mvccSvc.GetRevision(ctx, string(req.Key))
		}

		err := s.mvccSvc.Delete(ctx, string(req.Key))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "delete: %v", err)
		}

		rev, _ := s.mvccSvc.CurrentRevision(ctx)
		resp := &pb.DeleteRangeResponse{
			Header:  responseHeader(s.clusterID, s.memberID, rev, 0),
			Deleted: 1,
		}
		if req.PrevKv && prevKV != nil {
			resp.PrevKvs = kvsToEtcd([]*service.KeyValue{prevKV})
		}
		return resp, nil
	}

	// Range delete: first get all keys in range, then delete each.
	kvs, _, _, err := s.mvccSvc.Range(ctx, req.Key, req.RangeEnd)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "delete range scan: %v", err)
	}

	var prevKvs []*service.KeyValue
	if req.PrevKv {
		prevKvs = kvs
	}

	for _, kv := range kvs {
		if err := s.mvccSvc.Delete(ctx, string(kv.Key)); err != nil {
			return nil, status.Errorf(codes.Internal, "delete range: %v", err)
		}
	}

	rev, _ := s.mvccSvc.CurrentRevision(ctx)
	resp := &pb.DeleteRangeResponse{
		Header:  responseHeader(s.clusterID, s.memberID, rev, 0),
		Deleted: int64(len(kvs)),
	}
	if req.PrevKv {
		resp.PrevKvs = kvsToEtcd(prevKvs)
	}
	return resp, nil
}

// Txn handles etcd Txn (transaction) requests.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}

	// Evaluate compares locally to determine which branch to execute.
	// etcd evaluates compares server-side, then applies success or failure ops.
	succeeded := true
	for _, cmp := range req.Compare {
		kv, err := s.mvccSvc.GetRevision(ctx, string(cmp.Key))
		if err != nil {
			// Key not found: comparison fails for most operations.
			succeeded = false
			break
		}
		if !evaluateCompare(cmp, kv) {
			succeeded = false
			break
		}
	}

	var ops []*pb.RequestOp
	if succeeded {
		ops = req.Success
	} else {
		ops = req.Failure
	}

	// Execute the selected branch.
	var responses []*pb.ResponseOp
	for _, op := range ops {
		respOp, err := s.executeOp(ctx, op)
		if err != nil {
			return nil, err
		}
		responses = append(responses, respOp)
	}

	rev, _ := s.mvccSvc.CurrentRevision(ctx)
	return &pb.TxnResponse{
		Header:    responseHeader(s.clusterID, s.memberID, rev, 0),
		Succeeded: succeeded,
		Responses: responses,
	}, nil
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

// executeOp executes a single RequestOp and returns the corresponding ResponseOp.
func (s *kvServer) executeOp(ctx context.Context, op *pb.RequestOp) (*pb.ResponseOp, error) {
	switch o := op.Request.(type) {
	case *pb.RequestOp_RequestRange:
		resp, err := s.Range(ctx, o.RequestRange)
		if err != nil {
			return nil, err
		}
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: resp}}, nil
	case *pb.RequestOp_RequestPut:
		resp, err := s.Put(ctx, o.RequestPut)
		if err != nil {
			return nil, err
		}
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: resp}}, nil
	case *pb.RequestOp_RequestDeleteRange:
		resp, err := s.DeleteRange(ctx, o.RequestDeleteRange)
		if err != nil {
			return nil, err
		}
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: resp}}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "unknown operation type")
	}
}

// evaluateCompare evaluates a single etcd Compare against a key-value.
func evaluateCompare(cmp *pb.Compare, kv *service.KeyValue) bool {
	var result int

	switch cmp.Target {
	case pb.Compare_VERSION:
		result = compareInt64(kv.Version, cmp.GetVersion())
	case pb.Compare_CREATE:
		result = compareInt64(kv.CreateRevision, cmp.GetCreateRevision())
	case pb.Compare_MOD:
		result = compareInt64(kv.ModRevision, cmp.GetModRevision())
	case pb.Compare_VALUE:
		result = bytes.Compare(kv.Value, cmp.GetValue())
	default:
		return false
	}

	switch cmp.Result {
	case pb.Compare_EQUAL:
		return result == 0
	case pb.Compare_GREATER:
		return result > 0
	case pb.Compare_LESS:
		return result < 0
	case pb.Compare_NOT_EQUAL:
		return result != 0
	default:
		return false
	}
}

// compareInt64 returns -1, 0, or 1.
func compareInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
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
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return status.Error(codes.Unavailable, op+": "+err.Error())
	}
	return status.Error(codes.Internal, op+": "+err.Error())
}
