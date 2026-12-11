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
	"context"
	"errors"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

	rev, _ := s.mvccSvc.CurrentRevision(ctx)

	// Single-key get: no RangeEnd.
	if len(req.RangeEnd) == 0 {
		kv, err := s.mvccSvc.GetRevision(ctx, string(req.Key))
		if err != nil {
			// Key not found returns an empty result, not an error in etcd semantics.
			return &pb.RangeResponse{
				Header: responseHeader(s.clusterID, s.memberID, rev, 0),
				Count:  0,
			}, nil
		}
		return &pb.RangeResponse{
			Header: responseHeader(s.clusterID, s.memberID, rev, 0),
			Kvs:    kvsToEtcd([]*service.KeyValue{kv}),
			Count:  1,
		}, nil
	}

	// Build range options.
	var opts []service.RangeOption
	if req.Limit > 0 {
		opts = append(opts, service.WithLimit(req.Limit))
	}
	if req.Revision > 0 {
		opts = append(opts, service.WithRevision(req.Revision))
	}
	if req.CountOnly {
		opts = append(opts, service.WithCountOnly())
	}
	if req.KeysOnly {
		opts = append(opts, service.WithKeysOnly())
	}

	// Determine start/end keys.
	start := req.Key
	end := req.RangeEnd

	// Handle all-keys range: key="\x00", rangeEnd="\x00".
	if isAllKeys(start, end) {
		start = []byte{0}
		end = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	}

	kvs, count, _, err := s.mvccSvc.Range(ctx, start, end, opts...)
	if err != nil {
		return nil, revisionStatus("range", err)
	}

	return &pb.RangeResponse{
		Header: responseHeader(s.clusterID, s.memberID, rev, 0),
		Kvs:    kvsToEtcd(kvs),
		Count:  count,
	}, nil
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
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return status.Error(codes.Unavailable, op+": "+err.Error())
	}
	return status.Error(codes.Internal, op+": "+err.Error())
}
