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
	"fmt"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyspaceEnd is the range end that stands for etcd's "every key from Key
// on" (a range end of one 0x00 byte), as Range answers it.
var keyspaceEnd = []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

// Txn answers an etcd Txn as one entry of the transaction service: the
// compares, range_end compares included, are decided at the entry's log
// position with an absent key as version, create revision and mod revision
// 0, and the chosen branch takes one revision. Each op answers with its own
// response and the header revision is the entry's.
func (s *kvServer) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	if s.txSvc == nil {
		return nil, status.Error(codes.Unimplemented, "transactions not available")
	}
	txn, err := txnFromEtcd(req.Compare, req.Success, req.Failure, 0)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	resp, err := s.txSvc.Execute(ctx, txn.Compares, txn.Success, txn.Failure)
	if err != nil {
		return nil, txnStatus(err)
	}
	return s.txnToEtcd(req.Success, req.Failure, resp)
}

// txnFromEtcd translates an etcd transaction, nested ones included, into the
// transaction service's compares and ops. depth is how deep this
// transaction nests; one deeper than protocol.MaxTxnDepth is refused before
// anything is proposed.
func txnFromEtcd(compares []*pb.Compare, success, failure []*pb.RequestOp, depth int) (*service.TxnOp, error) {
	if depth > protocol.MaxTxnDepth {
		return nil, &InvalidRequestError{Detail: fmt.Sprintf("txn: nested more than %d levels deep", protocol.MaxTxnDepth)}
	}
	txn := &service.TxnOp{}
	for _, c := range compares {
		cmp, err := compareFromEtcd(c)
		if err != nil {
			return nil, err
		}
		txn.Compares = append(txn.Compares, cmp)
	}
	var err error
	if txn.Success, err = opsFromEtcd(success, depth); err != nil {
		return nil, err
	}
	if txn.Failure, err = opsFromEtcd(failure, depth); err != nil {
		return nil, err
	}
	return txn, nil
}

func compareFromEtcd(c *pb.Compare) (service.Compare, error) {
	if len(c.Key) == 0 {
		return service.Compare{}, &InvalidRequestError{Detail: "compare key is required"}
	}
	cmp := service.Compare{Key: c.Key, RangeEnd: rangeEndFromEtcd(c.RangeEnd)}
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
		return service.Compare{}, &InvalidRequestError{Detail: fmt.Sprintf("unknown compare result %d", c.Result)}
	}
	switch c.Target {
	case pb.Compare_VERSION:
		cmp.Target, cmp.Version = service.CompareVersion, c.GetVersion()
	case pb.Compare_CREATE:
		cmp.Target, cmp.CreateRevision = service.CompareCreateRevision, c.GetCreateRevision()
	case pb.Compare_MOD:
		cmp.Target, cmp.ModRevision = service.CompareModRevision, c.GetModRevision()
	case pb.Compare_VALUE:
		cmp.Target, cmp.Value = service.CompareValue, c.GetValue()
	case pb.Compare_LEASE:
		cmp.Target, cmp.Lease = service.CompareLease, c.GetLease()
	default:
		return service.Compare{}, &InvalidRequestError{Detail: fmt.Sprintf("unknown compare target %d", c.Target)}
	}
	return cmp, nil
}

// rangeEndFromEtcd answers etcd's range end of one 0x00 byte, "every key
// from Key on", with the end Range uses for it.
func rangeEndFromEtcd(end []byte) []byte {
	if bytes.Equal(end, []byte{0}) {
		return keyspaceEnd
	}
	return end
}

func opsFromEtcd(reqs []*pb.RequestOp, depth int) ([]service.Op, error) {
	ops := make([]service.Op, 0, len(reqs))
	for _, r := range reqs {
		op, err := opFromEtcd(r, depth)
		if err != nil {
			return nil, err
		}
		ops = append(ops, op)
	}
	return ops, nil
}

func opFromEtcd(r *pb.RequestOp, depth int) (service.Op, error) {
	switch o := r.Request.(type) {
	case *pb.RequestOp_RequestRange:
		g := o.RequestRange
		if len(g.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "range key is required"}
		}
		if g.Limit != 0 || g.Revision != 0 || g.SortOrder != pb.RangeRequest_NONE || g.SortTarget != pb.RangeRequest_KEY ||
			g.KeysOnly || g.CountOnly || g.MinModRevision != 0 || g.MaxModRevision != 0 || g.MinCreateRevision != 0 || g.MaxCreateRevision != 0 {
			return service.Op{}, &InvalidRequestError{Detail: "a range in a transaction takes no limit, revision, sort, keys_only, count_only or revision filter"}
		}
		return service.Op{Type: service.OpGet, Key: g.Key, RangeEnd: rangeEndFromEtcd(g.RangeEnd)}, nil
	case *pb.RequestOp_RequestPut:
		p := o.RequestPut
		if len(p.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "put key is required"}
		}
		if p.IgnoreValue || p.IgnoreLease {
			return service.Op{}, &InvalidRequestError{Detail: "a put in a transaction takes no ignore_value or ignore_lease"}
		}
		return service.Op{Type: service.OpPut, Key: p.Key, Value: p.Value, LeaseID: p.Lease, PrevKV: p.PrevKv}, nil
	case *pb.RequestOp_RequestDeleteRange:
		d := o.RequestDeleteRange
		if len(d.Key) == 0 {
			return service.Op{}, &InvalidRequestError{Detail: "delete key is required"}
		}
		return service.Op{Type: service.OpDelete, Key: d.Key, RangeEnd: rangeEndFromEtcd(d.RangeEnd), PrevKV: d.PrevKv}, nil
	case *pb.RequestOp_RequestTxn:
		t := o.RequestTxn
		nested, err := txnFromEtcd(t.Compare, t.Success, t.Failure, depth+1)
		if err != nil {
			return service.Op{}, err
		}
		return service.Op{Type: service.OpTxn, Txn: nested}, nil
	default:
		return service.Op{}, &InvalidRequestError{Detail: "unknown operation type"}
	}
}

// txnToEtcd answers the branch the service chose, op by op, with the
// entry's revision in every header.
func (s *kvServer) txnToEtcd(success, failure []*pb.RequestOp, resp *service.TransactionResponse) (*pb.TxnResponse, error) {
	reqs := failure
	if resp.Succeeded {
		reqs = success
	}
	if len(resp.Responses) != len(reqs) {
		return nil, status.Errorf(codes.Internal, "txn: %d responses for %d ops", len(resp.Responses), len(reqs))
	}
	header := responseHeader(s.clusterID, s.memberID, resp.Revision, 0)
	out := &pb.TxnResponse{Header: header, Succeeded: resp.Succeeded, Responses: make([]*pb.ResponseOp, 0, len(reqs))}
	for i, r := range reqs {
		got := resp.Responses[i]
		switch o := r.Request.(type) {
		case *pb.RequestOp_RequestRange:
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{
				Header: header, Kvs: kvsToEtcd(got.Kvs), Count: rangeCount(got),
			}}})
		case *pb.RequestOp_RequestPut:
			put := &pb.PutResponse{Header: header}
			if o.RequestPut.PrevKv && len(got.PrevKvs) > 0 {
				put.PrevKv = kvToEtcd(got.PrevKvs[0])
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponsePut{ResponsePut: put}})
		case *pb.RequestOp_RequestDeleteRange:
			del := &pb.DeleteRangeResponse{Header: header, Deleted: got.Deleted}
			if o.RequestDeleteRange.PrevKv {
				del.PrevKvs = kvsToEtcd(got.PrevKvs)
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: del}})
		case *pb.RequestOp_RequestTxn:
			if got.Txn == nil {
				return nil, status.Error(codes.Internal, "txn: a nested transaction answered without its response")
			}
			nested, err := s.txnToEtcd(o.RequestTxn.Success, o.RequestTxn.Failure, got.Txn)
			if err != nil {
				return nil, err
			}
			out.Responses = append(out.Responses, &pb.ResponseOp{Response: &pb.ResponseOp_ResponseTxn{ResponseTxn: nested}})
		}
	}
	return out, nil
}

// rangeCount is the keys a get answered for: its Count, or the keys it
// returned when the response carries no count.
func rangeCount(got service.OpResponse) int64 {
	if got.Count > 0 {
		return got.Count
	}
	return int64(len(got.Kvs))
}

// txnStatus maps a refused or failed transaction to its gRPC status: a
// request the service refuses to encode is InvalidArgument, a write the
// service rejected before storing it is FailedPrecondition, an inactive
// feature is Unavailable.
func txnStatus(err error) error {
	var encode *service.EncodeRequestError
	if errors.As(err, &encode) {
		return status.Error(codes.InvalidArgument, "txn: "+err.Error())
	}
	var rejected *service.CommandRejectedError
	if errors.As(err, &rejected) {
		return status.Error(codes.FailedPrecondition, "txn: "+err.Error())
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return status.Error(codes.Unavailable, "txn: "+err.Error())
	}
	if isLeaseNotFound(err) {
		return rpctypes.ErrGRPCLeaseNotFound
	}
	return revisionStatus("txn", err)
}
