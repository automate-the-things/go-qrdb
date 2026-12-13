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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// proposalCountingTxn counts the transactions the adapter hands on.
type proposalCountingTxn struct {
	service.TransactionServicer
	calls int
}

func (p *proposalCountingTxn) Execute(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
	p.calls++
	return &service.TransactionResponse{Succeeded: true}, nil
}

// nestedEtcdTxn nests a put levels transactions deep in the failure branch.
func nestedEtcdTxn(levels int) *pb.TxnRequest {
	req := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k")}}}}}
	for range levels {
		req = &pb.TxnRequest{Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: req}}}}
	}
	return req
}

// TestTxn_RefusesOverDepthBeforeProposal proves an etcd Txn nesting deeper
// than protocol.MaxTxnDepth is InvalidArgument and never reaches the
// transaction service, while the boundary depth translates.
func TestTxn_RefusesOverDepthBeforeProposal(t *testing.T) {
	tx := &proposalCountingTxn{}
	srv := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := srv.Txn(context.Background(), nestedEtcdTxn(protocol.MaxTxnDepth+1))
	if status.Code(err) != codes.InvalidArgument || tx.calls != 0 {
		t.Fatalf("over depth: Txn = %v after %d proposals, want InvalidArgument and none", err, tx.calls)
	}
	req := nestedEtcdTxn(protocol.MaxTxnDepth + 1)
	_, err = txnFromEtcd(req.Compare, req.Success, req.Failure, 0)
	var invalid *InvalidRequestError
	if !errors.As(err, &invalid) {
		t.Fatalf("over depth: txnFromEtcd = %v, want *InvalidRequestError", err)
	}
	req = nestedEtcdTxn(protocol.MaxTxnDepth)
	if _, err := txnFromEtcd(req.Compare, req.Success, req.Failure, 0); err != nil {
		t.Fatalf("boundary depth: txnFromEtcd = %v", err)
	}
}
