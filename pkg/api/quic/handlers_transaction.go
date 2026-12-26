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

package quic

import (
	"context"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// handleTransaction executes an atomic compare-and-swap transaction. It
// evaluates a set of preconditions (compares) and atomically applies the
// success operations when all pass, or the failure operations when any fail.
func (s *Server) handleTransaction(ctx context.Context, payload []byte) ([]byte, error) {
	txSvc, svcErr := s.txSvcFor(ctx)
	if svcErr != nil {
		return nil, svcErr
	}

	var req pb.TransactionRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}

	compares := make([]service.Compare, len(req.GetCompares()))
	for i, c := range req.GetCompares() {
		compares[i] = protoToCompare(c)
	}

	successOps := make([]service.Op, len(req.GetSuccessOps()))
	for i, op := range req.GetSuccessOps() {
		successOps[i] = protoToOp(op)
	}

	failureOps := make([]service.Op, len(req.GetFailureOps()))
	for i, op := range req.GetFailureOps() {
		failureOps[i] = protoToOp(op)
	}

	result, err := txSvc.Execute(ctx, compares, successOps, failureOps)
	if err != nil {
		return nil, err
	}

	responses := make([]*pb.OpResponse, len(result.Responses))
	for i, r := range result.Responses {
		responses[i] = opResponseToProto(r)
	}

	resp, err := proto.Marshal(&pb.TransactionResponse{
		Succeeded: result.Succeeded,
		Revision:  result.Revision,
		Responses: responses,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
