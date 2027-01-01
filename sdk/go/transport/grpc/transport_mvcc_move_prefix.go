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

package grpc

import (
	"context"
	"strconv"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MovePrefix moves every live key under req.Src to req.Dst in one revision
// with req.Ops, once req.Compares hold and the live count under Src equals
// req.ExpectedKeys, and returns that revision.
func (t *Transport) MovePrefix(ctx context.Context, req *transport.MovePrefixRequest) (int64, error) {
	if t.closed.Load() {
		return 0, &transport.ClosedError{}
	}
	if req == nil {
		return 0, &transport.RequestError{Method: "MovePrefix", Err: &transport.NilRequestError{}}
	}
	pbReq, err := movePrefixToProto(req)
	if err != nil {
		return 0, &transport.RequestError{Method: "MovePrefix", Err: err}
	}
	resp, err := t.client.MovePrefix(ctx, pbReq)
	if err != nil {
		return 0, mapGRPCError("MovePrefix", err)
	}
	return resp.GetRevision(), nil
}

// movePrefixToProto converts with the transaction converters, so an op or
// compare means what it means in a transaction.
func movePrefixToProto(req *transport.MovePrefixRequest) (*pb.MovePrefixRequest, error) {
	ops := make([]*pb.Op, len(req.Ops))
	for i, op := range req.Ops {
		if _, ok := sdkOpTypeToProto[op.Type]; !ok {
			return nil, &transport.UnknownEnumError{Field: "ops[" + strconv.Itoa(i) + "].type", Value: int(op.Type)}
		}
		ops[i] = sdkOpToProto(op)
	}
	compares := make([]*pb.Compare, len(req.Compares))
	for i, c := range req.Compares {
		if _, ok := sdkCompareTargetToProto[c.Target]; !ok {
			return nil, &transport.UnknownEnumError{Field: "compares[" + strconv.Itoa(i) + "].target", Value: int(c.Target)}
		}
		if _, ok := sdkCompareResultToProto[c.Result]; !ok {
			return nil, &transport.UnknownEnumError{Field: "compares[" + strconv.Itoa(i) + "].result", Value: int(c.Result)}
		}
		compares[i] = sdkCompareToProto(c)
	}
	return &pb.MovePrefixRequest{
		Src:          req.Src,
		Dst:          req.Dst,
		ExpectedKeys: req.ExpectedKeys,
		Ops:          ops,
		Compares:     compares,
	}, nil
}
