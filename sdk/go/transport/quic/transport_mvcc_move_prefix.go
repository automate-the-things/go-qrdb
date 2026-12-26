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
	"strconv"

	"google.golang.org/protobuf/proto"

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
	ops := make([]*pb.Op, len(req.Ops))
	for i, op := range req.Ops {
		// An unknown enum is refused before sending, so it never reaches
		// the wire as the protocol's zero value.
		if _, ok := opTypeToProto[op.Type]; !ok {
			return 0, &transport.RequestError{Method: "MovePrefix", Err: &transport.UnknownEnumError{Field: "ops[" + strconv.Itoa(i) + "].type", Value: int(op.Type)}}
		}
		ops[i] = opToProto(op)
	}
	compares := make([]*pb.Compare, len(req.Compares))
	for i, c := range req.Compares {
		if _, ok := compareTargetToProto[c.Target]; !ok {
			return 0, &transport.RequestError{Method: "MovePrefix", Err: &transport.UnknownEnumError{Field: "compares[" + strconv.Itoa(i) + "].target", Value: int(c.Target)}}
		}
		if _, ok := compareResultToProto[c.Result]; !ok {
			return 0, &transport.RequestError{Method: "MovePrefix", Err: &transport.UnknownEnumError{Field: "compares[" + strconv.Itoa(i) + "].result", Value: int(c.Result)}}
		}
		compares[i] = compareToProto(c)
	}
	payload, err := proto.Marshal(&pb.MovePrefixRequest{
		Src:          req.Src,
		Dst:          req.Dst,
		ExpectedKeys: req.ExpectedKeys,
		Ops:          ops,
		Compares:     compares,
	})
	if err != nil {
		return 0, &marshalError{Err: err}
	}
	resp, err := t.call(ctx, "mvcc.MovePrefix", payload)
	if err != nil {
		return 0, err
	}
	var pbResp pb.MovePrefixResponse
	if err := proto.Unmarshal(resp, &pbResp); err != nil {
		return 0, &unmarshalError{Err: err}
	}
	return pbResp.GetRevision(), nil
}
