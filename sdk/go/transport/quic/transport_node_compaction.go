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
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/compactionconv"
)

// NodeCompaction returns the platform's node-keyspace compaction policy by
// calling admin.GetNodeCompaction.
func (t *Transport) NodeCompaction(ctx context.Context) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	respPayload, err := t.call(ctx, "admin.GetNodeCompaction", nil)
	if err != nil {
		return nil, err
	}
	return decodeNodeCompaction("NodeCompaction", respPayload)
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy by
// calling admin.SetNodeCompaction.
func (t *Transport) SetNodeCompaction(ctx context.Context, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(&pb.SetNodeCompactionRequest{Compaction: compactionconv.ToProto(policy)})
	if err != nil {
		return nil, &transport.RequestError{Method: "SetNodeCompaction", Err: err}
	}
	respPayload, err := t.call(ctx, "admin.SetNodeCompaction", payload)
	if err != nil {
		return nil, err
	}
	return decodeNodeCompaction("SetNodeCompaction", respPayload)
}

func decodeNodeCompaction(method string, payload []byte) (*transport.DatabaseCompactionConfig, error) {
	var resp pb.NodeCompactionResponse
	if err := proto.Unmarshal(payload, &resp); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return compactionconv.FromProto(resp.GetCompaction()), nil
}
