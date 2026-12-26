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
)

var _ transport.FeatureWithdrawer = (*Transport)(nil)

// WithdrawFeature has the connected node's system-shard replica withdraw the
// named cluster feature's activation and returns the feature's decision
// record, by calling admin.WithdrawFeature.
func (t *Transport) WithdrawFeature(ctx context.Context, feature string) (*transport.FeatureWithdrawal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(&pb.WithdrawFeatureRequest{Feature: feature})
	if err != nil {
		return nil, &transport.RequestError{Method: "WithdrawFeature", Err: err}
	}
	respPayload, err := t.call(ctx, "admin.WithdrawFeature", payload)
	if err != nil {
		return nil, err
	}
	var resp pb.WithdrawFeatureResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "WithdrawFeature", Err: err}
	}
	return &transport.FeatureWithdrawal{
		NodeID:      resp.GetNodeId(),
		Feature:     resp.GetFeature(),
		Decision:    resp.GetDecision(),
		WithdrawnBy: resp.GetWithdrawnBy(),
	}, nil
}
