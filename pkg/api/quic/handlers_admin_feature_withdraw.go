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
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// handleWithdrawFeature unmarshals a WithdrawFeatureRequest, has this node's
// system-shard replica withdraw the named cluster feature's activation and
// answers with the feature's decision record as a WithdrawFeatureResponse. A
// committed activation and a feature this node does not gate are refused
// with their structured-refusal reasons. The method requires
// admin:feature_withdraw (ScopeCross: system tenant only).
func (s *Server) handleWithdrawFeature(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.WithdrawFeatureRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	withdrawer, ok := s.adminSvc.(service.FeatureWithdrawer)
	if !ok {
		return nil, &service.FeatureWithdrawUnsupportedError{}
	}
	withdrawal, err := withdrawer.WithdrawFeature(ctx, feature.Feature(req.GetFeature()))
	if err != nil {
		return nil, err
	}
	resp, err := proto.Marshal(&pb.WithdrawFeatureResponse{
		NodeId:      withdrawal.NodeID,
		Feature:     withdrawal.Feature,
		Decision:    withdrawal.Decision,
		WithdrawnBy: withdrawal.WithdrawnBy,
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
