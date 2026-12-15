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
