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
	"errors"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SetTenantPlacementPolicy records req's signed placement policy
// (tenant.SetPlacementPolicy).
func (t *Transport) SetTenantPlacementPolicy(ctx context.Context, req *transport.SetTenantPlacementPolicyRequest) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	payload, err := proto.Marshal(&pb.SetTenantPlacementPolicyRequest{Policy: req.Policy})
	if err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	return t.callPlacementPolicy(ctx, "SetTenantPlacementPolicy", "tenant.SetPlacementPolicy", req.TenantID, payload)
}

// GetTenantPlacementPolicy reads tenantID's current signed placement policy
// (tenant.GetPlacementPolicy).
func (t *Transport) GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(&pb.GetTenantPlacementPolicyRequest{TenantId: tenantID})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetTenantPlacementPolicy", Err: err}
	}
	return t.callPlacementPolicy(ctx, "GetTenantPlacementPolicy", "tenant.GetPlacementPolicy", tenantID, payload)
}

func (t *Transport) callPlacementPolicy(ctx context.Context, method, wireMethod, tenantID string, payload []byte) (*transport.TenantPlacementPolicy, error) {
	respBytes, err := t.call(ctx, wireMethod, payload)
	if err != nil {
		// A *transport.RequestError from call carries the status, the typed
		// refusal and the retry delay; a second wrapper would hide them from
		// errors.As.
		if reqErr := (*transport.RequestError)(nil); errors.As(err, &reqErr) {
			return nil, err
		}
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	var resp pb.TenantPlacementPolicyResponse
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return &transport.TenantPlacementPolicy{TenantID: tenantID, Found: resp.GetFound(), Policy: resp.GetPolicy()}, nil
}
