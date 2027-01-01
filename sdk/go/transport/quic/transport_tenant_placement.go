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
