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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SetTenantPlacementPolicy records req's signed placement policy
// (tenants:update on its tenant). A refused policy is the transport's typed
// refusal, as on every network transport.
func (t *Transport) SetTenantPlacementPolicy(ctx context.Context, req *transport.SetTenantPlacementPolicyRequest) (*transport.TenantPlacementPolicy, error) {
	ctx, err := t.admit(ctx, "SetTenantPlacementPolicy")
	if err != nil {
		return nil, err
	}
	if t.placement == nil {
		return nil, &NilServiceError{Service: "PlacementPolicyServicer"}
	}
	if err := req.Validate(); err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	p, err := placementpolicy.Parse(req.Policy)
	if err != nil {
		return nil, placementPolicyError(err)
	}
	if err := t.authorizeTenantRecord(ctx, req.TenantID, permission.TenantsUpdate); err != nil {
		return nil, err
	}
	stored, err := t.placement.Set(ctx, p)
	if err != nil {
		return nil, placementPolicyError(err)
	}
	return tenantPlacementPolicy(req.TenantID, stored, true)
}

// GetTenantPlacementPolicy reads tenantID's current signed placement policy
// (tenants:read on the tenant).
func (t *Transport) GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*transport.TenantPlacementPolicy, error) {
	ctx, err := t.admit(ctx, "GetTenantPlacementPolicy")
	if err != nil {
		return nil, err
	}
	if t.placement == nil {
		return nil, &NilServiceError{Service: "PlacementPolicyServicer"}
	}
	if err := t.authorizeTenantRecord(ctx, tenantID, permission.TenantsRead); err != nil {
		return nil, err
	}
	p, found, err := t.placement.Get(ctx, tenantID)
	if err != nil {
		return nil, placementPolicyError(err)
	}
	return tenantPlacementPolicy(tenantID, p, found)
}

// placementPolicyError is err as the transport's typed refusal when it is a
// refused placement policy, else err.
func placementPolicyError(err error) error {
	if w := errclass.PlacementPolicyWireError(err); w != nil {
		return w
	}
	return err
}

// tenantPlacementPolicy renders p as its signer sent it, or found false.
func tenantPlacementPolicy(tenantID string, p placementpolicy.Policy, found bool) (*transport.TenantPlacementPolicy, error) {
	out := &transport.TenantPlacementPolicy{TenantID: tenantID}
	if !found {
		return out, nil
	}
	raw, err := p.Marshal()
	if err != nil {
		return nil, err
	}
	out.Found, out.Policy = true, raw
	return out, nil
}
