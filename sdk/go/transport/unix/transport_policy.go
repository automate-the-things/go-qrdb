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

package unix

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/policywire"
)

// Compile-time interface assertion.
var _ transport.ABACPolicyClient = (*Transport)(nil)

// ABACPolicyClient implementation: the QRDBService *ABACPolicy RPCs over the
// Unix socket, issued through the policywire.Caller the gRPC and Unix
// transports share. The server handlers live in
// pkg/api/grpc/service_policy.go.

// policies returns the shared RPC caller over this transport's client.
func (t *Transport) policies() policywire.Caller {
	return policywire.Caller{Client: t.client, MapError: mapGRPCError}
}

// CreateABACPolicy stores a new policy and returns the stored document.
func (t *Transport) CreateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.policies().Create(ctx, policy)
}

// GetABACPolicy returns one stored policy.
func (t *Transport) GetABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) (*abac.Policy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.policies().Get(ctx, req)
}

// ListABACPolicies returns one page of the tenant's policies.
func (t *Transport) ListABACPolicies(ctx context.Context, req *transport.ABACPolicyListRequest) (*transport.ABACPolicyListResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.policies().List(ctx, req)
}

// UpdateABACPolicy replaces an existing policy's document.
func (t *Transport) UpdateABACPolicy(ctx context.Context, policy *abac.Policy) (*abac.Policy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.policies().Update(ctx, policy)
}

// DeleteABACPolicy removes one policy.
func (t *Transport) DeleteABACPolicy(ctx context.Context, req *transport.ABACPolicyRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	return t.policies().Delete(ctx, req)
}
