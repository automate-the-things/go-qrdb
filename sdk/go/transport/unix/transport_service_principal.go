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

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantconv"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// ServicePrincipalClient implementation: the QRDBService *ServicePrincipal
// RPCs over the Unix socket, issued through the tenantconv.ServicePrincipalCaller the gRPC and Unix
// transports share.

func (t *Transport) principals() tenantconv.ServicePrincipalCaller {
	return tenantconv.ServicePrincipalCaller{Client: t.client, MapError: mapGRPCError}
}

// CreateServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.principals().Create(ctx, req)
}

// GetServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.principals().Get(ctx, id)
}

// ListServicePrincipals implements transport.ServicePrincipalClient.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.principals().List(ctx, req)
}

// DisableServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DisableServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.principals().Disable(ctx, id)
}

// DeleteServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DeleteServicePrincipal(ctx context.Context, id string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	return t.principals().Delete(ctx, id)
}
