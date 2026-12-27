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

package transport

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// ServicePrincipal is one tenant's service account: a record of kind svc that
// a policy's service subjects name.
type ServicePrincipal = serviceprincipal.ServicePrincipal

// CreateServicePrincipalRequest names a service principal to create. An empty
// TenantID means the caller's tenant; any other tenant is refused.
type CreateServicePrincipalRequest = serviceprincipal.CreateRequest

// ListServicePrincipalsRequest asks for one page of a tenant's service
// principals. An empty TenantID means the caller's tenant; any other tenant is
// refused.
type ListServicePrincipalsRequest = serviceprincipal.ListRequest

// ListServicePrincipalsResponse is one page of a tenant's service principals.
type ListServicePrincipalsResponse = serviceprincipal.ListResponse

// ServicePrincipalClient manages the caller's tenant service principals.
//
// A policy's service subject resolves to the active record of that name in
// the policy's tenant. While there is none, or it is disabled, an allow that
// names the service does not apply and a deny still does. An identifier of
// another tenant reads as not found.
type ServicePrincipalClient interface {
	// CreateServicePrincipal creates an active service principal. The name is
	// unique within the tenant.
	CreateServicePrincipal(ctx context.Context, req *CreateServicePrincipalRequest) (*ServicePrincipal, error)

	// GetServicePrincipal reads one service principal by its identifier. The
	// identifier of a deleted one answers with its name and Deleted true.
	GetServicePrincipal(ctx context.Context, id string) (*ServicePrincipal, error)

	// ListServicePrincipals returns one page of the tenant's service
	// principals.
	ListServicePrincipals(ctx context.Context, req *ListServicePrincipalsRequest) (*ListServicePrincipalsResponse, error)

	// DisableServicePrincipal stops a service principal from resolving as a
	// policy subject and returns the disabled record.
	DisableServicePrincipal(ctx context.Context, id string) (*ServicePrincipal, error)

	// DeleteServicePrincipal removes a service principal for good. A new one of
	// the same name gets a new identifier; the old one is never given out
	// again.
	DeleteServicePrincipal(ctx context.Context, id string) error
}
