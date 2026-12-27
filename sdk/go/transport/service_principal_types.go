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

// ServicePrincipalCredential is what proves a service principal: a workload
// certificate, by its name and issuer, or a client credential, by a reference
// to its secret. It never holds the secret.
type ServicePrincipalCredential = serviceprincipal.Credential

// BindServicePrincipalCertificateRequest names the workload certificate to
// bind to the service principal ID.
type BindServicePrincipalCertificateRequest = serviceprincipal.BindCertificateRequest

// ServicePrincipalClientCredential is a client credential just created, with
// its secret.
type ServicePrincipalClientCredential = serviceprincipal.ClientCredential

// ServicePrincipalManagement is what a managed service principal's creator
// decided: only the creator writes its roles, and only the transports named
// admit it.
type ServicePrincipalManagement = serviceprincipal.Management

// ServicePrincipalCreator names the principal that created a managed one, by
// its kind, tenant and identifier.
type ServicePrincipalCreator = serviceprincipal.Creator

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

	// GetServicePrincipal reads one service principal by its identifier.
	GetServicePrincipal(ctx context.Context, id string) (*ServicePrincipal, error)

	// ListServicePrincipals returns one page of the tenant's service
	// principals.
	ListServicePrincipals(ctx context.Context, req *ListServicePrincipalsRequest) (*ListServicePrincipalsResponse, error)

	// DisableServicePrincipal stops a service principal from resolving as a
	// policy subject and returns the disabled record.
	DisableServicePrincipal(ctx context.Context, id string) (*ServicePrincipal, error)

	// DeleteServicePrincipal removes a service principal for good. A new one of
	// the same name gets a new identifier.
	DeleteServicePrincipal(ctx context.Context, id string) error

	// BindServicePrincipalCertificate binds a workload certificate by its name
	// and issuer, and returns the record. The service then logs in by that
	// certificate. A pair the tenant already bound is refused.
	BindServicePrincipalCertificate(ctx context.Context, req *BindServicePrincipalCertificateRequest) (*ServicePrincipal, error)

	// CreateServicePrincipalClientCredential creates a client credential. The
	// answer is the only one that carries its secret; keep it, since it cannot
	// be read again.
	CreateServicePrincipalClientCredential(ctx context.Context, id string) (*ServicePrincipalClientCredential, error)

	// UnbindServicePrincipalCredential removes one credential of a service
	// principal. It proves the principal no more.
	UnbindServicePrincipalCredential(ctx context.Context, id, credentialID string) error

	// BindServicePrincipalRole binds a role of the tenant to a service
	// principal and returns the record. For a managed one, every caller but
	// its creator is refused. A role already bound changes nothing.
	BindServicePrincipalRole(ctx context.Context, id, roleID string) (*ServicePrincipal, error)

	// UnbindServicePrincipalRole removes a role from a service principal and
	// returns the record. For a managed one, every caller but its creator is
	// refused. A role that is not bound is refused.
	UnbindServicePrincipalRole(ctx context.Context, id, roleID string) (*ServicePrincipal, error)
}
