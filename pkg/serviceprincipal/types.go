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

// Package serviceprincipal holds the service principal record: a service as a
// principal of one tenant, with its name and its state. A policy's service
// subjects resolve to it (pkg/auth/abac.ServiceResolver). Every operation is
// bound to the tenant of the caller's context.
package serviceprincipal

import (
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

// KindService is the kind every record of this package has.
const KindService = spiffe.KindService

// State is whether a service principal may be used.
type State string

const (
	// StateActive is the state a principal is created in.
	StateActive State = "active"
	// StateDisabled refuses the principal as a policy's subject.
	StateDisabled State = "disabled"
)

// ServicePrincipal is a service of one tenant.
type ServicePrincipal struct {
	// ID is generated at create, unique, and never derived from the name.
	ID string `json:"id"`
	// TenantID is the tenant that owns the principal.
	TenantID string `json:"tenantId"`
	// Kind is always KindService.
	Kind string `json:"kind"`
	// Name is unique among the tenant's service principals and does not
	// change. It is one SPIFFE ID path segment.
	Name string `json:"name"`
	// State is StateActive or StateDisabled.
	State State `json:"state"`
	// Credentials are what proves the principal at a login.
	Credentials []Credential `json:"credentials,omitempty"`
	// RoleIDs are the roles of the tenant bound to the principal.
	RoleIDs []string `json:"roleIds,omitempty"`
	// Management is set on a principal managed by its creator. It is written
	// at create and does not change.
	Management *Management `json:"management,omitempty"`
	// CreatedAt and UpdatedAt are in UTC.
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Active reports whether the principal may be used. Any state other than
// StateActive, an unknown one included, is not active.
func (p *ServicePrincipal) Active() bool { return p != nil && p.State == StateActive }

// CredentialKind is how a credential proves its principal.
type CredentialKind string

const (
	// CredentialCertificate is a workload certificate the tenant's own
	// authority issued, named by its name and its issuer.
	CredentialCertificate CredentialKind = "certificate"
	// CredentialClient is an identifier and a secret the server generated.
	CredentialClient CredentialKind = "client_credential"
)

// Credential is one credential of a service principal. It holds no secret.
type Credential struct {
	// ID is generated when the credential is bound.
	ID   string         `json:"id"`
	Kind CredentialKind `json:"kind"`
	// Name and Issuer are a certificate's: the name its svc SPIFFE ID
	// carries, and the hex SHA-256 of its issuing CA's
	// SubjectPublicKeyInfo.
	Name   string `json:"name,omitempty"`
	Issuer string `json:"issuer,omitempty"`
	// SecretRef is a client credential's: the name its secret has in the
	// tenant's credential store.
	SecretRef string `json:"secretRef,omitempty"`
	// CreatedAt is in UTC.
	CreatedAt time.Time `json:"createdAt"`
}

// BindCertificateRequest binds a workload certificate to a principal.
type BindCertificateRequest struct {
	// ID is the principal's identifier.
	ID string `json:"id"`
	// Name is the name in the certificate's SPIFFE ID,
	// spiffe://<tenant>/svc/<name>.
	Name string `json:"name"`
	// Issuer is the hex SHA-256 of the SubjectPublicKeyInfo of the CA that
	// issued the certificate.
	Issuer string `json:"issuer"`
}

// ClientCredential is a client credential just created. The secret is in no
// other answer and cannot be read again.
type ClientCredential struct {
	ServicePrincipal *ServicePrincipal `json:"servicePrincipal"`
	CredentialID     string            `json:"credentialId"`
	// ClientID and Secret are the user name and the password of the login.
	ClientID string `json:"clientId"`
	Secret   string `json:"secret"`
}

// CreateRequest creates a service principal.
type CreateRequest struct {
	// TenantID is the caller's tenant or empty. Any other is refused.
	TenantID string `json:"tenantId,omitempty"`
	// Name is the principal's name.
	Name string `json:"name"`
	// Managed makes the caller the principal's manager: see Management.
	Managed bool `json:"managed,omitempty"`
	// Transports are the transports a managed principal is accepted on, by
	// the names in auth.ServiceTransports. None accepts it nowhere. They are refused
	// on a principal that is not managed.
	Transports []string `json:"transports,omitempty"`
}

// ListRequest lists a tenant's service principals.
type ListRequest struct {
	// TenantID is the caller's tenant or empty. Any other is refused.
	TenantID string `json:"tenantId,omitempty"`
	// Page starts at 1; zero or less reads the first page.
	Page int `json:"page,omitempty"`
	// PageSize is at most 1000; zero or less is 50.
	PageSize int `json:"pageSize,omitempty"`
}

// ListResponse is one page of a tenant's service principals, by identifier.
type ListResponse struct {
	ServicePrincipals []*ServicePrincipal `json:"servicePrincipals"`
	Total             int                 `json:"total"`
	HasMore           bool                `json:"hasMore"`
}
