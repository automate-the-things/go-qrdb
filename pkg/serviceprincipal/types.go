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
	// StateDeleted is the answer to a read of a deleted principal's
	// identifier. No record is stored in it.
	StateDeleted State = "deleted"
)

// ServicePrincipal is a service of one tenant.
type ServicePrincipal struct {
	// ID is generated at create, unique, never derived from the name and never
	// given out again after a delete.
	ID string `json:"id"`
	// TenantID is the tenant that owns the principal.
	TenantID string `json:"tenantId"`
	// Kind is always KindService.
	Kind string `json:"kind"`
	// Name is unique among the tenant's service principals and does not
	// change. It is one SPIFFE ID path segment.
	Name string `json:"name"`
	// State is StateActive or StateDisabled, and StateDeleted only as the
	// answer to a read of a deleted principal's identifier.
	State State `json:"state"`
	// CreatedAt and UpdatedAt are in UTC. Of a deleted principal, UpdatedAt is
	// the time of the delete and CreatedAt is zero: it is not kept.
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// Active reports whether the principal may be used. Any state other than
// StateActive, an unknown one included, is not active.
func (p *ServicePrincipal) Active() bool { return p != nil && p.State == StateActive }

// Deleted reports whether p stands for a deleted principal: its identifier and
// name are kept so that an audit record resolves, and it proves nothing.
func (p *ServicePrincipal) Deleted() bool { return p != nil && p.State == StateDeleted }

// CreateRequest creates a service principal.
type CreateRequest struct {
	// TenantID is the caller's tenant or empty. Any other is refused.
	TenantID string `json:"tenantId,omitempty"`
	// Name is the principal's name.
	Name string `json:"name"`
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
