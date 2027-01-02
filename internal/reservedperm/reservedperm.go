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

// Package reservedperm is the one check of an identity against the mark
// permission.ReserveFor puts on a permission. It is internal: the RBAC
// authorizer and the ABAC decorator share it, and no consumer of the module
// can import it, so it adds no public contract.
package reservedperm

import (
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Check reports whether p is reserved for a service principal and, when it
// is, whether id is that principal. isHolder is false for a permission that
// is not reserved.
//
// The principal is the identity auth.NewServicePrincipal builds for the
// holder's name in the system tenant. A delegation to it and a tenant service
// ceremony in its name act for a tenant, so neither is the holder. Being the
// holder is not being granted p: the authorizer still asks whether the
// principal was given p by its exact name.
func Check(id *auth.Identity, p permission.Permission) (reserved, isHolder bool) {
	holder, reserved := permission.ReservedHolder(p)
	return reserved, reserved && isPrincipal(id, holder)
}

// isPrincipal reports whether id is the service principal name itself, in the
// system tenant. The tenant is compared exactly: an identity without one is
// not the principal.
func isPrincipal(id *auth.Identity, name string) bool {
	if id == nil || id.TenantID != tenantid.System {
		return false
	}
	if id.Subject != auth.ServicePrincipalSubjectPrefix+name || id.Metadata[auth.ServicePrincipalMetadataKey] != name {
		return false
	}
	if _, delegated := auth.DelegationOf(id); delegated {
		return false
	}
	return !auth.IsTenantServiceCeremony(id)
}
