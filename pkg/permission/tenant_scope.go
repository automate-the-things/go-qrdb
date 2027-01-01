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

package permission

// ---------------------------------------------------------------------------
// Tenant-scoped permissions
//
// The permissions registered here are tagged ScopeTenantOnly at init time.
// Unlike ScopeSelf permissions — which the system-tenant rule lifts across
// all tenants — a ScopeTenantOnly permission is admitted only when the
// identity is NOT in the system tenant AND the identity's tenant matches
// the request's target tenant. They encode "tenant-admin-only,
// system-admin-denied, no cross-tenant" semantics.
//
// The per-tenant barrier operations belong here: the per-tenant barrier
// custodies tenant-owned key material. A platform (system) operator must
// not be able to initialize, unseal, or seal another tenant's barrier, and
// a tenant admin must not be able to act on a tenant other than their own.
// ---------------------------------------------------------------------------

// tenantOnlyPermissions returns every strictly tenant-local permission as a
// single slice. The init() function below registers each permission in the
// global registry and tags it ScopeTenantOnly.
func tenantOnlyPermissions() []Permission {
	return []Permission{
		TenantBarrierInit,
		TenantBarrierUnseal,
		TenantBarrierSeal,
		TenantBarrierStatus,
		TenantBarrierOfficerRegister,
		TenantBarrierOfficerList,
		TenantBarrierRekey,
		TenantBarrierOfficerRevoke,
		// A delegation lets a service act inside the tenant that signs it,
		// so only that tenant can give one; the platform cannot.
		CertsDelegate,
	}
}

func init() {
	perms := tenantOnlyPermissions()
	Register(perms...)
	RegisterScope(ScopeTenantOnly, perms...)
}
