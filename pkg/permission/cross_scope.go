// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package permission

// ---------------------------------------------------------------------------
// Cross-tenant permissions
//
// All permissions declared in this file are tagged ScopeCross at init time.
// They are reserved for identities whose TenantID equals SystemTenantID;
// the RBAC authorizer rejects them when held by a tenant-local identity.
// Existing self-scope tenant permissions (TenantsRead/Update/Delete/List)
// remain in constants.go and continue to apply to the identity's own tenant.
// ---------------------------------------------------------------------------

const (
	// TenantsListCross grants access to list every tenant on the platform.
	// Reserved for the system tenant; tenant-local Admin uses TenantsList
	// (self-scope) which is constrained to their own tenant.
	TenantsListCross Permission = "tenants:list:cross"

	// TenantsCreateCross grants access to create a new tenant outside the
	// caller's own scope (for example, an admin in the system tenant
	// provisioning a new customer tenant). Reserved for the system tenant.
	TenantsCreateCross Permission = "tenants:create:cross"

	// TenantsListDeleted grants access to enumerate retired tenant ids and
	// their deletion records. A retirement is a platform-wide record naming
	// ids no tenant may ever use again, so it is reserved for the system
	// tenant: a tenant-local caller has no claim on another tenant's history.
	TenantsListDeleted Permission = "tenants:list_deleted"

	// TenantsReconcileDeleted grants access to run the deleted-tenant
	// reconcile on a node: remove, from that node's disk, the directories of
	// retired tenant ids. It acts on the node's storage across every tenant,
	// so it is a platform-operator act reserved for the system tenant.
	TenantsReconcileDeleted Permission = "tenants:reconcile_deleted"

	// RolesReconcileAll grants access to converge the stored built-in roles
	// of EVERY tenant onto this build's definitions in one pass
	// (role.ReconcileAllTenants). The per-tenant reconcile (roles:create)
	// reaches only the caller's own tenant; this one writes every tenant's
	// IAM data, so it is a platform-operator act reserved for the system
	// tenant. Custom roles are never touched.
	RolesReconcileAll Permission = "roles:reconcile_all"

	// TenantsApprove grants access to approve a pending tenant
	// registration. Reserved for the system tenant — tenant-local admins
	// cannot approve other tenants' registrations.
	TenantsApprove Permission = "tenants:approve"

	// TenantsReadCross grants the system tenant access to read another
	// tenant's registry entry. It replaces the ScopeSelf system-tenant lift
	// TenantsRead (self_scope.go) used to enjoy over every tenant (owner
	// ruling, 2026-10-01): TenantsRead is now confined to the caller's own
	// tenant like any other ScopeSelf permission, and a platform caller that
	// needs to read another tenant's entry needs this instead.
	// AuthMiddleware.AuthorizeTenantTarget tries TenantsRead first and falls
	// back to this only when the target differs from the caller's own
	// tenant, so a tenant's own Admin never needs it.
	TenantsReadCross Permission = "tenants:read:cross"

	// TenantsDeleteCross is TenantsReadCross's sibling for deletion. It
	// replaces the ScopeSelf system-tenant lift TenantsDelete used to enjoy;
	// TenantsDelete itself stays ScopeSelf (a tenant's own Admin may delete
	// its own tenant — owner ruling 2026-09-29).
	TenantsDeleteCross Permission = "tenants:delete:cross"

	// TenantsUpdateCross is TenantsReadCross's sibling for update: platform
	// administration of another tenant's registry entry (rename, change its
	// isolation policy via TenantsSetIsolation's own gate, etc.), the same
	// ordinary tenant-administration act TenantsCreateCross/TenantsListCross
	// already cover — not a tenant-data ScopeSelf operation, so it is
	// unaffected by the ScopeSelf lift removal in spirit but needed the same
	// explicit cross permission once the lift itself stopped covering it.
	// TenantsUpdate itself stays ScopeSelf (a tenant's own Admin may update
	// its own tenant).
	TenantsUpdateCross Permission = "tenants:update:cross"

	// TenantsSetRegistrationCross is TenantsSetRegistration for another
	// tenant: a platform operator sets a customer tenant's registration
	// mode. TenantsSetRegistration itself stays ScopeSelf.
	TenantsSetRegistrationCross Permission = "tenants:set_registration:cross"

	// TenantsSetEnrollmentCross is TenantsSetEnrollment for another tenant:
	// a platform operator sets a customer tenant's enrollment.ek_required.
	// TenantsSetEnrollment itself stays ScopeSelf.
	TenantsSetEnrollmentCross Permission = "tenants:set_enrollment:cross"

	// CertsRevokeCross grants the CA-operator revocation: writing a
	// cluster-wide deny marker for a serial this node holds NO issued
	// record for. Reserved for the system tenant.
	//
	// This is the authority behind deny-by-serial (see
	// docs/certificate-authority/architecture.md). A serial that resolves to
	// no record names no tenant, so no tenant-local caller can show the
	// certificate is theirs — "revoke another tenant's serial" and "revoke a
	// serial issued by a peer" are the same request on the wire, and the
	// marker IsRevoked reads lives in one namespace shared by every tenant.
	// The CA is a platform asset held by a single process-wide provider, so
	// acting on serials it cannot attribute is a platform-operator act.
	//
	// CertsRevoke remains the ordinary, self-scope verb: it revokes a serial
	// whose issued record names the caller's own tenant, which is the case
	// every tenant admin actually has.
	CertsRevokeCross Permission = "certs:revoke:cross"

	// RolesReadCross grants the system tenant access to read a role that
	// belongs to another tenant (by name, naming that tenant). RolesRead
	// stays confined to the caller's own tenant; a request that names the
	// caller's own tenant never needs this.
	RolesReadCross Permission = "roles:read:cross"

	// RolesListCross grants the system tenant access to list the roles of
	// another tenant. RolesList stays confined to the caller's own tenant.
	RolesListCross Permission = "roles:list:cross"

	// UsersReadCross grants the system tenant access to read a user that
	// belongs to another tenant (by username or email, naming that tenant).
	// UsersRead stays confined to the caller's own tenant.
	UsersReadCross Permission = "users:read:cross"

	// UsersListCross grants the system tenant access to list the users of
	// another tenant. UsersList stays confined to the caller's own tenant.
	UsersListCross Permission = "users:list:cross"
)

// ---------------------------------------------------------------------------
// VolumePool permissions
//
// Volume pools are platform-level storage placement primitives. They
// allocate per-tenant barrier backends from a shared pool of paths or
// cloud locations. Pool management is therefore a system-tenant
// responsibility — no tenant-local Admin should be able to create or
// modify the pool that places another tenant's data.
// ---------------------------------------------------------------------------

const (
	// VolumePoolCreate grants access to register a new volume pool in the
	// replicated catalog (docs/volume-pools/api.md).
	VolumePoolCreate Permission = "volume_pools:create"

	// VolumePoolList grants access to list every pool in the catalog.
	VolumePoolList Permission = "volume_pools:list"

	// VolumePoolRead grants access to inspect one pool's configuration,
	// aggregate usage and per-node health, and to list its assigned
	// tenants (docs/volume-pools/api.md's "Inspect a pool" and "List a
	// pool's tenants" rows share this one permission).
	VolumePoolRead Permission = "volume_pools:read"

	// VolumePoolUpdate grants access to change a pool's description,
	// capacity or overcommit factor. The provider is immutable.
	VolumePoolUpdate Permission = "volume_pools:update"

	// VolumePoolDelete grants access to remove a pool from the catalog.
	// Refused while any tenant is assigned to it.
	VolumePoolDelete Permission = "volume_pools:delete"

	// VolumePoolMove grants access to start and cancel a move of a
	// volume tenant from its pool to another pool it is entitled to.
	// Inspecting a move needs only VolumePoolRead.
	VolumePoolMove Permission = "volume_pools:move"
)

// ---------------------------------------------------------------------------
// Registration configuration permissions
//
// The self-service registration policy (enabled flag, default role,
// approval requirement, allowed isolation modes) is platform-wide
// configuration. Only the system tenant may read or mutate it.
//
// OWNERSHIP (owner ruling 2026-09-01, company doc 08 §"Registration
// model"): the policy record itself lives in the composing host —
// go-quicbaas's `iam.self_service_registration` config section is the one
// canonical holder for the whole stack. qrdb deliberately implements NO
// registration-config store or service; it owns only the permission
// vocabulary. These permissions gate the host's registration-config
// surface, and `tenants:approve` (above) gates the host's pending-tenant
// approval surface — the pending-tenant queue is likewise host state, not
// a qrdb entity.
// ---------------------------------------------------------------------------

const (
	// RegistrationConfigRead grants access to read the platform-wide
	// self-service registration policy.
	RegistrationConfigRead Permission = "registration_config:read"

	// RegistrationConfigUpdate grants access to mutate the platform-wide
	// self-service registration policy.
	RegistrationConfigUpdate Permission = "registration_config:update"
)

// crossScopePermissions returns every permission declared in this file as
// a single slice. The init() function below registers each permission in
// the global registry and tags it ScopeCross.
func crossScopePermissions() []Permission {
	return []Permission{
		TenantsListCross,
		TenantsCreateCross,
		TenantsListDeleted,
		TenantsReconcileDeleted,
		RolesReconcileAll,
		TenantsApprove,
		TenantsReadCross,
		TenantsDeleteCross,
		TenantsUpdateCross,
		TenantsSetRegistrationCross,
		TenantsSetEnrollmentCross,
		// AuditVerify is declared in constants.go (it predates this file and
		// carries its own audit:verify wire name, unlike the *Cross-suffixed
		// permissions above), but registered HERE rather than in
		// self_scope.go: the hash chain it verifies is the whole node's audit
		// trail, not a tenant-filtered slice of it, so there is no tenant-
		// scoped meaning for it to carry. Reserved for the system tenant.
		AuditVerify,
		CertsRevokeCross,
		RolesReadCross,
		RolesListCross,
		UsersReadCross,
		UsersListCross,
		VolumePoolCreate,
		VolumePoolList,
		VolumePoolRead,
		VolumePoolUpdate,
		VolumePoolDelete,
		VolumePoolMove,
		RegistrationConfigRead,
		RegistrationConfigUpdate,
	}
}

func init() {
	perms := append(crossScopePermissions(), tenantIdentityPermissions()...)
	Register(perms...)
	RegisterScope(ScopeCross, perms...)
}
