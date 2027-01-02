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

// Package role provides role domain types, a service interface, and a
// KVStore-backed store with secondary indexes for RBAC role management.
package role

import (
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// ---------------------------------------------------------------------------
// Canonical role name constants
// ---------------------------------------------------------------------------

// The five canonical FIPS 140-3 / PCI-DSS v4 system roles defined in
// docs/auth/roles.md. All five are undeletable system roles created
// deterministically on daemon initialization.

const (
	// RoleNameSO is the Security Officer role name. The SO manages module
	// initialization, PIN management, and CA operations. The SO is explicitly
	// denied all cryptographic operations (FIPS 140-3 AS10.03).
	RoleNameSO = "so"

	// RoleNameAdmin is the Admin role name. Admins manage key lifecycle and
	// tenant configuration. They cannot initialize the module or reset SO PINs.
	RoleNameAdmin = "admin"

	// RoleNameOperator is the Operator role name. Operators perform routine key
	// use (sign, encrypt, decrypt) and maintenance operations.
	RoleNameOperator = "operator"

	// RoleNameUser is the User role name. Users perform cryptographic operations
	// (sign, verify, encrypt, decrypt) using existing keys. No key management.
	RoleNameUser = "user"

	// RoleNameAuditor is the Auditor role name. Auditors have read-only access
	// to audit logs and system state (FIPS 140-3 AS10.10).
	RoleNameAuditor = "auditor"

	// RoleNameOwner is the Owner role name. Owner is the standard-posture
	// convenience superuser: it holds the full operational permission set
	// (permission.All()) so a single bootstrap identity can run the entire
	// database without juggling separate admin/operator/SO identities.
	//
	// Owner is NOT one of the five canonical FIPS 140-3 / PCI-DSS roles. It is
	// provisioned and assigned to the bootstrap admin ONLY under the standard
	// (non-strict) RBAC posture, and the RBAC authorizer treats any Owner
	// grant as inert whenever strict separation of duties is active (FIPS
	// 140-3 mode or auth.separation_of_duties=true). It therefore cannot
	// weaken the security model of a compliant deployment.
	RoleNameOwner = "owner"

	// RoleNameTenantAgent is the tenant-agent role name (row #1877): the
	// built-in role of a Tenant Agent principal. It is seeded in every
	// non-system tenant only, is assignable only within its own tenant, and
	// is not one of the five FIPS 140-3 roles.
	RoleNameTenantAgent = "tenant-agent"
)

// Role represents an RBAC role entity in the system. Roles aggregate
// fine-grained permissions and can be assigned to users.
type Role struct {
	// ID is the globally unique UUID for this role.
	ID string `json:"id"`

	// Name is the human-readable role name, unique within a tenant.
	Name string `json:"name"`

	// TenantID identifies the tenant this role belongs to.
	TenantID string `json:"tenantID"`

	// Permissions lists the fine-grained permissions granted by this role.
	Permissions []permission.Permission `json:"permissions"`

	// System marks built-in roles that cannot be deleted.
	System bool `json:"system"`

	// Deleting marks a role whose DeleteRole has begun. From the moment it is
	// set the role grants nothing (ResolvePermissions skips it) and can no
	// longer be assigned (ValidateAssignable refuses it); the record stays
	// only until every account holding it has been stripped of it, so that
	// an interrupted delete is finished by a plain retry. It is never cleared.
	Deleting bool `json:"deleting,omitempty"`

	// RetiredPermissions lists the members of Permissions that the build's
	// permission registry no longer defines. It is DERIVED on read from the
	// live registry and is NEVER persisted — every store write goes through
	// marshalRole, which clears it — so it reports drift between what this
	// tenant was seeded with and what this build grants, and nothing else.
	//
	// It exists so a role listing shows the drift BEFORE
	// ReconcileBuiltInRoles is run to repair it. See
	// Role.RetiredPermissionError for the typed form.
	RetiredPermissions []permission.Permission `json:"retiredPermissions,omitempty"`

	// Attributes, DisplayName, Description and Metadata describe the role to
	// the systems and people that manage it (docs/SPEC.md role-attributes).
	// They grant nothing: no authorization path reads them. Each is stored
	// and returned as it was written, and is empty on a role that never had
	// it set. A built-in role carries none of them.

	// Attributes are free-form key-value pairs.
	Attributes map[string]string `json:"attributes,omitempty"`

	// DisplayName is the name shown to people. It is not unique and nothing
	// resolves a role by it.
	DisplayName string `json:"displayName,omitempty"`

	// Description says what the role is for.
	Description string `json:"description,omitempty"`

	// Metadata are labels, keyed as a tenant's metadata is.
	Metadata map[string]string `json:"metadata,omitempty"`

	// CreatedAt records when the role was created (UTC).
	CreatedAt time.Time `json:"createdAt"`

	// UpdatedAt records the last modification time (UTC).
	UpdatedAt time.Time `json:"updatedAt"`

	// generation tells this role from every other one created with its id. It
	// is set at the create, never changes, and is empty on a record written
	// before roles had one. The record keeps it (see roleRecord); no answer to
	// a caller carries it.
	generation string
}

// CreateRoleRequest holds parameters for creating a role.
type CreateRoleRequest struct {
	// ID is an optional pre-assigned identifier. When non-empty, the role
	// store uses this value instead of generating a random UUID. This is
	// used by the bootstrap flow to assign deterministic IDs to built-in
	// roles so that multi-node clusters converge on identical role objects.
	ID string

	// Name is the desired role name. Must not be empty.
	Name string

	// TenantID identifies the tenant. Defaults to SystemTenantID when empty.
	TenantID string

	// Permissions are the permissions to assign to this role.
	Permissions []permission.Permission

	// Attributes are the role's free-form key-value pairs: at most 64, each
	// key 1 to 63 bytes and each value at most 256 bytes of UTF-8.
	Attributes map[string]string

	// DisplayName is the name shown to people, at most 256 bytes.
	DisplayName string

	// Description says what the role is for, at most 1024 bytes.
	Description string

	// Metadata are the role's labels, in the sizes of Attributes. A key holds
	// only [a-z0-9._-] and begins and ends with [a-z0-9].
	Metadata map[string]string
}

// UpdateRoleRequest holds parameters for updating a role.
type UpdateRoleRequest struct {
	// ID is the role UUID to update. Required.
	ID string

	// Name replaces the current name when non-empty.
	Name string

	// Permissions replaces the current permission set when non-nil.
	Permissions []permission.Permission

	// Each field below has three states: nil leaves the stored value alone,
	// an empty value clears it, and any other value replaces it whole. A map
	// is never merged. The bounds are CreateRoleRequest's.

	// Attributes replaces the role's attributes when non-nil.
	Attributes map[string]string

	// DisplayName replaces the display name when non-nil.
	DisplayName *string

	// Description replaces the description when non-nil.
	Description *string

	// Metadata replaces the role's metadata when non-nil.
	Metadata map[string]string
}

// ListRolesRequest holds parameters for listing roles.
type ListRolesRequest struct {
	// TenantID filters roles by tenant. Defaults to SystemTenantID when empty.
	TenantID string

	// Page is the 1-based page number. Zero or negative defaults to 1.
	Page int

	// PageSize is the maximum number of roles per page. Zero or negative
	// defaults to defaultPageSize.
	PageSize int
}

// ListRolesResponse holds the paginated role list.
type ListRolesResponse struct {
	// Roles is the page of role records.
	Roles []*Role `json:"roles"`

	// Total is the total number of roles matching the query.
	Total int `json:"total"`

	// HasMore is true when additional pages exist.
	HasMore bool `json:"hasMore"`
}
