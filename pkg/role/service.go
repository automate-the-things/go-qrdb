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

package role

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// RoleServicer defines role management operations. All implementations
// must be safe for concurrent use.
type RoleServicer interface {
	// CreateRole creates a new role with a generated UUID. The name must
	// be unique within the tenant.
	CreateRole(ctx context.Context, req *CreateRoleRequest) (*Role, error)

	// GetRole retrieves a role by its globally unique ID.
	GetRole(ctx context.Context, id string) (*Role, error)

	// GetRoleByName retrieves a role by tenant-scoped name.
	GetRoleByName(ctx context.Context, tenantID, name string) (*Role, error)

	// UpdateRole applies partial updates to an existing role.
	UpdateRole(ctx context.Context, req *UpdateRoleRequest) (*Role, error)

	// DeleteRole removes a non-system role by ID.
	DeleteRole(ctx context.Context, id string) error

	// ListRoles returns a paginated list of roles for the given tenant.
	ListRoles(ctx context.Context, req *ListRolesRequest) (*ListRolesResponse, error)

	// ResolvePermissions returns the union of all permissions for the
	// given role IDs. The result is sorted and deduplicated.
	ResolvePermissions(ctx context.Context, roleIDs []string) ([]permission.Permission, error)

	// ReconcileBuiltInRoles converges the tenant's stored built-in roles onto
	// BuiltInRoles — the build's live projection of the permission registry —
	// adding permissions it now grants, removing ones it no longer does, and
	// leaving custom roles untouched. It is the ONE sanctioned writer to a
	// system role's permissions; UpdateRole and DeleteRole still refuse every
	// other caller. Idempotent: a converged tenant is reported unchanged and
	// nothing is written. A built-in name held under a non-canonical id is
	// refused (BuiltInRoleIDConflictError), never adopted: the other
	// built-ins still converge, and the report (listing the refusal in
	// Failed) is returned together with the error.
	//
	// Call it AFTER module permission registration — BuiltInRoles reads the
	// registry at call time.
	ReconcileBuiltInRoles(ctx context.Context, tenantID string) (*ReconcileReport, error)
}
