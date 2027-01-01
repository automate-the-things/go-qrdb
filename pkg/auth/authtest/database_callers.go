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

package authtest

import (
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// databaseManagementPermissions are the permissions of the Database
// Management service group: every database verb, the barrier and
// share-holder ones included.
func databaseManagementPermissions() []string {
	perms := []permission.Permission{
		permission.DatabasesCreate, permission.DatabasesRead, permission.DatabasesList,
		permission.DatabasesDelete, permission.DatabasesUpdate, permission.DatabasesScale,
		permission.DatabasesSeal, permission.DatabasesUnseal, permission.DatabasesBarrierStatus,
		permission.DatabasesOfficerRegister, permission.DatabasesOfficerList, permission.DatabasesOfficerUnenrol,
		permission.DatabasesOfficerRevoke,
		permission.DatabasesRekey, permission.DatabasesInitializeShamir,
	}
	out := make([]string, len(perms))
	for i, p := range perms {
		out[i] = string(p)
	}
	return out
}

// SystemDatabaseCallers returns system-tenant identities that hold every
// database permission on top of a built-in role -- an Admin, a Security
// Officer and a read-only Auditor -- keyed by role. They pass every database
// route's RBAC check, so what a test of them observes is the service's
// ownership rule: there is no cross-tenant database access, and another
// tenant's database must answer NotFound.
func SystemDatabaseCallers() map[string]*auth.Identity {
	callers := map[string]*auth.Identity{
		"admin":   AdminIdentity(tenantid.System, "root"),
		"so":      SOIdentity(tenantid.System, "so"),
		"auditor": {Subject: "ro", TenantID: tenantid.System, Roles: []string{role.SystemRoleID(tenantid.System, role.RoleNameAuditor)}},
	}
	for _, id := range callers {
		id.ScopePermissions = databaseManagementPermissions()
	}
	return callers
}
