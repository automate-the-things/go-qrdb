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

package rbac_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestNodeBarrier_TenantRoleHoldersAreDenied drives the REAL authorizer over
// the REAL built-in roles. For every node-barrier and cluster-admin permission
// a built-in role carries, the role's holder in the system tenant is admitted
// and the same role's holder in a tenant is denied: the node barrier and the
// cluster are platform singletons, and none of these operations names a
// tenant the authorizer could compare. Every transport authorizes through
// this decision.
func TestNodeBarrier_TenantRoleHoldersAreDenied(t *testing.T) {
	const other = "acme"
	roles := authtest.BuiltInRoles(t, tenantid.System, other)
	authz := rbac.New(roles)
	nodePerms := []permission.Permission{
		permission.SealBootstrap, permission.SealEnableEncryption, permission.SealGenerateRecovery,
		permission.SealInitializeShamir, permission.SealRekey,
		permission.SealRotateRootKey, permission.SealSeal, permission.SealUnseal,
		permission.SealOfficerRegister, permission.SealOfficerList, permission.SealOfficerRevoke,
		permission.CeremonyInitialize, permission.CeremonySignCSR,
		// The cluster: Raft membership and shards, shared by every tenant.
		permission.AdminAddMember, permission.AdminRemoveMember,
		permission.AdminDrain, permission.AdminSnapshot,
		permission.AdminStartShard, permission.AdminStopShard,
		permission.AdminShardState, permission.AdminTopology,
		permission.AdminReplicaState,
		// The node keyspace, which holds every tenant's raw history.
		permission.AdminNodeCompaction,
		// Every tenant's replicas on the node.
		permission.AdminStateHash,
	}
	exercised := 0
	for _, name := range []string{role.RoleNameSO, role.RoleNameAdmin, role.RoleNameOperator} {
		held, err := roles.ResolvePermissions(tenant.WithTenantID(context.Background(), tenantid.System),
			[]string{role.SystemRoleID(tenantid.System, name)})
		if err != nil {
			t.Fatalf("resolve %s: %v", name, err)
		}
		grants := make(map[permission.Permission]struct{}, len(held))
		for _, p := range held {
			grants[p] = struct{}{}
		}
		for _, p := range nodePerms {
			if _, ok := grants[p]; !ok {
				continue
			}
			exercised++
			t.Run(name+"/"+string(p), func(t *testing.T) {
				for _, tid := range []string{tenantid.System, other} {
					id := &auth.Identity{Subject: name + "@" + tid, TenantID: tid, Roles: []string{role.SystemRoleID(tid, name)}}
					err := authz.Authorize(tenant.WithTenantID(context.Background(), tid), id,
						permission.Resource(p), permission.Action(p))
					if tid == tenantid.System {
						if err != nil {
							t.Fatalf("system-tenant %s refused %s: %v", name, p, err)
						}
						continue
					}
					var denied *rbac.PermissionDeniedError
					if !errors.As(err, &denied) {
						t.Fatalf("tenant %s holding %s: got %v, want *rbac.PermissionDeniedError", name, p, err)
					}
				}
			})
		}
	}
	// SO carries every one but seal:enable_encryption, which no built-in role
	// below Owner holds; Admin and Operator carry seal and unseal, and Admin
	// recover_with_keys. A floor guards against an empty loop.
	if exercised < len(nodePerms) {
		t.Fatalf("exercised %d (role, permission) pairs, want at least %d", exercised, len(nodePerms))
	}
}

// TestClusterAdmin_TenantGrantedPermissionsAreDenied covers the cluster
// permissions no built-in role below Owner carries. A tenant's SO holds
// roles:create and roles:assign, so it can grant them to itself through a
// custom role of its own tenant; the scope rule, not the missing built-in
// grant, is what must refuse it. The same grant in the system tenant is
// admitted.
func TestClusterAdmin_TenantGrantedPermissionsAreDenied(t *testing.T) {
	const other = "acme"
	perms := []permission.Permission{
		permission.AdminStopShard,
		permission.AdminShardState, permission.AdminTopology,
		permission.AdminReplicaState,
		permission.RebalanceExecute, permission.RebalancePlan,
		permission.RebalanceReport, permission.RebalanceStats,
		// Shard backups hold every tenant's data on the shard.
		permission.BackupCreate, permission.BackupDelete, permission.BackupList,
		permission.BackupRead, permission.BackupRestore, permission.BackupVerify,
		// The node's wrappings of every tenant's credential data key.
		permission.CredentialsRewrapKey, permission.CredentialsKeyStatus,
	}
	roles := authtest.BuiltInRoles(t, tenantid.System, other)
	authz := rbac.New(roles)
	for _, tid := range []string{tenantid.System, other} {
		id := authtest.Grant(t, roles, authtest.SOIdentity(tid, "officer@"+tid), perms...)
		for _, p := range perms {
			err := authz.Authorize(tenant.WithTenantID(context.Background(), tid), id, permission.Resource(p), permission.Action(p))
			if tid == tenantid.System {
				if err != nil {
					t.Errorf("system-tenant holder refused %s: %v", p, err)
				}
				continue
			}
			var denied *rbac.PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Errorf("tenant holder of %s: got %v, want *rbac.PermissionDeniedError", p, err)
			}
		}
	}
}

// TestStartShard_BuiltInAdminIsSystemTenantOnly covers admin:start_shard on
// the built-in roles (#1281). The Admin role carries it beside add_member,
// remove_member and drain, so the system tenant's Admin starts a shard
// without being Owner; the permission is ScopeCross, so a tenant's Admin
// holds the same grant and is refused. Owner is unchanged.
func TestStartShard_BuiltInAdminIsSystemTenantOnly(t *testing.T) {
	const other = "acme"
	roles := authtest.BuiltInRoles(t, tenantid.System, other)
	// Owner is outside the built-in set: first boot seeds it, as here.
	owner := role.OwnerRole(tenantid.System)
	if _, err := roles.CreateRole(context.Background(), &role.CreateRoleRequest{
		ID: owner.ID, Name: owner.Name, TenantID: owner.TenantID, Permissions: owner.Permissions,
	}); err != nil {
		t.Fatalf("seed Owner: %v", err)
	}
	authz := rbac.New(roles)
	p := permission.AdminStartShard
	cases := []struct {
		name     string
		id       *auth.Identity
		admitted bool
	}{
		{"the system tenant's Admin is admitted", authtest.AdminIdentity(tenantid.System, "operator"), true},
		{"the system tenant's Owner is admitted", &auth.Identity{
			Subject: "owner", TenantID: tenantid.System,
			Roles: []string{owner.ID},
		}, true},
		{"a tenant's Admin is refused", authtest.AdminIdentity(other, "acme-admin"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := authz.Authorize(tenant.WithTenantID(context.Background(), c.id.TenantID), c.id, permission.Resource(p), permission.Action(p))
			if c.admitted {
				if err != nil {
					t.Fatalf("refused %s: %v", p, err)
				}
				return
			}
			var denied *rbac.PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("got %v, want *rbac.PermissionDeniedError", err)
			}
		})
	}
}
