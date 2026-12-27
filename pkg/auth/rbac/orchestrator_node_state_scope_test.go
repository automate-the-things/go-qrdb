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

package rbac

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// orchestrator:health / orchestrator:status — node state, not tenant material
//
// These two describe the DAEMON'S OWN orchestrator. ScopeTenantOnly, the scope of
// the rest of the broker data-plane family, would deny them to the system tenant
// STRUCTURALLY: the scope check runs after the grant check, so no role — not
// admin, not owner — could satisfy it, and the operator could not see whether
// the node it runs is alive.
//
// The permission-package tests pin the SCOPE. These pin the AUTHORIZATION
// OUTCOME: the built-in admin in tenant `system` is admitted, not answered with
// a 403 on GET /api/v1/orchestrator/health.
// ---------------------------------------------------------------------------

// nodeStateVerbs is the pair under test, as (resource, action).
var nodeStateVerbs = []struct {
	perm     permission.Permission
	resource string
	action   string
}{
	{permission.OrchestratorHealth, "orchestrator", "health"},
}

// The platform operator can read the node's own orchestrator state.
func TestAuthorize_NodeState_SystemAdmin_CanReadOrchestratorState(t *testing.T) {
	for _, v := range nodeStateVerbs {
		t.Run(string(v.perm), func(t *testing.T) {
			svc := newMockRoleService(map[string][]permission.Permission{
				"admin-role": {v.perm},
			})
			authz := New(svc)

			identity := &auth.Identity{
				Subject:  "platform-admin",
				TenantID: tenantid.System,
				Roles:    []string{"admin-role"},
			}

			if err := authz.Authorize(ctxFor(tenantid.System), identity, v.resource, v.action); err != nil {
				t.Fatalf("Admin@system must be able to read the node's own "+
					"orchestrator %s, got: %v", v.action, err)
			}
		})
	}
}

// ScopeSelf, not ScopeCross: a system member reads its own node's state, and
// nothing is widened, not for it in another tenant's context and not for a
// tenant-local principal.
func TestAuthorize_NodeState_SystemAdmin_LiftsAcrossTenants(t *testing.T) {
	for _, v := range nodeStateVerbs {
		t.Run(string(v.perm), func(t *testing.T) {
			svc := newMockRoleService(map[string][]permission.Permission{
				"admin-role": {v.perm},
			})
			authz := New(svc)

			identity := &auth.Identity{
				Subject:  "platform-admin",
				TenantID: tenantid.System,
				Roles:    []string{"admin-role"},
			}

			// ScopeSelf has no exception for the system tenant. The operator
			// reads orchestrator:health on its OWN tenant context
			// (TestAuthorize_NodeState_SystemAdmin_CanReadOrchestratorState). A request
			// whose ambient context names a DIFFERENT tenant than the
			// caller's own is refused like any other ScopeSelf permission.
			for _, target := range []string{"acme", "bob-corp"} {
				if err := authz.Authorize(ctxFor(target), identity, v.resource, v.action); err == nil {
					t.Errorf("target %q: Admin@system should NOT be admitted on a different tenant's context (no system lift)", target)
				}
			}
		})
	}
}

// NOTHING WIDENS FOR A TENANT PRINCIPAL. A tenant-local holder still reaches
// only its own tenant — this is what distinguishes ScopeSelf from ScopeCross
// and is the half a scope relaxation most easily gets wrong.
func TestAuthorize_NodeState_TenantAdmin_ConfinedToOwnTenant(t *testing.T) {
	for _, v := range nodeStateVerbs {
		t.Run(string(v.perm), func(t *testing.T) {
			svc := newMockRoleService(map[string][]permission.Permission{
				"admin-role": {v.perm},
			})
			authz := New(svc)

			identity := &auth.Identity{
				Subject:  "acme-admin",
				TenantID: "acme",
				Roles:    []string{"admin-role"},
			}

			if err := authz.Authorize(ctxFor("acme"), identity, v.resource, v.action); err != nil {
				t.Fatalf("Admin@acme must reach its OWN tenant, got: %v", err)
			}

			err := authz.Authorize(ctxFor("bob-corp"), identity, v.resource, v.action)
			if err == nil {
				t.Fatal("Admin@acme must NOT reach bob-corp: ScopeSelf confines a " +
					"tenant-local identity to its own tenant")
			}
			var denied *PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("expected *PermissionDeniedError, got %T: %v", err, err)
			}
		})
	}
}

// The grant check still runs. Relaxing the SCOPE must not make these verbs
// reachable without the permission — a scope is not a grant.
func TestAuthorize_NodeState_WithoutTheGrant_IsStillDenied(t *testing.T) {
	for _, v := range nodeStateVerbs {
		t.Run(string(v.perm), func(t *testing.T) {
			svc := newMockRoleService(map[string][]permission.Permission{
				"reader-role": {permission.KVGet},
			})
			authz := New(svc)

			identity := &auth.Identity{
				Subject:  "platform-reader",
				TenantID: tenantid.System,
				Roles:    []string{"reader-role"},
			}

			if err := authz.Authorize(ctxFor(tenantid.System), identity, v.resource, v.action); err == nil {
				t.Fatal("a principal without the permission must still be denied: " +
					"the scope change must not bypass the grant check")
			}
		})
	}
}

// The REST of the family acts on tenant-owned sessions, jobs, tasks and
// artifacts, not on the node's own state, so the system tenant is denied it.
func TestAuthorize_NodeState_RestOfFamilyStillDeniedToSystemTenant(t *testing.T) {
	neighbours := []struct {
		perm     permission.Permission
		resource string
		action   string
	}{
		// orchestrator:status is in this list, not the exception list: it is
		// documented as SESSION status and stays tenant-only. See
		// nodeStateScopePermissions.
		{permission.OrchestratorStatus, "orchestrator", "status"},
		{permission.OrchestratorSpawn, "orchestrator", "spawn"},
		{permission.OrchestratorTaskRead, "orchestrator", "task_read"},
		{permission.OrchestratorArtifactRead, "orchestrator", "artifact_read"},
	}
	for _, v := range neighbours {
		t.Run(string(v.perm), func(t *testing.T) {
			svc := newMockRoleService(map[string][]permission.Permission{
				"admin-role": {v.perm},
			})
			authz := New(svc)

			identity := &auth.Identity{
				Subject:  "platform-admin",
				TenantID: tenantid.System,
				Roles:    []string{"admin-role"},
			}

			err := authz.Authorize(ctxFor(tenantid.System), identity, v.resource, v.action)
			if err == nil {
				t.Fatalf("%q must remain denied to the system tenant: only "+
					"the node's own state is open to it", v.perm)
			}
			var denied *PermissionDeniedError
			if !errors.As(err, &denied) {
				t.Fatalf("expected *PermissionDeniedError, got %T: %v", err, err)
			}
		})
	}
}
