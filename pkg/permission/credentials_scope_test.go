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

import "testing"

// Every tenant has its own named-credential store, so the credentials:*
// permissions are self-scope: a tenant identity exercises them in its own
// tenant against its own store, and none of them reaches across tenants.
func TestCredentialsPermissions_AreSelfScope(t *testing.T) {
	perms := []Permission{
		CredentialsSubmit, CredentialsStrategy, CredentialsList, CredentialsDelete,
		CredentialsRotate, CredentialsGCExpired, CredentialsRetrieveVersion,
		CredentialsListVersions, CredentialsStore, CredentialsRetrieve,
	}
	for _, p := range perms {
		t.Run(string(p), func(t *testing.T) {
			if got := mustScope(t, p); got != ScopeSelf {
				t.Errorf("LookupScope(%q) = %v, want %v", p, got, ScopeSelf)
			}
			if IsCrossScope(p) {
				t.Errorf("IsCrossScope(%q) = true, want false", p)
			}
		})
	}
}

// The credentials:* scope is declared in self_scope.go with the rest of the
// self-scoped permissions, not in an init of its own.
func TestCredentialsPermissions_DeclaredInSelfScopedList(t *testing.T) {
	declared := make(map[Permission]bool)
	for _, p := range selfScopedPermissions() {
		declared[p] = true
	}
	for _, p := range []Permission{
		CredentialsSubmit, CredentialsStrategy, CredentialsList, CredentialsDelete,
		CredentialsRotate, CredentialsGCExpired, CredentialsRetrieveVersion,
		CredentialsListVersions, CredentialsStore, CredentialsRetrieve,
	} {
		if !declared[p] {
			t.Errorf("selfScopedPermissions() does not declare %q", p)
		}
	}
}

// The data-key verbs act on the node's wrapper and on every tenant's store,
// so only the system tenant exercises them, and no built-in role below Owner
// holds them.
func TestCredentialKeyPermissions_AreCrossScope(t *testing.T) {
	for _, p := range []Permission{CredentialsRewrapKey, CredentialsKeyStatus} {
		if got := mustScope(t, p); got != ScopeCross {
			t.Errorf("LookupScope(%q) = %v, want %v", p, got, ScopeCross)
		}
		for _, r := range []string{RoleSO, RoleAdmin, RoleOperator} {
			if HasRoleGrant(r, p) {
				t.Errorf("%s holds %q", r, p)
			}
		}
	}
}
