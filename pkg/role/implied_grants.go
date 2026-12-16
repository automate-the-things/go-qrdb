// Copyright 2026 Jeremy Hahn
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

package role

import "github.com/jeremyhahn/go-qrdb/pkg/permission"

// impliedBy names, for a permission, the role grants that grant it too.
//
// admin:capabilities is granted to every holder of users:create: the Go SDK
// reads the capability report before it sends a pending-user TTL, and sends
// the TTL only when the report's activeFeatures lists pending-user-ttl
// (clause (5) of docs/SPEC.md, docs/rolling-upgrades/engineering.md). A
// provisioner who may create users must be able to read that signal, or its
// TTL create is refused before it is sent. The report discloses the node's
// compile-time feature set, its run mode and limits, the cluster's activated
// gated features and whether data is encrypted at rest; it carries no tenant
// data (docs/capabilities/architecture.md).
//
// The table is private: ImpliedGrants returns a fresh slice, so no caller can
// change what the authorizer grants.
var impliedBy = []struct {
	grant permission.Permission
	by    permission.Permission
}{
	{grant: permission.AdminCapabilities, by: permission.UsersCreate},
}

// ImpliedGrants returns the permissions a role-granted permission set implies
// beyond itself, in a slice the caller owns, or nil.
// granted reports whether the caller's ROLE grants (home-tenant roles and
// role bindings, never pre-resolved token or delegation scope) admit a
// permission, under the permission.Granted rule.
//
// It is the one rule Authorize (which extends these grants after resolving
// role permissions, so an explicit ABAC denial of the implied permission,
// evaluated before it, stays final, and a delegation's scope, which carries
// no roles, is never widened) and EffectivePermissions (which lists them)
// apply, so the listing and the authorization query match what the
// authorizer enforces.
func ImpliedGrants(granted func(permission.Permission) bool) []permission.Permission {
	var out []permission.Permission
	for _, rule := range impliedBy {
		if granted(rule.by) && !granted(rule.grant) {
			out = append(out, rule.grant)
		}
	}
	return out
}
