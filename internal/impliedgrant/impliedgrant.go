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

// Package impliedgrant is the one rule for the permissions a role grant
// implies beyond itself. It is internal: the RBAC authorizer, the ABAC
// decorator, the role grant guard and the effective-permission listings
// share it, and no consumer of the module can import it, so it adds no
// public contract.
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
package impliedgrant

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// rules names, for a permission, the grant that grants it too. The table is
// private: every function returns a fresh slice, so no caller can change
// what the authorizer grants.
var rules = []struct {
	grant permission.Permission
	by    permission.Permission
}{
	{grant: permission.AdminCapabilities, by: permission.UsersCreate},
}

// Implied returns the permissions a role-granted permission set implies
// beyond itself, in a slice the caller owns, or nil. granted reports
// whether the caller's ROLE grants (home-tenant roles and role bindings,
// never pre-resolved token or delegation scope) admit a permission, under
// the permission.Granted rule.
func Implied(granted func(permission.Permission) bool) []permission.Permission {
	var out []permission.Permission
	for _, rule := range rules {
		if granted(rule.by) && !granted(rule.grant) {
			out = append(out, rule.grant)
		}
	}
	return out
}

// Implying returns the permissions any one of which, granted, implies p, in
// a slice the caller owns, or nil when nothing implies p.
func Implying(p permission.Permission) []permission.Permission {
	var out []permission.Permission
	for _, rule := range rules {
		if rule.grant == p {
			out = append(out, rule.by)
		}
	}
	return out
}

// With returns perms followed by the permissions they imply (Implied, under
// permission.Granted), in a new slice; perms is not changed.
func With(perms []permission.Permission) []permission.Permission {
	held := make(map[permission.Permission]struct{}, len(perms))
	for _, p := range perms {
		held[p] = struct{}{}
	}
	return append(slices.Clone(perms), Implied(func(p permission.Permission) bool {
		return permission.Granted(held, p)
	})...)
}
