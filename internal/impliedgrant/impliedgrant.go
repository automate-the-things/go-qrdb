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
