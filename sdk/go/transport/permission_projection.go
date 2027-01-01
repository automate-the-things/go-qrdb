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

package transport

import "github.com/jeremyhahn/go-qrdb/pkg/permission"

// ScopeFromDomain converts the domain-layer permission.Scope to the SDK
// PermissionScope. Every defined scope maps to its own SDK value; a value
// outside the defined set is an error. This used to answer
// PermissionScopeSelf for anything it did not name, and it did not name
// ScopeTenantOnly — so every tenant-only permission crossed the SDK boundary
// labelled "self", the one scope that the system-tenant rule lifts. The
// projection was a fail-open of exactly the kind go-qrdb#504 removed from
// LookupScope, one layer up.
func ScopeFromDomain(s permission.Scope) (PermissionScope, error) {
	switch s {
	case permission.ScopeSelf:
		return PermissionScopeSelf, nil
	case permission.ScopeCross:
		return PermissionScopeCross, nil
	case permission.ScopeTenantOnly:
		return PermissionScopeTenantOnly, nil
	case permission.ScopeSelfStrict:
		return PermissionScopeSelfStrict, nil
	default:
		return "", &permission.InvalidScopeError{Value: s.String()}
	}
}

// PermissionInfoFromDomain projects a domain permission into the SDK shape,
// resolving the scope from the global registry. A registered permission
// always has a declared scope (the build gate enforces it), so the error is
// unreachable for anything All() returns — it is propagated rather than
// swallowed because an unreachable error that is silently mapped to a scope
// is how the default this replaces came to exist.
func PermissionInfoFromDomain(p permission.Permission) (PermissionInfo, error) {
	scope, err := permission.LookupScope(p)
	if err != nil {
		return PermissionInfo{}, err
	}
	sdkScope, err := ScopeFromDomain(scope)
	if err != nil {
		return PermissionInfo{}, err
	}
	return PermissionInfo{
		Name:     p.String(),
		Resource: permission.Resource(p),
		Action:   permission.Action(p),
		Scope:    sdkScope,
	}, nil
}
