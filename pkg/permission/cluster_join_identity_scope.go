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

// cluster:join_identity_retire is ScopeCross and deliberately absent from
// every registry-driven role-grant function (the five RoleX() constructors
// in this package), mirroring cluster_join_token_scope.go's own precedent:
// retiring a node identity is a platform decision, not one scoped to a
// tenant, so only Owner (which holds every permission via All(), not
// through a role grant) may retire one by default.
func init() {
	RegisterScope(ScopeCross, ClusterJoinIdentityRetire)
}
