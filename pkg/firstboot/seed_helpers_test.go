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

package firstboot

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// builtInRoleAlreadySeeded is BuiltInRoleAlreadySeededWithin's single lookup,
// without the retry: it fails closed on a nil resolver, a lookup error or a nil
// result, and otherwise returns RoleMatchesSeed's verdict. Production retries
// the lookup; the tests use this to assert on one lookup without waiting out
// BuiltInRoleSeedRetryWindow.
func builtInRoleAlreadySeeded(ctx context.Context, resolver role.NameResolver, tenantID string, want *role.Role) bool {
	if resolver == nil {
		return false
	}
	existing, err := resolver.GetRoleByName(ctx, tenantID, want.Name)
	if err != nil || existing == nil {
		return false
	}
	return RoleMatchesSeed(existing, want)
}
