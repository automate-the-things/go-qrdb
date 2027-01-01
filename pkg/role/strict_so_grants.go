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

package role

import (
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// StrictSOGrants returns the strict-only SO grants (permission.StrictSOGrants)
// that roleIDs, all of tenantID, earn under posture strict: all of them when
// roleIDs hold tenantID's built-in SO by its canonical ID (SystemRoleID), none
// otherwise. A custom role carrying the bare ID "so" earns nothing.
//
// It is the one rule both Authorize (which extends these grants) and
// ListOwnPermissions (which lists them) apply, so the listing matches what
// the authorizer grants under each posture.
func StrictSOGrants(strict bool, roleIDs []string, tenantID string) []permission.Permission {
	if !strict {
		return nil
	}
	if !slices.Contains(roleIDs, SystemRoleID(tenantID, RoleNameSO)) {
		return nil
	}
	return slices.Clone(permission.StrictSOGrants)
}
