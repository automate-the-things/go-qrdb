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

package ceremony

import (
	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// maxHolderNameLen bounds a username that becomes a certificate CN.
const maxHolderNameLen = 64

// validPrincipalName reports whether name can be a holder certificate's CN:
// 1..64 characters from [A-Za-z0-9._@-], and neither "." nor "..".
func validPrincipalName(name string) bool {
	if name == "" || len(name) > maxHolderNameLen || name == "." || name == ".." {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.', r == '_', r == '@', r == '-':
		default:
			return false
		}
	}
	return true
}

// holderProfiles maps a holder role onto its certificate profile.
var holderProfiles = map[seal.HolderRole]string{
	seal.RoleSecurityOfficer: holderprofile.SecurityOfficer,
	seal.RoleCustodian:       holderprofile.Custodian,
}
