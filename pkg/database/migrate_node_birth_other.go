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

//go:build unix && !linux && !darwin && !freebsd && !netbsd

package database

import (
	"fmt"
	"os"
)

// birthTime refuses where the identity is read without a creation time: on
// these platforms device and inode alone do not tell a reused inode from
// the directory a journal identified, so a migration does not trust them.
func birthTime(*os.File) (int64, error) {
	return 0, fmt.Errorf("%w: the platform reports no creation time, so a reused inode cannot be told from the directory it identified", errDirIdentityUnsupported)
}
